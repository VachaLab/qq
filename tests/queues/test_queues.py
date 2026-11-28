# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from dataclasses import replace

import pytest
import yaml
from qqjob import job_in_state
from qqsim import QueueConfig, default_pbs_cluster, default_slurm_cluster


@pytest.fixture
def qqsim_cluster(request):
    return getattr(request, "param", None) or default_pbs_cluster()


def _with_queues(cluster, *queues):
    server = cluster.servers[0]
    return replace(
        cluster,
        servers=[
            replace(server, queues=[*server.queues, *queues]),
            *cluster.servers[1:],
        ],
    )


def _queue_rows(result):
    """Rows of the queue table by queue name; routing destinations are marked with '··>'."""
    rows = {}
    for row in result.rows():
        if row[0] == "●":
            rows[row[1]] = row
        elif row[0] == "··>":
            rows[f"··>{row[1]}"] = row
    return rows


def test_queues_and_their_jobs(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "running")
    job_in_state(sim, qq, tmp_path / "b", "queued")

    result = qq("queues", cwd=tmp_path)

    assert result.exit_code == 0
    rows = _queue_rows(result)
    assert list(rows) == ["default", "··>cpu", "cpu", "gpu"]
    assert rows["default"][-2:] == ["Routing", "queue"]
    # name, priority, running, queued or held, other, total, maximal walltime
    assert rows["cpu"][1:9] == ["cpu", "50", "1", "1", "0", "2", "1w", "00:00:00"]
    assert rows["gpu"][1:9] == ["gpu", "75", "0", "0", "0", "0", "2d", "00:00:00"]
    sim.open_barrier("a")


@pytest.mark.parametrize(
    "qqsim_cluster",
    [
        _with_queues(
            default_pbs_cluster(),
            QueueConfig(name="private", acl_users=["alice"]),
            QueueConfig(name="stopped", enabled=False),
        )
    ],
    indirect=True,
)
def test_unavailable_queues_are_shown_on_request(sim, qq, tmp_path):
    _ = sim
    available = qq("queues", cwd=tmp_path)
    everything = qq("queues", "-a", cwd=tmp_path)

    assert "private" not in _queue_rows(available)
    assert "stopped" not in _queue_rows(available)
    assert "private" in everything.text
    assert "stopped" in everything.text


def test_queues_as_yaml(sim, qq, tmp_path):
    _ = sim
    result = qq("queues", "--yaml", cwd=tmp_path)

    documents = [
        d for d in yaml.safe_load_all(result.stdout.replace("\n\n", "\n---\n")) if d
    ]
    assert len(documents) == 3


def test_queues_of_another_server(sim, qq, tmp_path):
    _ = sim
    result = qq("queues", "-s", "second", cwd=tmp_path)

    assert list(_queue_rows(result)) == ["default"]


def test_batch_system_that_does_not_respond(sim, qq, tmp_path):
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("queues", cwd=tmp_path)

    assert result.exit_code != 0


@pytest.mark.parametrize(
    "qqsim_cluster",
    [
        _with_queues(
            default_slurm_cluster(),
            QueueConfig(name="maintenance", extra={"State": "DRAIN"}),
        )
    ],
    indirect=True,
)
def test_slurm_partitions(sim, qq, tmp_path):
    _ = sim
    result = qq("queues", cwd=tmp_path)

    rows = _queue_rows(result)
    assert list(rows) == ["qcpu", "qcpu_long", "qgpu"]
    assert rows["qcpu"][2:4] == ["T1", "(1)"]
    assert "maintenance" in qq("queues", "--all", cwd=tmp_path).text


@pytest.mark.parametrize(
    "qqsim_cluster",
    [
        _with_queues(
            default_pbs_cluster(),
            QueueConfig(name="route", kind="route", destinations=["inner"]),
            QueueConfig(name="inner", from_route_only=True),
            QueueConfig(name="orphan", from_route_only=True),
        )
    ],
    indirect=True,
)
def test_queues_reachable_only_through_routing(sim, qq, tmp_path):
    _ = sim
    available = qq("queues", cwd=tmp_path)
    everything = qq("queues", "--all", cwd=tmp_path)

    # such queues are listed under the routing queue that leads to them
    assert "··>inner" in _queue_rows(available)
    assert "inner" not in _queue_rows(available)
    assert "orphan" not in available.text
    # queues that no routing queue leads to are listed separately
    assert ["?"] in everything.rows()
    assert "orphan" in everything.text
