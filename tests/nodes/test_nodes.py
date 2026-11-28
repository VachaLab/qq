# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
import yaml
from qqjob import job_in_state, submitted_id, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster


@pytest.fixture
def qqsim_cluster(request):
    return getattr(request, "param", None) or default_pbs_cluster()


def _node_rows(result):
    """Rows of the node tables by node name; the first column is the availability mark."""
    return {row[1]: row for row in result.rows() if row[0] == "●"}


def test_nodes_and_their_resources(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "job", "running", "mem 1gb")

    result = qq("nodes", cwd=tmp_path)

    assert result.exit_code == 0
    assert "NODE GROUP: all nodes" in result.text
    rows = _node_rows(result)
    assert list(rows) == ["gpu1", "node1", "node2"]
    assert rows["node1"][2:9] == ["7", "/", "8", "31gb", "/", "32gb", "0"]
    assert rows["gpu1"][2:9] == ["16", "/", "16", "64gb", "/", "64gb", "2"]
    assert rows["gpu1"][-1] == "cuda"
    assert ["Total", "32", "2", "3"] in result.rows()
    assert ["Free", "31", "2"] in result.rows()
    sim.open_barrier("job")


def test_unavailable_nodes_are_shown_on_request(sim, qq, tmp_path):
    sim.set_node_state("node2", "down")
    sim.set_node_state("gpu1", "offline")

    available = qq("nodes", cwd=tmp_path)
    everything = qq("nodes", "--all", cwd=tmp_path)

    assert list(_node_rows(available)) == ["node1"]
    assert {
        row[1] for row in everything.rows() if row[1] in ("gpu1", "node1", "node2")
    } == {
        "gpu1",
        "node1",
        "node2",
    }


def test_no_available_nodes(sim, qq, tmp_path):
    for node in ("node1", "node2", "gpu1"):
        sim.set_node_state(node, "down")

    result = qq("nodes", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("No nodes found.")


def test_nodes_as_yaml(sim, qq, tmp_path):
    _ = sim
    result = qq("nodes", "--yaml", cwd=tmp_path)

    documents = [
        d for d in yaml.safe_load_all(result.stdout.replace("\n\n", "\n---\n")) if d
    ]
    assert len(documents) == 3


def test_nodes_of_another_server(sim, qq, tmp_path):
    _ = sim
    result = qq("nodes", "-s", "second", cwd=tmp_path)

    assert list(_node_rows(result)) == ["m1"]


@pytest.mark.parametrize("qqsim_cluster", [default_slurm_cluster()], indirect=True)
def test_nodes_are_grouped_by_name(sim, qq, tmp_path):
    _ = sim
    result = qq("nodes", cwd=tmp_path)

    text = result.text
    assert text.index("NODE GROUP: cn") < text.index("NODE GROUP: other")
    assert list(_node_rows(result)) == ["cn1", "cn2", "cn3", "acn1"]
    # properties shared by all nodes of a group are listed once for the group
    assert ["Shared", "properties:", "amd", "CPUs", "Nodes"] in result.rows()
    assert [
        "All",
        "properties:",
        "a100,",
        "amd",
        "CPUs",
        "GPUs",
        "Nodes",
    ] in result.rows()
    assert ["Total", "512", "8", "4"] in result.rows()


@pytest.mark.parametrize(
    "qqsim_cluster", [default_slurm_cluster("slurm-lumi")], indirect=True
)
def test_lumi_nodes_report_cores(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    write_script(
        job_dir, "qqsim-barrier job", "queue small", "account proj-1", "ncpus 8"
    )
    submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("job")

    rows = _node_rows(qq("nodes", cwd=tmp_path))

    assert rows["nid001"][2:5] == ["120", "/", "128"]
    assert rows["nid002"][2:5] == ["128", "/", "128"]
    sim.open_barrier("job")


def test_batch_system_that_does_not_respond(sim, qq, tmp_path):
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("nodes", cwd=tmp_path)

    assert result.exit_code != 0


def test_node_without_free_cores(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "job", "running", "ncpus 8", "mem 1gb")

    rows = _node_rows(qq("nodes", cwd=tmp_path))

    # one of the two nodes is busy
    assert sorted(rows[n][2:5] for n in ("node1", "node2")) == [
        ["0", "/", "8"],
        ["8", "/", "8"],
    ]
    sim.open_barrier("job")
