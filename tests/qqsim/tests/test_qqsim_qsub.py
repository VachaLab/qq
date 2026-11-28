# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from dataclasses import replace

import pytest
from qqsim import ClusterConfig, QueueConfig, Simulator, default_pbs_cluster


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    script = directory / "job.sh"
    script.write_text("#!/bin/bash\nexit 0\n")
    script.chmod(0o755)
    return directory


def test_qsub_prints_the_job_id(sim, job_dir):
    result = sim.run(["qsub", "-q", "cpu", "job.sh"], cwd=job_dir)

    assert result.returncode == 0
    assert result.stdout == "1.pbs1.qqsim\n"
    assert sim.job("1").name == "job.sh"


def test_qsub_old_style_resources_make_one_chunk(sim, job_dir):
    sim.run(
        [
            "qsub",
            "-q",
            "cpu",
            "-l",
            "ncpus=4,mpiprocs=4,mem=8gb,scratch_local=2097152kb",
            "job.sh",
        ],
        cwd=job_dir,
    )

    job = sim.job("1")
    assert job.chunks == [
        {"ncpus": 4, "mpiprocs": 4, "mem": 8 * 1024**2, "scratch_local": 2 * 1024**2}
    ]
    assert job.select == "1:ncpus=4:mpiprocs=4:mem=8gb:scratch_local=2gb"


def test_qsub_select_with_count_makes_several_chunks(sim, job_dir):
    sim.run(
        [
            "qsub",
            "-q",
            "cpu",
            "-l",
            "select=2:ncpus=4:mem=4gb",
            "-l",
            "place=vscatter",
            "job.sh",
        ],
        cwd=job_dir,
    )

    job = sim.wait_for("1", "F")
    assert job.chunks == [{"ncpus": 4, "mem": 4 * 1024**2}] * 2
    assert job.place == "vscatter"
    assert sorted(job.nodes) == ["node1", "node2"]


def test_qsub_uses_queue_default_walltime(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "job.sh"], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "-l", "walltime=01:30:00", "job.sh"], cwd=job_dir)

    assert sim.job("1").walltime == 24 * 3600
    assert sim.job("2").walltime == 5400


def test_qsub_route_queue_forwards_to_destination(sim, job_dir):
    sim.run(["qsub", "job.sh"], cwd=job_dir)

    assert sim.job("1").queue == "cpu"


def test_qsub_to_another_server(sim, job_dir):
    result = sim.run(["qsub", "-q", "default@pbs2.qqsim", "job.sh"], cwd=job_dir)

    assert result.stdout == "1.pbs2.qqsim\n"
    assert sim.wait_for("1.pbs2.qqsim", "F").nodes == ["m1"]


def test_qsub_parses_variable_list_with_quotes(sim, job_dir):
    result = sim.run(
        ["qsub", "-q", "cpu", "-v", "A='x,y',B=\"z\",C=plain,FROM_ENV", "job.sh"],
        cwd=job_dir,
        env={"FROM_ENV": "inherited"},
    )

    assert result.returncode == 0
    assert sim.job("1").variables == {
        "A": "x,y",
        "B": "z",
        "C": "plain",
        "FROM_ENV": "inherited",
    }


def test_qsub_reports_output_paths_with_host(sim, job_dir):
    sim.run(
        ["qsub", "-q", "cpu", "-N", "named", "-j", "eo", "-e", "out/x.qqout", "job.sh"],
        cwd=job_dir,
    )

    job = sim.job("1")
    assert job.error_path.endswith(f":{job_dir}/out/x.qqout")
    assert job.output_path.endswith(f":{job_dir}/named.o1")
    assert job.join == "eo"


def test_qsub_dependency_is_recorded_with_full_ids(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "job.sh"], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "-W", "depend=afterok:1", "job.sh"], cwd=job_dir)

    assert sim.job("2").depend == [("afterok", ["1.pbs1.qqsim"])]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["-X", "job.sh"], "option -X not recognized"),
        (["-q", "cpu"], "usage: qsub"),
        (["-q", "cpu", "missing.sh"], "script file:: No such file or directory"),
        (["-q", "nonexistent", "job.sh"], "Unknown queue nonexistent"),
        (
            ["-q", "cpu@nowhere.qqsim", "job.sh"],
            "cannot connect to server nowhere.qqsim",
        ),
        (["-q", "cpu", "-l", "foo=1", "job.sh"], "Unknown resource Resource_List.foo"),
        (["-q", "cpu", "-l", "ncpus=four", "job.sh"], "Resource_List.ncpus"),
        (["-q", "cpu", "-l", "mem=lots", "job.sh"], "Resource_List.mem"),
        (["-q", "cpu", "-l", "walltime=1d", "job.sh"], "Resource_List.walltime"),
        (
            ["-q", "cpu", "-l", "select=1:ncpus=2", "-l", "mem=1gb", "job.sh"],
            '"-lselect" cannot be used',
        ),
        (["-q", "cpu", "-l", "select=x:ncpus=2", "job.sh"], "Resource_List.select"),
        (["-q", "cpu", "-l", "place=everywhere", "job.sh"], "Resource_List.place"),
        (
            ["-q", "cpu", "-l", "walltime=200:00:00", "job.sh"],
            "violates queue and/or server resource limits",
        ),
        (["-q", "cpu", "-W", "depend=afterok:99", "job.sh"], "Unknown Job Id 99"),
        (["-q", "cpu", "-W", "depend=before:1", "job.sh"], "illegal -W value"),
        (["-q", "cpu", "-W", "group_list=x", "job.sh"], "illegal -W value"),
        (["-q", "cpu", "-j", "xx", "job.sh"], "illegal -j value"),
        (["-q", "cpu", "-N", "two words", "job.sh"], "illegal -N value"),
        (["-q", "cpu", "-v", "1X=y", "job.sh"], "illegal -v value"),
        (["-q", "cpu", "-v", "A='unterminated", "job.sh"], "illegal -v value"),
    ],
)
def test_qsub_rejects_invalid_requests(sim, job_dir, argv, message):
    result = sim.run(["qsub", *argv], cwd=job_dir)

    assert result.returncode != 0
    assert message in result.stderr
    assert sim.jobs() == []


def test_qsub_accepts_node_properties(sim, job_dir):
    result = sim.run(
        ["qsub", "-q", "gpu", "-l", "ncpus=1,ngpus=1,mem=1gb,cuda=true", "job.sh"],
        cwd=job_dir,
    )

    assert result.returncode == 0
    assert sim.wait_for("1", "F").nodes == ["gpu1"]


def _cluster_with_queue(queue: QueueConfig) -> ClusterConfig:
    cluster = default_pbs_cluster()
    server = cluster.servers[0]
    return replace(
        cluster,
        servers=[replace(server, queues=[*server.queues, queue]), *cluster.servers[1:]],
    )


@pytest.mark.parametrize(
    "queue",
    [
        QueueConfig(name="private", acl_users=["somebody-else"]),
        QueueConfig(name="private", acl_hosts=["elsewhere.qqsim"]),
        QueueConfig(name="private", acl_groups=["no-such-group-qqsim"]),
        QueueConfig(name="private", from_route_only=True),
    ],
)
def test_qsub_rejects_queue_without_access(qqsim_tools, tmp_path, job_dir, queue):
    with Simulator(
        _cluster_with_queue(queue), root=tmp_path / "sim", tools_dir=qqsim_tools
    ) as sim:
        result = sim.run(["qsub", "-q", "private", "job.sh"], cwd=job_dir)

    assert result.returncode != 0
    assert "Unauthorized Request" in result.stderr


def test_qsub_rejects_disabled_queue(qqsim_tools, tmp_path, job_dir):
    queue = QueueConfig(name="closed", enabled=False)
    with Simulator(
        _cluster_with_queue(queue), root=tmp_path / "sim", tools_dir=qqsim_tools
    ) as sim:
        result = sim.run(["qsub", "-q", "closed", "job.sh"], cwd=job_dir)

    assert "Queue is not enabled" in result.stderr
