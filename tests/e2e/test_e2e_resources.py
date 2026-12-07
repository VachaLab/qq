# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Jobs with the working directories and resources each cluster offers, and the
overview of the queues and nodes a user chooses them from.
"""

import pytest
from qqjob import job_env, work_dir, write_script

pytestmark = pytest.mark.e2e

# types of working directories on scratch on each cluster
# (the simulated PBS nodes have no shared scratch, so scratch_shared is not tested)
WORK_DIRS = {
    "pbs": ["scratch_local", "scratch_ssd", "scratch_shm"],
    "slurm-it4i": ["scratch"],
    "slurm-lumi": ["scratch", "flash"],
}

# queues for jobs with two nodes and for GPU jobs
QUEUES = {
    "pbs": {"nodes": "cpu", "gpu": "gpu"},
    "slurm-it4i": {"nodes": "qcpu", "gpu": "qgpu"},
    "slurm-lumi": {"nodes": "standard", "gpu": "small-g"},
}


def _directives(cluster, queue: str) -> list[str]:
    """The directives of the cluster with another queue."""
    return [d for d in cluster.directives if not d.startswith(("queue", "ncpus"))] + [
        f"queue {queue}"
    ]


@pytest.mark.parametrize(
    ("cluster", "work_type"),
    [(kind, work_type) for kind, types in WORK_DIRS.items() for work_type in types],
    indirect=["cluster"],
)
def test_working_directory_on_scratch(sim, qq, script, tmp_path, work_type):
    for name, code in (("ok", 0), ("failed", 3)):
        script(tmp_path / name, f"echo result > result.txt\nexit {code}")
        job_id = qq(
            "submit", "job.sh", "--work-dir", work_type, cwd=tmp_path / name
        ).job_id()
        sim.wait_for(job_id, "F")

    # the results of the successful job are transferred and its scratch is removed
    assert (tmp_path / "ok" / "result.txt").is_file()
    assert not work_dir(tmp_path / "ok").exists()
    # the failed job keeps its scratch until it is wiped
    failed = work_dir(tmp_path / "failed")
    assert (failed / "result.txt").is_file()
    assert qq("wipe", "-y", cwd=tmp_path / "failed").exit_code == 0
    assert not failed.exists()


def test_job_on_two_nodes(sim, cluster, qq, tmp_path):
    job_dir = tmp_path / "job"
    write_script(
        job_dir,
        "env -0 > env.txt\nqqsim-barrier job",
        *_directives(cluster, QUEUES[cluster.kind]["nodes"]),
        "nnodes 2",
        "ncpus-per-node 2",
    )
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")

    assert len(sim.job(job_id).nodes) == 2
    info = qq("info", cwd=job_dir)
    for node in sim.job(job_id).nodes:
        assert node in info.output
    sim.open_barrier("job")
    sim.wait_for(job_id, "F")
    env = job_env(job_dir / "env.txt")
    assert env["QQ_NNODES"] == "2"
    assert int(env["QQ_NCPUS"]) >= 4


def test_job_with_a_gpu(sim, cluster, qq, tmp_path):
    job_dir = tmp_path / "job"
    write_script(
        job_dir,
        "env -0 > env.txt",
        *_directives(cluster, QUEUES[cluster.kind]["gpu"]),
        "ngpus 1",
        # the manual recommends 7 CPU cores per GPU on LUMI
        *(["ncpus 7"] if cluster.kind == "slurm-lumi" else []),
    )

    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    assert sim.job(job_id).ngpus == 1
    assert job_env(job_dir / "env.txt")["QQ_NGPUS"] == "1"


def test_queues_and_nodes_of_the_cluster(cluster, qq, tmp_path):
    queues = qq("queues", cwd=tmp_path)
    nodes = qq("nodes", cwd=tmp_path)

    assert queues.exit_code == 0
    for queue in QUEUES[cluster.kind].values():
        assert queue in queues.output
    assert nodes.exit_code == 0
    assert len(nodes.output) > 0


def test_repeated_directive_is_reported_unless_overridden(sim, qq, script, tmp_path):
    job_dir = tmp_path / "job"
    # the cluster directives already request one CPU core
    script(job_dir, "env -0 > env.txt", "ncpus 3", "walltime 1h", "walltime 2h")

    submitted = qq("submit", "job.sh", "--ncpus", "2", cwd=job_dir)
    sim.wait_for(submitted.job_id(), "F")

    # the command line overrides both values of ncpus, so only walltime is reported
    assert not submitted.says("Option 'ncpus' is specified multiple times")
    assert submitted.says("Option 'walltime' is specified multiple times")
    assert submitted.says("Using the last value '2h'.")
    env = job_env(job_dir / "env.txt")
    assert env["QQ_NCPUS"] == "2"
    assert float(env["QQ_WALLTIME"]) == 2  # in hours
