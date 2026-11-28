# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Managing jobs on a batch server other than the default one. Only clusters of the
Metacentrum family (PBS) have several servers.
"""

import pytest
from qqjob import write_script

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.parametrize("cluster", ["pbs"], indirect=True),
]


def test_job_on_another_server(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    # the second server has only the queue 'default'
    write_script(
        job_dir, "echo result > result.txt\nqqsim-barrier job", "queue default"
    )

    job_id = qq("submit", "job.sh", "--server", "second", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")

    assert job_id.endswith(".pbs2.qqsim")
    assert sim.job(job_id).server == "pbs2.qqsim"
    # the job is found from its directory and by its full ID from anywhere
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "running"}
    assert qq("info", job_id, "--brief", cwd=tmp_path).states() == {job_id: "running"}
    # only the full ID shows that the job is on another server
    assert job_id in qq("jobs", "--server", "second", cwd=tmp_path).output
    assert job_id.split(".")[0] not in qq("jobs", cwd=tmp_path).output
    assert job_id in qq("stat", "-s", "second", cwd=tmp_path).output
    assert qq("sync", job_id, cwd=tmp_path).exit_code == 0
    assert (job_dir / "result.txt").read_text() == "result\n"

    killed = qq("kill", job_id, "-y", cwd=tmp_path)
    sim.wait_for(job_id, "F")

    assert killed.exit_code == 0
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "killed"}
    respawned = qq("respawn", job_id, cwd=tmp_path).job_id()
    assert respawned.endswith(".pbs2.qqsim")
    sim.open_barrier("job")
    sim.wait_for(respawned, "F")
    assert qq("info", "--brief", cwd=job_dir).states() == {respawned: "finished"}


def test_numeric_id_refers_to_the_default_server(sim, qq, tmp_path):
    write_script(tmp_path / "job", "exit 0", "queue default")
    job_id = qq("submit", "job.sh", "-s", "second", cwd=tmp_path / "job").job_id()
    sim.wait_for(job_id, "F")

    # the number alone means a job on the default server, which does not exist
    short = qq("info", job_id.split(".")[0], cwd=tmp_path)

    assert short.exit_code == 91
    assert short.says("does not exist")
