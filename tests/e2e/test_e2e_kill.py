# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Killing jobs in every state in which they can be killed, and what can be done with
a killed job afterwards.
"""

import pytest
from qqjob import work_dir

pytestmark = pytest.mark.e2e


def _job_in_state(sim, qq, script, tmp_path, state) -> str:
    """Submit a job from tmp_path/job that is queued, held, booting or running."""
    job_dir = tmp_path / "job"
    script(job_dir, "echo result > result.txt\nqqsim-barrier job")
    match state:
        case "queued":
            sim.pause("start")
        case "booting":
            sim.pause("exec")
        case "held":
            script(tmp_path / "first", "qqsim-barrier first")
            first = qq("submit", "job.sh", cwd=tmp_path / "first").job_id()
            sim.wait_for_barrier("first")
    options = ["--depend", f"afterok={first}"] if state == "held" else []
    job_id = qq("submit", "job.sh", *options, cwd=job_dir).job_id()
    match state:
        case "booting":
            sim.wait_for(job_id, "R")
        case "running":
            sim.wait_for_barrier("job")
    return job_id


@pytest.mark.parametrize("state", ["queued", "held", "booting", "running"])
def test_killed_job(sim, qq, script, tmp_path, state):
    job_dir = tmp_path / "job"
    job_id = _job_in_state(sim, qq, script, tmp_path, state)
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: state}

    killed = qq("kill", "-y", cwd=job_dir)
    sim.resume("start")
    sim.resume("exec")
    sim.wait_for(job_id, "F")

    assert killed.exit_code == 0
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "killed"}
    # the job does not run after it was killed
    assert not (job_dir / "result.txt").exists()
    again = qq("kill", "-y", cwd=job_dir)
    assert again.says("Job has already been killed")

    if state == "running":
        # the working directory of a killed job is kept
        assert work_dir(job_dir).is_dir()
        assert qq("sync", cwd=job_dir).exit_code == 0
        assert (job_dir / "result.txt").read_text() == "result\n"
    else:
        missing = qq("sync", cwd=job_dir)
        assert missing.exit_code == 91
        assert missing.says("no working directory is available")

    sim.open_barrier("job")
    sim.open_barrier("first")
    second = qq("respawn", cwd=job_dir).job_id()
    sim.wait_for(second, "F")
    assert qq("info", "--brief", cwd=job_dir).states() == {second: "finished"}


def test_running_job_is_killed_by_force(sim, qq, script, job_dir):
    script(job_dir, "qqsim-barrier job")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")

    forced = qq("kill", "--force", cwd=job_dir)
    sim.wait_for(job_id, "F")

    assert forced.exit_code == 0
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "killed"}


def test_all_unfinished_jobs_are_killed(sim, qq, script, tmp_path):
    script(tmp_path / "done", "exit 0")
    script(tmp_path / "running", "qqsim-barrier running")
    done = qq("submit", "job.sh", cwd=tmp_path / "done").job_id()
    running = qq("submit", "job.sh", cwd=tmp_path / "running").job_id()
    sim.wait_for(done, "F")
    sim.wait_for_barrier("running")
    sim.pause("start")
    script(tmp_path / "queued", "exit 0")
    queued = qq("submit", "job.sh", cwd=tmp_path / "queued").job_id()

    killed = qq("kill", "--all", "-y", cwd=tmp_path)
    sim.resume("start")
    sim.wait_until_idle()

    assert killed.exit_code == 0
    assert qq("info", "--brief", cwd=tmp_path / "running").states() == {
        running: "killed"
    }
    assert qq("info", "--brief", cwd=tmp_path / "queued").states() == {queued: "killed"}
    assert qq("info", "--brief", cwd=tmp_path / "done").states() == {done: "finished"}
