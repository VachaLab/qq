# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Following a job through its life cycle with qq info, qq jobs and qq stat, on a
simulated cluster where jobs take time to start and to end, as on a real one.
"""

import time

import pytest
from qqsim import Timing

pytestmark = pytest.mark.e2e


@pytest.fixture
def qqsim_cluster(qqsim_cluster):
    qqsim_cluster.timing = Timing.realistic()
    return qqsim_cluster


def _follow(qq, job_dir, job_id, until: str, timeout: float = 40) -> list[str]:
    """Poll qq info until the job is in `until`. Returns the states seen, in order."""
    seen: list[str] = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = qq("info", "--brief", cwd=job_dir).states()[job_id]
        if not seen or seen[-1] != state:
            seen.append(state)
        if state == until:
            return seen
        time.sleep(0.2)
    raise TimeoutError(f"the job did not become {until}: {seen}")


def test_job_is_followed_until_it_finishes(sim, qq, script, job_dir):
    script(job_dir, "sleep 2", name="followed.sh")
    job_id = qq("submit", "followed.sh", cwd=job_dir).job_id()

    # while the job waits, it is listed among the jobs of the user
    assert "followed.sh" in qq("jobs", cwd=job_dir).output
    assert "followed.sh" in qq("stat", cwd=job_dir).output

    seen = _follow(qq, job_dir, job_id, "finished")

    # 'exiting' lasts only from the end of qq run until the batch system notices it
    assert [state for state in seen if state != "exiting"] == [
        "queued",
        "booting",
        "running",
        "finished",
    ]
    # once the batch system has completed it, the job is listed only among all jobs
    sim.wait_for(job_id, "F")
    assert "followed.sh" not in qq("jobs", cwd=job_dir).output
    assert "followed.sh" in qq("jobs", "--all", cwd=job_dir).output


def test_job_is_followed_until_it_is_killed(qq, script, job_dir):
    script(job_dir, "sleep 30")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    _follow(qq, job_dir, job_id, "running")

    qq("kill", "-y", cwd=job_dir)
    seen = _follow(qq, job_dir, job_id, "killed")

    assert seen[-1] == "killed"
    assert set(seen) <= {"running", "exiting", "killed"}
