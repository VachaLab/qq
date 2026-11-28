# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
How the transfer mode of a standard job decides what happens to its results, and what
qq sync, qq wipe and qq respawn do with the job afterwards.
"""

import pytest
from qqjob import work_dir

pytestmark = pytest.mark.e2e

# transfer modes and the exit codes for which they transfer the files
TRANSFER_MODES = {
    "success": {0},
    "failure": {3, 5},
    "always": {0, 3, 5},
    "never": set(),
    "3": {3},
    "success,3": {0, 3},
}

# exit codes of the script; None means that the running job is killed
OUTCOMES = [0, 3, 5, None]

RUNTIME = {"job.qqinfo", "job.qqout", "job.out", "job.err"}


def _run_job(sim, qq, script, job_dir, outcome, *options) -> str:
    """Submit a job that writes result.txt and ends with `outcome`. Returns its ID."""
    if outcome is None:
        body = "echo result > result.txt\nqqsim-barrier job"
    else:
        body = f"echo result > result.txt\nexit {outcome}"
    script(job_dir, body)
    job_id = qq("submit", "job.sh", *options, cwd=job_dir).job_id()
    if outcome is None:
        sim.wait_for_barrier("job")
        assert qq("kill", "-y", cwd=job_dir).exit_code == 0
    sim.wait_for(job_id, "F")
    return job_id


def _state(outcome) -> str:
    return {0: "finished", None: "killed"}.get(outcome, "failed")


@pytest.mark.parametrize("outcome", OUTCOMES)
@pytest.mark.parametrize("mode", TRANSFER_MODES)
def test_results_of_a_job(sim, qq, script, job_dir, mode, outcome):
    job_id = _run_job(sim, qq, script, job_dir, outcome, "--transfer-mode", mode)
    work = work_dir(job_dir)
    # a killed job is never transferred, whatever the mode
    transferred = outcome in TRANSFER_MODES[mode]

    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: _state(outcome)}
    # the runtime files are always copied to the input directory
    assert RUNTIME.issubset(p.name for p in job_dir.iterdir())
    assert (job_dir / "result.txt").exists() == transferred
    # the working directory is removed only after the files were transferred
    assert work.exists() != transferred

    synced = qq("sync", cwd=job_dir)
    if transferred:
        assert synced.exit_code == 91
        assert synced.says("Job has been completed and was synchronized")
    else:
        assert synced.exit_code == 0
        assert (job_dir / "result.txt").read_text() == "result\n"

    wiped = qq("wipe", "-y", cwd=job_dir)
    if transferred:
        assert wiped.exit_code == 91
    elif outcome == 0:
        # the working directory of a successful job is only deleted by force
        assert wiped.exit_code == 91
        assert wiped.says("of a successfully finished job")
        assert work.exists()
        assert qq("wipe", "--force", cwd=job_dir).exit_code == 0
    else:
        assert wiped.exit_code == 0
    assert not work.exists()


@pytest.mark.parametrize("outcome", OUTCOMES)
def test_respawning_a_job(sim, qq, script, job_dir, outcome):
    first = _run_job(sim, qq, script, job_dir, outcome, "--transfer-mode", "never")
    # a respawned job that was killed runs to its end this time
    sim.open_barrier("job")

    respawned = qq("respawn", cwd=job_dir)

    if outcome == 0:
        assert respawned.exit_code == 91
        assert respawned.says("Job cannot be respawned. Job is finished")
        return
    assert respawned.exit_code == 0
    second = respawned.job_id()
    assert second != first
    # the working directory of the respawned job is removed
    assert not (job_dir / "result.txt").exists()
    sim.wait_for(second, "F")
    assert qq("info", "--brief", cwd=job_dir).states() == {
        second: "finished" if outcome is None else "failed"
    }
