# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import os

import pytest
from qqjob import info, job_in_state, run_in_terminal, write_script

from qq_lib.core.config import CFG
from qq_lib.properties.states import NaiveState


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _writable(path) -> bool:
    return os.access(path, os.W_OK)


def test_running_job_is_killed_by_qq_run(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "running")

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged(f"Killed the job '{job_id}'.")
    assert job_id in result.stdout
    sim.wait_for(job_id, "F")
    job_info = info(job_dir).info
    assert job_info.job_state == NaiveState.KILLED
    # qq run updated the info file itself, so it was not locked
    assert _writable(job_dir / "job.qqinfo")
    assert job_info.work_dir is not None
    assert job_info.work_dir.exists()


@pytest.mark.parametrize("state", ["queued", "booting"])
def test_job_that_has_not_started_is_killed_by_qq_kill(sim, qq, job_dir, state):
    job_id = job_in_state(sim, qq, job_dir, state)

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(job_id).state == "F"
    assert sim.job(job_id).returncode is None or state == "booting"
    assert info(job_dir).info.job_state == NaiveState.KILLED
    # the info file is locked so that a starting qq run cannot overwrite it
    assert not _writable(job_dir / "job.qqinfo")


def test_running_job_is_killed_by_force(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "running")

    result = qq("kill", "--force", cwd=job_dir)

    assert result.exit_code == 0
    job = sim.wait_for(job_id, "F")
    assert job.returncode == -9
    assert info(job_dir).info.job_state == NaiveState.KILLED
    assert not _writable(job_dir / "job.qqinfo")


@pytest.mark.parametrize(
    ("state", "message"),
    [
        ("finished", "Job is already completed"),
        ("failed", "Job is already completed"),
    ],
)
def test_completed_job_cannot_be_killed(sim, qq, job_dir, state, message):
    job_in_state(sim, qq, job_dir, state)

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(f"Job cannot be terminated. {message}", "ERROR")


def test_exiting_job_cannot_be_killed(sim, qq, job_dir):
    # a loop job that has finished its script but is still submitting its next cycle
    write_script(job_dir, "", "queue cpu", "ncpus 1", "job-type loop", "loop-end 2")
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)
    sim.hang("qsub", 1.5)
    sim.resume("start")
    sim.core.wait_until(
        lambda: info(job_dir, "job+0001").info.job_state == NaiveState.FINISHED,
        5,
        lambda: "the first cycle did not finish",
    )

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Job cannot be terminated. Job is in an exiting state")
    sim.wait_until_idle()


def test_killed_job_cannot_be_killed_again(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued")
    qq("kill", "-y", cwd=job_dir)

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Job cannot be terminated. Job has already been killed")


@pytest.mark.parametrize(("key", "killed"), [("n", False), ("x", False), ("y", True)])
def test_kill_asks_for_confirmation(sim, qq, job_dir, key, killed):
    job_id = job_in_state(sim, qq, job_dir, "queued")

    code, output = run_in_terminal(["qq", "kill"], sim.env, job_dir, {"[y/N]": key})

    assert code == 0
    assert job_id in output
    assert ("Operation aborted." in output) != killed
    assert (sim.job(job_id).state == "F") == killed


def test_job_is_killed_by_its_id(sim, qq, tmp_path, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "queued")

    result = qq("kill", "-y", job_id, cwd=tmp_path)

    assert result.exit_code == 0
    assert info(job_dir).info.job_state == NaiveState.KILLED


def test_jobs_in_several_directories(sim, qq, tmp_path):
    running = job_in_state(sim, qq, tmp_path / "a", "running")
    job_in_state(sim, qq, tmp_path / "b", "finished")
    queued = job_in_state(sim, qq, tmp_path / "c", "queued")

    result = qq("kill", "-y", "-d", "*", cwd=tmp_path)

    # the finished job is skipped, the others are killed
    assert result.exit_code == 0
    assert result.logged("Job cannot be terminated. Job is already completed", "INFO")
    assert result.logged(f"Killed the job '{running}'.")
    assert result.logged(f"Killed the job '{queued}'.")
    assert info(tmp_path / "c").info.job_state == NaiveState.KILLED


def test_no_suitable_job(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "finished")
    job_in_state(sim, qq, tmp_path / "b", "failed")

    result = qq("kill", "-y", "-d", "a", "-d", "b", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("No suitable qq job.", "ERROR")


def test_all_unfinished_jobs_of_the_user(sim, qq, tmp_path):
    running = job_in_state(sim, qq, tmp_path / "a", "running")
    queued = job_in_state(sim, qq, tmp_path / "b", "queued")
    # a job of another user on the same server
    other = sim.command(
        "qsub", ["-q", "cpu", "job.sh"], tmp_path / "a", env={"USER": "alice"}
    )

    result = qq("kill", "-y", "--all", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged(f"Killed the job '{running}'.")
    assert result.logged(f"Killed the job '{queued}'.")
    assert sim.job(other.stdout.strip()).state == "Q"


def test_server_is_ignored_without_all(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued")

    result = qq("kill", "-y", "-s", "second", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Server is only used with --all. Ignoring server option.")


@pytest.mark.usefixtures("sim")
def test_nothing_to_kill(qq, tmp_path):
    result = qq("kill", "-y", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("No qq job info file found", "ERROR")


@pytest.mark.usefixtures("sim")
def test_unknown_job(qq, tmp_path):
    result = qq("kill", "-y", "99.pbs1.qqsim", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Job '99.pbs1.qqsim' does not exist", "ERROR")


def test_failed_kill_is_reported(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "queued")
    sim.fail("qdel", stderr="qdel: Server could not connect")

    result = qq("kill", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(f"Failed to kill job '{job_id}'", "ERROR")
    assert sim.job(job_id).state == "Q"
    assert info(job_dir).info.job_state == NaiveState.QUEUED


@pytest.mark.usefixtures("sim")
def test_killall_points_to_kill_all(qq, tmp_path):
    result = qq("killall", "--force", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("This command has been removed. Use `qq kill --all` instead.")
