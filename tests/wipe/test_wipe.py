# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import job_in_state, run_in_terminal, work_dir

from qq_lib.core.config import CFG


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def test_working_directory_of_a_failed_job_is_deleted(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "failed")
    work = work_dir(job_dir)
    assert work.is_dir()

    result = qq("wipe", "-y", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged(f"Deleted the working directory of the job '{job_id}'.")
    assert not work.exists()
    # the input directory is not touched
    assert (job_dir / "job.sh").is_file()


@pytest.mark.parametrize(("key", "deleted"), [("y", True), ("n", False)])
def test_wipe_asks_for_confirmation(sim, qq, job_dir, key, deleted):
    job_in_state(sim, qq, job_dir, "failed")
    work = work_dir(job_dir)

    code, _ = run_in_terminal(["qq", "wipe"], sim.env, job_dir, {"[y/N]": key})

    assert code == 0
    assert work.exists() != deleted


@pytest.mark.parametrize(
    ("setup", "message"),
    [
        ("queued", "Job is queued and does not have a working directory yet"),
        ("running", "Job is running. It is not safe to delete the working directory"),
        ("finished", "Job has been completed and was synchronized"),
        ("input_dir", "Working directory of the job is the input directory"),
        (
            "finished_kept",
            "It may not be safe to delete the working directory of a successfully finished job",
        ),
        ("killed", "Job does not have a working directory"),
    ],
)
def test_jobs_whose_working_directory_is_not_deleted(sim, qq, job_dir, setup, message):
    match setup:
        case "input_dir":
            job_in_state(sim, qq, job_dir, "failed", "work-dir input_dir")
        case "finished_kept":
            job_in_state(sim, qq, job_dir, "finished", "transfer-mode never")
        case "killed":
            job_in_state(sim, qq, job_dir, "queued")
            qq("kill", "-y", cwd=job_dir)
        case _:
            job_in_state(sim, qq, job_dir, setup)

    result = qq("wipe", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")
    if setup == "running":
        sim.open_barrier("job")


def test_forced_wipe_of_a_finished_job(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "finished", "transfer-mode never")
    work = work_dir(job_dir)

    result = qq("wipe", "--force", cwd=job_dir)

    assert result.exit_code == 0
    assert not work.exists()


def test_forced_wipe_never_deletes_the_input_directory(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "failed", "work-dir input_dir")

    result = qq("wipe", "--force", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Cannot delete the input directory", "ERROR")
    assert (job_dir / "job.sh").is_file()


def test_job_in_an_unknown_state(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "failed")
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("wipe", "-y", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Rerun as 'qq wipe --force' if sure", "ERROR")


def test_several_jobs(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "failed")
    job_in_state(sim, qq, tmp_path / "b", "failed")
    job_in_state(sim, qq, tmp_path / "c", "finished")
    work_dirs = [work_dir(tmp_path / n) for n in "ab"]

    result = qq("wipe", "-y", "-d", "*", cwd=tmp_path)

    assert result.exit_code == 0
    assert not any(d.exists() for d in work_dirs)
