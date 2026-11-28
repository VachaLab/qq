# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Fetching files from the working directory of a job with Syncer.
"""

import pytest
from qqjob import files, work_dir

from qq_lib.core.error import QQError, QQNotSuitableError
from qq_lib.sync import Syncer

PRODUCE = "echo a > a.txt; echo b > b.txt; mkdir -p sub; echo c > sub/c.txt"


def _job_with_results(sim, submit, job_dir, state) -> str:
    """A job that produced a.txt, b.txt and sub/c.txt and is running or failed."""
    body = {
        "running": f"{PRODUCE}\nqqsim-barrier job",
        "failed": f"{PRODUCE}\nexit 3",
    }[state]
    job_id = submit(job_dir, body)
    if state == "running":
        sim.wait_for_barrier("job")
    else:
        sim.wait_for(job_id, "F")
    return job_id


@pytest.mark.parametrize("state", ["running", "failed"])
def test_all_files_are_fetched(sim, submit, job_dir, state):
    _job_with_results(sim, submit, job_dir, state)
    syncer = Syncer(job_dir / "job.qqinfo")

    syncer.ensure_suitable()
    syncer.sync()

    assert {"a.txt", "b.txt", "sub/c.txt"} <= files(job_dir)
    # the working directory is kept
    assert (work_dir(job_dir) / "a.txt").is_file()
    if state == "running":
        sim.open_barrier("job")


def test_selected_files_are_fetched(sim, submit, job_dir):
    _job_with_results(sim, submit, job_dir, "failed")

    Syncer(job_dir / "job.qqinfo").sync(files=["a.txt", "sub"])

    assert (job_dir / "a.txt").read_text() == "a\n"
    assert (job_dir / "sub" / "c.txt").read_text() == "c\n"
    assert not (job_dir / "b.txt").exists()


def test_selected_file_in_a_subdirectory_is_fetched(sim, submit, job_dir):
    _job_with_results(sim, submit, job_dir, "failed")

    Syncer(job_dir / "job.qqinfo").sync(files=["sub/c.txt"])

    assert (job_dir / "sub" / "c.txt").read_text() == "c\n"


def test_files_of_a_failed_loop_job_are_archived(sim, submit, job_dir):
    job_id = submit(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat; echo log > log.txt; exit 1",
        "job-type loop",
        "loop-end 3",
    )
    sim.wait_for(job_id, "F")
    syncer = Syncer(job_dir / "job+0001.qqinfo")

    syncer.ensure_suitable(archive=True)
    syncer.sync(archive=True)

    assert (job_dir / "storage" / "job0002.dat").is_file()
    assert not (job_dir / "job0002.dat").exists()
    assert (job_dir / "log.txt").is_file()


@pytest.mark.parametrize(
    ("state", "extra", "message"),
    [
        ("finished", [], "Job has been completed and was synchronized"),
        ("queued", [], "Job is queued or booting: nothing to sync"),
        ("failed", ["work-dir input_dir"], "implicitly synchronized"),
    ],
)
def test_jobs_that_cannot_be_synchronized(job_in_state, job_dir, state, extra, message):
    job_in_state(job_dir, state, *extra)

    with pytest.raises(QQNotSuitableError, match=message):
        Syncer(job_dir / "job.qqinfo").ensure_suitable()


def test_files_of_a_standard_job_cannot_be_archived(job_in_state, job_dir):
    job_in_state(job_dir, "failed")

    with pytest.raises(QQNotSuitableError, match="Job is not a loop job"):
        Syncer(job_dir / "job.qqinfo").ensure_suitable(archive=True)


def test_job_without_a_working_directory_cannot_be_synchronized(job_in_state, job_dir):
    job_in_state(job_dir, "queued")

    with pytest.raises(QQError, match="are not defined"):
        Syncer(job_dir / "job.qqinfo").sync()


def test_files_of_a_standard_job_are_not_archived_without_checks(sim, submit, job_dir):
    _job_with_results(sim, submit, job_dir, "failed")

    with pytest.raises(QQError, match="Job is not a loop job"):
        Syncer(job_dir / "job.qqinfo").sync(archive=True)
