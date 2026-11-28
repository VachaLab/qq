# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Deleting the working directory of a job with Wiper.
"""

import pytest
from qqjob import work_dir

from qq_lib.core.error import QQError, QQNotSuitableError
from qq_lib.wipe import Wiper


def test_working_directory_of_a_failed_job_is_deleted(job_in_state, job_dir):
    job_id = job_in_state(job_dir, "failed")
    work = work_dir(job_dir)
    wiper = Wiper(job_dir / "job.qqinfo")

    wiper.ensure_suitable()

    assert work.is_dir()
    assert wiper.wipe() == job_id
    assert not work.exists()


@pytest.mark.parametrize(
    ("state", "extra", "message"),
    [
        ("queued", [], "does not have a working directory yet"),
        ("running", [], "It is not safe to delete the working directory"),
        ("finished", [], "Job has been completed and was synchronized"),
        ("finished", ["transfer-mode never"], "of a successfully finished job"),
        ("failed", ["work-dir input_dir"], "Cannot delete the input directory"),
    ],
)
def test_jobs_whose_working_directory_is_not_deleted(
    sim, job_in_state, job_dir, state, extra, message
):
    job_in_state(job_dir, state, *extra)

    with pytest.raises(QQNotSuitableError, match=message):
        Wiper(job_dir / "job.qqinfo").ensure_suitable()

    if state == "running":
        sim.open_barrier("job")


def test_working_directory_of_a_finished_job_is_deleted_without_checks(
    job_in_state, job_dir
):
    job_in_state(job_dir, "finished", "transfer-mode never")
    work = work_dir(job_dir)

    Wiper(job_dir / "job.qqinfo").wipe()

    assert not work.exists()


def test_input_directory_is_never_deleted(job_in_state, job_dir):
    job_in_state(job_dir, "failed", "work-dir input_dir")

    with pytest.raises(QQError, match="Cannot delete the input directory"):
        Wiper(job_dir / "job.qqinfo").wipe()

    assert (job_dir / "job.sh").is_file()


def test_job_without_a_working_directory_cannot_be_wiped(job_in_state, job_dir):
    job_in_state(job_dir, "queued")

    with pytest.raises(QQError, match="are not defined"):
        Wiper(job_dir / "job.qqinfo").wipe()
