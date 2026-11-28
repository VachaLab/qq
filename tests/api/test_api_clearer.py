# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Removing qq runtime files with Clearer.
"""

from qqjob import files

from qq_lib.clear import Clearer
from qq_lib.kill import Killer

RUNTIME = {"job.qqinfo", "job.qqout", "job.out", "job.err"}


def _runtime_files(directory):
    return files(directory) & RUNTIME


def test_runtime_files_of_unsuccessful_jobs_are_removed(job_in_state, tmp_path):
    job_in_state(tmp_path / "failed", "failed")
    job_in_state(tmp_path / "killed", "queued")
    Killer(tmp_path / "killed" / "job.qqinfo").kill()

    assert Clearer([tmp_path / "failed", tmp_path / "killed"]).clear()

    for name in ("failed", "killed"):
        assert _runtime_files(tmp_path / name) == set()
        assert (tmp_path / name / "job.sh").is_file()


def test_runtime_files_of_a_finished_job_are_removed_only_by_force(
    job_in_state, job_dir
):
    job_in_state(job_dir, "finished")
    before = _runtime_files(job_dir)

    # files that are kept on purpose are not a failure
    assert Clearer([job_dir]).clear()
    assert _runtime_files(job_dir) == before

    assert Clearer([job_dir]).clear(force=True)
    assert _runtime_files(job_dir) == set()


def test_directories_are_searched_recursively(job_in_state, tmp_path):
    job_in_state(tmp_path / "a", "failed")
    job_in_state(tmp_path / "b" / "c", "failed")

    assert Clearer([tmp_path], recursive=True).clear()

    assert _runtime_files(tmp_path / "a") == set()
    assert _runtime_files(tmp_path / "b" / "c") == set()


def test_files_that_cannot_be_removed(job_in_state, tmp_path):
    job_in_state(tmp_path / "a", "failed")
    job_in_state(tmp_path / "b", "failed")
    (tmp_path / "a").chmod(0o555)

    try:
        cleared = Clearer([tmp_path / "a", tmp_path / "b"]).clear()
    finally:
        (tmp_path / "a").chmod(0o755)

    assert not cleared
    assert _runtime_files(tmp_path / "a") != set()
    # the other directory is cleared anyway
    assert _runtime_files(tmp_path / "b") == set()
