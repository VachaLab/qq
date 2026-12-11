# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The way qq commands that operate on jobs (info, kill, go, sync, wipe, respawn) find
the jobs, shown through `qq info --brief`, which lists the jobs it found in order.
"""

import pytest
from qqjob import job_in_state

from qq_lib.core.config import CFG


@pytest.fixture
def jobs(sim, qq, tmp_path):
    """Finished jobs in the directories a, b and c/d, by directory."""
    return {
        name: job_in_state(sim, qq, tmp_path / name, "finished")
        for name in ("a", "b", "c/d")
    }


def _found(qq, cwd, *args):
    result = qq("info", "--brief", *args, cwd=cwd)
    return result, [line.split()[0] for line in result.stdout.splitlines() if line]


def test_jobs_are_shown_in_the_order_they_were_given(sim, qq, tmp_path, jobs):
    # the first job takes longest to be looked up
    sim.hang("qstat", 0.5)

    _, found = _found(qq, tmp_path, jobs["c/d"], jobs["a"], jobs["b"])

    assert found == [jobs["c/d"], jobs["a"], jobs["b"]]


def test_directories_are_searched_in_the_order_they_were_given(qq, tmp_path, jobs):
    _, found = _found(qq, tmp_path, "-d", "b", "-d", "a")

    assert found == [jobs["b"], jobs["a"]]


def test_job_ids_and_directories_can_be_combined(qq, tmp_path, jobs):
    _, found = _found(qq, tmp_path, jobs["b"], "-d", "a")

    assert found == [jobs["b"], jobs["a"]]


def test_overlapping_directories_are_searched_once(qq, tmp_path, jobs):
    _, found = _found(qq, tmp_path, "-r", "-d", "c", "-d", ".", "-d", "c/d")

    assert found == [jobs["c/d"], jobs["a"], jobs["b"]]


def test_links_to_directories_are_not_followed(qq, tmp_path, jobs):
    (tmp_path / "link").symlink_to(tmp_path / "a")

    _, found = _found(qq, tmp_path, "-r")

    assert found == [jobs["a"], jobs["b"], jobs["c/d"]]


def test_unknown_jobs_are_reported_and_the_others_shown(qq, tmp_path, jobs):
    result, found = _found(qq, tmp_path, jobs["a"], "99.pbs1.qqsim")

    assert result.exit_code == 0
    assert found == [jobs["a"]]
    assert result.logged("Job '99.pbs1.qqsim' does not exist", "ERROR")


@pytest.mark.usefixtures("sim")
def test_command_fails_when_no_job_could_be_shown(qq, tmp_path):
    result, found = _found(qq, tmp_path, "98.pbs1.qqsim", "99.pbs1.qqsim")

    assert result.exit_code == CFG.exit_codes.default
    assert found == []


@pytest.mark.usefixtures("sim")
def test_missing_directory_is_refused(qq, tmp_path):
    result = qq("info", "-d", "missing", cwd=tmp_path)

    assert result.exit_code == 2
    assert "Directory 'missing' does not exist" in result.stderr


@pytest.mark.parametrize("unsuitable_first", [True, False])
def test_unsuitable_and_failing_jobs_together_fail_the_command(
    sim, qq, tmp_path, unsuitable_first
):
    finished = job_in_state(sim, qq, tmp_path / "a", "finished")
    ids = [finished, "99.pbs1.qqsim"]

    result = qq("kill", "-y", *(ids if unsuitable_first else ids[::-1]), cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Job is already completed", "INFO")
    assert result.logged("Job '99.pbs1.qqsim' does not exist", "ERROR")


def test_directory_that_cannot_be_searched_is_skipped(qq, tmp_path, jobs):
    (tmp_path / "locked").mkdir()
    (tmp_path / "locked").chmod(0)

    try:
        result, found = _found(qq, tmp_path, "-r")
    finally:
        (tmp_path / "locked").chmod(0o755)

    assert found == [jobs["a"], jobs["b"], jobs["c/d"]]
    assert result.logged("Could not search", "WARNING")
