# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import files, job_in_state

from qq_lib.core.config import CFG

RUNTIME = {"job.qqinfo", "job.qqout", "job.out", "job.err"}


def _runtime_files(directory):
    return files(directory) & RUNTIME


@pytest.mark.parametrize("state", ["failed", "killed"])
def test_runtime_files_of_unsuccessful_jobs_are_removed(sim, qq, tmp_path, state):
    job_dir = tmp_path / "job"
    if state == "killed":
        job_in_state(sim, qq, job_dir, "queued")
        qq("kill", "-y", cwd=job_dir)
    else:
        job_in_state(sim, qq, job_dir, state)
    n_files = len(_runtime_files(job_dir))

    result = qq("clear", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged(f"Removed {n_files} qq file{'s' if n_files > 1 else ''}.")
    assert _runtime_files(job_dir) == set()
    assert (job_dir / "job.sh").is_file()


@pytest.mark.parametrize("state", ["queued", "running", "finished"])
def test_runtime_files_of_other_jobs_are_kept(sim, qq, tmp_path, state):
    job_dir = tmp_path / "job"
    job_in_state(sim, qq, job_dir, state)
    before = _runtime_files(job_dir)

    result = qq("clear", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged(f"{len(before)} qq file")
    assert result.logged("Rerun as 'qq clear --force'")
    assert _runtime_files(job_dir) == before

    forced = qq("clear", "--force", cwd=job_dir)

    assert forced.exit_code == 0
    assert _runtime_files(job_dir) == set()
    if state == "running":
        sim.open_barrier("job")


def test_job_whose_batch_system_does_not_respond_is_kept(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    job_in_state(sim, qq, job_dir, "failed")
    sim.set_server_reachable("pbs1.qqsim", False)

    qq("clear", cwd=job_dir)

    assert (job_dir / "job.qqinfo").is_file()


def test_job_that_disappeared_from_the_batch_system_is_cleared(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    job_id = job_in_state(sim, qq, job_dir, "queued")
    sim.set_history_duration(0)
    sim.command("qdel", [job_id], job_dir)

    qq("clear", cwd=job_dir)

    assert _runtime_files(job_dir) == set()


@pytest.mark.usefixtures("sim")
def test_unreadable_info_file_is_cleared(qq, tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    (job_dir / "job.qqinfo").write_text("not an info file")
    (job_dir / "job.out").write_text("")

    result = qq("clear", cwd=job_dir)

    assert result.exit_code == 0
    assert files(job_dir) == set()


@pytest.mark.usefixtures("sim")
def test_output_of_other_programs_is_kept(qq, tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    for name in ("gromacs.out", "gromacs.err", "notes.txt"):
        (job_dir / name).write_text("")

    result = qq("clear", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Nothing to clear.")
    assert files(job_dir) == {"gromacs.out", "gromacs.err", "notes.txt"}


def test_several_directories(sim, qq, tmp_path):
    for name in ("a", "b", "c"):
        job_in_state(sim, qq, tmp_path / name, "failed")

    result = qq("clear", "-d", "a", "-d", "b", "-d", "a", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("Removed 8 qq files.")
    assert _runtime_files(tmp_path / "c") == RUNTIME


def test_directories_given_by_a_glob(sim, qq, tmp_path):
    for name in ("run1", "run2", "other"):
        job_in_state(sim, qq, tmp_path / name, "failed")

    qq("clear", "-d", "run*", cwd=tmp_path)

    assert _runtime_files(tmp_path / "run1") == set()
    assert _runtime_files(tmp_path / "run2") == set()
    assert _runtime_files(tmp_path / "other") == RUNTIME


def test_directories_are_searched_recursively(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a" / "job", "failed")
    job_in_state(sim, qq, tmp_path / "b" / "c" / "job", "failed")
    # a job directory is not searched further
    job_in_state(sim, qq, tmp_path / "a" / "job" / "nested", "failed")

    result = qq("clear", "-r", cwd=tmp_path)

    assert result.exit_code == 0
    assert _runtime_files(tmp_path / "a" / "job") == set()
    assert _runtime_files(tmp_path / "b" / "c" / "job") == set()
    assert _runtime_files(tmp_path / "a" / "job" / "nested") == RUNTIME


@pytest.mark.usefixtures("sim")
def test_nothing_to_clear_recursively(qq, tmp_path):
    (tmp_path / "a" / "b").mkdir(parents=True)

    result = qq("clear", "--recursive", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("Nothing to clear.")


def test_files_that_cannot_be_removed_are_reported(sim, qq, tmp_path):
    for name in ("a", "b"):
        job_in_state(sim, qq, tmp_path / name, "failed")
    (tmp_path / "a").chmod(0o555)

    try:
        result = qq("clear", "-d", "a", "-d", "b", cwd=tmp_path)
    finally:
        (tmp_path / "a").chmod(0o755)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Removed 4 qq files.")
    assert result.logged("Could not remove 4 qq files:", "ERROR")
    assert result.logged("a/job.qqinfo: Permission denied")
    assert _runtime_files(tmp_path / "b") == set()


def test_directories_that_cannot_be_searched_are_skipped(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "failed")
    (tmp_path / "locked").mkdir()
    (tmp_path / "locked").chmod(0)

    try:
        result = qq("clear", "-r", cwd=tmp_path)
    finally:
        (tmp_path / "locked").chmod(0o755)

    # a directory the search cannot enter is only reported
    assert result.exit_code == 0
    assert result.logged("Could not search './locked': Permission denied", "WARNING")
    assert _runtime_files(tmp_path / "a") == set()


@pytest.mark.usefixtures("sim")
def test_directory_that_cannot_be_read_is_refused(qq, tmp_path):
    (tmp_path / "locked").mkdir()
    (tmp_path / "locked").chmod(0)

    try:
        result = qq("clear", "-d", "locked", cwd=tmp_path)
    finally:
        (tmp_path / "locked").chmod(0o755)

    assert result.exit_code == 2
    assert "Directory 'locked' is not readable" in result.stderr


def test_overlapping_directories_are_cleared_once(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "failed")

    result = qq("clear", "-r", "-d", ".", "-d", "a", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("Removed 4 qq files.")
    assert _runtime_files(tmp_path / "a") == set()
