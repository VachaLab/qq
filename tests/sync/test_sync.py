# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import files, job_in_state, submitted_id, work_dir, write_script

from qq_lib.core.config import CFG

PRODUCE = "echo a > a.txt; echo b > b.txt; mkdir -p sub; echo c > sub/c.txt"


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _job_with_results(sim, qq, job_dir, state):
    """A job that produced a.txt, b.txt and sub/c.txt and is running or failed."""
    body = {
        "running": f"{PRODUCE}\nqqsim-barrier job",
        "failed": f"{PRODUCE}\nexit 3",
    }[state]
    write_script(job_dir, body, "queue cpu", "ncpus 1")
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    if state == "running":
        sim.wait_for_barrier("job")
    else:
        sim.wait_for(job_id, "F")
    return job_id


@pytest.mark.parametrize("state", ["running", "failed"])
def test_all_files_are_fetched(sim, qq, job_dir, state):
    _job_with_results(sim, qq, job_dir, state)

    result = qq("sync", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Fetching all files from job's working directory")
    assert {"a.txt", "b.txt", "sub/c.txt"} <= files(job_dir)
    # the working directory is kept
    assert (work_dir(job_dir) / "a.txt").is_file()
    if state == "running":
        sim.open_barrier("job")


def test_selected_files_are_fetched(sim, qq, job_dir):
    _job_with_results(sim, qq, job_dir, "failed")

    result = qq("sync", "-f", "a.txt,sub/c.txt", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Fetching files 'a.txt sub/c.txt'")
    assert (job_dir / "a.txt").read_text() == "a\n"
    assert not (job_dir / "b.txt").exists()


@pytest.mark.parametrize(
    ("selected", "archived", "fetched"),
    [
        (None, True, True),
        ("job0002.dat,log.txt", True, True),
        ("job0002.dat", True, False),
        ("log.txt", False, True),
    ],
)
def test_files_of_a_failed_loop_job_are_archived(
    sim, qq, job_dir, selected, archived, fetched
):
    write_script(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat; echo log > log.txt; exit 1",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        "loop-end 3",
    )
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")

    result = qq(
        "sync", "--archive", *(["-f", selected] if selected else []), cwd=job_dir
    )

    assert result.exit_code == 0
    assert (job_dir / "storage" / "job0002.dat").is_file() == archived
    assert not (job_dir / "job0002.dat").exists()
    assert (job_dir / "log.txt").is_file() == fetched


def test_failed_archiving_is_not_retried(sim, qq, job_dir):
    write_script(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat; echo log > log.txt; exit 1",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        "loop-end 3",
    )
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")
    # a file in place of the archive directory makes copying to the archive fail
    (job_dir / "storage").rmdir()
    (job_dir / "storage").write_text("not a directory")

    failed = qq("sync", "--archive", cwd=job_dir)

    # qq sync is interactive, so it fails right away and the user can run it again
    assert failed.exit_code == CFG.exit_codes.default
    assert failed.logged("Could not rsync files", "ERROR")
    assert not failed.logged("Attempting again")
    assert not failed.logged("This was attempt")
    assert not (job_dir / "log.txt").exists()

    (job_dir / "storage").unlink()
    repeated = qq("sync", "--archive", cwd=job_dir)

    assert repeated.exit_code == 0
    assert (job_dir / "storage" / "job0002.dat").is_file()
    assert (job_dir / "log.txt").is_file()


def test_failed_fetching_is_not_retried(sim, qq, job_dir):
    _job_with_results(sim, qq, job_dir, "failed")
    # a non-empty directory in place of a fetched file makes fetching fail
    (job_dir / "a.txt").mkdir()
    (job_dir / "a.txt" / "keep").touch()

    failed = qq("sync", cwd=job_dir)

    assert failed.exit_code == CFG.exit_codes.default
    assert failed.logged("Could not rsync files", "ERROR")
    assert not failed.logged("Attempting again")
    assert not failed.logged("This was attempt")


@pytest.mark.parametrize(
    ("setup", "args", "message"),
    [
        ("finished", [], "Job has been completed and was synchronized"),
        ("queued", [], "Job is queued or booting: nothing to sync"),
        ("input_dir", [], "implicitly synchronized"),
        ("failed", ["--archive"], "Job is not a loop job: cannot archive files"),
    ],
)
def test_jobs_that_cannot_be_synchronized(sim, qq, job_dir, setup, args, message):
    if setup == "input_dir":
        job_in_state(sim, qq, job_dir, "failed", "work-dir input_dir")
    else:
        job_in_state(sim, qq, job_dir, setup)

    result = qq("sync", *args, cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")


def test_running_loop_job_cannot_be_archived(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "running", "job-type loop", "loop-end 2")

    result = qq("sync", "--archive", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Files can only be archived for failed or killed jobs")
    sim.open_barrier("job")


def test_killed_job_without_working_directory(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued")
    qq("kill", "-y", cwd=job_dir)

    result = qq("sync", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Job has been killed and no working directory is available")


def test_several_jobs_are_synchronized(sim, qq, tmp_path):
    for name in ("a", "b"):
        write_script(tmp_path / name, f"echo {name} > out.txt; exit 1", "queue cpu")
        sim.wait_for(submitted_id(qq("submit", "job.sh", cwd=tmp_path / name)), "F")
    job_in_state(sim, qq, tmp_path / "c", "finished")

    result = qq("sync", "-d", "*", cwd=tmp_path)

    assert result.exit_code == 0
    assert (tmp_path / "a" / "out.txt").read_text() == "a\n"
    assert (tmp_path / "b" / "out.txt").read_text() == "b\n"


def test_selected_file_in_a_subdirectory_is_fetched(sim, qq, job_dir):
    write_script(
        job_dir,
        f"{PRODUCE}\necho d > sub/d.txt; mkdir sub/deeper; echo e > sub/deeper/e.txt\nexit 3",
        "queue cpu",
        "ncpus 1",
    )
    sim.wait_for(submitted_id(qq("submit", "job.sh", cwd=job_dir)), "F")

    result = qq("sync", "-f", "sub/c.txt", cwd=job_dir)

    assert result.exit_code == 0
    assert (job_dir / "sub" / "c.txt").read_text() == "c\n"
    # only the selected file is fetched, not the rest of its directory
    assert files(job_dir / "sub") == {"c.txt"}
    assert not (job_dir / "a.txt").exists()
