# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Opening a shell in the working directory of a job with qq go, as a user at a terminal.
"""

import pytest
from qqjob import run_in_terminal, work_dir

pytestmark = pytest.mark.e2e

# typed into each shell opened by qq go
RECORD_AND_EXIT = "pwd >> $QQ_TEST_RECORD; exit\n"


def _go(sim, cwd, record, *args, answers=None):
    """Run qq go in a terminal. Returns its exit code, output and the directories visited."""
    code, output = run_in_terminal(
        ["qq", "go", *args],
        sim.env | {"QQ_TEST_RECORD": str(record)},
        cwd,
        answers if answers is not None else {"Navigating to": RECORD_AND_EXIT},
    )
    visited = record.read_text().split() if record.exists() else []
    return code, output, visited


def test_shell_in_the_working_directory_of_a_running_job(
    sim, qq, script, job_dir, tmp_path
):
    script(job_dir, "qqsim-barrier job")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_for_barrier("job")

    code, output, visited = _go(sim, job_dir, tmp_path / "visited")

    assert code == 0, output
    assert visited == [str(work_dir(job_dir))]
    sim.open_barrier("job")


def test_shell_in_the_working_directory_of_a_failed_job(
    sim, qq, script, job_dir, tmp_path
):
    script(job_dir, "exit 3")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    code, output, visited = _go(sim, tmp_path, tmp_path / "visited", job_id)

    assert code == 0, output
    assert "working directory may no longer exist" in output
    assert visited == [str(work_dir(job_dir))]


def test_queued_job_is_visited_once_it_starts(sim, qq, script, job_dir, tmp_path):
    script(job_dir, "qqsim-barrier job")
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)

    def start():
        sim.resume("start")
        sim.wait_for_barrier("job")
        return ""

    code, output, visited = _go(
        sim,
        job_dir,
        tmp_path / "visited",
        answers={"Will retry": start, "Navigating to": RECORD_AND_EXIT},
    )

    assert code == 0, output
    assert visited == [str(work_dir(job_dir))]
    sim.open_barrier("job")


def test_shells_in_the_working_directories_of_a_collection(sim, qq, script, tmp_path):
    for name in ("a", "b"):
        script(tmp_path / name, "exit 3")
        sim.wait_for(qq("submit", "job.sh", cwd=tmp_path / name).job_id(), "F")

    code, output, visited = _go(sim, tmp_path, tmp_path / "visited", "-d", "a", "b")

    assert code == 0, output
    # one shell after the other
    assert visited == [str(work_dir(tmp_path / "a")), str(work_dir(tmp_path / "b"))]


@pytest.mark.parametrize(
    ("setup", "message"),
    [
        ("finished", "working directory no longer exists"),
        ("killed", "no working directory has been created"),
    ],
)
def test_job_without_a_working_directory(sim, qq, script, job_dir, setup, message):
    script(job_dir, "exit 0")
    if setup == "killed":
        sim.pause("start")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    if setup == "killed":
        qq("kill", "-y", cwd=job_dir)
    sim.wait_for(job_id, "F")

    refused = qq("go", cwd=job_dir)

    assert refused.exit_code == 91
    assert refused.says(message)
