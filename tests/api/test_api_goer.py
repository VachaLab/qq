# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Opening a shell in the working directory of a job with Goer.
"""

import contextlib
import sys

import pytest
from qqjob import run_in_terminal, work_dir

from qq_lib.core.error import QQError, QQNotSuitableError
from qq_lib.go import Goer
from qq_lib.kill import Killer

# a script that opens a shell in the working directory of the job in the current directory
GO = """\
from pathlib import Path
from qq_lib.go import Goer
goer = Goer(Path("job.qqinfo"))
goer.ensure_suitable()
goer.go()
print("back in the script")
"""


def test_shell_is_opened_in_the_working_directory(sim, job_in_state, job_dir, tmp_path):
    job_in_state(job_dir, "running")
    record = tmp_path / "pwd.txt"

    code, output = run_in_terminal(
        [sys.executable, "-c", GO],
        sim.env | {"QQ_TEST_RECORD": str(record)},
        job_dir,
        {"Navigating to": "pwd > $QQ_TEST_RECORD; exit\n"},
    )

    assert code == 0, output
    assert record.read_text().strip() == str(work_dir(job_dir))
    assert "back in the script" in output
    sim.open_barrier("job")


def test_already_in_the_working_directory(job_in_state, job_dir, qq_log):
    job_in_state(job_dir, "finished", "work-dir input_dir")

    with contextlib.chdir(job_dir):
        goer = Goer(job_dir / "job.qqinfo")
        goer.ensure_suitable()
        goer.go()

    assert "You are already in the working directory." in qq_log.messages


def test_synchronized_job_cannot_be_visited(job_in_state, job_dir):
    job_in_state(job_dir, "finished")

    with pytest.raises(QQNotSuitableError, match="working directory no longer exists"):
        Goer(job_dir / "job.qqinfo").ensure_suitable()


def test_killed_job_without_a_working_directory(job_in_state, job_dir):
    job_in_state(job_dir, "queued")
    Killer(job_dir / "job.qqinfo").kill()
    goer = Goer(job_dir / "job.qqinfo")

    with pytest.raises(
        QQNotSuitableError, match="no working directory has been created"
    ):
        goer.ensure_suitable()
    with pytest.raises(QQError, match="are not defined"):
        goer.go()
