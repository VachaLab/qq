# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Finding the qq info file of a job, by its ID or in the current directory.
"""

import contextlib
import os
from pathlib import Path

import pytest
from qqjob import job_in_state

from qq_lib.core.common import (
    get_info_file_from_job_id,
    get_info_files_from_job_id_or_dir,
)
from qq_lib.core.error import QQError


def test_info_file_of_a_job_is_found_by_its_id(sim, qq, tmp_path):
    job_id = job_in_state(sim, qq, tmp_path / "job", "queued")

    assert get_info_file_from_job_id(job_id) == tmp_path / "job" / "job.qqinfo"
    assert get_info_files_from_job_id_or_dir(job_id) == [
        tmp_path / "job" / "job.qqinfo"
    ]


@pytest.mark.parametrize(
    "lookup", [get_info_file_from_job_id, get_info_files_from_job_id_or_dir]
)
@pytest.mark.usefixtures("sim")
def test_unknown_job(lookup):
    with pytest.raises(QQError, match="Job '99.pbs1.qqsim' does not exist"):
        lookup("99.pbs1.qqsim")


@pytest.mark.parametrize(
    "lookup", [get_info_file_from_job_id, get_info_files_from_job_id_or_dir]
)
def test_job_that_is_not_a_qq_job(sim, tmp_path, lookup):
    (tmp_path / "plain.sh").write_text("#!/bin/bash\n")
    sim.pause("start")
    job_id = sim.command("qsub", ["-q", "cpu", "plain.sh"], tmp_path).stdout.strip()

    with pytest.raises(QQError, match=f"Job '{job_id}' is not a valid qq job"):
        lookup(job_id)


def test_job_whose_info_file_was_removed(sim, qq, tmp_path):
    job_id = job_in_state(sim, qq, tmp_path / "job", "queued")
    (tmp_path / "job" / "job.qqinfo").unlink()

    # the batch system still knows where the info file should be
    assert get_info_file_from_job_id(job_id) == tmp_path / "job" / "job.qqinfo"
    with pytest.raises(QQError, match=f"Info file for job '{job_id}' does not exist"):
        get_info_files_from_job_id_or_dir(job_id)


def test_info_files_in_the_current_directory(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "job", "finished")
    (tmp_path / "job" / "older.qqinfo").write_text("")
    # make the extra file older than the info file of the job
    older = (tmp_path / "job" / "job.qqinfo").stat().st_mtime - 10
    os.utime(tmp_path / "job" / "older.qqinfo", (older, older))

    with contextlib.chdir(tmp_path / "job"):
        found = get_info_files_from_job_id_or_dir(None)

    assert found == [Path("older.qqinfo"), Path("job.qqinfo")]


@pytest.mark.usefixtures("sim")
def test_no_info_file_in_the_current_directory(tmp_path):
    with (
        contextlib.chdir(tmp_path),
        pytest.raises(QQError, match="No qq job info file found"),
    ):
        get_info_files_from_job_id_or_dir(None)
