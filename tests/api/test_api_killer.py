# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Killing jobs with Killer.
"""

import os

import pytest
from qqjob import info

from qq_lib.core.error import QQError, QQNotSuitableError
from qq_lib.info import Informer
from qq_lib.kill import Killer
from qq_lib.properties.states import RealState


def _is_writable(path) -> bool:
    return os.access(path, os.W_OK)


@pytest.mark.parametrize("state", ["queued", "booting"])
def test_job_that_has_not_started_is_killed(job_in_state, job_dir, state):
    job_id = job_in_state(job_dir, state)
    killer = Killer(job_dir / "job.qqinfo")

    killer.ensure_suitable()

    assert killer.kill() == job_id
    assert info(job_dir).get_real_state() == RealState.KILLED
    # the info file is locked so that a starting qq run cannot overwrite it
    assert not _is_writable(job_dir / "job.qqinfo")


def test_running_job_is_killed_by_qq_run(sim, job_in_state, job_dir):
    job_id = job_in_state(job_dir, "running")
    killer = Killer(job_dir / "job.qqinfo")

    killer.ensure_suitable()

    assert killer.kill() == job_id
    sim.wait_for(job_id, "F")
    assert info(job_dir).get_real_state() == RealState.KILLED
    # qq run recorded the kill itself, so the info file is not locked
    assert _is_writable(job_dir / "job.qqinfo")


def test_running_job_is_killed_by_force(sim, job_in_state, job_dir):
    job_id = job_in_state(job_dir, "running")

    Killer(job_dir / "job.qqinfo").kill(force=True)

    sim.wait_for(job_id, "F")
    assert info(job_dir).get_real_state() == RealState.KILLED
    assert not _is_writable(job_dir / "job.qqinfo")


def test_job_is_killed_by_its_id(job_in_state, job_dir):
    job_id = job_in_state(job_dir, "queued")

    Killer.from_informer(Informer.from_job_id(job_id)).kill()

    assert info(job_dir).get_real_state() == RealState.KILLED


@pytest.mark.parametrize("state", ["finished", "failed"])
def test_completed_job_cannot_be_killed(job_in_state, job_dir, state):
    job_in_state(job_dir, state)

    with pytest.raises(QQNotSuitableError, match="Job is already completed"):
        Killer(job_dir / "job.qqinfo").ensure_suitable()


def test_killed_job_cannot_be_killed_again(job_in_state, job_dir):
    job_in_state(job_dir, "queued")
    Killer(job_dir / "job.qqinfo").kill()

    with pytest.raises(QQNotSuitableError, match="Job has already been killed"):
        Killer(job_dir / "job.qqinfo").ensure_suitable()


def test_failed_kill(sim, kind, job_in_state, job_dir):
    job_in_state(job_dir, "queued")
    sim.fail("qdel" if kind == "pbs" else "scancel", times=10)

    with pytest.raises(QQError):
        Killer(job_dir / "job.qqinfo").kill()

    # the job was not killed, so the info file is not changed
    assert info(job_dir).get_real_state() == RealState.QUEUED
    assert _is_writable(job_dir / "job.qqinfo")


def test_killer_matches_its_job(job_in_state, job_dir):
    job_id = job_in_state(job_dir, "finished")
    killer = Killer(job_dir / "job.qqinfo")

    assert killer.matches_job(job_id)
    assert not killer.matches_job("999999")
