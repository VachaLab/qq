# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Following jobs with Informer: loading a job from its info file, its ID or the batch
system, and asking about its state and where it runs.
"""

import getpass
import shutil

import pytest
import yaml

from qq_lib.batch.interface import BatchInterface
from qq_lib.core.error import QQError, QQJobMismatchError
from qq_lib.info import Informer
from qq_lib.properties.states import RealState


@pytest.mark.parametrize(
    ("state", "real_state"),
    [
        ("queued", RealState.QUEUED),
        ("booting", RealState.BOOTING),
        ("running", RealState.RUNNING),
        ("finished", RealState.FINISHED),
        ("failed", RealState.FAILED),
    ],
)
def test_state_of_a_job(sim, job_in_state, job_dir, state, real_state):
    job_id = job_in_state(job_dir, state)

    from_file = Informer.from_file(job_dir / "job.qqinfo")
    from_id = Informer.from_job_id(job_id)

    assert from_file.get_real_state() == real_state
    assert from_id.get_real_state() == real_state
    assert from_id.get_info_file() == job_dir / "job.qqinfo"
    assert from_id.matches_job(job_id)
    if state == "running":
        sim.open_barrier("job")


def test_running_job_reports_where_it_runs(sim, job_in_state, job_dir):
    job_id = job_in_state(job_dir, "running")

    informer = Informer.from_job_id(job_id)

    destination = informer.get_destination()
    assert destination is not None
    node, work_dir = destination
    assert node == informer.info.main_node
    assert work_dir.is_dir()
    assert informer.get_main_node() is not None
    assert informer.get_nodes() == [informer.get_main_node()]
    sim.open_barrier("job")


def test_queued_job_does_not_run_anywhere(job_in_state, job_dir):
    job_id = job_in_state(job_dir, "queued")

    informer = Informer.from_job_id(job_id)

    assert informer.get_destination() is None
    assert informer.get_main_node() is None
    assert informer.get_nodes() is None


@pytest.mark.usefixtures("sim")
def test_unknown_job():
    with pytest.raises(QQError, match="Job '999999' does not exist"):
        Informer.from_job_id("999999")


@pytest.mark.parametrize("kind", ["pbs"])
def test_job_that_is_not_a_qq_job(sim, tmp_path):
    (tmp_path / "plain.sh").write_text("#!/bin/bash\n")
    sim.pause("start")
    job_id = sim.command("qsub", ["-q", "cpu", "plain.sh"], tmp_path).stdout.strip()

    with pytest.raises(QQError, match=f"Job '{job_id}' is not a valid qq job"):
        Informer.from_job_id(job_id)


def test_info_file_of_another_job(job_in_state, tmp_path):
    job_id = job_in_state(tmp_path / "a", "queued")
    job_in_state(tmp_path / "b", "queued")
    shutil.copy(tmp_path / "b" / "job.qqinfo", tmp_path / "a" / "job.qqinfo")

    with pytest.raises(QQJobMismatchError):
        Informer.from_job_id(job_id)


def test_unfinished_jobs_of_the_user(sim, job_in_state, tmp_path):
    running = job_in_state(tmp_path / "a", "running")
    queued = job_in_state(tmp_path / "b", "queued")
    BatchSystem = BatchInterface.from_env_var_or_guess()

    informers = [
        Informer.from_batch_job(job)
        for job in BatchSystem.get_unfinished_batch_jobs(getpass.getuser(), None)
    ]

    assert {i.info.job_id: i.get_real_state() for i in informers} == {
        running: RealState.RUNNING,
        queued: RealState.QUEUED,
    }
    sim.open_barrier("a")


def test_states_of_several_jobs_are_loaded_at_once(sim, job_in_state, tmp_path):
    # a queued job holds all later jobs, so it is submitted last
    states = {"a": "running", "b": "finished", "c": "failed", "d": "queued"}
    for name, state in states.items():
        job_in_state(tmp_path / name, state)
    informers = [Informer.from_file(tmp_path / name / "job.qqinfo") for name in states]

    Informer.set_batch_info_in_bulk(informers)

    assert [i.get_real_state() for i in informers] == [
        RealState.RUNNING,
        RealState.FINISHED,
        RealState.FAILED,
        RealState.QUEUED,
    ]
    sim.open_barrier("a")


def test_informer_asks_the_batch_system_only_when_needed(sim, job_in_state, job_dir):
    job_in_state(job_dir, "running")

    # each question about the batch job loads it if it has not been loaded yet
    for question in ("get_comment", "get_estimated", "get_main_node", "get_batch_info"):
        informer = Informer.from_file(job_dir / "job.qqinfo")
        getattr(informer, question)()
        assert informer.get_batch_info().get_id() == informer.info.job_id

    sim.open_barrier("job")


def test_loading_no_jobs_at_once_does_nothing():
    Informer.set_batch_info_in_bulk([])


def test_files_of_a_standard_job_are_never_archived(job_in_state, job_dir):
    job_in_state(job_dir, "failed")

    assert not Informer.from_file(job_dir / "job.qqinfo").should_archive_files(3)


def test_job_in_a_state_this_version_of_qq_does_not_know(job_in_state, job_dir):
    job_in_state(job_dir, "finished")
    file = job_dir / "job.qqinfo"
    data = yaml.safe_load(file.read_text())
    # e.g. written by a newer version of qq
    data["job_state"] = "teleported"
    file.write_text(yaml.safe_dump(data))

    assert Informer.from_file(file).get_real_state() == RealState.UNKNOWN
