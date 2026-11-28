# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import socket
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from qq_lib.batch.pbs import PBS, PBSJob
from qq_lib.core.error import QQError
from qq_lib.properties.size import Size
from qq_lib.properties.states import BatchState


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    for name, body in (
        ("ok.sh", "exit 0"),
        ("fail.sh", "exit 3"),
        ("wait.sh", "qqsim-barrier wait"),
    ):
        script = directory / name
        script.write_text(f"#!/bin/bash\n{body}\n")
        script.chmod(0o755)
    return directory


@pytest.fixture
def qsub(sim, job_dir):
    """Submit a job to the simulator and return its id."""

    def submit(*argv: str, user: str | None = None) -> str:
        env = {"USER": user} if user else None
        response = sim.command("qsub", ["-q", "cpu", *argv], job_dir, env=env)
        assert response.code == 0, response.stderr
        return response.stdout.strip()

    return submit


def test_queued_job(sim, qsub):
    sim.pause("start")
    job_id = qsub(
        "-N", "queued", "-l", "ncpus=4,mem=2gb", "-l", "walltime=02:00:00", "ok.sh"
    )

    job = PBSJob(job_id)

    assert job.get_id() == job_id
    assert job.get_state() == BatchState.QUEUED
    assert job.get_name() == "queued"
    assert job.get_user() == sim.env["USER"]
    assert job.get_queue() == "cpu"
    assert job.get_n_cpus() == 4
    assert job.get_n_gpus() is None
    assert job.get_n_nodes() == 1
    assert job.get_mem() == Size.from_string("2gb")
    assert job.get_walltime() == timedelta(hours=2)
    assert job.get_input_machine() == socket.getfqdn()
    assert (submitted := job.get_submission_time()) is not None
    assert abs(submitted - datetime.now()) < timedelta(seconds=5)
    assert job.get_modification_time() is not None
    assert job.get_start_time() is None
    assert job.get_completion_time() is None
    assert job.get_main_node() is None
    assert job.get_nodes() is None
    assert job.get_short_nodes() is None
    assert job.get_exit_code() is None
    assert job.get_estimated() is None
    assert not job.is_empty()
    assert not job.is_unreachable()


def test_held_job(sim, qsub):
    sim.pause("start")
    first = qsub("ok.sh")
    job_id = qsub("-W", f"depend=afterok:{first}", "ok.sh")

    assert PBSJob(job_id).get_state() == BatchState.HELD


def test_running_job(sim, qsub):
    job_id = qsub("-l", "select=2:ncpus=2:mem=1gb", "-l", "place=vscatter", "wait.sh")
    sim.wait_for_barrier("wait")
    sim.set_usage(job_id, cpupercent=300, mem="512mb")

    job = PBSJob(job_id)

    assert job.get_state() == BatchState.RUNNING
    assert job.get_n_cpus() == 4
    assert job.get_n_nodes() == 2
    assert job.get_main_node() == "node1.qqsim"
    assert job.get_nodes() == ["node1.qqsim", "node2.qqsim"]
    assert job.get_short_nodes() == ["node1", "node2"]
    assert (started := job.get_start_time()) is not None
    assert abs(started - datetime.now()) < timedelta(seconds=5)
    assert job.get_completion_time() is None
    # 300 % over 4 CPUs; 512 MB of 2 GB
    assert job.get_util_cpu() == 75
    assert job.get_util_mem() == 25
    assert (comment := job.get_comment()) is not None
    assert comment.startswith("Job run at")
    sim.open_barrier("wait")


@pytest.mark.parametrize(
    ("script", "state", "exit_code"),
    [("ok.sh", BatchState.FINISHED, 0), ("fail.sh", BatchState.FAILED, 3)],
)
def test_completed_job(sim, qsub, script, state, exit_code):
    job_id = qsub(script)
    sim.wait_for(job_id, "F")

    job = PBSJob(job_id)

    assert job.get_state() == state
    assert job.get_exit_code() == exit_code
    assert (started := job.get_start_time()) is not None
    assert (completed := job.get_completion_time()) is not None
    assert completed >= started
    assert job.is_completed()


def test_exiting_job(sim, qsub):
    sim.pause("complete")
    job_id = qsub("ok.sh")
    sim.wait_for(job_id, "E")

    job = PBSJob(job_id)

    assert job.get_state() == BatchState.EXITING
    assert not job.is_completed()
    sim.resume("complete")


def test_job_deleted_before_it_started_is_failed(sim, qsub):
    sim.pause("start")
    job_id = qsub("ok.sh")
    sim.command("qdel", [job_id], Path.cwd())
    sim.wait_for(job_id, "F")

    job = PBSJob(job_id)

    assert job.get_state() == BatchState.FAILED
    assert job.get_exit_code() is None


def test_killed_running_job_is_failed(sim, qsub):
    job_id = qsub("wait.sh")
    sim.wait_for_barrier("wait")
    sim.command("qdel", [job_id], Path.cwd())
    sim.wait_for(job_id, "F")

    job = PBSJob(job_id)

    assert job.get_state() == BatchState.FAILED
    assert job.get_exit_code() == 256 + 15


def test_update_reloads_the_job(sim, qsub):
    sim.pause("start")
    job_id = qsub("ok.sh")
    job = PBSJob(job_id)
    sim.resume("start")
    sim.wait_for(job_id, "F")

    job.update()

    assert job.get_state() == BatchState.FINISHED


def test_estimated_start_of_queued_job(sim, qsub):
    sim.pause("start")
    job_id = qsub("-l", "select=2:ncpus=1:mem=1gb", "ok.sh")
    start = (datetime.now() + timedelta(hours=3)).replace(microsecond=0)
    sim.set_estimate(job_id, start, ["node1", "node2"])

    assert PBSJob(job_id).get_estimated() == (start, "node1 + node2")


def test_estimated_start_in_the_past_is_now(sim, qsub):
    sim.pause("start")
    job_id = qsub("ok.sh")
    sim.set_estimate(job_id, datetime.now() - timedelta(hours=3), ["node1"])

    estimated = PBSJob(job_id).get_estimated()
    assert estimated is not None
    estimated_time, nodes = estimated

    assert abs(estimated_time - datetime.now()) < timedelta(seconds=5)
    assert nodes == "node1"


@pytest.mark.parametrize("input_dir", ["/data/plain/job", "/data/a,b/job"])
def test_input_dir_and_info_file_come_from_job_variables(qsub, input_dir):
    job_id = qsub(
        "-v", f"QQ_INPUT_DIR='{input_dir}',QQ_INFO='{input_dir}/job.qqinfo'", "ok.sh"
    )

    job = PBSJob(job_id)

    assert job.get_input_dir() == Path(input_dir)
    assert job.get_info_file() == Path(f"{input_dir}/job.qqinfo")


def test_job_not_submitted_by_qq_has_input_dir_of_submission_and_no_info_file(
    qsub, job_dir
):
    job = PBSJob(qsub("ok.sh"))

    assert job.get_input_dir() == job_dir
    assert job.get_info_file() is None


def test_input_dir_of_infinity_job():
    # jobs submitted by Infinity report their input directory only in INF_INPUT_DIR
    job = PBSJob.from_dict(
        "1.server", {"Variable_List": "INF_INPUT_DIR=/data/infinity"}
    )

    assert job.get_input_dir() == Path("/data/infinity")


@pytest.mark.usefixtures("sim")
def test_unknown_job_is_empty():
    job = PBSJob("42")

    assert job.is_empty()
    assert not job.is_unreachable()
    assert job.get_state() == BatchState.UNKNOWN
    assert job.get_name() is None
    assert job.get_input_dir() is None
    assert job.get_info_file() is None


def test_job_on_unreachable_server_is_empty_and_unreachable(sim, qsub):
    job_id = qsub("ok.sh")
    sim.set_server_reachable("pbs1.qqsim", False)

    job = PBSJob(job_id)

    assert job.is_empty()
    assert job.is_unreachable()


def test_yaml_contains_the_job_id_and_attributes(sim, qsub):
    sim.pause("start")
    job_id = qsub("-N", "named", "ok.sh")

    text = PBSJob(job_id).to_yaml()

    assert text.startswith(f"Job Id: {job_id}\n")
    assert "Job_Name: named\n" in text
    assert "job_state: Q\n" in text


@pytest.mark.parametrize(
    ("info", "getter"),
    [
        ({"Resource_List.mem": "lots"}, PBSJob.get_mem),
        ({"Resource_List.ncpus": "four"}, PBSJob.get_n_cpus),
        ({"Resource_List.walltime": "forever"}, PBSJob.get_walltime),
        ({"Exit_status": "oops"}, PBSJob.get_exit_code),
        ({"stime": "yesterday"}, PBSJob.get_start_time),
        (
            {"resources_used.cpupercent": "abc", "Resource_List.ncpus": "2"},
            PBSJob.get_util_cpu,
        ),
        ({"resources_used.cpupercent": "100"}, PBSJob.get_util_cpu),
        (
            {"resources_used.mem": "abc", "Resource_List.mem": "1gb"},
            PBSJob.get_util_mem,
        ),
        ({"resources_used.mem": "1gb"}, PBSJob.get_util_mem),
        (
            {"estimated.start_time": "soon", "estimated.exec_vnode": "(node1)"},
            PBSJob.get_estimated,
        ),
        ({"estimated.start_time": "Sun Sep 21 00:00:00 2025"}, PBSJob.get_estimated),
        ({"Job_Owner": ""}, PBSJob.get_user),
    ],
)
def test_unreadable_attributes_are_reported_as_missing(info, getter):
    job = PBSJob.from_dict("1.server", info)

    assert getter(job) is None


def test_job_without_information_reports_nothing():
    job = PBSJob.from_dict("1.server", {"Variable_List": "SOMETHING=else"})

    assert job.get_walltime() is None
    assert job.get_util_cpu() is None
    assert job.get_util_mem() is None
    assert job.get_input_dir() is None
    assert job.get_info_file() is None
    assert job.get_comment() is None


@pytest.mark.parametrize(
    ("info", "state"),
    [
        ({"job_state": "X"}, BatchState.FAILED),
        ({"job_state": "F", "Exit_status": "0"}, BatchState.FINISHED),
        ({"job_state": "B"}, BatchState.UNKNOWN),
        ({"job_state": "W"}, BatchState.WAITING),
        ({"job_state": "S"}, BatchState.SUSPENDED),
        ({"job_state": "T"}, BatchState.MOVING),
    ],
)
def test_states_not_produced_by_the_simulator(info, state):
    assert PBSJob.from_dict("1.server", info).get_state() == state


def test_array_job_is_recognized():
    assert PBSJob.from_dict("1[].server", {"array": "True"}).is_array_job()
    assert not PBSJob.from_dict("1.server", {}).is_array_job()


def test_pbs_jobs_have_no_account_and_no_steps():
    job = PBSJob.from_dict("1.server", {})

    assert job.get_account() is None
    assert job.get_steps() == []
    assert job.get_step_id() is None


def test_jobs_from_ids_keep_the_order_and_report_unknown_jobs_as_empty(qsub):
    first = qsub("ok.sh")
    second = qsub("ok.sh")

    jobs = PBS.get_batch_jobs_from_ids([second, "99", first, "abc"])

    assert [j.get_id() for j in jobs] == [second, "99.pbs1.qqsim", first, "abc"]
    assert [j.is_empty() for j in jobs] == [False, True, False, True]


@pytest.mark.usefixtures("sim")
def test_jobs_from_no_ids():
    assert PBS.get_batch_jobs_from_ids([]) == []


@pytest.fixture
def jobs_of_two_users(sim, qsub):
    """Job 1 (finished) and 2 (queued) of the current user, job 3 (queued) of alice."""
    finished = qsub("ok.sh")
    sim.wait_for(finished, "F")
    sim.pause("start")
    queued = qsub("ok.sh")
    other = qsub("ok.sh", user="alice")
    return finished, queued, other


@pytest.mark.parametrize(
    ("method", "mine_only", "with_finished"),
    [
        (PBS.get_unfinished_batch_jobs, True, False),
        (PBS.get_batch_jobs, True, True),
        (PBS.get_all_unfinished_batch_jobs, False, False),
        (PBS.get_all_batch_jobs, False, True),
    ],
)
def test_job_listings(sim, jobs_of_two_users, method, mine_only, with_finished):
    finished, queued, other = jobs_of_two_users
    args = (sim.env["USER"],) if mine_only else ()

    ids = sorted(j.get_id() for j in method(*args))

    expected = (
        {queued}
        | ({finished} if with_finished else set())
        | (set() if mine_only else {other})
    )
    assert ids == sorted(expected)


@pytest.mark.parametrize(
    ("method", "mine_only"),
    [
        (PBS.get_unfinished_batch_jobs, True),
        (PBS.get_batch_jobs, True),
        (PBS.get_all_unfinished_batch_jobs, False),
        (PBS.get_all_batch_jobs, False),
    ],
)
def test_job_listing_of_another_server(sim, job_dir, method, mine_only):
    sim.pause("start")
    sim.command("qsub", ["-q", "cpu", "ok.sh"], job_dir)
    sim.command("qsub", ["-q", "default@pbs2.qqsim", "ok.sh"], job_dir)
    args = (sim.env["USER"],) if mine_only else ()

    jobs = method(*args, server="pbs2.qqsim")

    assert [j.get_id() for j in jobs] == ["1.pbs2.qqsim"]


@pytest.mark.parametrize(
    "call",
    [
        lambda: PBS.get_unfinished_batch_jobs("user"),
        lambda: PBS.get_batch_jobs("user"),
        lambda: PBS.get_all_unfinished_batch_jobs(),
        lambda: PBS.get_all_batch_jobs(),
    ],
)
def test_job_listing_fails_when_the_server_is_unreachable(sim, call):
    sim.set_server_reachable("pbs1.qqsim", False)

    with pytest.raises(QQError, match="cannot connect to server pbs1.qqsim"):
        call()


def test_jobs_are_sorted_by_number():
    jobs = [PBSJob.from_dict(i, {}) for i in ("10.s", "9.s", "abc", "100.s")]

    PBS.sort_jobs(jobs)

    assert [j.get_id() for j in jobs] == ["abc", "9.s", "10.s", "100.s"]


def test_only_known_jobs_are_valid_dependencies(qsub):
    job_id = qsub("ok.sh")

    assert PBS.is_valid_dependency(job_id)
    assert not PBS.is_valid_dependency("99")


def test_job_id_is_taken_from_the_batch_environment(monkeypatch):
    monkeypatch.setenv("PBS_JOBID", "7.pbs1.qqsim")

    assert PBS.get_job_id() == "7.pbs1.qqsim"


def test_working_directory_is_created_inside_the_scratch_directory(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("SCRATCHDIR", str(tmp_path))

    work_dir = PBS.create_work_dir_on_scratch("1.pbs1.qqsim")

    assert work_dir == tmp_path / "main"
    assert work_dir.is_dir()


def test_working_directory_requires_a_scratch_directory(monkeypatch):
    monkeypatch.delenv("SCRATCHDIR", raising=False)

    with pytest.raises(QQError, match="Scratch directory for job '1' is undefined"):
        PBS.create_work_dir_on_scratch("1")
