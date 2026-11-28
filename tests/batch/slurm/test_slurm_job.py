# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from datetime import datetime, timedelta

import pytest
import yaml

from qq_lib.batch.slurm import SlurmJob
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError
from qq_lib.properties.size import Size
from qq_lib.properties.states import BatchState


def test_queued_job(sim, sbatch, job_dir):
    sim.pause("start")
    job_id = sbatch(
        "-J",
        "queued",
        "-p",
        "qcpu",
        "--nodes",
        "2",
        "--ntasks-per-node=1",
        "--cpus-per-task=4",
        "--mem=2G",
        "--time=02:00:00",
        "ok.sh",
    )

    job = SlurmJob(job_id)

    assert job.get_id() == job_id
    assert job.get_state() == BatchState.QUEUED
    assert job.get_comment() == "Reason: Priority"
    assert job.get_name() == "queued"
    assert job.get_user() == sim.env["USER"]
    assert job.get_account() == "proj-1"
    assert job.get_queue() == "qcpu"
    assert job.get_n_nodes() == 2
    assert job.get_n_cpus() == 8
    assert job.get_n_gpus() is None
    assert job.get_mem() == Size.from_string("4gb")
    assert job.get_walltime() == timedelta(hours=2)
    assert job.get_input_dir() == job_dir
    assert job.get_submission_time() is not None
    assert job.get_start_time() is None
    assert job.get_estimated() is None
    assert job.get_util_cpu() is None
    assert job.get_input_machine() is None
    assert not job.is_empty()
    assert not job.is_unreachable()


@pytest.mark.xfail(
    strict=True,
    reason="BUG-006: NodeList=(null) of pending jobs is taken for a node name",
)
def test_queued_job_has_no_nodes(sim, sbatch):
    sim.pause("start")
    job = SlurmJob(sbatch("ok.sh"))

    assert job.get_main_node() is None
    assert job.get_nodes() is None
    assert job.get_short_nodes() is None


def test_queued_job_with_estimated_start(sim, sbatch):
    sim.pause("start")
    job_id = sbatch("ok.sh")
    start = datetime.now().replace(microsecond=0) + timedelta(hours=3)
    sim.set_estimate(job_id, start, ["cn2", "cn3"])

    assert SlurmJob(job_id).get_estimated() == (start, "cn[2-3]")


def test_job_waiting_for_a_dependency_is_held(sim, sbatch):
    first = sbatch("wait.sh")
    second = sbatch(f"--dependency=afterok:{first}", "ok.sh")
    sim.wait_for_barrier("wait")

    job = SlurmJob(second)

    assert job.get_state() == BatchState.HELD
    assert job.get_comment() == "Reason: Dependency"
    sim.open_barrier("wait")


def test_running_job(sim, sbatch):
    job_id = sbatch(
        "-p",
        "qcpu",
        "--nodes",
        "2",
        "--ntasks-per-node=1",
        "--cpus-per-task=2",
        "--mem=1G",
        "wait.sh",
    )
    sim.wait_for_barrier("wait")

    job = SlurmIT4I.get_batch_job(job_id)

    assert job.get_state() == BatchState.RUNNING
    assert yaml.safe_load(job.to_yaml())["JobState"] == "RUNNING"
    assert job.get_comment() is None
    assert job.get_main_node() == "cn1"
    assert job.get_nodes() == ["cn1", "cn2"]
    assert job.get_short_nodes() == ["cn[1-2]"]
    assert job.get_n_cpus() == 4
    assert job.get_mem() == Size.from_string("2gb")
    start = job.get_start_time()
    assert start is not None
    assert start <= datetime.now()
    sim.open_barrier("wait")


def test_gpu_job(sim, sbatch):
    job_id = sbatch("-p", "qgpu", "--gpus-per-node=2", "wait.sh")
    sim.wait_for_barrier("wait")

    assert SlurmJob(job_id).get_n_gpus() == 2
    sim.open_barrier("wait")


@pytest.mark.parametrize(
    ("script", "state", "exit_code"),
    [
        ("ok.sh", BatchState.FINISHED, 0),
        ("fail.sh", BatchState.FAILED, 3),
    ],
)
@pytest.mark.parametrize("forgotten_by_scontrol", [False, True])
def test_completed_job(
    sim, sbatch, job_dir, script, state, exit_code, forgotten_by_scontrol
):
    job_id = sbatch("-J", "done", "--cpus-per-task=3", script)
    sim.wait_for(job_id, "F")
    if forgotten_by_scontrol:
        sim.set_min_job_age(0)

    job = SlurmJob(job_id)

    assert job.get_state() == state
    assert job.get_exit_code() == exit_code
    assert job.get_name() == "done"
    assert job.get_user() == sim.env["USER"]
    assert job.get_account() == "proj-1"
    assert job.get_queue() == "qcpu"
    assert job.get_n_cpus() == 3
    assert job.get_n_nodes() == 1
    assert job.get_nodes() == ["cn1"]
    assert job.get_input_dir() == job_dir
    completed = job.get_completion_time()
    assert completed is not None
    assert job.get_modification_time() == completed


def test_job_killed_by_a_signal_reports_the_signal(sim, sbatch):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")
    sim.command("scancel", ["--signal=KILL", "--full", job_id], sim.root)
    sim.wait_for(job_id, "F")

    job = SlurmJob(job_id)

    assert job.get_state() == BatchState.FAILED
    assert job.get_exit_code() == 9


@pytest.mark.parametrize("forgotten_by_scontrol", [False, True])
def test_cancelled_job_failed(sim, sbatch, forgotten_by_scontrol):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")
    sim.command("scancel", [job_id], sim.root)
    sim.wait_for(job_id, "F")
    if forgotten_by_scontrol:
        sim.set_min_job_age(0)

    assert SlurmJob(job_id).get_state() == BatchState.FAILED


def test_job_exceeding_walltime_failed(sim, sbatch):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")
    sim.expire_walltime(job_id)
    sim.wait_for(job_id, "F")

    assert SlurmJob(job_id).get_state() == BatchState.FAILED


@pytest.mark.usefixtures("sim")
def test_unknown_job_is_empty():
    job = SlurmJob("99")

    assert job.is_empty()
    assert not job.is_unreachable()
    assert job.get_state() == BatchState.UNKNOWN
    assert job.get_name() is None
    assert job.get_exit_code() is None
    assert job.get_info_file() is None


def test_job_is_unreachable_when_slurm_does_not_respond(sim, sbatch):
    job_id = sbatch("ok.sh")
    sim.set_server_reachable("karolina.qqsim", False)

    job = SlurmJob(job_id)

    assert job.is_empty()
    assert job.is_unreachable()

    sim.set_server_reachable("karolina.qqsim", True)
    job.update()
    assert not job.is_unreachable()
    assert job.get_name() == "ok.sh"


def test_info_file_is_found_in_the_input_directory(sim, sbatch, job_dir):
    sim.pause("start")
    job_id = sbatch("-J", "named", "ok.sh")

    assert SlurmJob(job_id).get_info_file() is None

    info = (job_dir / "named").with_suffix(CFG.suffixes.qq_info)
    info.write_text("")
    assert SlurmJob(job_id).get_info_file() == info


@pytest.mark.xfail(
    strict=True,
    reason="BUG-005: scontrol values containing spaces are cut at the first space",
)
def test_input_directory_and_name_with_spaces(sim, sbatch, job_dir):
    directory = job_dir / "my dir"
    directory.mkdir()
    sim.pause("start")
    job_id = sbatch("-J", "my job", f"--chdir={directory}", "ok.sh")

    job = SlurmJob(job_id)

    assert job.get_input_dir() == directory
    assert job.get_name() == "my job"


def test_job_steps(sim, sbatch):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")
    start = datetime.now().replace(microsecond=0)
    sim.add_step(job_id, "0", "COMPLETED", start, start + timedelta(minutes=5))
    sim.add_step(job_id, "1", "RUNNING", start + timedelta(minutes=5))

    steps = SlurmJob(job_id).get_steps()

    # the implicit batch and extern steps are not steps of the user
    assert [s.get_step_id() for s in steps] == ["0", "1"]
    assert [s.get_state() for s in steps] == [BatchState.FINISHED, BatchState.RUNNING]
    assert steps[0].get_start_time() == start
    assert steps[0].get_completion_time() == start + timedelta(minutes=5)
    assert steps[1].get_completion_time() is None
    sim.open_barrier("wait")


def test_job_without_steps(sim, sbatch):
    job_id = sbatch("ok.sh")
    sim.wait_for(job_id, "F")

    assert SlurmJob(job_id).get_steps() == []
    assert SlurmJob(job_id).get_step_id() is None


def test_steps_are_empty_when_slurm_does_not_respond(sim, sbatch):
    job_id = sbatch("ok.sh")
    job = SlurmJob(job_id)
    sim.fail("sacct")

    assert job.get_steps() == []


def test_jobs_of_a_user(sim, sbatch):
    user = sim.env["USER"]
    finished = sbatch("ok.sh")
    sim.wait_for(finished, "F")
    running = sbatch("wait.sh")
    sim.wait_for_barrier("wait")
    sim.pause("start")
    queued = sbatch("ok.sh")
    held = sbatch(f"--dependency=afterok:{queued}", "ok.sh")
    other = sbatch("ok.sh", user="alice")

    def ids(jobs):
        return sorted(j.get_id() for j in jobs)

    assert ids(SlurmIT4I.get_unfinished_batch_jobs(user)) == sorted(
        [running, queued, held]
    )
    assert ids(SlurmIT4I.get_batch_jobs(user)) == sorted(
        [finished, running, queued, held]
    )
    assert ids(SlurmIT4I.get_all_unfinished_batch_jobs()) == sorted(
        [running, queued, held, other]
    )
    assert ids(SlurmIT4I.get_all_batch_jobs()) == sorted(
        [finished, running, queued, held, other]
    )
    states = {j.get_id(): j.get_state() for j in SlurmIT4I.get_batch_jobs(user)}
    assert states == {
        finished: BatchState.FINISHED,
        running: BatchState.RUNNING,
        queued: BatchState.QUEUED,
        held: BatchState.HELD,
    }
    sim.open_barrier("wait")


def test_jobs_from_ids_keep_the_requested_order(sim, sbatch):
    finished = sbatch("ok.sh")
    sim.wait_for(finished, "F")
    sim.set_min_job_age(0)
    sim.pause("start")
    queued = sbatch("ok.sh")

    jobs = SlurmIT4I.get_batch_jobs_from_ids([queued, "99", finished])

    # a job that does not exist is still returned, without any information
    assert [j.get_id() for j in jobs] == [queued, "99", finished]
    assert [j.get_state() for j in jobs] == [
        BatchState.QUEUED,
        BatchState.UNKNOWN,
        BatchState.FINISHED,
    ]


@pytest.mark.parametrize(
    ("method", "command"),
    [
        (lambda: SlurmIT4I.get_batch_jobs("user"), "sacct"),
        (lambda: SlurmIT4I.get_batch_jobs("user"), "squeue"),
        (lambda: SlurmIT4I.get_unfinished_batch_jobs("user"), "sacct"),
        (lambda: SlurmIT4I.get_unfinished_batch_jobs("user"), "squeue"),
        (lambda: SlurmIT4I.get_all_batch_jobs(), "sacct"),
        (lambda: SlurmIT4I.get_all_batch_jobs(), "squeue"),
        (lambda: SlurmIT4I.get_all_unfinished_batch_jobs(), "sacct"),
        (lambda: SlurmIT4I.get_all_unfinished_batch_jobs(), "squeue"),
        (lambda: SlurmIT4I.get_batch_jobs_from_ids(["1"]), "sacct"),
    ],
)
def test_listing_jobs_fails_when_slurm_fails(sim, method, command):
    sim.fail(command, stderr="slurm_load_jobs error: Socket timed out")

    with pytest.raises(
        QQError, match="Could not retrieve information about jobs: .*Socket timed out"
    ):
        method()


def test_jobs_are_sorted_numerically(sim, sbatch):
    sim.pause("start")
    ids = [sbatch("ok.sh") for _ in range(11)]
    jobs = [SlurmJob(i) for i in reversed(ids)]

    SlurmIT4I.sort_jobs(jobs)

    assert [j.get_id() for j in jobs] == ids


def test_only_jobs_known_to_the_controller_are_valid_dependencies(sim, sbatch):
    running = sbatch("wait.sh")
    finished = sbatch("ok.sh")
    sim.wait_for(finished, "F")
    sim.wait_for_barrier("wait")

    assert SlurmIT4I.is_valid_dependency(running)
    assert SlurmIT4I.is_valid_dependency(finished)
    assert not SlurmIT4I.is_valid_dependency("99")

    sim.set_min_job_age(0)
    assert not SlurmIT4I.is_valid_dependency(finished)
    sim.open_barrier("wait")


def test_job_id_inside_a_job(monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    assert SlurmIT4I.get_job_id() == "123"

    monkeypatch.delenv("SLURM_JOB_ID")
    assert SlurmIT4I.get_job_id() is None
