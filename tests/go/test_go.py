# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import shutil
import threading

import pytest
from qqjob import (
    info,
    job_in_state,
    run_in_terminal,
    submitted_id,
    work_dir,
    write_script,
)

from qq_lib.core.config import CFG

# typed into the shell opened by qq go
RECORD_AND_EXIT = "pwd > $QQ_TEST_RECORD; exit\n"


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _go(sim, cwd, record, *args, answers=None):
    """Run qq go in a terminal and return its exit code, output and the directory of the shell."""
    env = sim.env | {"QQ_TEST_RECORD": str(record)}
    code, output = run_in_terminal(
        ["qq", "go", *args],
        env,
        cwd,
        answers if answers is not None else {"Navigating to": RECORD_AND_EXIT},
    )
    where = record.read_text().strip() if record.exists() else None
    return code, output, where


def test_shell_is_opened_in_the_working_directory(sim, qq, job_dir, tmp_path):
    job_in_state(sim, qq, job_dir, "running")
    work = work_dir(job_dir)

    code, output, where = _go(sim, job_dir, tmp_path / "pwd.txt")

    assert code == 0
    assert where == str(work)
    assert "Job is running" in output
    sim.open_barrier("job")


def test_failed_job_can_be_visited(sim, qq, job_dir, tmp_path):
    job_in_state(sim, qq, job_dir, "failed")

    code, output, where = _go(sim, job_dir, tmp_path / "pwd.txt")

    assert code == 0
    assert "working directory may no longer exist" in output
    assert where == str(work_dir(job_dir))


def test_job_running_in_the_input_directory(sim, qq, job_dir, tmp_path):
    job_in_state(sim, qq, job_dir, "finished", "work-dir input_dir")

    code, _, where = _go(sim, tmp_path, tmp_path / "pwd.txt", "-d", "job")

    assert code == 0
    assert where == str(job_dir)


def test_queued_job_is_visited_once_it_starts(sim, qq, job_dir, tmp_path):
    write_script(job_dir, "qqsim-barrier job", "queue cpu", "ncpus 1")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))

    def start():
        sim.resume("start")
        sim.wait_for_barrier("job")
        return ""

    code, output, where = _go(
        sim,
        job_dir,
        tmp_path / "pwd.txt",
        answers={"Will retry every": start, "Navigating to": RECORD_AND_EXIT},
    )

    assert code == 0
    assert "Job is queued: cannot visit the working directory" in output
    assert where == str(work_dir(job_dir))
    assert sim.job(job_id).state == "R"
    sim.open_barrier("job")


def test_working_directory_on_another_node_is_reached_over_ssh(
    sim, qq, job_dir, tmp_path
):
    job_in_state(sim, qq, job_dir, "running")
    informer = info(job_dir)
    informer.info.main_node = "node1.qqsim"
    informer.to_file(job_dir / "job.qqinfo")

    code, _, where = _go(sim, job_dir, tmp_path / "pwd.txt")

    assert code == 0
    assert where == str(informer.info.work_dir)
    assert "node1.qqsim" in sim.calls("ssh")[-1]
    sim.open_barrier("job")


def test_already_in_the_working_directory(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "running")
    work = work_dir(job_dir)

    result = qq("go", "-d", job_dir, cwd=work)

    assert result.exit_code == 0
    assert result.logged("You are already in the working directory.")
    sim.open_barrier("job")


@pytest.mark.parametrize(
    ("state", "message"),
    [
        ("finished", "Job has been completed and was synchronized"),
        ("killed", "Job has been killed and no working directory has been created"),
    ],
)
def test_job_without_a_working_directory(sim, qq, job_dir, state, message):
    if state == "killed":
        job_in_state(sim, qq, job_dir, "queued")
        qq("kill", "-y", cwd=job_dir)
    else:
        job_in_state(sim, qq, job_dir, state)

    result = qq("go", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")


def test_queued_job_that_gets_killed_while_waiting(sim, qq, job_dir, tmp_path):
    job_id = job_in_state(sim, qq, job_dir, "queued")

    def kill():
        qq("kill", "-y", job_id, cwd=tmp_path)
        return ""

    code, output, where = _go(
        sim, job_dir, tmp_path / "pwd.txt", answers={"Will retry every": kill}
    )

    # depending on whether qq go looks between qq kill deleting the job and writing
    # the info file, it reports a killed job or a job without a working directory
    assert code == CFG.exit_codes.default
    assert "ERROR" in output
    assert where is None


def _on_another_node(sim, qq, job_dir):
    """A running job whose working directory is on node1, reached over ssh."""
    job_in_state(sim, qq, job_dir, "running")
    informer = info(job_dir)
    informer.info.main_node = "node1.qqsim"
    informer.to_file(job_dir / "job.qqinfo")
    return informer.info.work_dir


def test_node_that_cannot_be_reached(sim, qq, job_dir):
    _on_another_node(sim, qq, job_dir)
    sim.set_host_reachable("node1.qqsim", False)

    result = qq("go", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("could not connect to host", "ERROR")
    sim.open_barrier("job")


def test_working_directory_that_no_longer_exists(sim, qq, job_dir):
    work = _on_another_node(sim, qq, job_dir)
    shutil.rmtree(work)

    result = qq("go", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("could not change directory", "ERROR")
    sim.open_barrier("job")


def test_job_in_an_unknown_state_is_visited(sim, qq, job_dir):
    _on_another_node(sim, qq, job_dir)
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("go", cwd=job_dir)

    sim.set_server_reachable("pbs1.qqsim", True)
    assert result.exit_code == 0
    assert result.logged("Job is in an unknown, unrecognized, or inconsistent state")
    assert "node1.qqsim" in sim.calls("ssh")[-1]
    sim.open_barrier("job")


def test_queued_job_that_runs_in_the_current_directory(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued", "work-dir input_dir")
    # the job starts while qq go waits for it
    threading.Timer(0.3, sim.resume, ["start"]).start()

    result = qq("go", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Will retry every")
    assert result.logged("You are already in the working directory.")
