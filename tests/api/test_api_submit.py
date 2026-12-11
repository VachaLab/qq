# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Submitting jobs with SubmitterFactory and Submitter, and what a Submitter reports
about the job it is going to submit.
"""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from qqjob import info, write_script

from qq_lib.batch.pbs import PBS
from qq_lib.core.error import QQError
from qq_lib.properties.depend import Depend, DependType
from qq_lib.properties.interpreter import Interpreter
from qq_lib.properties.job_type import JobType
from qq_lib.properties.path_pattern import PathPattern
from qq_lib.properties.resources import Resources
from qq_lib.properties.resubmit_host import ExplicitHost, InputHost
from qq_lib.properties.states import RealState
from qq_lib.properties.transfer_mode import Always, ExitCode
from qq_lib.submit import Submitter, SubmitterFactory


def _submit_command(kind: str) -> str:
    return "qsub" if kind == "pbs" else "sbatch"


def test_job_is_submitted_and_runs(sim, directives, job_dir):
    script = write_script(job_dir, "echo done > result.txt", *directives)

    job_id = SubmitterFactory(script).make_submitter().submit()

    # the info file is written before submit returns
    assert info(job_dir).info.job_id == job_id
    sim.wait_for(job_id, "F")
    assert info(job_dir).get_real_state() == RealState.FINISHED
    assert (job_dir / "result.txt").read_text() == "done\n"


def test_script_path_may_be_relative(sim, directives, job_dir, tmp_path, monkeypatch):
    write_script(job_dir, "echo done > result.txt", *directives)
    monkeypatch.chdir(tmp_path)

    submitter = SubmitterFactory(Path("job/job.sh")).make_submitter()
    job_id = submitter.submit()

    assert submitter.get_script() == job_dir / "job.sh"
    assert submitter.get_input_dir() == job_dir
    assert info(job_dir).info.input_dir == job_dir
    sim.wait_for(job_id, "F")
    assert info(job_dir).get_real_state() == RealState.FINISHED
    assert (job_dir / "result.txt").read_text() == "done\n"


@pytest.mark.usefixtures("sim")
def test_submitter_accepts_a_relative_script_path(
    directives, job_dir, tmp_path, monkeypatch
):
    write_script(job_dir, "", *directives)
    monkeypatch.chdir(tmp_path)

    submitter = Submitter(
        batch_system=PBS,
        queue="cpu",
        account=None,
        script=Path("job/job.sh"),
        job_type=JobType.STANDARD,
        resources=Resources(ncpus=1),
    )

    assert submitter.get_script() == job_dir / "job.sh"
    assert submitter.get_input_dir() == job_dir


def test_options_take_precedence_over_directives(sim, directives, job_dir):
    script = write_script(job_dir, "", *directives, "walltime 1h")

    job_id = SubmitterFactory(script, walltime="2h").make_submitter().submit()

    assert info(job_dir).info.resources.walltime == "2:00:00"
    sim.wait_for(job_id, "F")


def test_jobs_are_submitted_in_parallel(sim, directives, tmp_path):
    scripts = [write_script(tmp_path / f"job{i}", "", *directives) for i in range(4)]

    with ThreadPoolExecutor() as executor:
        job_ids = list(
            executor.map(
                lambda script: SubmitterFactory(script).make_submitter().submit(),
                scripts,
            )
        )

    assert len(set(job_ids)) == 4
    for i, job_id in enumerate(job_ids):
        assert info(tmp_path / f"job{i}").info.job_id == job_id
        sim.wait_for(job_id, "F")


@pytest.mark.usefixtures("sim")
def test_queue_is_required(directives, job_dir):
    script = write_script(
        job_dir, "", *(d for d in directives if not d.startswith("queue"))
    )

    with pytest.raises(QQError, match="Submission queue not specified"):
        SubmitterFactory(script).make_submitter()


@pytest.mark.usefixtures("sim")
def test_script_must_exist(job_dir):
    job_dir.mkdir()

    with pytest.raises(QQError, match="Could not open .* as a file"):
        SubmitterFactory(job_dir / "job.sh", queue="cpu").make_submitter()


@pytest.mark.usefixtures("sim")
def test_script_must_be_run_by_qq(directives, job_dir):
    script = write_script(job_dir, "", *directives, shebang="#!/bin/bash")

    with pytest.raises(QQError, match="has an invalid shebang"):
        SubmitterFactory(script).make_submitter()


def test_refused_submission(sim, kind, directives, job_dir):
    script = write_script(job_dir, "", *directives)
    submitter = SubmitterFactory(script).make_submitter()
    sim.fail(_submit_command(kind), stderr="refused")

    with pytest.raises(QQError):
        submitter.submit()

    assert sim.jobs() == []
    assert not (job_dir / "job.qqinfo").exists()


def test_next_cycle_of_a_loop_job_continues_the_loop(sim, directives, job_dir):
    script = write_script(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat",
        *directives,
        "job-type loop",
        "loop-end 1",
    )
    sim.wait_for(SubmitterFactory(script).make_submitter().submit(), "F")

    # the loop is extended, so the job can be submitted again
    submitter = SubmitterFactory(script, loop_end=3).make_submitter()

    assert submitter.get_job_name() == "job+0002.sh"
    assert submitter.continues_loop()


def test_standard_job_does_not_continue_a_loop(sim, directives, job_dir):
    script = write_script(job_dir, "", *directives)
    sim.wait_for(SubmitterFactory(script).make_submitter().submit(), "F")

    # a script would refuse to submit the job again into a directory with runtime files
    assert not SubmitterFactory(script).make_submitter().continues_loop()


@pytest.mark.usefixtures("sim")
def test_unreadable_info_file_does_not_continue_a_loop(directives, job_dir):
    script = write_script(job_dir, "", *directives, "job-type loop", "loop-end 2")
    (job_dir / "job+0001.qqinfo").write_text("not: [an info file")

    assert not SubmitterFactory(script).make_submitter().continues_loop()


@pytest.mark.usefixtures("sim")
def test_submitter_needs_an_existing_script(job_dir):
    with pytest.raises(QQError, match="does not exist or is not a file"):
        Submitter(
            batch_system=PBS,
            queue="cpu",
            account=None,
            script=job_dir / "missing.sh",
            job_type=JobType.STANDARD,
            resources=Resources(ncpus=1),
        )


@pytest.mark.parametrize("kind", ["pbs"])
@pytest.mark.usefixtures("sim")
def test_settings_of_a_loop_job(job_dir, tmp_path):
    script = write_script(
        job_dir,
        "",
        "queue default",
        "ncpus 2",
        "job-type loop",
        "loop-start 3",
        "loop-end 5",
        "exclude a.txt",
        "ignore b.txt",
        "include ../shared.txt",
        "depend afterok=1.pbs1.qqsim",
        "transfer-mode always,3",
        "interpreter python3",
        "resubmit-from frontend.qqsim,input",
    )

    submitter = SubmitterFactory(
        script, account="proj-1", server="second"
    ).make_submitter()

    assert submitter.get_batch_system() is PBS
    assert submitter.get_script() == script
    assert submitter.get_input_dir() == job_dir
    assert submitter.get_job_name() == "job+0003.sh"
    assert submitter.get_job_type() == JobType.LOOP
    assert submitter.get_queue() == "default"
    assert submitter.get_account() == "proj-1"
    assert submitter.get_server() == "pbs2.qqsim"
    assert submitter.get_resources().ncpus == 2
    loop_info = submitter.get_loop_info()
    assert loop_info is not None
    assert (loop_info.start, loop_info.current, loop_info.end) == (3, 3, 5)
    assert submitter.get_exclude() == [PathPattern(f"{job_dir}/a.txt")]
    assert submitter.get_ignore() == [PathPattern(f"{job_dir}/b.txt")]
    assert submitter.get_include() == [PathPattern(f"{tmp_path}/shared.txt")]
    assert submitter.get_depend() == [
        Depend(DependType.AFTER_SUCCESS, ["1.pbs1.qqsim"])
    ]
    assert submitter.get_transfer_mode() == [Always(), ExitCode(3)]
    assert submitter.get_interpreter() == Interpreter.from_str("python3")
    assert submitter.get_resubmit_from() == [
        ExplicitHost("frontend.qqsim"),
        InputHost(),
    ]


@pytest.mark.parametrize("kind", ["pbs"])
@pytest.mark.usefixtures("sim")
def test_settings_of_a_standard_job(job_dir):
    script = write_script(job_dir, "", "queue cpu")

    submitter = SubmitterFactory(script).make_submitter()

    assert submitter.get_job_name() == "job.sh"
    assert submitter.get_job_type() == JobType.STANDARD
    assert submitter.get_account() is None
    assert submitter.get_server() is None
    assert submitter.get_loop_info() is None
    assert submitter.get_exclude() == []
    assert submitter.get_include() == []
    assert submitter.get_ignore() == []
    assert submitter.get_depend() == []
    assert submitter.get_interpreter() is None
    # only loop and continuous jobs are resubmitted
    assert submitter.get_resubmit_from() == []
