# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
What a Submitter built by SubmitterFactory reports about the job it is going to submit.
"""

import pytest
from qqjob import write_script

from qq_lib.batch.pbs import PBS
from qq_lib.properties.depend import Depend, DependType
from qq_lib.properties.interpreter import Interpreter
from qq_lib.properties.job_type import JobType
from qq_lib.properties.resubmit_host import ExplicitHost, InputHost
from qq_lib.properties.transfer_mode import Always, ExitCode
from qq_lib.submit import SubmitterFactory


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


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
    assert submitter.get_exclude() == [job_dir / "a.txt"]
    assert submitter.get_ignore() == [job_dir / "b.txt"]
    assert [p.resolve() for p in submitter.get_include()] == [tmp_path / "shared.txt"]
    assert submitter.get_depend() == [
        Depend(DependType.AFTER_SUCCESS, ["1.pbs1.qqsim"])
    ]
    assert submitter.get_transfer_mode() == [Always(), ExitCode(3)]
    assert submitter.get_interpreter() == Interpreter.from_str("python3")
    assert submitter.get_resubmit_from() == [
        ExplicitHost("frontend.qqsim"),
        InputHost(),
    ]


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
