# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import shutil

import pytest
from qqjob import (
    files,
    info,
    job_in_state,
    run_in_terminal,
    submitted_id,
    work_dir,
    write_script,
)

from qq_lib.core.config import CFG
from qq_lib.properties.path_pattern import PathPattern
from qq_lib.properties.states import NaiveState

# fails the first time it runs and succeeds afterwards
FAIL_ONCE = """\
echo run >> $QQ_INPUT_DIR/../runs.txt
[ $(wc -l < $QQ_INPUT_DIR/../runs.txt) -ge 2 ] || exit 1
"""


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _respawned_id(result) -> str:
    [line] = [line for line in result.log if "successfully respawned as" in line]
    return line.rsplit("'", 2)[-2]


def test_failed_job_is_submitted_again(sim, qq, job_dir):
    write_script(job_dir, FAIL_ONCE, "queue cpu", "ncpus 2", "mem 3gb")
    first = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_for(first, "F")
    old_work_dir = work_dir(job_dir)

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == 0
    second = _respawned_id(result)
    assert result.logged(f"Job '{first}' successfully respawned as '{second}'.")
    # the working directory of the failed job is removed
    assert not old_work_dir.exists()
    # the new job has the same resources and succeeds this time
    assert (sim.job(second).ncpus, sim.job(second).mem_kb) == (2, 3 * 1024**2)
    sim.wait_for(second, "F")
    job_info = info(job_dir).info
    assert job_info.job_id == second
    assert job_info.job_state == NaiveState.FINISHED


def test_killed_job_is_respawned_by_its_id(sim, qq, job_dir, tmp_path):
    first = job_in_state(sim, qq, job_dir, "queued")
    qq("kill", "-y", cwd=job_dir)

    result = qq("respawn", first, cwd=tmp_path)

    assert result.exit_code == 0
    assert info(job_dir).info.job_state == NaiveState.QUEUED
    assert info(job_dir).info.job_id == _respawned_id(result)


@pytest.mark.parametrize("state", ["queued", "running", "finished"])
def test_only_failed_and_killed_jobs_are_respawned(sim, qq, job_dir, state):
    job_in_state(sim, qq, job_dir, state)

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(f"Job cannot be respawned. Job is {state}", "ERROR")
    assert len(sim.jobs()) == 1
    if state == "running":
        sim.open_barrier("job")


def test_several_jobs_are_respawned(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "a", "failed")
    job_in_state(sim, qq, tmp_path / "b", "finished")
    job_in_state(sim, qq, tmp_path / "c", "failed")

    result = qq("respawn", "-d", "*", cwd=tmp_path)

    assert result.exit_code == 0
    assert len([line for line in result.log if "successfully respawned" in line]) == 2
    assert len(sim.jobs()) == 5


def test_job_is_not_respawned_if_its_files_cannot_be_removed(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "failed")
    job_dir.chmod(0o555)

    try:
        result = qq("respawn", cwd=job_dir)
    finally:
        job_dir.chmod(0o755)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Not respawning the job", "ERROR")
    assert len(sim.jobs()) == 1


def test_options_to_continue_and_rerun_exclude_each_other(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "failed")

    result = qq("respawn", "--force-continue", "--force-rerun", cwd=job_dir)

    assert result.exit_code == 2
    assert "cannot be used together" in result.stderr


def _loop_job(sim, qq, job_dir, *directives, body):
    write_script(job_dir, body, "queue cpu", "ncpus 1", "job-type loop", *directives)
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_until_idle()
    return job_id


def test_failed_cycle_of_a_loop_job_is_rerun(sim, qq, job_dir):
    body = 'echo $QQ_LOOP_CURRENT > $QQ_ARCHIVE_NEXT.dat\n[ "$QQ_LOOP_CURRENT" = 2 ] && exit 1\nexit 0'
    _loop_job(sim, qq, job_dir, "loop-end 2", body=body)
    assert info(job_dir, "job+0002").info.job_state == NaiveState.FAILED

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == 0
    respawned = sim.job(_respawned_id(result))
    assert respawned.name == "job+0002.sh"


def _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end):
    """A loop job whose cycle 1 succeeded but could not submit cycle 2."""
    write_script(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        f"loop-end {loop_end}",
        "archive-mode always",
    )
    sim.pause("start")
    first = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.fail("qsub", times=100)
    sim.resume("start")
    sim.wait_for(first, "F")
    sim.clear_failures("qsub")
    assert (job_dir / "storage" / "job0002.dat").is_file()
    return first


def test_loop_job_continues_with_the_next_cycle(sim, qq, job_dir):
    _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end=3)

    result = qq("respawn", "--force-continue", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(_respawned_id(result)).name == "job+0002.sh"
    # the runtime files of cycle 1 are archived like after a normal cycle
    assert "storage/job0001.qqinfo" in files(job_dir)


def test_failed_archiving_of_runtime_files_is_not_retried(sim, qq, job_dir):
    _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end=3)
    # moving the info file on shared storage fails because the target already exists,
    # and so does the fallback over ssh
    obstacle = job_dir / "storage" / "job0001.qqinfo"
    obstacle.mkdir()
    (obstacle / "job+0001.qqinfo").touch()
    sim.fail("ssh", times=100, stderr="connection lost")
    ssh_calls = len(sim.calls("ssh"))

    failed = qq("respawn", "--force-continue", cwd=job_dir)

    # qq respawn is interactive, so it fails right away and the user can run it again
    assert failed.exit_code == CFG.exit_codes.default
    assert not failed.logged("Attempting again")
    assert not failed.logged("This was attempt")
    assert failed.logged("connection lost", "ERROR")
    assert len(sim.jobs()) == 1
    # the runtime files were moved over ssh only once
    moves = [c for c in sim.calls("ssh")[ssh_calls:] if c[-1].startswith("mv ")]
    assert len(moves) == 1

    sim.clear_failures("ssh")
    shutil.rmtree(obstacle)
    repeated = qq("respawn", "--force-continue", cwd=job_dir)

    assert repeated.exit_code == 0
    assert sim.job(_respawned_id(repeated)).name == "job+0002.sh"
    assert "storage/job0001.qqinfo" in files(job_dir)


def test_loop_job_reruns_the_cycle_on_request(sim, qq, job_dir):
    _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end=3)

    result = qq("respawn", "--force-rerun", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(_respawned_id(result)).name == "job+0001.sh"


def test_loop_job_without_a_choice_and_terminal_is_not_respawned(sim, qq, job_dir):
    _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end=3)

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(
        "Cannot ask how to respawn the job without a terminal", "ERROR"
    )
    assert len(sim.jobs()) == 1


@pytest.mark.parametrize(
    ("key", "name"), [("c", "job+0002.sh"), ("r", "job+0001.sh"), ("x", None)]
)
def test_user_chooses_how_to_respawn_a_loop_job(sim, qq, job_dir, key, name):
    _loop_job_whose_resubmission_failed(sim, qq, job_dir, loop_end=3)

    code, output = run_in_terminal(["qq", "respawn"], sim.env, job_dir, {"[x]?": key})

    assert code == 0
    assert "Continue with cycle 2" in output
    jobs = sim.jobs()
    assert (jobs[-1].name if len(jobs) == 2 else None) == name


def test_last_cycle_can_only_be_rerun(sim, qq, job_dir):
    # the last cycle prepared files for a next cycle but failed
    _loop_job(
        sim,
        qq,
        job_dir,
        "loop-end 1",
        "archive-mode always",
        body="echo next > $QQ_ARCHIVE_NEXT.dat\nexit 1",
    )
    assert (job_dir / "storage" / "job0002.dat").is_file()

    refused = qq("respawn", "--force-continue", cwd=job_dir)
    code, output = run_in_terminal(["qq", "respawn"], sim.env, job_dir, {"[x]?": "r"})

    assert refused.exit_code == CFG.exit_codes.default
    assert refused.logged(
        "Cannot continue with cycle '2'. The last cycle of the loop job is '1'"
    )
    assert code == 0
    assert "it can only be rerun" in output
    assert sim.jobs()[-1].name == "job+0001.sh"


def test_loop_job_whose_archive_belongs_to_another_cycle(sim, qq, job_dir):
    _loop_job(sim, qq, job_dir, "loop-end 5", body="exit 1")
    (job_dir / "storage").mkdir(exist_ok=True)
    (job_dir / "storage" / "job0004.dat").write_text("")

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("should continue from cycle '4'", "ERROR")
    assert len(sim.jobs()) == 1


def test_working_directory_of_a_cycle_that_continues_is_kept(sim, qq, job_dir):
    # the cycle archived the file for the next cycle, but failed and kept its files
    _loop_job(
        sim,
        qq,
        job_dir,
        "loop-end 3",
        "archive-mode always",
        body="echo next > $QQ_ARCHIVE_NEXT.dat\nexit 1",
    )
    work = work_dir(job_dir, "job+0001")

    result = qq("respawn", "--force-continue", cwd=job_dir)

    assert result.exit_code == 0
    assert work.is_dir()
    assert result.logged(f"Working directory '{work}'", "WARNING")
    assert result.logged("still exists and was not removed")


def test_cycle_in_the_input_directory_continues_without_a_warning(sim, qq, job_dir):
    _loop_job(
        sim,
        qq,
        job_dir,
        "loop-end 3",
        "archive-mode always",
        "work-dir input_dir",
        body="echo next > $QQ_ARCHIVE_NEXT.dat\nexit 1",
    )

    result = qq("respawn", "--force-continue", cwd=job_dir)

    assert result.exit_code == 0
    assert not result.logged("still exists", "WARNING")
    assert sim.job(_respawned_id(result)).name == "job+0002.sh"


def test_job_with_a_custom_name_is_respawned_with_it(sim, qq, job_dir):
    write_script(job_dir, "exit 1", "queue cpu", "ncpus 1")
    qq("submit", "-n", "equil", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    result = qq("respawn", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(_respawned_id(result)).name == "equil"
    assert info(job_dir, "equil").info.custom_name == "equil"


def test_loop_job_with_a_custom_name_continues_with_the_next_cycle(sim, qq, job_dir):
    write_script(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        "loop-end 3",
        "archive-mode always",
    )
    sim.pause("start")
    first = submitted_id(qq("submit", "-n", "equil", "job.sh", cwd=job_dir))
    sim.fail("qsub", times=100)
    sim.resume("start")
    sim.wait_for(first, "F")
    sim.clear_failures("qsub")

    result = qq("respawn", "--force-continue", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(_respawned_id(result)).name == "equil+0002"
    # the runtime files of cycle 1 are archived like after a normal cycle
    assert "storage/job0001.qqinfo" in files(job_dir)
    assert not [name for name in files(job_dir) if name.startswith("equil+0001")]


def test_respawned_job_expands_the_patterns_again(sim, qq, job_dir):
    write_script(job_dir, "ls > listing.txt\nexit 1", "queue cpu", "exclude *.trr")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()
    (job_dir / "created_later.trr").write_text("")
    write_script(job_dir, "ls > listing.txt", "queue cpu", "exclude *.trr")

    result = qq("respawn", cwd=job_dir)
    sim.wait_until_idle()

    assert result.exit_code == 0
    assert info(job_dir).info.excluded_files == [PathPattern(f"{job_dir}/*.trr")]
    assert "created_later.trr" not in (job_dir / "listing.txt").read_text().split()
