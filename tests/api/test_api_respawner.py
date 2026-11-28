# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Submitting failed and killed jobs again with Respawner.
"""

import pytest
from qqjob import files, info, work_dir

from qq_lib.core.error import QQError, QQNotSuitableError
from qq_lib.info import Informer
from qq_lib.kill import Killer
from qq_lib.properties.states import RealState
from qq_lib.respawn import Respawner

# fails the first time it runs and succeeds afterwards
FAIL_ONCE = """\
echo run >> $QQ_INPUT_DIR/../runs.txt
[ $(wc -l < $QQ_INPUT_DIR/../runs.txt) -ge 2 ] || exit 1
"""


def _submit_command(kind: str) -> str:
    return "qsub" if kind == "pbs" else "sbatch"


def test_failed_job_is_submitted_again(sim, submit, job_dir):
    first = submit(job_dir, FAIL_ONCE)
    sim.wait_for(first, "F")
    old_work_dir = work_dir(job_dir)
    respawner = Respawner(job_dir / "job.qqinfo")

    respawner.ensure_suitable()
    second = respawner.respawn()

    assert second != first
    assert info(job_dir).info.job_id == second
    # the working directory of the failed job is removed
    assert not old_work_dir.exists()
    sim.wait_for(second, "F")
    assert info(job_dir).get_real_state() == RealState.FINISHED


def test_killed_job_is_respawned_by_its_id(job_in_state, job_dir):
    first = job_in_state(job_dir, "queued")
    Killer(job_dir / "job.qqinfo").kill()

    second = Respawner.from_informer(Informer.from_job_id(first)).respawn()

    assert info(job_dir).info.job_id == second
    assert info(job_dir).get_real_state() == RealState.QUEUED


@pytest.mark.parametrize("state", ["queued", "running", "finished"])
def test_only_failed_and_killed_jobs_are_respawned(sim, job_in_state, job_dir, state):
    job_in_state(job_dir, state)

    with pytest.raises(QQNotSuitableError, match="Job cannot be respawned"):
        Respawner(job_dir / "job.qqinfo").ensure_suitable()

    if state == "running":
        sim.open_barrier("job")


def _loop_job_whose_resubmission_failed(sim, kind, submit, job_dir, loop_end):
    """A loop job whose cycle 1 succeeded but could not submit cycle 2."""
    sim.pause("start")
    first = submit(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat",
        "job-type loop",
        f"loop-end {loop_end}",
        "archive-mode always",
    )
    sim.fail(_submit_command(kind), times=100)
    sim.resume("start")
    sim.wait_for(first, "F")
    sim.clear_failures(_submit_command(kind))
    assert (job_dir / "storage" / "job0002.dat").is_file()
    return first


def test_loop_job_whose_archive_has_the_next_cycle(sim, kind, submit, job_dir):
    _loop_job_whose_resubmission_failed(sim, kind, submit, job_dir, loop_end=3)
    respawner = Respawner(job_dir / "job+0001.qqinfo")

    assert respawner.get_next_cycle_in_archive() == 2
    assert respawner.can_continue()
    with pytest.raises(QQError, match="Choose whether to continue"):
        respawner.respawn()
    with pytest.raises(QQError, match="Cannot both continue"):
        respawner.respawn(force_continue=True, force_rerun=True)
    assert len(sim.jobs()) == 1


def test_loop_job_continues_with_the_next_cycle(sim, kind, submit, job_dir):
    _loop_job_whose_resubmission_failed(sim, kind, submit, job_dir, loop_end=3)

    job_id = Respawner(job_dir / "job+0001.qqinfo").respawn(force_continue=True)

    assert sim.job(job_id).name == "job+0002.sh"
    # the runtime files of cycle 1 are archived like after a normal cycle
    assert "storage/job0001.qqinfo" in files(job_dir)


def test_loop_job_reruns_the_cycle(sim, kind, submit, job_dir):
    _loop_job_whose_resubmission_failed(sim, kind, submit, job_dir, loop_end=3)

    job_id = Respawner(job_dir / "job+0001.qqinfo").respawn(force_rerun=True)

    assert sim.job(job_id).name == "job+0001.sh"


def test_last_cycle_cannot_continue(sim, submit, job_dir):
    job_id = submit(
        job_dir,
        "echo next > $QQ_ARCHIVE_NEXT.dat\nexit 1",
        "job-type loop",
        "loop-end 1",
        "archive-mode always",
    )
    sim.wait_for(job_id, "F")
    respawner = Respawner(job_dir / "job+0001.qqinfo")

    assert respawner.get_next_cycle_in_archive() == 2
    assert not respawner.can_continue()
    with pytest.raises(QQError, match="The last cycle of the loop job is '1'"):
        respawner.respawn(force_continue=True)


def test_archive_of_another_cycle(sim, submit, job_dir):
    sim.wait_for(submit(job_dir, "exit 1", "job-type loop", "loop-end 5"), "F")
    (job_dir / "storage").mkdir(exist_ok=True)
    (job_dir / "storage" / "job0004.dat").write_text("")

    with pytest.raises(QQError, match="should continue from cycle '4'"):
        Respawner(job_dir / "job+0001.qqinfo").get_next_cycle_in_archive()
