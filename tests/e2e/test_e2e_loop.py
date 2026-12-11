# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Loop jobs: cycles, the archive, extending a loop job, stopping it early, and what
happens to the files of a cycle that fails or is killed under each combination of
transfer and archive modes.
"""

import shutil

import pytest
from qqjob import work_dir

pytestmark = pytest.mark.e2e

# a cycle reads what the previous cycle archived for it and prepares the next cycle
# (every cycle writes new files: see BUG-012 for files overwritten within a second)
CYCLE = """\
[ -f "$QQ_ARCHIVE_CURRENT.dat" ] && cat "$QQ_ARCHIVE_CURRENT.dat" > "from_archive$QQ_LOOP_CURRENT.txt"
echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"
echo "$QQ_LOOP_CURRENT" > "out$QQ_LOOP_CURRENT.txt"
"""


def _names(directory) -> set[str]:
    return {p.name for p in directory.iterdir()} if directory.exists() else set()


def test_loop_job_runs_all_cycles(sim, qq, script, job_dir):
    script(job_dir, CYCLE, "job-type loop", "loop-end 3")

    first = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_until_idle()

    assert [job.name for job in sim.jobs()] == [
        "job+0001.sh",
        "job+0002.sh",
        "job+0003.sh",
    ]
    info = qq("info", "--brief", cwd=job_dir)
    assert first not in info.states()
    assert list(info.states().values()) == ["finished"]
    assert info.says("[3/3]")
    # each cycle archived the file for the next cycle, and the next cycle got it
    assert (job_dir / "from_archive3.txt").read_text() == "2\n"
    assert (job_dir / "from_archive2.txt").read_text() == "1\n"
    assert {"out1.txt", "out2.txt", "out3.txt"} <= _names(job_dir)
    assert {"job0002.dat", "job0003.dat", "job0004.dat"} <= _names(job_dir / "storage")
    # the runtime files of the earlier cycles are archived, those of the last one are not
    for cycle in ("job0001", "job0002"):
        assert {f"{cycle}.qqinfo", f"{cycle}.out", f"{cycle}.err"} <= _names(
            job_dir / "storage"
        )
    assert "job+0003.qqinfo" in _names(job_dir)
    # nothing matching the archive format is left in the input directory
    assert not [name for name in _names(job_dir) if name.startswith("job0")]


def test_loop_job_is_extended(sim, qq, script, job_dir):
    script(job_dir, CYCLE, "job-type loop", "loop-end 2")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    extended = qq("submit", "job.sh", "--loop-end", "4", cwd=job_dir)
    sim.wait_until_idle()

    assert extended.exit_code == 0
    assert [job.name for job in sim.jobs()][2:] == ["job+0003.sh", "job+0004.sh"]
    assert (job_dir / "from_archive4.txt").read_text() == "3\n"
    # the runtime files of cycle 2 are archived once cycle 3 starts
    assert "job0002.qqinfo" in _names(job_dir / "storage")
    assert qq("info", "--brief", cwd=job_dir).says("[4/4]")


def test_finished_loop_job_is_not_submitted_again_without_extending_it(
    sim, qq, script, job_dir
):
    script(job_dir, CYCLE, "job-type loop", "loop-end 1")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    again = qq("submit", "job.sh", cwd=job_dir)

    assert again.exit_code == 91
    assert again.says("Current cycle number (2) cannot be higher than 'loop-end' (1)")
    assert len(sim.jobs()) == 1


def test_loop_job_stops_itself(sim, qq, script, job_dir):
    script(
        job_dir,
        CYCLE + '[ "$QQ_LOOP_CURRENT" = 2 ] && exit "$QQ_NO_RESUBMIT"\nexit 0',
        "job-type loop",
        "loop-end 5",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    info = qq("info", "--brief", cwd=job_dir)
    assert list(info.states().values()) == ["finished"]
    assert info.says("[2/5]")
    # the cycle that stopped the loop finished normally
    assert (job_dir / "out2.txt").read_text() == "2\n"
    assert "job0003.dat" in _names(job_dir / "storage")


def test_loop_job_with_its_own_start_archive_and_format(sim, qq, script, job_dir):
    script(job_dir, CYCLE)

    qq(
        "submit",
        "job.sh",
        "--job-type",
        "loop",
        "--loop-start",
        "3",
        "--loop-end",
        "4",
        "--archive",
        "results",
        "--archive-format",
        "md%03d",
        cwd=job_dir,
    )
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    assert {"md004.dat", "md005.dat", "md003.qqinfo"} <= _names(job_dir / "results")
    assert not (job_dir / "storage").exists()
    assert (job_dir / "from_archive4.txt").read_text() == "3\n"


# cycle 2 writes the file for cycle 3 and an output file, then fails or is killed
FAILING_CYCLE = """\
echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"
echo "$QQ_LOOP_CURRENT" > "out$QQ_LOOP_CURRENT.txt"
[ "$QQ_LOOP_CURRENT" = 2 ] || exit 0
[ -f "$QQ_INPUT_DIR/../failed" ] && exit 0
touch "$QQ_INPUT_DIR/../failed"
"""


@pytest.mark.parametrize("killed", [False, True], ids=["failed", "killed"])
@pytest.mark.parametrize("archive_mode", ["success", "always"])
@pytest.mark.parametrize("transfer_mode", ["success", "always"])
def test_cycle_that_does_not_succeed(
    sim, qq, script, job_dir, transfer_mode, archive_mode, killed
):
    end = "qqsim-barrier job" if killed else "exit 3"
    script(job_dir, FAILING_CYCLE + end, "job-type loop", "loop-end 3")
    qq(
        "submit",
        "job.sh",
        "--transfer-mode",
        transfer_mode,
        "--archive-mode",
        archive_mode,
        cwd=job_dir,
    )
    if killed:
        sim.wait_for_barrier("job")
        qq("kill", "-y", cwd=job_dir)
    sim.wait_until_idle()
    work = work_dir(job_dir, "job+0002")
    # nothing happens to the files of a killed cycle, whatever the modes
    archived = not killed and archive_mode == "always"
    transferred = not killed and transfer_mode == "always"

    info = qq("info", "--brief", cwd=job_dir)
    assert list(info.states().values()) == ["killed" if killed else "failed"]
    assert info.says("[2/3]")
    assert len(sim.jobs()) == 2
    assert ("job0003.dat" in _names(job_dir / "storage")) == archived
    # archived files are moved to the archive before the rest is transferred
    assert ("job0003.dat" in _names(job_dir)) == (transferred and not archived)
    assert ("out2.txt" in _names(job_dir)) == transferred
    assert work.exists() != transferred

    # the archive decides whether the job continues with cycle 3 or reruns cycle 2
    if archived:
        refused = qq("respawn", cwd=job_dir)
        assert refused.exit_code == 91
        assert refused.says("Cannot ask how to respawn the job without a terminal")
        respawned = qq("respawn", "--force-continue", cwd=job_dir)
    else:
        respawned = qq("respawn", cwd=job_dir)
    assert respawned.exit_code == 0
    sim.open_barrier("job")
    sim.wait_until_idle()

    names = [job.name for job in sim.jobs()]
    expected = ["job+0003.sh"] if archived else ["job+0002.sh", "job+0003.sh"]
    assert names[2:] == expected
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]
    assert (job_dir / "out3.txt").read_text() == "3\n"


def test_files_of_a_failed_cycle_are_archived_by_hand(sim, qq, script, job_dir):
    script(job_dir, FAILING_CYCLE + "exit 3", "job-type loop", "loop-end 3")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    # keep the results of the failed cycle as if it had succeeded, then go on
    synced = qq("sync", "--archive", cwd=job_dir)
    respawned = qq("respawn", "--force-continue", cwd=job_dir)
    sim.wait_until_idle()

    assert synced.exit_code == 0
    assert (job_dir / "out2.txt").read_text() == "2\n"
    assert "job0003.dat" in _names(job_dir / "storage")
    assert respawned.exit_code == 0
    assert [job.name for job in sim.jobs()] == [
        "job+0001.sh",
        "job+0002.sh",
        "job+0003.sh",
    ]
    # the runtime files of the failed cycle are archived like those of a finished one
    assert "job0002.qqinfo" in _names(job_dir / "storage")
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_archiving_by_hand_is_not_retried(sim, qq, script, job_dir):
    script(job_dir, FAILING_CYCLE + "exit 3", "job-type loop", "loop-end 3")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()
    # a directory in the way of an archived file makes copying to the archive fail
    obstacle = job_dir / "storage" / "job0003.dat"
    obstacle.mkdir()
    (obstacle / "keep").touch()

    # qq sync is interactive: it does not wait and try again, the user does
    failed = qq("sync", "--archive", cwd=job_dir)
    (obstacle / "keep").unlink()
    obstacle.rmdir()
    synced = qq("sync", "--archive", cwd=job_dir)

    assert failed.exit_code == 91
    assert failed.says("Could not rsync files")
    assert not failed.says("Attempting again")
    assert not failed.says("This was attempt")
    assert synced.exit_code == 0
    assert (job_dir / "out2.txt").read_text() == "2\n"
    assert "job0003.dat" in _names(job_dir / "storage")


def test_respawning_is_not_retried(sim, qq, script, job_dir):
    script(job_dir, FAILING_CYCLE + "exit 3", "job-type loop", "loop-end 3")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()
    # the results of the failed cycle are kept, so the job can continue with the next cycle
    assert qq("sync", "--archive", cwd=job_dir).exit_code == 0
    # the runtime files of the failed cycle cannot be moved to the archive:
    # neither on shared storage, where a directory is in the way, nor over ssh (PBS)
    obstacle = job_dir / "storage" / "job0002.qqinfo"
    obstacle.mkdir()
    (obstacle / "job+0002.qqinfo").touch()
    sim.fail("ssh", times=100, stderr="connection lost")

    # qq respawn is interactive: it does not wait and try again, the user does
    failed = qq("respawn", "--force-continue", cwd=job_dir)
    sim.clear_failures("ssh")
    shutil.rmtree(obstacle)
    respawned = qq("respawn", "--force-continue", cwd=job_dir)
    sim.wait_until_idle()

    assert failed.exit_code == 91
    assert failed.says("Could not move")
    assert not failed.says("Attempting again")
    assert not failed.says("This was attempt")
    assert respawned.exit_code == 0
    assert "job0002.qqinfo" in _names(job_dir / "storage")
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_loop_job_in_the_input_directory(sim, qq, script, job_dir):
    script(job_dir, CYCLE, "job-type loop", "loop-end 2", "work-dir input_dir")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    # the files are archived from the input directory itself
    assert {"job0002.dat", "job0003.dat", "job0001.qqinfo"} <= _names(
        job_dir / "storage"
    )
    assert (job_dir / "from_archive2.txt").read_text() == "1\n"
    assert not [name for name in _names(job_dir) if name.startswith("job0")]
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_loop_job_with_a_custom_name_runs_all_cycles(sim, qq, script, job_dir):
    script(job_dir, CYCLE, "job-type loop", "loop-end 3", "name equil")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert [job.name for job in sim.jobs()] == [
        "equil+0001",
        "equil+0002",
        "equil+0003",
    ]
    info = qq("info", "--brief", cwd=job_dir)
    assert list(info.states().values()) == ["finished"]
    assert info.says("[3/3]")
    assert (job_dir / "from_archive3.txt").read_text() == "2\n"
    # the runtime files of the earlier cycles are archived, those of the last one are not
    for cycle in ("job0001", "job0002"):
        assert {f"{cycle}.qqinfo", f"{cycle}.out", f"{cycle}.err"} <= _names(
            job_dir / "storage"
        )
    assert "equil+0003.qqinfo" in _names(job_dir)
    assert not [
        name
        for name in _names(job_dir)
        if name.startswith(("equil+0001", "equil+0002"))
    ]
