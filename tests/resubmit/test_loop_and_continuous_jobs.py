# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import files, info, job_env, submitted_id, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.core.config import CFG
from qq_lib.properties.job_type import JobType
from qq_lib.properties.states import NaiveState

# a loop job script: reads the file prepared for this cycle and prepares the next one
LOOP_BODY = """\
env -0 > env_$QQ_LOOP_CURRENT.txt
ls > ls_$QQ_LOOP_CURRENT.txt
echo "cycle $QQ_LOOP_CURRENT" > $QQ_ARCHIVE_NEXT.dat
"""

# a continuous job script: records its runs in a file of the input directory and
# prints all of them (the files grow with every run: rsync, which transfers the files
# back, skips a file whose size did not change if it was modified within the same second)
CONTINUOUS_BODY = """\
echo "run $(( $(cat runs.txt 2>/dev/null | wc -l) + 1 ))" >> runs.txt
n=$(wc -l < runs.txt)
cat runs.txt
"""


@pytest.fixture
def qqsim_cluster(request):
    """The default PBS cluster, or the cluster given as an indirect parameter."""
    return getattr(request, "param", None) or default_pbs_cluster()


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _loop_script(job_dir, *directives, body=LOOP_BODY):
    return write_script(
        job_dir, body, "queue cpu", "ncpus 1", "job-type loop", *directives
    )


def test_loop_job_runs_all_cycles(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 3")

    first = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_until_idle()

    jobs = sim.jobs()
    assert [j.name for j in jobs] == ["job+0001.sh", "job+0002.sh", "job+0003.sh"]
    assert [j.exit_status for j in jobs] == [0, 0, 0]
    # each cycle waits for the previous one
    assert jobs[0].id == first
    assert [j.depend for j in jobs[1:]] == [
        [("afterok", [jobs[0].id])],
        [("afterok", [jobs[1].id])],
    ]
    # the files of each cycle are archived; the runtime files of the last cycle stay
    assert files(job_dir) >= {
        "storage/job0002.dat",
        "storage/job0003.dat",
        "storage/job0004.dat",
        "storage/job0001.out",
        "storage/job0001.qqinfo",
        "storage/job0002.qqout",
        "job+0003.qqinfo",
        "job+0003.out",
    }
    assert not list(job_dir.glob("job+0001.*"))
    assert not list(job_dir.glob("*.dat"))
    job_info = info(job_dir, "job+0003").info
    assert job_info.job_state == NaiveState.FINISHED
    assert job_info.loop_info is not None
    assert job_info.loop_info.current == 3
    assert (
        "This was the final cycle of the loop job"
        in (job_dir / "job+0003.qqout").read_text()
    )


def test_each_cycle_gets_the_files_of_its_cycle(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 3")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    listings = [(job_dir / f"ls_{c}.txt").read_text().split() for c in (1, 2, 3)]
    assert "job0002.dat" not in listings[0]
    assert "job0002.dat" in listings[1]
    assert "job0003.dat" not in listings[1]
    assert "job0003.dat" in listings[2]
    assert all("storage" not in listing for listing in listings)


def test_loop_job_environment(sim, qq, job_dir):
    _loop_script(job_dir, "loop-start 2", "loop-end 3", "archive-format md%03d")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    env = job_env(job_dir / "env_3.txt")
    assert env["QQ_LOOP_CURRENT"] == "3"
    assert env["QQ_LOOP_NEXT"] == "4"
    assert (env["QQ_LOOP_START"], env["QQ_LOOP_END"]) == ("2", "3")
    assert env["QQ_ARCHIVE_FORMAT"] == "md%03d"
    assert (env["QQ_ARCHIVE_CURRENT"], env["QQ_ARCHIVE_NEXT"]) == ("md003", "md004")
    assert env["QQ_NO_RESUBMIT"] == str(CFG.exit_codes.qq_run_no_resubmit)
    assert [j.name for j in sim.jobs()] == ["job+0002.sh", "job+0003.sh"]
    assert (job_dir / "storage" / "md004.dat").is_file()


def test_loop_job_with_a_custom_archive(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2")

    qq("submit", "--archive", "data", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert (job_dir / "data" / "job0003.dat").is_file()
    assert not (job_dir / "storage").exists()


@pytest.mark.parametrize("source", ["directive", "option"])
def test_archive_format_that_is_not_a_printf_pattern_is_refused(
    sim, qq, job_dir, source
):
    if source == "directive":
        _loop_script(job_dir, "loop-end 2", "archive-format md")
        args = []
    else:
        _loop_script(job_dir, "loop-end 2")
        args = ["--archive-format", "md"]

    result = qq("submit", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Archive format 'md' is not a printf-style pattern", "ERROR")
    assert sim.jobs() == []
    assert not list(job_dir.glob("*.qqinfo"))


def test_loop_job_can_stop_early(sim, qq, job_dir):
    _loop_script(
        job_dir,
        "loop-end 5",
        body=LOOP_BODY + '[ "$QQ_LOOP_CURRENT" = 2 ] && exit $QQ_NO_RESUBMIT\nexit 0',
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    job_info = info(job_dir, "job+0002").info
    assert job_info.job_state == NaiveState.FINISHED
    assert job_info.job_exit_code == 0
    assert (job_dir / "storage" / "job0003.dat").is_file()
    assert (
        "indicating that the next cycle of the job should not be submitted"
        in (job_dir / "job+0002.qqout").read_text()
    )


@pytest.mark.parametrize(
    ("archive_mode", "archived"), [(None, False), ("always", True), ("failure", True)]
)
def test_failed_cycle_ends_the_loop(sim, qq, job_dir, archive_mode, archived):
    _loop_script(
        job_dir,
        "loop-end 5",
        *([f"archive-mode {archive_mode}"] if archive_mode else []),
        body=LOOP_BODY + '[ "$QQ_LOOP_CURRENT" = 2 ] && exit 4\nexit 0',
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    job_info = info(job_dir, "job+0002").info
    assert job_info.job_state == NaiveState.FAILED
    assert job_info.job_exit_code == 4
    assert (job_dir / "storage" / "job0003.dat").exists() == archived
    # no file is prepared for a cycle that will not run
    assert not (job_dir / "storage" / "job0003.init").exists()


def test_cycle_without_a_file_for_the_next_cycle_gets_an_init_file(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2", body="ls > ls_$QQ_LOOP_CURRENT.txt")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert info(job_dir, "job+0002").info.job_state == NaiveState.FINISHED
    assert "job0002.init" in (job_dir / "ls_2.txt").read_text().split()


def test_selections_apply_to_the_archive(sim, qq, job_dir):
    storage = job_dir / "storage"
    storage.mkdir(parents=True)
    (storage / "job0001.excluded").write_text("")
    (storage / "job0001.ignored").write_text("")
    (storage / "shared.txt").write_text("")
    _loop_script(
        job_dir,
        "loop-end 2",
        "exclude storage/job0001.excluded",
        "include storage/shared.txt",
        "ignore storage/job0002.ignored",
        body=LOOP_BODY + "touch $QQ_ARCHIVE_NEXT.ignored $QQ_ARCHIVE_NEXT.excluded",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    first = (job_dir / "ls_1.txt").read_text().split()
    assert "job0001.excluded" not in first
    assert "job0001.ignored" in first
    assert "shared.txt" in first
    assert "shared.txt" in (job_dir / "ls_2.txt").read_text().split()
    # an excluded file is still archived, an ignored one is not
    assert (storage / "job0002.excluded").is_file()
    assert not (storage / "job0002.ignored").exists()
    assert (job_dir / "job0002.ignored").is_file()


def test_finished_loop_job_can_be_extended(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    result = qq("submit", "--loop-end", "3", "--loop-start", "3", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert result.exit_code == 0
    assert [j.name for j in sim.jobs()] == ["job+0001.sh", "job+0002.sh", "job+0003.sh"]
    assert info(job_dir, "job+0003").info.job_state == NaiveState.FINISHED
    # the runtime files of the last cycle were archived by the extension
    assert (job_dir / "storage" / "job0002.qqinfo").is_file()
    assert "job0003.dat" in (job_dir / "ls_3.txt").read_text().split()


def test_loop_job_that_has_not_finished_cannot_be_extended(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2")
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)

    result = qq("submit", "--loop-end", "4", "--loop-start", "2", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Detected qq runtime files in the submission directory")
    assert len(sim.jobs()) == 1


def test_failed_resubmission_fails_the_cycle(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 3")
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)

    sim.fail("qsub", times=100)
    sim.resume("start")
    sim.wait_until_idle()

    job_info = info(job_dir, "job+0001").info
    assert len(sim.jobs()) == 1
    qq_out = (job_dir / "job+0001.qqout").read_text()
    assert "Could not resubmit the job" in qq_out
    assert job_info.job_state == NaiveState.FAILED
    # the results of the cycle are not lost
    assert (job_dir / "storage" / "job0002.dat").is_file()


def test_resubmission_falls_back_to_the_next_host(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2")
    sim.set_host_reachable("frontend.qqsim", False)

    qq("submit", "--resubmit-from", "frontend.qqsim,input", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    qq_out = (job_dir / "storage" / "job0001.qqout").read_text()
    assert "Failed resubmission from host 'frontend.qqsim'" in qq_out
    hosts = [argv[-2] for argv in sim.calls("ssh") if argv[-1].startswith("qsub")]
    assert hosts[0] == "frontend.qqsim"
    assert hosts[-1] == info(job_dir, "job+0002").info.input_machine


def test_continuous_job_runs_until_it_stops_itself(sim, qq, job_dir):
    write_script(
        job_dir,
        CONTINUOUS_BODY + "[ $n -ge 3 ] && exit $QQ_NO_RESUBMIT\nexit 0",
        "queue cpu",
        "ncpus 1",
        "job-type continuous",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    jobs = sim.jobs()
    assert [j.name for j in jobs] == ["job.sh"] * 3
    assert (job_dir / "runs.txt").read_text() == "run 1\nrun 2\nrun 3\n"
    # every run overwrites the runtime files of the previous one
    assert (job_dir / "job.out").read_text() == "run 1\nrun 2\nrun 3\n"
    job_info = info(job_dir).info
    assert job_info.job_type == JobType.CONTINUOUS
    assert job_info.job_id == jobs[-1].id
    assert job_info.job_state == NaiveState.FINISHED
    assert job_info.job_exit_code == 0


def test_failed_continuous_job_is_not_resubmitted(sim, qq, job_dir):
    write_script(
        job_dir,
        CONTINUOUS_BODY + "[ $n -ge 2 ] && exit 1\nexit 0",
        "queue cpu",
        "ncpus 1",
        "job-type continuous",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    assert info(job_dir).info.job_state == NaiveState.FAILED


def test_finished_continuous_job_can_be_extended(sim, qq, job_dir):
    write_script(
        job_dir,
        CONTINUOUS_BODY + "exit $QQ_NO_RESUBMIT",
        "queue cpu",
        "ncpus 1",
        "job-type continuous",
    )
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    result = qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert result.exit_code == 0
    assert (job_dir / "runs.txt").read_text() == "run 1\nrun 2\n"


@pytest.mark.parametrize(
    "qqsim_cluster", [default_slurm_cluster("slurm-it4i")], indirect=True
)
def test_loop_job_on_slurm_is_resubmitted_from_the_working_node(sim, qq, job_dir):
    write_script(
        job_dir,
        LOOP_BODY,
        "queue qcpu",
        "account proj-1",
        "ncpus 1",
        "job-type loop",
        "loop-end 2",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert [j.exit_status for j in sim.jobs()] == [0, 0]
    assert info(job_dir, "job+0002").info.job_state == NaiveState.FINISHED
    assert (job_dir / "storage" / "job0003.dat").is_file()


def test_failed_cycle_with_nothing_to_archive(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 3", "archive-mode always", body="exit 4")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert info(job_dir, "job+0001").info.job_state == NaiveState.FAILED
    assert not [p for p in (job_dir / "storage").iterdir() if "job0002" in p.name]


def test_directory_matching_the_archive_format_is_archived(sim, qq, job_dir):
    _loop_script(
        job_dir,
        "loop-end 2",
        body='ls > ls_$QQ_LOOP_CURRENT.txt\nmkdir "$QQ_ARCHIVE_NEXT.d"\necho x > "$QQ_ARCHIVE_NEXT.d/data"',
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    # the directory is moved to the archive and fetched by the next cycle
    assert "storage/job0002.d/data" in files(job_dir)
    assert "job0002.d" in (job_dir / "ls_2.txt").read_text().split()
    assert not (job_dir / "job0002.d").exists()


def test_runtime_files_in_the_archive_are_not_fetched(sim, qq, job_dir):
    # the archive still holds files of an earlier run of the loop job
    storage = job_dir / "storage"
    storage.mkdir(parents=True)
    for name in ("job0001.dat", "job0001.qqinfo", "job0001.qqout"):
        (storage / name).write_text("old")
    _loop_script(job_dir, "loop-end 1")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    listing = (job_dir / "ls_1.txt").read_text().split()
    assert "job0001.dat" in listing
    assert not {"job0001.qqinfo", "job0001.qqout"} & set(listing)


def test_cycle_submitted_from_another_machine_reaches_the_archive(sim, qq, job_dir):
    _loop_script(job_dir, "loop-end 2", "resubmit-from frontend.qqsim")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    # the second cycle was submitted from the frontend, which is its input machine
    assert sim.jobs()[1].submit_host == "frontend.qqsim"
    assert info(job_dir, "job+0002").info.input_machine == "frontend.qqsim"
    assert "job0002.dat" in (job_dir / "ls_2.txt").read_text().split()


def test_patterns_are_expanded_again_in_every_cycle(sim, qq, job_dir):
    _loop_script(
        job_dir,
        "loop-end 3",
        "exclude *.trr",
        body=LOOP_BODY + "echo big > big_$QQ_LOOP_CURRENT.trr",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    # files created by earlier cycles match the pattern too
    assert "big_1.trr" not in (job_dir / "ls_2.txt").read_text().split()
    third = (job_dir / "ls_3.txt").read_text().split()
    assert "big_1.trr" not in third
    assert "big_2.trr" not in third
    assert (job_dir / "big_3.trr").is_file()
