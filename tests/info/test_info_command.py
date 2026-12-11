# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from datetime import datetime, timedelta

import pytest
from qqjob import job_in_state, submitted_id, write_script
from qqsim import default_slurm_cluster

from qq_lib.core.config import CFG


@pytest.fixture
def qqsim_cluster(request):
    """The default PBS cluster, or the Slurm cluster given as an indirect parameter."""
    from qqsim import default_pbs_cluster

    return getattr(request, "param", None) or default_pbs_cluster()


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def _flatten(output: str) -> str:
    """
    The text of a panel as one line, without borders.

    The panel wraps long lines, for example a state message with a long host name,
    so messages are looked for in the flattened text.
    """
    return " ".join(output.replace("│", " ").split())


@pytest.mark.parametrize(
    ("state", "messages"),
    [
        ("queued", ["Job is queued", "In queue for 00:00:0"]),
        ("booting", ["Job is booting", "Preparing working directory on"]),
        # the node is this machine, whose long name may be wrapped in the panel
        ("running", ["Job is running", "Running for 00:00:0", "on '"]),
        ("finished", ["Job has finished", "Completed at", "Finished at:"]),
        ("failed", ["Job has failed", "[exit code: 3]", "Failed at:"]),
    ],
)
def test_info_shows_the_state_of_the_job(sim, qq, job_dir, state, messages):
    job_id = job_in_state(sim, qq, job_dir, state)

    result = qq("info", cwd=job_dir)

    assert result.exit_code == 0
    assert f"JOB: {job_id}" in result.stdout
    for message in messages:
        assert message in _flatten(result.stdout)
    if state == "running":
        sim.open_barrier("job")


def test_info_shows_the_job_and_its_resources(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu", "ncpus 2", "mem 3gb", "walltime 5h")
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)

    output = qq("info", cwd=job_dir).stdout

    for row in [
        "Job name:  job.sh",
        "Job type:  standard",
        "Submission queue:  cpu",
        "ncpus:  2",
        "mem:  3gb",
        "walltime:  5:00:00",
        "Submitted at:",
    ]:
        assert row in output


def test_held_job(sim, qq, tmp_path):
    first = job_in_state(sim, qq, tmp_path / "first", "running")
    write_script(tmp_path / "second", "", "queue cpu", "ncpus 1")
    qq("submit", "--depend", f"afterok={first}", "job.sh", cwd=tmp_path / "second")

    output = qq("info", cwd=tmp_path / "second").stdout

    assert "Job is held" in output
    sim.open_barrier("first")


def test_queued_job_with_an_estimated_start(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "queued")
    sim.set_estimate(job_id, datetime.now() + timedelta(hours=2, minutes=1), ["node2"])

    output = qq("info", cwd=job_dir).stdout

    assert "Planned start within 02:0" in output
    assert "on 'node2'" in output


def test_job_running_on_several_nodes(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "running", "nnodes 2", "ncpus 2")

    output = qq("info", cwd=job_dir).stdout

    assert "and 1 other node" in _flatten(output)
    sim.open_barrier("job")


def test_killed_job(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued")
    qq("kill", "-y", cwd=job_dir)

    output = qq("info", cwd=job_dir).stdout

    assert "Job has been killed" in output
    assert "Killed at" in output


def test_job_that_disappeared_from_the_batch_system(sim, qq, job_dir):
    job_id = job_in_state(sim, qq, job_dir, "queued")
    sim.set_history_duration(0)
    sim.command("qdel", [job_id], job_dir)

    output = qq("info", cwd=job_dir).stdout

    assert "Job is in an inconsistent state" in output


def test_job_whose_batch_system_does_not_respond(sim, qq, job_dir):
    job_in_state(sim, qq, job_dir, "queued")
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("info", cwd=job_dir)

    assert result.exit_code == 0
    assert "Job is in an unknown state" in result.stdout


def test_loop_job(sim, qq, job_dir):
    write_script(
        job_dir,
        "",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        "loop-start 2",
        "loop-end 5",
    )
    sim.pause("start")
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))

    full = qq("info", cwd=job_dir).stdout
    brief = qq("info", "--brief", cwd=job_dir).stdout

    assert "Job type:  loop [2/5]" in full
    # the directory is shown relative to the current one
    assert brief.split() == [job_id, "queued", "[2/5]", "[.]"]


@pytest.mark.parametrize("option", ["--brief", "-b", "--short"])
def test_brief_info(sim, qq, job_dir, option):
    job_id = job_in_state(sim, qq, job_dir, "finished")

    result = qq("info", option, "-d", "job", cwd=job_dir.parent)

    assert result.stdout.split() == [job_id, "finished", "[job]"]


def test_jobs_found_by_id_directory_and_user(sim, qq, tmp_path):
    a = job_in_state(sim, qq, tmp_path / "a", "finished")
    b = job_in_state(sim, qq, tmp_path / "nested" / "b", "failed")
    c = job_in_state(sim, qq, tmp_path / "c", "queued")

    def brief(*args):
        result = qq("info", "--brief", *args, cwd=tmp_path)
        assert result.exit_code == 0
        return [line.split()[0] for line in result.stdout.splitlines() if line]

    assert brief(a) == [a]
    assert brief("-d", "a", "-d", "c") == [a, c]
    assert brief("-d", "*") == [a, c]
    assert brief("-d", ".", "-r") == [a, c, b]
    # unfinished jobs of the user
    assert brief("--all") == [c]


def test_info_about_a_job_on_another_server(sim, qq, tmp_path):
    write_script(tmp_path / "job", "", "queue default", "ncpus 1")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-s", "second", "job.sh", cwd=tmp_path / "job"))

    result = qq("info", "--brief", "--all", "-s", "second", cwd=tmp_path)

    assert result.stdout.split()[0] == job_id


@pytest.mark.parametrize(
    ("args", "message"),
    [
        ([], "No qq job info file found"),
        (["99.pbs1.qqsim"], "Job '99.pbs1.qqsim' does not exist"),
        (["--all"], "No jobs found"),
    ],
)
def test_no_job_to_show(sim, qq, tmp_path, args, message):
    _ = sim
    result = qq("info", *args, cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")


def test_job_that_is_not_a_qq_job(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    (job_dir / "plain.sh").write_text("#!/bin/bash\n")
    sim.pause("start")
    job_id = sim.command("qsub", ["-q", "cpu", "plain.sh"], job_dir).stdout.strip()

    result = qq("info", job_id, cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(f"Job '{job_id}' is not a valid qq job", "ERROR")


def test_unreadable_info_file_is_reported_and_other_jobs_are_shown(sim, qq, tmp_path):
    good = job_in_state(sim, qq, tmp_path / "a", "finished")
    (tmp_path / "b").mkdir()
    (tmp_path / "b" / "job.qqinfo").write_text("not an info file")

    result = qq("info", "--brief", "-d", "a", "-d", "b", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.stdout.split()[0] == good
    assert any(line.startswith("ERROR") for line in result.log)


@pytest.mark.parametrize("qqsim_cluster", [default_slurm_cluster()], indirect=True)
def test_steps_of_a_slurm_job(sim, qq, job_dir):
    write_script(
        job_dir, "qqsim-barrier job", "queue qcpu", "account proj-1", "ncpus 1"
    )
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("job")
    start = datetime.now().replace(microsecond=0)
    sim.add_step(job_id, "0", "COMPLETED", start, start + timedelta(minutes=1))
    sim.add_step(job_id, "1", "RUNNING", start + timedelta(minutes=1))
    # srun waits for resources, so the step has not started yet
    sim.add_step(job_id, "2", "PENDING", None)

    result = qq("info", cwd=job_dir)

    assert "STEPS" in result.stdout
    assert "Job is running" in result.stdout
    steps = [row[0] for row in result.rows() if row[0] in {"0", "1", "2"}]
    assert steps == ["0", "1"]
    sim.open_barrier("job")


def test_short_option_s_is_not_brief(qq, tmp_path):
    result = qq("info", "-s", cwd=tmp_path)

    assert result.exit_code == 2
    assert "'-s' now means '--server', not '--short'" in result.stderr
