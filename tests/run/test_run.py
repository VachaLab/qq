# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import getpass
import socket
from pathlib import Path

import pytest
import yaml
from qqjob import files, info, job_env, submitted_id, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

import qq_lib
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.core.config import CFG
from qq_lib.properties.states import NaiveState

WORKER = "echo out; echo err >&2; cat input.txt > copy.txt; echo result > result.txt"


@pytest.fixture
def qqsim_cluster(request):
    """The default PBS cluster, or a Slurm cluster of the kind given as an indirect parameter."""
    if kind := getattr(request, "param", None):
        return default_slurm_cluster(kind)
    return default_pbs_cluster()


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    (directory / "input.txt").write_text("input")
    return directory


def _run(sim, qq, job_dir, *args, timeout=10):
    """Submit job.sh from `job_dir`, wait for the job to complete and return its info."""
    result = qq("submit", "-q", "cpu", *args, "job.sh", cwd=job_dir)
    job_id = submitted_id(result)
    sim.wait_for(job_id, "F", timeout=timeout)
    return info(job_dir).info


def test_successful_job_on_scratch(sim, qq, job_dir):
    write_script(job_dir, f"{WORKER}\nls -a > listing.txt")

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_state == NaiveState.FINISHED
    assert job_info.job_exit_code == 0
    assert job_info.start_time is not None
    assert job_info.completion_time is not None
    # qq run records the machine it runs on; in the simulator, that is this machine
    assert job_info.main_node == socket.getfqdn()
    assert job_info.all_nodes == ["node1.qqsim"]
    # the results are transferred back and the working directory is removed
    assert (job_dir / "copy.txt").read_text() == "input"
    assert (job_dir / "result.txt").read_text() == "result\n"
    assert (job_dir / "job.out").read_text() == "out\n"
    assert (job_dir / "job.err").read_text() == "err\n"
    qqout = (job_dir / "job.qqout").read_text()
    assert "Job completed with an exit code of 0" in qqout
    # qq runs from its source code in the tests
    assert f"Running with qq from '{Path(qq_lib.__file__).parent}'." in qqout
    assert job_info.work_dir is not None
    assert job_info.work_dir != job_dir
    assert not job_info.work_dir.exists()
    # the qq info and output files are not copied to the working directory
    listing = (job_dir / "listing.txt").read_text().split()
    assert "input.txt" in listing
    assert "job.qqinfo" not in listing
    assert "job.qqout" not in listing


def test_failed_job_keeps_its_working_directory(sim, qq, job_dir):
    write_script(job_dir, f"{WORKER}\nexit 3")

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_state == NaiveState.FAILED
    assert job_info.job_exit_code == 3
    assert sim.jobs()[0].exit_status == 3
    # only the runtime files are copied back
    assert files(job_dir) == {
        "input.txt",
        "job.sh",
        "job.qqinfo",
        "job.qqout",
        "job.out",
        "job.err",
    }
    assert (job_dir / "job.err").read_text() == "err\n"
    assert job_info.work_dir is not None
    assert (job_info.work_dir / "result.txt").is_file()


@pytest.mark.parametrize(
    ("mode", "exit_code", "transferred"),
    [
        ("success", 0, True),
        ("success", 1, False),
        ("failure", 1, True),
        ("failure", 0, False),
        ("always", 0, True),
        ("always", 5, True),
        ("never", 0, False),
        ("never", 5, False),
        ("3", 3, True),
        ("3", 0, False),
        ("success,3:4", 4, True),
        ("1 2", 3, False),
    ],
)
def test_transfer_modes(sim, qq, job_dir, mode, exit_code, transferred):
    write_script(job_dir, f"{WORKER}\nexit {exit_code}")

    job_info = _run(sim, qq, job_dir, "--transfer-mode", mode)

    assert job_info.job_exit_code == exit_code
    assert (job_dir / "result.txt").exists() == transferred
    assert job_info.work_dir is not None
    assert job_info.work_dir.exists() != transferred
    assert (job_dir / "job.out").read_text() == "out\n"


def test_job_in_the_input_directory(sim, qq, job_dir):
    write_script(job_dir, f"{WORKER}\npwd > pwd.txt\nexit 2", "work-dir input_dir")

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_state == NaiveState.FAILED
    assert job_info.work_dir == job_dir
    assert (job_dir / "pwd.txt").read_text().strip() == str(job_dir)
    # nothing is copied, so the results are there even though the job failed
    assert (job_dir / "result.txt").is_file()
    assert not (sim.root / "scratch").exists() or not any(
        (sim.root / "scratch").rglob("result.txt")
    )


def test_excluded_included_and_ignored_files(sim, qq, job_dir, tmp_path):
    (job_dir / "excluded.txt").write_text("input")
    (job_dir / "ignored.txt").write_text("input")
    (job_dir / "inside.txt").write_text("input")
    (tmp_path / "outside.txt").write_text("outside")
    write_script(
        job_dir,
        "ls > listing.txt\n"
        "for f in excluded ignored inside outside; do echo changed > $f.txt; done",
        "exclude excluded.txt",
        "include ../outside.txt,inside.txt",
        "ignore ignored.txt",
    )

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_state == NaiveState.FINISHED
    listing = (job_dir / "listing.txt").read_text().split()
    assert "excluded.txt" not in listing
    assert "ignored.txt" not in listing
    assert "inside.txt" in listing
    assert "outside.txt" in listing
    # excluded files created by the job are transferred back
    assert (job_dir / "excluded.txt").read_text() == "changed\n"
    # included and ignored files are not
    assert (job_dir / "inside.txt").read_text() == "input"
    assert (job_dir / "ignored.txt").read_text() == "input"
    assert not (job_dir / "outside.txt").exists()
    assert (tmp_path / "outside.txt").read_text() == "outside"


def test_interpreter_runs_the_script(sim, qq, job_dir):
    write_script(job_dir, "false\necho after > after.txt", "interpreter bash -e")

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_exit_code == 1
    assert job_info.work_dir is not None
    assert not (job_info.work_dir / "after.txt").exists()


def test_multi_node_job(sim, qq, job_dir):
    write_script(job_dir, "env -0 > env.txt", "nnodes 2", "ncpus 4", "mem 2gb")

    job_info = _run(sim, qq, job_dir)

    assert job_info.job_state == NaiveState.FINISHED
    assert sorted(job_info.all_nodes or []) == ["node1.qqsim", "node2.qqsim"]
    env = job_env(job_dir / "env.txt")
    assert (env["QQ_NNODES"], env["QQ_NCPUS"]) == ("2", "4")


def test_killed_job_keeps_its_working_directory(sim, qq, job_dir):
    write_script(job_dir, "echo started\nqqsim-barrier wait\necho never > never.txt")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")

    sim.command("qdel", [job_id], job_dir)
    sim.wait_for(job_id, "F")

    job_info = info(job_dir).info
    assert job_info.job_state == NaiveState.KILLED
    assert (job_dir / "job.out").read_text() == "started\n"
    assert not (job_dir / "never.txt").exists()
    assert job_info.work_dir is not None
    assert job_info.work_dir.exists()
    qq_out = (job_dir / "job.qqout").read_text()
    assert "Received SIGTERM" in qq_out


def test_job_exceeding_its_walltime_is_killed(sim, qq, job_dir):
    write_script(job_dir, "qqsim-barrier wait")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")

    sim.expire_walltime(job_id)
    sim.wait_for(job_id, "F")

    assert info(job_dir).info.job_state == NaiveState.KILLED


def test_nodes_are_assumed_when_the_batch_server_does_not_respond(sim, qq, job_dir):
    write_script(job_dir, "")
    sim.pause("exec")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "R")

    sim.set_server_reachable("pbs1.qqsim", False)
    sim.release(job_id, "exec")
    sim.wait_for_script(job_id)
    sim.wait_for(job_id, "F")

    job_info = info(job_dir).info
    assert job_info.job_state == NaiveState.FINISHED
    assert "Could not get the list of used nodes" in (job_dir / "job.qqout").read_text()


def _edit_info(job_dir, **changes):
    informer = info(job_dir)
    for name, value in changes.items():
        setattr(informer.info, name, value)
    informer.to_file(job_dir / "job.qqinfo")


def test_job_submitted_by_a_newer_qq_warns(sim, qq, job_dir):
    write_script(job_dir, "")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    _edit_info(job_dir, qq_version="999.0.0")

    sim.resume("start")
    sim.wait_for(job_id, "F")

    assert info(job_dir).info.job_state == NaiveState.FINISHED
    assert "it is run by an older version of qq" in (job_dir / "job.qqout").read_text()


@pytest.mark.parametrize(
    ("changes", "exit_code", "message"),
    [
        (
            {"job_id": "999.pbs1.qqsim"},
            CFG.exit_codes.qq_run_fatal,
            "does not correspond",
        ),
        (
            {"job_state": NaiveState.KILLED},
            CFG.exit_codes.qq_run_communication,
            "Job has been killed without informing qq run",
        ),
    ],
)
def test_job_with_an_unexpected_info_file_stops(
    sim, qq, job_dir, changes, exit_code, message
):
    write_script(job_dir, "echo ran > ran.txt")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    _edit_info(job_dir, **changes)

    sim.resume("start")
    job = sim.wait_for(job_id, "F")

    assert job.exit_status == exit_code
    # the info file is left as it was
    job_info = info(job_dir).info
    for name, value in changes.items():
        assert getattr(job_info, name) == value
    assert (
        "Failure state was NOT logged into the job info file"
        in (job_dir / "job.qqout").read_text()
    )
    assert message in (job_dir / "job.qqout").read_text()


def test_job_with_an_unreadable_info_file_stops(sim, qq, job_dir):
    write_script(job_dir, "")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    (job_dir / "job.qqinfo").unlink()

    sim.resume("start")

    assert sim.wait_for(job_id, "F").exit_status == CFG.exit_codes.qq_run_fatal
    assert "Unable to load valid qq info file" in (job_dir / "job.qqout").read_text()


@pytest.mark.usefixtures("sim")
def test_run_outside_of_a_job_is_refused(qq, job_dir):
    script = write_script(job_dir, "echo ran > ran.txt")

    result = qq("run", script, cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.not_qq_env
    assert result.logged("This script must be run as a qq job", "ERROR")
    assert not (job_dir / "ran.txt").exists()


@pytest.mark.parametrize("missing", ["QQ_INFO", "QQ_INPUT_MACHINE"])
def test_run_without_job_variables_fails(qq, job_dir, monkeypatch, missing):
    script = write_script(job_dir, "echo ran > ran.txt")
    monkeypatch.setenv("QQ_ENV_SET", "true")
    monkeypatch.setenv("QQ_INFO", str(job_dir / "job.qqinfo"))
    monkeypatch.setenv("QQ_INPUT_MACHINE", "localhost")
    monkeypatch.delenv(missing)

    result = qq("run", script, cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.qq_run_fatal
    assert result.logged(f"'{missing}' environment variable is not set")
    assert not (job_dir / "ran.txt").exists()


@pytest.mark.parametrize(
    ("qqsim_cluster", "queue", "work_dir"),
    [
        ("slurm-it4i", "qcpu", "scratch"),
        ("slurm-lumi", "small", "scratch"),
        ("slurm-lumi", "small", "flash"),
    ],
    indirect=["qqsim_cluster"],
)
def test_job_on_slurm_scratch(sim, qq, job_dir, qqsim_cluster, queue, work_dir):
    write_script(
        job_dir,
        f"{WORKER}\npwd > pwd.txt",
        "account proj-1",
        "ncpus 1",
        f"work-dir {work_dir}",
    )

    job_id = submitted_id(qq("submit", "-q", queue, "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")

    job_info = info(job_dir).info
    assert job_info.job_state == NaiveState.FINISHED
    if qqsim_cluster.kind == "slurm-it4i":
        project = Path(CFG.slurm_it4i_options.scratch_root) / "proj-1"
    else:
        project = Path(CFG.slurm_lumi_options.scratch_root) / work_dir / "proj-1"
    work = project / getpass.getuser() / "qq-jobs" / f"job_{job_id}"
    assert (job_dir / "pwd.txt").read_text().strip() == str(work)
    assert (job_dir / "copy.txt").read_text() == "input"
    assert not work.exists()


def test_script_that_ignores_sigterm_is_killed(sim, qq, job_dir):
    # e.g. a script that traps SIGTERM to write a checkpoint and does not exit
    write_script(job_dir, "trap '' TERM\nqqsim-barrier wait")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")

    qq("kill", "-y", cwd=job_dir)
    sim.wait_for(job_id, "F")

    assert info(job_dir).info.job_state == NaiveState.KILLED
    assert "Cleaning up: terminating subprocess" in (job_dir / "job.qqout").read_text()


def test_killed_job_whose_info_file_is_gone(sim, qq, job_dir):
    write_script(job_dir, "qqsim-barrier wait")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")
    (job_dir / "job.qqinfo").unlink()

    sim.expire_walltime(job_id)
    sim.wait_for(job_id, "F")

    assert "at JOB KILL" in (job_dir / "job.qqout").read_text()


@pytest.mark.parametrize(
    ("exit_code", "moment"), [(0, "JOB COMPLETION"), (3, "JOB FAILURE")]
)
def test_info_file_that_cannot_be_updated_at_the_end(
    sim, qq, job_dir, exit_code, moment
):
    write_script(job_dir, f"qqsim-barrier wait\nexit {exit_code}")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")
    (job_dir / "job.qqinfo").chmod(0o444)

    sim.open_barrier("wait")
    sim.wait_for(job_id, "F")

    assert (
        f"Could not update qqinfo file '{job_dir / 'job.qqinfo'}' at {moment}"
        in (job_dir / "job.qqout").read_text()
    )
    assert info(job_dir).info.job_state == NaiveState.RUNNING


def test_info_file_that_cannot_be_updated_at_the_start(sim, qq, job_dir):
    write_script(job_dir, "echo ran > ran.txt")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    (job_dir / "job.qqinfo").chmod(0o444)

    sim.resume("start")
    job = sim.wait_for(job_id, "F")

    assert job.exit_status != 0
    assert "at JOB START" in (job_dir / "job.qqout").read_text()
    assert not (job_dir / "ran.txt").exists()


def test_info_file_replaced_while_the_job_runs(sim, qq, job_dir):
    write_script(job_dir, "qqsim-barrier wait")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for_barrier("wait")
    _edit_info(job_dir, job_id="999.pbs1.qqsim")

    sim.open_barrier("wait")
    job = sim.wait_for(job_id, "F")

    assert job.exit_status != 0
    assert "does not correspond to job" in (job_dir / "job.qqout").read_text()


def test_output_file_that_cannot_be_written(sim, qq, job_dir):
    # a directory occupies the name of the standard output of the job
    (job_dir / "job.out").mkdir()
    write_script(job_dir, "echo ran > ran.txt")

    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    job = sim.wait_for(job_id, "F")

    assert job.exit_status != 0
    assert "Failed to execute script" in (job_dir / "job.qqout").read_text()


def test_nodes_of_a_job_on_several_nodes_are_required(sim, qq, job_dir):
    write_script(job_dir, "echo ran > ran.txt", "nnodes 2", "ncpus-per-node 1")
    sim.pause("exec")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "R")

    sim.set_server_reachable("pbs1.qqsim", False)
    sim.release(job_id, "exec")
    sim.wait_for_script(job_id)
    sim.wait_for(job_id, "F")

    assert (
        "Could not get the list of used nodes from the batch server"
        in (job_dir / "job.qqout").read_text()
    )
    assert not (job_dir / "ran.txt").exists()


def test_job_whose_batch_system_does_not_match_its_info_file(sim, qq, job_dir):
    write_script(job_dir, "echo ran > ran.txt")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    _edit_info(job_dir, batch_system=SlurmIT4I)

    sim.resume("start")
    job = sim.wait_for(job_id, "F")

    assert job.exit_status == CFG.exit_codes.qq_run_fatal
    assert "Batch system mismatch" in (job_dir / "job.qqout").read_text()


def test_version_that_cannot_be_compared_is_ignored(sim, qq, job_dir):
    write_script(job_dir, "")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    _edit_info(job_dir, qq_version="development")

    sim.resume("start")
    sim.wait_for(job_id, "F")

    assert info(job_dir).info.job_state == NaiveState.FINISHED


def test_run_without_a_job_id_fails(qq, job_dir, monkeypatch):
    script = write_script(job_dir, "echo ran > ran.txt")
    monkeypatch.setenv("QQ_ENV_SET", "true")
    monkeypatch.setenv("QQ_INFO", str(job_dir / "job.qqinfo"))
    monkeypatch.setenv("QQ_INPUT_MACHINE", "localhost")
    monkeypatch.setenv("QQ_BATCH_SYSTEM", "PBS")
    monkeypatch.delenv("PBS_JOBID", raising=False)

    result = qq("run", script, cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.qq_run_fatal
    assert result.logged("Job has no associated job id")
    assert not (job_dir / "ran.txt").exists()


@pytest.mark.parametrize(
    ("qqsim_cluster", "queue"),
    [(None, "cpu"), ("slurm-it4i", "qcpu")],
    indirect=["qqsim_cluster"],
)
def test_patterns_are_expanded_when_they_are_used(sim, qq, job_dir, tmp_path, queue):
    (job_dir / "big.trr").write_text("input")
    (tmp_path / "ff").mkdir()
    (tmp_path / "ff" / "lipid.itp").write_text("original")
    write_script(
        job_dir,
        "ls -a > listing.txt\n"
        "echo changed > lipid.itp\n"
        # a file appears in the source directory of the included files during the run
        f"echo new > {tmp_path}/ff/added.itp\n"
        # and the job creates its own file with the same name
        "echo mine > added.itp\n"
        "mkdir sub && echo tmp > sub/deep.tmp && echo tmp > top.tmp",
        "account proj-1",
        "ncpus 1",
        "exclude *.trr",
        "include ../ff/*.itp",
        "ignore **/*.tmp",
    )

    job_id = submitted_id(qq("submit", "-q", queue, "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")

    assert info(job_dir).info.job_state == NaiveState.FINISHED
    listing = (job_dir / "listing.txt").read_text().split()
    assert "big.trr" not in listing
    assert "lipid.itp" in listing
    # included files are not copied back
    assert not (job_dir / "lipid.itp").exists()
    assert (tmp_path / "ff" / "lipid.itp").read_text() == "original"
    # only the files that were actually included at the start are treated as included
    assert (job_dir / "added.itp").read_text() == "mine\n"
    # ignored patterns also match files created by the job
    assert not (job_dir / "top.tmp").exists()
    assert not (job_dir / "sub" / "deep.tmp").exists()


def test_info_file_with_expanded_paths_written_by_older_qq(sim, qq, job_dir):
    (job_dir / "a.dat").write_text("")
    (job_dir / "b.dat").write_text("")
    write_script(job_dir, "ls > listing.txt", "queue cpu", "exclude *.dat")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))

    # older versions of qq stored the paths matched at submission
    info_file = job_dir / "job.qqinfo"
    data = yaml.safe_load(info_file.read_text())
    data["excluded_files"] = [str(job_dir / "a.dat")]
    info_file.write_text(yaml.safe_dump(data))
    sim.resume("start")
    sim.wait_for(job_id, "F")

    listing = (job_dir / "listing.txt").read_text().split()
    assert "a.dat" not in listing
    assert "b.dat" in listing


@pytest.mark.parametrize("ignored", ["*.out,*.err", "job.out,job.err"])
def test_ignored_files_never_include_the_output_of_the_job(sim, qq, job_dir, ignored):
    write_script(job_dir, "echo output\necho error >&2\necho new > program.out")

    job_info = _run(sim, qq, job_dir, "--ignore", ignored)

    assert job_info.job_state == NaiveState.FINISHED
    assert (job_dir / "job.out").read_text() == "output\n"
    assert (job_dir / "job.err").read_text() == "error\n"


def test_selections_outside_the_input_directory(sim, qq, job_dir, tmp_path):
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "elsewhere" / "x.tmp").write_text("")
    (tmp_path / "elsewhere" / "x.trr").write_text("")
    write_script(job_dir, "echo new > x.tmp\necho new > y.tmp")

    job_info = _run(
        sim,
        qq,
        job_dir,
        "--exclude",
        "../elsewhere/*.trr",
        "--ignore",
        "../elsewhere/*.tmp",
    )

    assert job_info.job_state == NaiveState.FINISHED
    # an ignored file outside the input directory is matched by its name
    assert not (job_dir / "x.tmp").exists()
    assert (job_dir / "y.tmp").read_text() == "new\n"
