# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import os
import shutil
import signal
import socket
import subprocess
from dataclasses import replace

import pytest
from qqsim import SimError, Simulator, default_pbs_cluster


@pytest.fixture
def qqsim_cluster(request):
    cluster = default_pbs_cluster()
    if hasattr(request, "param"):
        cluster = replace(cluster, shared_roots=request.param["shared"])
    return cluster


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    script = directory / "ok.sh"
    script.write_text("#!/bin/bash\nexit 0\n")
    script.chmod(0o755)
    return directory


def test_batch_commands_resolve_only_to_the_simulator(sim):
    for command in ("qsub", "qstat", "qdel", "pbsnodes", "ssh", "df", "qq"):
        assert shutil.which(command, path=sim.env["PATH"]) == str(sim.bin_dir / command)
    for command in ("sbatch", "scontrol", "it4ifree", "scp"):
        assert shutil.which(command, path=sim.env["PATH"]) is None


def test_real_batch_commands_on_the_search_path_are_not_used(tmp_path, job_dir):
    real = tmp_path / "real-bin"
    real.mkdir()
    for command in ("qsub", "sbatch", "ssh"):
        fake_real = real / command
        fake_real.write_text("#!/bin/sh\necho REAL\n")
        fake_real.chmod(0o755)
    search_path = f"{real}{os.pathsep}{os.environ['PATH']}"

    with Simulator(root=tmp_path / "sim", search_path=search_path) as sim:
        assert shutil.which("sbatch", path=sim.env["PATH"]) is None
        assert shutil.which("qsub", path=sim.env["PATH"]) == str(sim.bin_dir / "qsub")
        assert (
            sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir).stdout
            == "1.pbs1.qqsim\n"
        )


def test_missing_required_tool_is_reported(tmp_path):
    with pytest.raises(SimError, match="requires these programs: .*rsync"):
        Simulator(root=tmp_path / "sim", search_path=str(tmp_path)).start()


def test_fixture_scrubs_batch_variables_of_an_enclosing_job(sim):
    # the fixture removes these even if the tests themselves run inside a batch job
    for name in (
        "PBS_JOBID",
        "SLURM_JOB_ID",
        "SCRATCHDIR",
        "QQ_DEBUG",
        "QQ_BATCH_SYSTEM",
    ):
        assert name not in os.environ
    assert os.environ["PATH"] == sim.env["PATH"]
    assert os.environ["HOME"] == str(sim.home)


@pytest.mark.parametrize(
    "host", ["node1.qqsim", "node1", "localhost", socket.getfqdn()]
)
def test_ssh_runs_commands_locally_on_known_hosts(sim, tmp_path, host):
    result = sim.run(
        [
            "ssh",
            "-o PasswordAuthentication=no",
            "-q",
            host,
            "echo",
            "$QQSIM_HOST",
            "&&",
            "pwd",
        ],
        cwd=tmp_path,
    )

    assert result.returncode == 0
    assert result.stdout == f"{host}\n{sim.home}\n"


def test_ssh_accepts_options_after_the_host(sim, tmp_path):
    result = sim.run(
        ["ssh", "node1.qqsim", "-t", f"cd {tmp_path} && pwd"], cwd=tmp_path
    )

    assert result.stdout == f"{tmp_path}\n"


@pytest.mark.parametrize("host", ["unknown.example.com", "node1.qqsim"])
def test_ssh_fails_for_unreachable_hosts(sim, tmp_path, host):
    sim.set_host_reachable("node1.qqsim", False)

    result = sim.run(["ssh", host, "echo", "hi"], cwd=tmp_path)

    assert result.returncode == 255
    assert "Connection refused" in result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize(("options", "survives"), [([], True), (["-t"], False)])
def test_ssh_command_keeps_running_after_the_client_is_killed_only_without_terminal(
    sim, tmp_path, options, survives
):
    client = subprocess.Popen(
        ["ssh", *options, "node1.qqsim", "qqsim-barrier remote && qqsim-barrier done"],
        cwd=tmp_path,
        env=sim.env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        process_group=0,
    )
    sim.wait_for_barrier("remote")

    os.killpg(client.pid, signal.SIGKILL)
    client.wait()
    sim.open_barrier("remote")

    if survives:
        sim.wait_for_barrier("done")
        sim.open_barrier("done")
    sim.wait_for_commands()
    assert (["done"] in sim.calls("qqsim-barrier")) == survives


def test_rsync_works_through_ssh(sim, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.txt").write_text("content")
    target = tmp_path / "target"

    result = sim.run(
        [
            "rsync",
            "-e",
            "ssh -o StrictHostKeyChecking=no",
            "-rltD",
            f"{source}/",
            f"node1.qqsim:{target}",
        ],
        cwd=tmp_path,
    )

    assert result.returncode == 0, result.stderr
    assert (target / "file.txt").read_text() == "content"


def test_df_reports_shared_storage(sim, tmp_path):
    result = sim.run(["df", "-l", str(tmp_path)], cwd=tmp_path)

    assert result.returncode == 1
    assert result.stderr == "df: no file systems processed\n"


@pytest.mark.parametrize("qqsim_cluster", [{"shared": []}], indirect=True)
def test_df_reports_local_storage(sim, tmp_path):
    result = sim.run(["df", "-l", str(tmp_path)], cwd=tmp_path)

    assert result.returncode == 0


def test_df_rejects_other_usage(sim, tmp_path):
    assert sim.run(["df", "-h"], cwd=tmp_path).returncode == 2


def test_planned_failures_happen_the_given_number_of_times(sim, job_dir):
    sim.fail("qsub", times=2, exit_code=3, stderr="qsub: Server is busy")

    results = [sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir) for _ in range(3)]

    assert [r.returncode for r in results] == [3, 3, 0]
    assert results[0].stderr == "qsub: Server is busy\n"
    assert [j.id for j in sim.jobs()] == ["1.pbs1.qqsim"]


def test_planned_failure_of_matching_invocations_only(sim, job_dir):
    for _ in range(2):
        sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.fail("qstat", match="2.pbs1")

    first = sim.run(["qstat", "-fxw", "1.pbs1.qqsim"], cwd=job_dir)
    second = sim.run(["qstat", "-fxw", "2.pbs1.qqsim"], cwd=job_dir)
    again = sim.run(["qstat", "-fxw", "2.pbs1.qqsim"], cwd=job_dir)

    assert (first.returncode, second.returncode, again.returncode) == (0, 1, 0)


def test_hanging_command_is_delayed(sim, job_dir):
    sim.hang("qsub", 5)

    with pytest.raises(subprocess.TimeoutExpired):
        sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir, timeout=0.3)


def test_delayed_command_runs_if_its_client_waits(sim, job_dir):
    sim.hang("qsub", 0.3)

    result = sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)

    assert result.stdout == "1.pbs1.qqsim\n"
    assert len(sim.jobs()) == 1


def test_delayed_command_has_no_effect_if_its_client_is_killed(sim, job_dir):
    sim.hang("qsub", 1)

    with pytest.raises(subprocess.TimeoutExpired):
        sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir, timeout=0.3)
    sim.wait_for_commands()

    assert sim.jobs() == []
    assert sim.commands[0].dropped


def test_only_matching_invocations_are_delayed(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.hang("qstat", 5, match="2.pbs1")

    first = sim.run(["qstat", "-fxw", "1.pbs1.qqsim"], cwd=job_dir, timeout=3)
    with pytest.raises(subprocess.TimeoutExpired):
        sim.run(["qstat", "-fxw", "2.pbs1.qqsim"], cwd=job_dir, timeout=0.3)

    assert first.returncode == 0


def test_commands_are_recorded(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.run(["qstat", "-fxw", "1"], cwd=job_dir)

    assert sim.calls("qsub") == [["-q", "cpu", "ok.sh"]]
    assert sim.calls("qstat") == [["-fxw", "1"]]
    assert sim.commands[0].cwd == str(job_dir)


def test_command_without_simulator_fails_clearly(tmp_path, job_dir):
    with Simulator(root=tmp_path / "sim") as sim:
        env = sim.env

    result = subprocess.run(
        ["qstat", "-fxw", "1"],
        env=env,
        cwd=job_dir,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 1
    assert "the simulated batch system is not reachable" in result.stderr
