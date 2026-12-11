# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
from qqsim import ClusterConfig, SimError, Simulator, send_control

QQSIM = Path(__file__).resolve().parent.parent


@pytest.fixture
def cluster_file(tmp_path):
    path = tmp_path / "cluster.toml"
    path.write_text(
        """
shared_roots = ["/"]

[timing]
kill_delay = 1

[[servers]]
name = "custom.qqsim"
default_queue = "main"

[[servers.queues]]
name = "main"
max_walltime = "02:00:00"
defaults = { walltime = "01:00:00" }

[[servers.nodes]]
name = "c1"
ncpus = 2
mem = "4gb"
properties = ["fast"]
"""
    )
    return path


def test_cluster_is_loaded_from_toml(cluster_file):
    cluster = ClusterConfig.from_toml(cluster_file)

    server = cluster.default_server
    assert server.name == "custom.qqsim"
    assert server.queues[0].defaults == {"walltime": "01:00:00"}
    assert server.nodes[0].properties == ["fast"]
    assert cluster.timing.kill_delay == 1


def test_unknown_keys_in_toml_are_rejected(tmp_path):
    path = tmp_path / "cluster.toml"
    path.write_text(
        '[[servers]]\nname = "s"\ndefault_queue = "q"\n[[servers.nodes]]\nname = "n"\ncpus = 4\n'
    )

    with pytest.raises(ValueError, match="unknown NodeConfig keys: cpus"):
        ClusterConfig.from_toml(path)


def test_serve_can_be_controlled_from_the_command_line(tmp_path, cluster_file):
    env_file = tmp_path / "sim.env"
    server = subprocess.Popen(
        [
            sys.executable,
            str(QQSIM),
            "serve",
            "--root",
            str(tmp_path / "sim"),
            "--cluster",
            str(cluster_file),
            "--env-file",
            str(env_file),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while not env_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        env = dict(
            line.removeprefix("export ").split("=", 1)
            for line in env_file.read_text().splitlines()
        )
        env = {k: v.strip("'") for k, v in env.items()}
        job_dir = tmp_path / "job"
        job_dir.mkdir()
        (job_dir / "job.sh").write_text("#!/bin/bash\nqqsim-barrier go\n")

        submitted = subprocess.run(
            ["qsub", "job.sh"],
            env=env,
            cwd=job_dir,
            capture_output=True,
            text=True,
            check=False,
        )
        qqsim = [str(Path(env["PATH"].split(os.pathsep)[0]) / "qqsim")]
        subprocess.run([*qqsim, "barrier", "go"], env=env, check=True)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            jobs = subprocess.run(
                [*qqsim, "jobs"], env=env, capture_output=True, text=True, check=True
            )
            if " F " in jobs.stdout:
                break
            time.sleep(0.05)
        subprocess.run([*qqsim, "stop"], env=env, check=True)
        server.wait(timeout=10)
    finally:
        server.kill()

    assert submitted.stdout == "1.custom.qqsim\n"
    assert jobs.stdout.split()[:3] == ["1.custom.qqsim", "F", env["USER"]]
    assert server.returncode == 0


def test_shell_runs_commands_against_the_simulator(tmp_path):
    (tmp_path / "job.sh").write_text("#!/bin/bash\n")
    result = subprocess.run(
        [sys.executable, str(QQSIM), "shell", "--root", str(tmp_path / "sim")],
        input="command -v qsub\nqsub -q cpu job.sh\nexit\n",
        capture_output=True,
        text=True,
        cwd=tmp_path,
        timeout=30,
        check=False,
    )

    assert result.returncode == 0
    lines = result.stdout.splitlines()
    assert str(tmp_path / "sim" / "bin" / "qsub") in lines
    assert "1.pbs1.qqsim" in lines


def test_control_commands_report_errors(sim):
    with pytest.raises(SimError, match="unknown job '42'"):
        send_control(sim.socket_path, "release", {"id": "42", "gate": "start"})
    with pytest.raises(SimError, match="unknown gate"):
        send_control(sim.socket_path, "pause", {"gate": "everything"})


def test_control_without_socket_fails(monkeypatch):
    from qqsim.cli import main

    monkeypatch.delenv("QQSIM_SOCKET", raising=False)

    assert main(["jobs"]) == 1


def test_errors_inside_the_simulator_are_recorded(tmp_path):
    with (
        Simulator(root=tmp_path / "sim") as sim,
        socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection,
    ):
        connection.connect(str(sim.socket_path))
        connection.sendall(b"not json\n")
        # the server closes the connection once it has handled the error
        assert connection.recv(1) == b""

    assert len(sim.errors) == 1
    assert "JSONDecodeError" in sim.errors[0]
