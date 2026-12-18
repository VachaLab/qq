# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import subprocess
import time
from dataclasses import replace
from pathlib import Path

import pytest
from qqsim import default_pbs_cluster

from qq_lib.batch.interface import BatchInterface, BatchJobInterface
from qq_lib.batch.pbs import PBS, PBSJob
from qq_lib.batch.slurm import Slurm
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.batch.slurmlumi import SlurmLumi
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError
from qq_lib.properties.resources import Resources


@pytest.mark.parametrize(
    ("name", "batch_system"),
    [
        ("PBS", PBS),
        ("Slurm", Slurm),
        ("SlurmIT4I", SlurmIT4I),
        ("SlurmLumi", SlurmLumi),
    ],
)
def test_batch_systems_are_found_by_name(name, batch_system):
    assert BatchInterface.from_str(name) is batch_system
    assert BatchInterface.obtain(name) is batch_system
    assert str(batch_system) == name


def test_unknown_batch_system_name_is_refused():
    with pytest.raises(QQError, match="No batch system registered as 'LSF'"):
        BatchInterface.obtain("LSF")


def test_batch_system_is_taken_from_the_environment(monkeypatch):
    monkeypatch.setenv("QQ_BATCH_SYSTEM", "SlurmLumi")

    assert BatchInterface.obtain(None) is SlurmLumi
    assert BatchInterface.from_env_var_or_guess() is SlurmLumi


def test_unknown_batch_system_in_the_environment_is_refused(monkeypatch):
    monkeypatch.setenv("QQ_BATCH_SYSTEM", "LSF")

    with pytest.raises(QQError, match="No batch system registered as 'LSF'"):
        BatchInterface.from_env_var_or_guess()


@pytest.mark.usefixtures("sim")
def test_batch_system_is_guessed_from_the_available_commands():
    # the simulated cluster provides qsub
    assert BatchInterface.obtain(None) is PBS


def test_batch_system_cannot_be_guessed_without_batch_commands(sim, monkeypatch):
    # only the real tools, no batch commands
    monkeypatch.setenv("PATH", sim.env["PATH"].split(":", 1)[1])

    with pytest.raises(QQError, match="Could not guess a batch system"):
        BatchInterface.obtain(None)


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("env_name", ()),
        ("is_available", ()),
        ("get_job_id", ()),
        ("create_work_dir_on_scratch", ("1",)),
        ("job_submit", (Resources(), "queue", Path("job.sh"), "job", [], {})),
        ("job_kill", ("1",)),
        ("job_kill_force", ("1",)),
        ("get_batch_job", ("1",)),
        ("get_unfinished_batch_jobs", ("user",)),
        ("get_batch_jobs", ("user",)),
        ("get_all_unfinished_batch_jobs", ()),
        ("get_all_batch_jobs", ()),
        ("get_queues", ()),
        ("get_nodes", ()),
        ("get_supported_work_dir_types", ()),
        ("is_valid_dependency", ("1",)),
        ("transform_resources", ("queue", None, Resources())),
    ],
)
def test_backend_must_implement_the_batch_system_operations(method, args):
    with pytest.raises(
        NotImplementedError,
        match=f"{method} method is not implemented for BatchInterface",
    ):
        getattr(BatchInterface, method)(*args)


@pytest.fixture
def qqsim_cluster(request):
    cluster = default_pbs_cluster()
    if (shared_roots := getattr(request, "param", None)) is not None:
        cluster = replace(cluster, shared_roots=shared_roots)
    return cluster


@pytest.mark.parametrize(
    ("qqsim_cluster", "shared"),
    [(["/"], True), ([], False)],
    indirect=["qqsim_cluster"],
)
@pytest.mark.usefixtures("sim")
def test_shared_storage_is_detected(tmp_path, shared):
    assert BatchInterface.is_shared(tmp_path) is shared


def test_jobs_are_sorted_by_their_ids_by_default():
    # the backends sort jobs numerically; the default sorts the IDs as text
    jobs: list[BatchJobInterface] = [
        PBSJob.from_dict(job_id, {}) for job_id in ("9.a", "10.a", "2.a")
    ]

    BatchInterface.sort_jobs(jobs)

    assert [job.get_id() for job in jobs] == ["10.a", "2.a", "9.a"]


@pytest.mark.usefixtures("sim")
@pytest.mark.parametrize("remote_host", [None, "node1.qqsim"])
def test_submit_command_output_and_exit_code_are_returned(remote_host):
    result = PBS._run_submit_command(
        "echo 1.pbs; echo warning >&2; exit 3", remote_host
    )

    assert (result.returncode, result.stdout, result.stderr) == (
        3,
        "1.pbs\n",
        "warning\n",
    )


@pytest.mark.usefixtures("sim")
@pytest.mark.parametrize(
    "command",
    ["sleep 30", "trap '' TERM; sleep 30"],
    ids=["terminated", "killed"],
)
def test_remote_submit_command_is_stopped_on_the_remote_host(command):
    start = time.monotonic()

    with pytest.raises(subprocess.TimeoutExpired):
        PBS._run_submit_command(command, "node1.qqsim")

    # stopped by the remote host, before the local timeout would expire
    assert (
        time.monotonic() - start
        < CFG.timeouts.submit + CFG.timeouts.submit_kill + CFG.timeouts.ssh
    )
