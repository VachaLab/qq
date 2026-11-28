# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from dataclasses import replace

import pytest
from qqsim import QueueConfig, default_slurm_cluster
from qqsim.slurm import compress_hostlist, expand_hostlist


@pytest.fixture
def qqsim_cluster(request):
    return default_slurm_cluster(getattr(request, "param", "slurm-it4i"))


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    for name, body in (
        ("ok.sh", "echo out; echo err >&2"),
        ("fail.sh", "exit 3"),
        ("wait.sh", "qqsim-barrier wait"),
        ("env.sh", "env > env.txt"),
    ):
        (directory / name).write_text(f"#!/bin/bash\n{body}\n")
        (directory / name).chmod(0o755)
    return directory


def _attrs(line: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in line.split() if "=" in item)


def _sbatch(sim, job_dir, *argv):
    result = sim.run(["sbatch", "--account", "proj-1", *argv], cwd=job_dir)
    assert result.returncode == 0, result.stderr
    return result.stdout.split()[-1]


def test_sbatch_prints_plain_job_id(sim, job_dir):
    result = sim.run(["sbatch", "-A", "proj-1", "-p", "qcpu", "ok.sh"], cwd=job_dir)

    assert result.stdout == "Submitted batch job 1\n"
    assert sim.job("1").id == "1"


def test_sbatch_translates_resources_to_nodes(sim, job_dir):
    job_id = _sbatch(
        sim,
        job_dir,
        "-p",
        "qcpu",
        "--nodes",
        "2",
        "--ntasks-per-node=1",
        "--cpus-per-task=4",
        "--mem=1048576K",
        "--time=1-02:00:00",
        "--constraint=amd",
        "ok.sh",
    )

    job = sim.wait_for(job_id, "F")
    assert job.chunks == [{"ncpus": 4, "mem": 1024**2, "amd": "true"}] * 2
    assert sorted(job.nodes) == ["cn1", "cn2"]
    assert job.walltime == 26 * 3600
    assert job.account == "proj-1"


def test_job_writes_output_directly_and_gets_slurm_environment(sim, job_dir):
    job_id = _sbatch(
        sim,
        job_dir,
        "-J",
        "named",
        "-o",
        "x.log",
        "-e",
        "x.log",
        "--export",
        "ALL,A=1",
        "env.sh",
    )
    sim.wait_for(job_id, "F")

    env = dict(
        line.split("=", 1)
        for line in (job_dir / "env.txt").read_text().splitlines()
        if "=" in line
    )
    assert env["SLURM_JOB_ID"] == "1"
    assert env["SLURM_JOB_ACCOUNT"] == "proj-1"
    assert env["SLURM_JOB_NAME"] == "named"
    assert env["A"] == "1"
    # ALL exports the submitting environment
    assert env["PATH"] == sim.env["PATH"]


def test_output_is_available_while_the_job_runs(sim, job_dir):
    (job_dir / "wait.sh").write_text("#!/bin/bash\necho started\nqqsim-barrier wait\n")
    job_id = _sbatch(sim, job_dir, "-o", "run.log", "wait.sh")
    sim.wait_for_barrier("wait")

    assert (job_dir / "run.log").read_text() == "started\n"
    sim.open_barrier("wait")
    sim.wait_for(job_id, "F")


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["-p", "nonexistent", "ok.sh"], "Invalid partition name specified"),
        (["--account", "other", "ok.sh"], "Invalid account"),
        (["--time=100:00:00", "ok.sh"], "Requested time limit is invalid"),
        (
            ["-p", "qcpu_long", "--nodes", "3", "ok.sh"],
            "Node count specification invalid",
        ),
        (["--constraint=nvme", "ok.sh"], "Invalid feature specification"),
        (
            ["--cpus-per-task=256", "ok.sh"],
            "Requested node configuration is not available",
        ),
        (["--dependency=afterok:99", "ok.sh"], "Job dependency problem"),
        (["--dependency=before:1", "ok.sh"], "Job dependency problem"),
        (["--bogus", "ok.sh"], "unrecognized option '--bogus'"),
        (["missing.sh"], "Unable to open file missing.sh"),
    ],
)
def test_sbatch_rejects_invalid_requests(sim, job_dir, argv, message):
    result = sim.run(["sbatch", "-A", "proj-1", *argv], cwd=job_dir)

    assert result.returncode != 0
    assert message in result.stderr
    assert sim.jobs() == []


def test_sbatch_requires_an_account_on_it4i(sim, job_dir):
    result = sim.run(["sbatch", "ok.sh"], cwd=job_dir)

    assert "Invalid account" in result.stderr


@pytest.mark.parametrize(
    ("script", "state", "exit_code"),
    [("ok.sh", "COMPLETED", "0:0"), ("fail.sh", "FAILED", "3:0")],
)
def test_finished_jobs_in_scontrol_and_sacct(sim, job_dir, script, state, exit_code):
    job_id = _sbatch(sim, job_dir, script)
    sim.wait_for(job_id, "F")

    job = _attrs(sim.run(["scontrol", "show", "job", job_id, "-o"], cwd=job_dir).stdout)
    fields = "JobID,State,ExitCode,AllocCPUs,NodeList"
    row = sim.run(
        [
            "sacct",
            "--allocations",
            "--noheader",
            "--parsable2",
            "-j",
            job_id,
            f"--format={fields}",
        ],
        cwd=job_dir,
    ).stdout

    assert (job["JobState"], job["ExitCode"]) == (state, exit_code)
    assert row == f"{job_id}|{state}|{exit_code}|1|cn1\n"


def test_running_and_pending_jobs(sim, job_dir):
    running = _sbatch(sim, job_dir, "wait.sh")
    sim.wait_for_barrier("wait")
    sim.pause("start")
    pending = _sbatch(sim, job_dir, "ok.sh")
    held = _sbatch(sim, job_dir, f"--dependency=afterok:{pending}", "ok.sh")

    states = {
        i: _attrs(sim.run(["scontrol", "show", "job", i, "-o"], cwd=job_dir).stdout)
        for i in (running, pending, held)
    }
    queue = sim.run(["squeue", "-p", "qcpu", "-h", "-o", "%T"], cwd=job_dir).stdout
    pending_ids = sim.run(
        ["squeue", "-u", sim.env["USER"], "--array", "-t", "PENDING", "-h", "-o", "%i"],
        cwd=job_dir,
    ).stdout

    assert states[running]["JobState"] == "RUNNING"
    assert states[running]["BatchHost"] == "cn1"
    assert states[pending]["JobState"] == "PENDING"
    assert states[pending]["Reason"] == "Priority"
    assert states[pending]["NodeList"] == "(null)"
    assert states[held]["Reason"] == "Dependency"
    assert queue == "RUNNING\nPENDING\nPENDING\n"
    assert pending_ids == f"{pending}\n{held}\n"
    sim.open_barrier("wait")


def test_unsatisfiable_dependency_keeps_the_job_pending(sim, job_dir):
    first = _sbatch(sim, job_dir, "fail.sh")
    second = _sbatch(sim, job_dir, f"--dependency=afterok:{first}", "ok.sh")
    sim.wait_for(first, "F")

    sim.core.wait_until(
        lambda: sim.core.require_job(second).extra.get("never_satisfied", False),
        5,
        lambda: "the dependency was not evaluated",
    )
    job = _attrs(sim.run(["scontrol", "show", "job", second, "-o"], cwd=job_dir).stdout)

    assert (job["JobState"], job["Reason"]) == ("PENDING", "DependencyNeverSatisfied")


def test_scancel_cancels_running_job(sim, job_dir):
    job_id = _sbatch(sim, job_dir, "wait.sh")
    sim.wait_for_barrier("wait")

    assert sim.run(["scancel", job_id], cwd=job_dir).returncode == 0

    sim.wait_for(job_id, "F")
    fields = "State,ExitCode"
    row = sim.run(
        ["sacct", "-X", "-n", "-P", "-j", job_id, f"--format={fields}"], cwd=job_dir
    ).stdout
    assert row.startswith("CANCELLED by ")
    assert row.endswith("|0:15\n")


def test_scancel_signal_without_batch_reaches_only_job_steps(sim, job_dir):
    job_id = _sbatch(sim, job_dir, "wait.sh")
    sim.wait_for_barrier("wait")

    sim.run(["scancel", "--signal=KILL", job_id], cwd=job_dir)

    assert sim.job(job_id).state == "R"
    sim.run(["scancel", "--signal=KILL", "--full", job_id], cwd=job_dir)
    job = sim.wait_for(job_id, "F")
    assert job.returncode == -9
    assert not job.cancelled


@pytest.mark.parametrize(
    ("job_id", "message"),
    [("99", "Invalid job id specified"), ("abc", "Invalid job id specified")],
)
def test_scancel_rejects_invalid_jobs(sim, job_dir, job_id, message):
    result = sim.run(["scancel", job_id], cwd=job_dir)

    assert result.returncode == 1
    assert message in result.stderr


def test_scontrol_forgets_finished_jobs_after_min_job_age(sim, job_dir):
    job_id = _sbatch(sim, job_dir, "ok.sh")
    sim.wait_for(job_id, "F")
    sim.set_min_job_age(0)

    result = sim.run(["scontrol", "show", "job", job_id, "-o"], cwd=job_dir)
    row = sim.run(
        ["sacct", "-X", "-n", "-P", "-j", job_id, "--format=State"], cwd=job_dir
    ).stdout

    assert result.stderr == "slurm_load_jobs error: Invalid job id specified\n"
    assert row == "COMPLETED\n"


def test_sacct_lists_steps_without_allocations_option(sim, job_dir):
    from datetime import datetime

    job_id = _sbatch(sim, job_dir, "ok.sh")
    sim.wait_for(job_id, "F")
    sim.add_step(job_id, "0", "COMPLETED", datetime.now(), datetime.now())

    rows = sim.run(
        ["sacct", "-j", job_id, "--parsable2", "--format=JobID,State"], cwd=job_dir
    ).stdout

    assert [r.split("|")[0] for r in rows.splitlines()] == [
        "JobID",
        "1",
        "1.batch",
        "1.extern",
        "1.0",
    ]


def test_scontrol_shows_partitions_nodes_and_config(sim, job_dir):
    _sbatch(
        sim, job_dir, "-p", "qgpu", "--gpus-per-node=2", "--cpus-per-task=4", "wait.sh"
    )
    sim.wait_for_barrier("wait")

    partitions = [
        _attrs(line)
        for line in sim.run(
            ["scontrol", "show", "partition", "-o"], cwd=job_dir
        ).stdout.splitlines()
    ]
    node = _attrs(
        sim.run(["scontrol", "show", "node", "acn1", "-o"], cwd=job_dir).stdout
    )
    config = sim.run(["scontrol", "show", "config"], cwd=job_dir).stdout

    assert [p["PartitionName"] for p in partitions] == ["qcpu", "qcpu_long", "qgpu"]
    assert partitions[0]["Nodes"] == "cn[1-3]"
    assert partitions[0]["MaxTime"] == "2-00:00:00"
    assert partitions[0]["DefaultTime"] == "1-00:00:00"
    assert (node["CPUAlloc"], node["CPUTot"], node["State"]) == ("4", "128", "MIXED")
    assert node["CfgTRES"] == "cpu=128,mem=1048576M,billing=128,gres/gpu=8"
    assert node["AllocTRES"].endswith("gres/gpu=2")
    assert "DefMemPerCPU            = 1000" in config
    sim.open_barrier("wait")


@pytest.mark.parametrize(
    ("command", "message"),
    [
        (["scontrol", "show", "partition", "nope"], "Partition nope not found"),
        (["scontrol", "show", "node", "nope"], "Node nope not found"),
        (["scontrol", "show", "job", "99"], "Invalid job id specified"),
    ],
)
def test_scontrol_rejects_unknown_objects(sim, job_dir, command, message):
    result = sim.run(command, cwd=job_dir)

    assert result.returncode == 1
    assert message in result.stderr


@pytest.mark.parametrize("qqsim_cluster", ["slurm-lumi"], indirect=True)
def test_lumi_counts_hardware_threads(sim, job_dir):
    _sbatch(sim, job_dir, "-p", "small", "--cpus-per-task=2", "wait.sh")
    sim.wait_for_barrier("wait")

    node = _attrs(
        sim.run(["scontrol", "show", "node", "nid001", "-o"], cwd=job_dir).stdout
    )

    assert (node["CPUAlloc"], node["CPUTot"], node["ThreadsPerCore"]) == (
        "4",
        "256",
        "2",
    )
    assert sim.run(["lumi-allocations"], cwd=job_dir).returncode == 0
    sim.open_barrier("wait")


def test_sacctmgr_reports_accounts_and_qos(sim, job_dir):
    user = sim.env["USER"]

    accounts = sim.run(
        ["sacctmgr", "show", "assoc", f"user={user}", "format=account", "-n", "-P"],
        cwd=job_dir,
    )
    qos = sim.run(
        ["sacctmgr", "show", "user", user, "format=qos", "-n", "-P"], cwd=job_dir
    )

    assert accounts.stdout == "proj-1\n"
    assert qos.stdout == "normal\n"


def test_unreachable_controller(sim, job_dir):
    sim.set_server_reachable("karolina.qqsim", False)

    result = sim.run(["squeue", "-h"], cwd=job_dir)

    assert "Unable to contact slurm controller" in result.stderr


def test_partition_attributes_can_be_overridden(qqsim_tools, tmp_path, job_dir):
    from qqsim import Simulator

    cluster = default_slurm_cluster()
    queue = QueueConfig(
        name="restricted", extra={"AllowAccounts": "proj-2", "State": "DRAIN"}
    )
    server = replace(cluster.servers[0], queues=[*cluster.servers[0].queues, queue])
    with Simulator(
        replace(cluster, servers=[server]), root=tmp_path / "sim", tools_dir=qqsim_tools
    ) as sim:
        line = sim.run(
            ["scontrol", "show", "partition", "restricted", "-o"], cwd=job_dir
        ).stdout
        refused = sim.run(
            ["sbatch", "-A", "proj-1", "-p", "restricted", "ok.sh"], cwd=job_dir
        )

    assert _attrs(line)["AllowAccounts"] == "proj-2"
    assert _attrs(line)["State"] == "DRAIN"
    assert "not available" in refused.stderr


@pytest.mark.parametrize(
    ("names", "compressed"),
    [
        (["cn1", "cn2", "cn3"], "cn[1-3]"),
        (["cn01", "cn02", "cn05"], "cn[01-02,05]"),
        (["cn1", "acn1"], "cn1,acn1"),
        (["login"], "login"),
    ],
)
def test_host_lists(names, compressed):
    assert compress_hostlist(names) == compressed
    assert sorted(expand_hostlist(compressed)) == sorted(names)
