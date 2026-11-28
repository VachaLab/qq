# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import getpass
import grp
import pwd
from dataclasses import replace
from datetime import timedelta

import pytest
import yaml
from qqsim import default_slurm_cluster

from qq_lib.batch.slurm import SlurmQueue
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.core.error import QQError
from qq_lib.properties.size import Size


@pytest.fixture
def qqsim_cluster(request):
    """
    Karolina-like cluster; an indirect parameter overrides attributes of `qcpu`.
    `{group}` in the attributes stands for the primary group of the current user.
    """
    cluster = default_slurm_cluster()
    if extra := getattr(request, "param", None):
        group = _primary_group(getpass.getuser())
        extra = {k: v.format(group=group) for k, v in extra.items()}
        server = cluster.servers[0]
        queues = [
            replace(q, extra=extra) if q.name == "qcpu" else q for q in server.queues
        ]
        cluster = replace(cluster, servers=[replace(server, queues=queues)])
    return cluster


@pytest.fixture
def user(sim):
    return sim.env["USER"]


def _primary_group(user: str) -> str:
    return grp.getgrgid(pwd.getpwnam(user).pw_gid).gr_name


def test_partitions_and_their_jobs(sim, sbatch):
    sbatch("-p", "qcpu", "wait.sh")
    sbatch("-p", "qgpu", "wait.sh")
    sim.wait_for_barrier("wait")
    sim.pause("start")
    sbatch("-p", "qcpu", "ok.sh")
    sbatch("-p", "qcpu", "ok.sh")

    queues = {q.get_name(): q for q in SlurmIT4I.get_queues()}

    assert list(queues) == ["qcpu", "qcpu_long", "qgpu"]
    qcpu = queues["qcpu"]
    assert (qcpu.get_running_jobs(), qcpu.get_queued_jobs()) == (1, 2)
    assert (qcpu.get_other_jobs(), qcpu.get_total_jobs()) == (0, 3)
    assert queues["qgpu"].get_total_jobs() == 1
    assert queues["qcpu_long"].get_total_jobs() == 0
    sim.open_barrier("wait")


@pytest.mark.usefixtures("sim")
def test_partition_limits_and_defaults():
    qcpu = SlurmQueue("qcpu")
    qcpu_long = SlurmQueue("qcpu_long")
    qgpu = SlurmQueue("qgpu")

    assert qcpu.get_priority() == "T1 (1)"
    assert qgpu.get_priority() == "T2 (1)"
    assert qcpu.get_max_walltime() == timedelta(hours=48)
    assert qcpu.get_max_n_nodes() is None
    assert qcpu_long.get_max_n_nodes() == 2
    assert qcpu.get_default_resources().walltime == "24:00:00"
    assert qcpu_long.get_default_resources().walltime is None
    assert qcpu.get_comment() is None
    assert qcpu.get_destinations() == []
    assert not qcpu.from_route_only()
    assert yaml.safe_load(qcpu.to_yaml())["PartitionName"] == "qcpu"


@pytest.mark.parametrize(
    "qqsim_cluster",
    [{"MaxTime": "UNLIMITED", "PriorityTier": "", "DefMemPerCPU": "1920"}],
    indirect=True,
)
@pytest.mark.usefixtures("sim")
def test_partition_without_limits():
    qcpu = SlurmQueue("qcpu")

    assert qcpu.get_max_walltime() is None
    assert qcpu.get_priority() is None
    assert qcpu.get_default_resources().mem_per_cpu == Size(1920, "mb")


@pytest.mark.usefixtures("sim")
def test_unknown_partition():
    with pytest.raises(QQError, match="Queue 'nonexistent' does not exist"):
        SlurmQueue("nonexistent")


def test_partitions_cannot_be_listed_when_slurm_fails(sim):
    sim.fail("scontrol", stderr="slurm_load_partitions error: Socket timed out")

    with pytest.raises(QQError, match="Could not retrieve information about queues"):
        SlurmIT4I.get_queues()


@pytest.mark.xfail(
    strict=True,
    reason="BUG-007: a failure of squeue is hidden by the exit code of 'uniq -c'",
)
def test_job_numbers_cannot_be_obtained_when_slurm_fails(sim):
    sim.fail("squeue", stderr="slurm_load_jobs error: Socket timed out")

    with pytest.raises(QQError, match="Could not get job numbers for queue 'qcpu'"):
        SlurmQueue("qcpu")


def test_partition_without_restrictions_is_available(user):
    assert SlurmQueue("qcpu").is_available_to_user(user)


@pytest.mark.parametrize(
    ("qqsim_cluster", "available"),
    [
        ({"State": "DRAIN"}, False),
        ({"State": "DOWN"}, False),
        ({"AllowAccounts": "proj-2,proj-3"}, False),
        ({"AllowAccounts": "proj-2,PROJ-1"}, True),
        ({"DenyAccounts": "proj-1"}, False),
        ({"DenyAccounts": "proj-2"}, True),
        ({"AllowGroups": "nobody-group"}, False),
        ({"AllowGroups": "nobody-group,{group}"}, True),
        ({"DenyGroups": "{group}"}, False),
        ({"DenyQos": "normal"}, False),
        ({"AllowQos": "high,urgent"}, False),
        ({"AllowQos": "high,normal"}, True),
    ],
    indirect=["qqsim_cluster"],
)
def test_partition_restrictions(user, available):
    assert SlurmQueue("qcpu").is_available_to_user(user) == available


@pytest.mark.parametrize(
    "qqsim_cluster", [{"AllowAccounts": "proj-2", "AllowQos": "normal"}], indirect=True
)
def test_restrictions_that_cannot_be_checked_are_ignored(sim, user):
    # without sacctmgr, the accounts of the user are unknown and the QOS is assumed normal
    sim.fail("sacctmgr", times=2)

    assert SlurmQueue("qcpu").is_available_to_user(user)
