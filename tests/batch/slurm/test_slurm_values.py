# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Values that Slurm reports in an unusual or incomplete form: qq treats them as unknown
instead of failing.
"""

import logging

import pytest

from qq_lib.batch.slurm import SlurmJob, SlurmNode, SlurmQueue
from qq_lib.batch.slurmlumi.node import SlurmLumiNode
from qq_lib.properties.size import Size


@pytest.mark.parametrize(
    ("info", "method"),
    [
        # a start time without the nodes the job will start on
        ({"StartTime": "2026-01-01T10:00:00"}, "get_estimated"),
        ({"NumCPUs": "N/A"}, "get_n_cpus"),
        ({"AllocTRES": "cpu=1,gres/gpu=many"}, "get_n_gpus"),
        ({"AllocTRES": "cpu=1,mem=lots"}, "get_mem"),
        ({"AllocTRES": "cpu=1"}, "get_mem"),
        ({}, "get_user"),
        ({}, "get_walltime"),
        ({"TimeLimit": "UNLIMITED"}, "get_walltime"),
        ({}, "get_queue"),
        ({"ExitCode": "unknown"}, "get_exit_code"),
        ({"StartTime": "tomorrow"}, "get_start_time"),
    ],
)
def test_unreadable_values_of_a_job_are_unknown(info, method):
    assert getattr(SlurmJob.from_dict("1", info), method)() is None


def test_main_node_of_a_job_without_a_batch_host(sim):
    _ = sim
    # sacct reports the nodes of a job, but not its batch host
    job = SlurmJob.from_dict("1", {"NodeList": "cn[2-3]"})

    assert job.get_main_node() == "cn2"


def test_node_list_that_cannot_be_expanded(sim, qq_log):
    sim.fail("scontrol", match="hostnames", stderr="scontrol: error: Invalid hostlist")
    job = SlurmJob.from_dict("1", {"NodeList": "cn[2-3]"})

    # the compact form is used as it is
    assert job.get_nodes() == ["cn[2-3]"]
    assert "Could not expand 'cn[2-3]' into a list of nodes" in qq_log.text


def test_job_is_never_an_array_job():
    assert not SlurmJob.from_dict("1", {}).is_array_job()


@pytest.mark.parametrize(("job_id", "ids"), [("12_3", [12, 3]), ("abc", [0])])
def test_ids_for_sorting(job_id, ids):
    assert SlurmJob.from_dict(job_id, {}).get_ids_for_sorting() == ids


@pytest.mark.parametrize(
    ("info", "method"),
    [
        ({}, "get_n_cpus"),
        ({"CPUTot": "many"}, "get_n_cpus"),
        ({}, "get_n_free_cpus"),
        ({"CfgTRES": "cpu=8,gres/gpu=many"}, "get_n_gpus"),
        ({}, "get_cpu_memory"),
        ({"RealMemory": "lots"}, "get_cpu_memory"),
        ({}, "get_free_cpu_memory"),
        # Slurm does not report these
        ({}, "get_free_gpu_memory"),
        ({}, "get_free_ssd_scratch"),
        ({}, "get_free_shared_scratch"),
    ],
)
def test_unreadable_values_of_a_node_are_unknown(info, method):
    assert getattr(SlurmNode.from_dict("cn1", info), method)() is None


def test_free_local_scratch_of_a_node():
    # Slurm does not know how much of the local scratch is used
    node = SlurmNode.from_dict("cn1", {"TmpDisk": "1000"})

    assert node.get_free_local_scratch() == Size.from_string("1000mb")


def test_node_without_a_state_is_not_available():
    assert not SlurmNode.from_dict("cn1", {}).is_available_to_user("user")


def test_lumi_node_with_an_odd_number_of_threads(qq_log):
    node = SlurmLumiNode.from_dict("nid001", {"CPUTot": "129"})

    assert node.get_n_cpus() == 64
    assert "Suspicious number of CPU threads (129) on node nid001" in qq_log.text


def test_lumi_node_without_cpus():
    node = SlurmLumiNode.from_dict("nid001", {})

    assert node.get_n_cpus() is None
    assert node.get_n_free_cpus() is None


def test_lumi_node_with_an_odd_number_of_allocated_threads(qq_log):
    qq_log.set_level(logging.WARNING)
    node = SlurmLumiNode.from_dict("nid001", {"CPUTot": "256", "CPUAlloc": "7"})

    assert node.get_n_free_cpus() == 128 - 3
    assert "Suspicious number of allocated CPU threads (7)" in qq_log.text


@pytest.mark.usefixtures("sim")
@pytest.mark.parametrize(
    ("info", "method"),
    [
        ({"PriorityTier": "1"}, "get_priority"),
        ({"MaxTime": "forever"}, "get_max_walltime"),
        ({}, "get_max_n_nodes"),
    ],
)
def test_unreadable_values_of_a_queue_are_unknown(info, method):
    assert getattr(SlurmQueue.from_dict("qcpu", info), method)() is None


@pytest.mark.usefixtures("sim")
def test_queue_limited_to_groups_is_not_available_to_an_unknown_user():
    queue = SlurmQueue.from_dict("qcpu", {"State": "UP", "AllowGroups": "admins"})

    # the groups of a user that does not exist are unknown
    assert not queue.is_available_to_user("no-such-user-qqsim")


@pytest.mark.parametrize("sacctmgr_fails", [False, True])
def test_availability_is_the_same_when_checked_again(sim, sacctmgr_fails):
    # the QOS and accounts of the user are looked up only once
    if sacctmgr_fails:
        sim.fail("sacctmgr", times=10)
    queue = SlurmQueue.from_dict(
        "qcpu", {"State": "UP", "AllowAccounts": "proj-1", "AllowQos": "normal"}
    )
    user = sim.env["USER"]

    first = queue.is_available_to_user(user)
    second = queue.is_available_to_user(user)

    # without sacctmgr, the accounts are unknown and the QOS is 'normal'
    assert first == second is True


@pytest.mark.parametrize("sacctmgr_fails", [False, True])
def test_qos_of_a_user_is_looked_up_only_once(sim, sacctmgr_fails):
    if sacctmgr_fails:
        sim.fail("sacctmgr", match="format=qos")
    queue = SlurmQueue.from_dict("qcpu", {"State": "UP", "AllowQos": "normal"})
    user = sim.env["USER"]

    for _ in range(3):
        assert queue.is_available_to_user(user)

    qos_lookups = [argv for argv in sim.calls("sacctmgr") if "format=qos" in argv]
    assert len(qos_lookups) == 1
