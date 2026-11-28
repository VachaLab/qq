# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import getpass
import grp
import os
import socket
from dataclasses import replace
from datetime import timedelta

import pytest
from qqsim import QueueConfig, default_pbs_cluster

from qq_lib.batch.pbs import PBS, PBSQueue
from qq_lib.core.error import QQError

USER_GROUP = grp.getgrgid(os.getgid()).gr_name

EXTRA_QUEUES = [
    QueueConfig(name="closed", enabled=False),
    QueueConfig(name="stopped", started=False),
    QueueConfig(name="for_me", acl_users=["__user__"]),
    QueueConfig(name="for_others", acl_users=["somebody", "else"]),
    QueueConfig(name="for_my_group", acl_groups=[USER_GROUP]),
    QueueConfig(name="for_other_group", acl_groups=["no-such-group-qqsim"]),
    QueueConfig(name="for_this_host", acl_hosts=[socket.getfqdn()]),
    QueueConfig(name="for_other_host", acl_hosts=["elsewhere.qqsim"]),
    QueueConfig(
        name="internal",
        from_route_only=True,
        max_nodes=4,
        comment="Internal queue|for routing only",
    ),
]


@pytest.fixture
def qqsim_cluster():
    cluster = default_pbs_cluster()
    user = getpass.getuser()
    extra = [
        replace(q, acl_users=[user]) if q.acl_users == ["__user__"] else q
        for q in EXTRA_QUEUES
    ]
    server = replace(cluster.servers[0], queues=[*cluster.servers[0].queues, *extra])
    return replace(cluster, servers=[server, *cluster.servers[1:]])


@pytest.fixture
def job_dir(tmp_path):
    for name, body in (("ok.sh", "exit 0"), ("wait.sh", "qqsim-barrier wait")):
        script = tmp_path / name
        script.write_text(f"#!/bin/bash\n{body}\n")
        script.chmod(0o755)
    return tmp_path


@pytest.mark.usefixtures("sim")
def test_queues_of_the_server_are_listed():
    queues = {q.get_name(): q for q in PBS.get_queues()}

    assert list(queues)[:3] == ["default", "cpu", "gpu"]
    assert queues["default"].get_destinations() == ["cpu"]
    assert queues["default"].get_comment() == "Routing queue"
    assert queues["cpu"].get_priority() == "50"
    assert queues["cpu"].get_max_walltime() == timedelta(hours=168)
    assert queues["cpu"].get_destinations() == []
    assert queues["cpu"].get_default_resources().walltime == "24:00:00"
    assert queues["cpu"].get_comment() is None
    assert not queues["cpu"].from_route_only()


@pytest.mark.usefixtures("sim")
def test_queue_attributes():
    queue = PBSQueue("internal")

    assert queue.from_route_only()
    assert queue.get_max_n_nodes() == 4
    assert queue.get_max_walltime() is None
    # the part after '|' is not shown to users
    assert queue.get_comment() == "Internal queue"
    assert queue.get_priority() is None


@pytest.mark.usefixtures("sim")
def test_queue_on_another_server():
    assert [q.get_name() for q in PBS.get_queues(server="pbs2.qqsim")] == ["default"]
    assert (
        PBSQueue("default", "pbs2.qqsim").get_default_resources().walltime == "12:00:00"
    )


def test_numbers_of_jobs_in_a_queue(sim, job_dir):
    sim.command("qsub", ["-q", "cpu", "wait.sh"], job_dir)
    sim.wait_for_barrier("wait")
    sim.pause("start")
    sim.command("qsub", ["-q", "cpu", "ok.sh"], job_dir)
    sim.command("qsub", ["-q", "cpu", "-W", "depend=afterok:2", "ok.sh"], job_dir)

    queue = PBSQueue("cpu")

    assert queue.get_total_jobs() == 3
    assert queue.get_running_jobs() == 1
    # held jobs count as queued
    assert queue.get_queued_jobs() == 2
    assert queue.get_other_jobs() == 0
    sim.open_barrier("wait")


def test_exiting_jobs_count_as_other_jobs(sim, job_dir):
    sim.pause("complete")
    sim.command("qsub", ["-q", "cpu", "ok.sh"], job_dir)
    sim.wait_for("1", "E")

    assert PBSQueue("cpu").get_other_jobs() == 1


@pytest.mark.parametrize(
    ("name", "available"),
    [
        ("cpu", True),
        ("closed", False),
        ("stopped", False),
        ("for_me", True),
        ("for_others", False),
        ("for_my_group", True),
        ("for_other_group", False),
        ("for_this_host", True),
        ("for_other_host", False),
    ],
)
def test_availability_of_queues(sim, name, available):
    assert PBSQueue(name).is_available_to_user(sim.env["USER"]) is available


def test_availability_is_the_same_when_checked_again(sim):
    # the groups of the user and the name of the host are looked up only once
    user = sim.env["USER"]
    queues = [PBSQueue(name) for name in ("for_my_group", "for_this_host")]

    first = [queue.is_available_to_user(user) for queue in queues]
    second = [queue.is_available_to_user(user) for queue in queues]

    assert first == second == [True, True]


@pytest.mark.usefixtures("sim")
def test_queue_for_a_group_is_unavailable_to_unknown_user():
    assert not PBSQueue("for_my_group").is_available_to_user("no-such-user-qqsim")


@pytest.mark.usefixtures("sim")
def test_default_resources_of_a_queue_contain_only_resources_known_to_qq():
    resources = PBSQueue("cpu").get_default_resources()

    assert resources.walltime == "24:00:00"
    assert resources.ncpus is None


@pytest.mark.usefixtures("sim")
def test_yaml_of_a_queue_starts_with_its_name():
    text = PBSQueue("cpu").to_yaml()

    assert text.startswith("Queue: cpu\n")
    assert "queue_type: Execution\n" in text


@pytest.mark.usefixtures("sim")
def test_unknown_queue_does_not_exist():
    with pytest.raises(QQError, match="Queue 'nonexistent' does not exist"):
        PBSQueue("nonexistent")


def test_queues_of_unreachable_server_cannot_be_listed(sim):
    sim.set_server_reachable("pbs1.qqsim", False)

    with pytest.raises(QQError, match="Could not retrieve information about queues"):
        PBS.get_queues()


@pytest.mark.parametrize("state_count", ["garbage", ""])
def test_unreadable_job_counts_are_missing(state_count):
    queue = PBSQueue.from_dict("q", None, {"state_count": state_count})

    assert queue.get_running_jobs() is None
    assert queue.get_queued_jobs() == 0
    assert queue.get_other_jobs() == 0


def test_unreadable_numbers_are_missing():
    queue = PBSQueue.from_dict(
        "q", None, {"total_jobs": "many", "resources_max.nodect": "x"}
    )

    assert queue.get_total_jobs() is None
    assert queue.get_max_n_nodes() is None
