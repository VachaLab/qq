# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from dataclasses import replace

import pytest
from qqsim import default_pbs_cluster

from qq_lib.batch.pbs import PBS, PBSNode
from qq_lib.core.error import QQError
from qq_lib.properties.size import Size


@pytest.fixture
def qqsim_cluster(request):
    cluster = default_pbs_cluster()
    if getattr(request, "param", None) == "gpu queue for others only":
        server = cluster.servers[0]
        queues = [
            replace(q, acl_users=["somebody"]) if q.name == "gpu" else q
            for q in server.queues
        ]
        cluster = replace(
            cluster, servers=[replace(server, queues=queues), *cluster.servers[1:]]
        )
    return cluster


@pytest.fixture
def running_job(sim, tmp_path):
    script = tmp_path / "wait.sh"
    script.write_text("#!/bin/bash\nqqsim-barrier wait\n")
    script.chmod(0o755)
    sim.command(
        "qsub",
        ["-q", "cpu", "-l", "ncpus=3,mem=4gb,scratch_local=1gb", "wait.sh"],
        tmp_path,
    )
    sim.wait_for_barrier("wait")
    yield
    sim.open_barrier("wait")


@pytest.mark.usefixtures("running_job")
def test_nodes_report_total_and_free_resources():
    nodes = {n.get_name(): n for n in PBS.get_nodes()}

    assert list(nodes) == ["node1", "node2", "gpu1"]
    node1 = nodes["node1"]
    assert node1.get_n_cpus() == 8
    assert node1.get_n_free_cpus() == 5
    assert node1.get_cpu_memory() == Size.from_string("32gb")
    assert node1.get_free_cpu_memory() == Size.from_string("28gb")
    assert node1.get_local_scratch() == Size.from_string("100gb")
    assert node1.get_free_local_scratch() == Size.from_string("99gb")
    assert node1.get_ssd_scratch() == Size.from_string("50gb")
    assert node1.get_free_ssd_scratch() == Size.from_string("50gb")
    assert node1.get_shared_scratch() is None
    assert node1.get_free_shared_scratch() is None
    assert node1.get_n_gpus() is None
    assert node1.get_n_free_gpus() is None
    assert node1.get_properties() == []
    assert nodes["node2"].get_n_free_cpus() == 8


@pytest.mark.usefixtures("sim")
def test_gpu_node_reports_gpus_and_properties():
    node = PBSNode("gpu1")

    assert node.get_n_gpus() == 2
    assert node.get_n_free_gpus() == 2
    assert node.get_gpu_memory() == Size.from_string("16gb")
    assert node.get_free_gpu_memory() == Size.from_string("16gb")
    assert node.get_properties() == ["cuda"]


@pytest.mark.usefixtures("sim")
def test_nodes_of_another_server():
    assert [n.get_name() for n in PBS.get_nodes(server="pbs2.qqsim")] == ["m1"]
    assert PBSNode("m1", "pbs2.qqsim").get_n_cpus() == 4


@pytest.mark.parametrize(
    ("state", "available"), [("free", True), ("down", False), ("offline", False)]
)
def test_availability_of_nodes_depends_on_their_state(sim, state, available):
    sim.set_node_state("node2", state)

    assert PBSNode("node2").is_available_to_user(sim.env["USER"]) is available


def test_node_reserved_for_an_available_queue_is_available(sim):
    assert PBSNode("gpu1").is_available_to_user(sim.env["USER"])


@pytest.mark.parametrize("qqsim_cluster", ["gpu queue for others only"], indirect=True)
def test_node_reserved_for_an_unavailable_queue_is_unavailable(sim):
    assert not PBSNode("gpu1").is_available_to_user(sim.env["USER"])


def test_nodes_of_one_queue_check_the_queue_only_once(sim):
    for node in PBS.get_nodes():
        node.is_available_to_user(sim.env["USER"])
        node.is_available_to_user(sim.env["USER"])

    assert sim.calls("qstat") == [["-Qfw", "gpu"]]


def test_node_reserved_for_a_queue_on_another_server(sim):
    node = PBSNode.from_dict("m1", "pbs2.qqsim", {"state": "free", "queue": "default"})

    assert node.is_available_to_user(sim.env["USER"])
    assert sim.calls("qstat") == [["-Qfw", "default@pbs2.qqsim"]]


@pytest.mark.usefixtures("sim")
def test_yaml_of_a_node_starts_with_its_name():
    text = PBSNode("node1").to_yaml()

    assert text.startswith("Node: node1\n")
    assert "state: free\n" in text


@pytest.mark.usefixtures("sim")
def test_unknown_node_does_not_exist():
    with pytest.raises(QQError, match="Node 'nonexistent' does not exist"):
        PBSNode("nonexistent")


def test_nodes_of_unreachable_server_cannot_be_listed(sim):
    sim.set_server_reachable("pbs1.qqsim", False)

    with pytest.raises(QQError, match="Could not retrieve information about nodes"):
        PBS.get_nodes()


@pytest.mark.parametrize(
    ("info", "getter", "expected"),
    [
        ({"resources_available.ncpus": "many"}, PBSNode.get_n_cpus, None),
        ({"resources_available.mem": "lots"}, PBSNode.get_cpu_memory, None),
        # more assigned than available
        (
            {"resources_available.ncpus": "4", "resources_assigned.ncpus": "8"},
            PBSNode.get_n_free_cpus,
            0,
        ),
        (
            {"resources_available.mem": "1gb", "resources_assigned.mem": "2gb"},
            PBSNode.get_free_cpu_memory,
            Size(0, "kb"),
        ),
        # nothing assigned
        ({"resources_available.ngpus": "2"}, PBSNode.get_n_free_gpus, 2),
    ],
)
def test_unusual_resource_values(info, getter, expected):
    assert getter(PBSNode.from_dict("n", None, info)) == expected


def test_node_without_state_is_unavailable():
    assert not PBSNode.from_dict("n", None, {}).is_available_to_user("user")
