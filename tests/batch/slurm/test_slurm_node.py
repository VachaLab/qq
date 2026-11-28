# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
import yaml

from qq_lib.batch.slurm import SlurmNode
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.batch.slurmlumi import SlurmLumi
from qq_lib.batch.slurmlumi.node import SlurmLumiNode
from qq_lib.core.error import QQError
from qq_lib.properties.size import Size


def test_nodes_and_their_resources(sim, sbatch):
    sbatch("-p", "qcpu", "--cpus-per-task=8", "--mem=10G", "wait.sh")
    sbatch(
        "-p", "qgpu", "--cpus-per-task=4", "--mem=4G", "--gpus-per-node=2", "wait.sh"
    )
    sim.wait_for_barrier("wait")

    nodes = {n.get_name(): n for n in SlurmIT4I.get_nodes()}

    assert list(nodes) == ["cn1", "cn2", "cn3", "acn1"]
    cn1, acn1 = nodes["cn1"], nodes["acn1"]
    assert (cn1.get_n_cpus(), cn1.get_n_free_cpus()) == (128, 120)
    assert (cn1.get_n_gpus(), cn1.get_n_free_gpus()) == (None, None)
    assert cn1.get_cpu_memory() == Size.from_string("256gb")
    assert cn1.get_free_cpu_memory() == Size.from_string("246gb")
    assert cn1.get_properties() == ["amd"]
    assert (acn1.get_n_gpus(), acn1.get_n_free_gpus()) == (8, 6)
    assert acn1.get_properties() == ["amd", "a100"]
    assert nodes["cn2"].get_n_free_cpus() == 128
    assert nodes["cn2"].get_free_cpu_memory() == Size.from_string("256gb")
    assert yaml.safe_load(cn1.to_yaml())["NodeName"] == "cn1"
    sim.open_barrier("wait")


def test_single_node(sim):
    _ = sim
    node = SlurmNode("acn1")

    assert node.get_name() == "acn1"
    assert node.get_n_free_gpus() == 8
    assert node.get_local_scratch() == Size(0, "mb")


@pytest.mark.parametrize(
    ("state", "available"),
    [("free", True), ("down", False), ("offline", False)],
)
def test_node_availability(sim, state, available):
    sim.set_node_state("cn2", state)

    assert SlurmNode("cn2").is_available_to_user(sim.env["USER"]) == available


def test_allocated_node_is_available(sim, sbatch):
    sbatch("--cpus-per-task=128", "wait.sh")
    sim.wait_for_barrier("wait")

    assert SlurmNode("cn1").is_available_to_user(sim.env["USER"])
    sim.open_barrier("wait")


@pytest.mark.usefixtures("sim")
def test_unknown_node():
    with pytest.raises(QQError, match="Node 'nonexistent' does not exist"):
        SlurmNode("nonexistent")


def test_nodes_cannot_be_listed_when_slurm_fails(sim):
    sim.fail("scontrol", stderr="slurm_load_node error: Socket timed out")

    with pytest.raises(QQError, match="Could not retrieve information about nodes"):
        SlurmIT4I.get_nodes()


@pytest.mark.parametrize("qqsim_cluster", ["slurm-lumi"], indirect=True)
def test_lumi_nodes_report_cores_not_hardware_threads(sim, sbatch):
    sbatch("-p", "small", "--cpus-per-task=8", "wait.sh")
    sim.wait_for_barrier("wait")

    nodes = {n.get_name(): n for n in SlurmLumi.get_nodes()}

    assert all(isinstance(n, SlurmLumiNode) for n in nodes.values())
    assert (nodes["nid001"].get_n_cpus(), nodes["nid001"].get_n_free_cpus()) == (
        128,
        120,
    )
    assert (nodes["nid002"].get_n_cpus(), nodes["nid002"].get_n_free_cpus()) == (
        128,
        128,
    )
    assert (nodes["nid005"].get_n_gpus(), nodes["nid005"].get_n_cpus()) == (8, 64)
    sim.open_barrier("wait")


@pytest.mark.xfail(
    strict=True,
    reason="BUG-006: AvailableFeatures=(null) of nodes without features is taken for a feature",
)
@pytest.mark.parametrize("qqsim_cluster", ["slurm-lumi"], indirect=True)
@pytest.mark.usefixtures("sim")
def test_node_without_features_has_no_properties():
    assert SlurmNode("nid001").get_properties() == []
