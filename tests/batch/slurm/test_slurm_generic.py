# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
File operations of the generic Slurm backend, which work like those of PBS:
directly on shared storage, and over ssh otherwise. (SlurmIT4I and SlurmLumi
always work directly, because everything is on shared storage there.)
"""

import socket

import pytest

from qq_lib.batch.slurm import Slurm
from qq_lib.properties.path_pattern import PathPattern

HOST = "cn1.qqsim"


@pytest.fixture
def work(tmp_path):
    directory = tmp_path / "work"
    (directory / "sub").mkdir(parents=True)
    (directory / "a.txt").write_text("a")
    (directory / "b.txt").write_text("b")
    (directory / "sub" / "c.txt").write_text("c")
    return directory


@pytest.fixture(params=["shared", "remote"])
def storage(request, monkeypatch):
    request.getfixturevalue("sim")
    if request.param == "shared":
        monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    else:
        monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)
    return request.param


def test_files_and_directories(sim, storage, work):
    Slurm.write_remote_file(HOST, work / "new.txt", "new")
    Slurm.make_remote_dir(HOST, work / "dir")
    Slurm.move_remote_files(HOST, [work / "a.txt"], [work / "dir" / "a.txt"])

    assert Slurm.read_remote_file(HOST, work / "new.txt") == "new"
    assert sorted(p.name for p in Slurm.list_remote_dir(HOST, work)) == [
        "b.txt",
        "dir",
        "new.txt",
        "sub",
    ]
    assert (work / "dir" / "a.txt").read_text() == "a"
    assert bool(sim.calls("ssh")) is (storage == "remote")


@pytest.mark.parametrize("host", [socket.getfqdn(), HOST])
def test_directory_is_deleted_on_its_host(sim, work, host):
    Slurm.delete_remote_dir(host, work / "sub")

    assert not (work / "sub").exists()
    assert bool(sim.calls("ssh")) is (host != socket.getfqdn())


@pytest.mark.usefixtures("storage")
@pytest.mark.parametrize(
    ("sync", "selection", "copied"),
    [
        (Slurm.sync_with_exclusions, ["a.txt"], {"b.txt", "sub", "sub/c.txt"}),
        (Slurm.sync_selected, ["a.txt"], {"a.txt"}),
    ],
)
def test_synchronization(tmp_path, work, sync, selection, copied):
    destination = tmp_path / "dest"
    destination.mkdir()

    sync(work, destination, HOST, None, [work / s for s in selection])

    assert {str(p.relative_to(destination)) for p in destination.rglob("*")} == copied


def test_patterns(sim, storage, work):
    patterns = [PathPattern.from_str(p, work) for p in ("*.txt", "missing.dat")]

    assert Slurm.expand_patterns(HOST, patterns) == [
        work / "a.txt",
        work / "b.txt",
        work / "missing.dat",
    ]
    assert bool(sim.calls("ssh")) is (storage == "remote")
