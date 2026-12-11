# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import getpass
import uuid
from pathlib import Path

import pytest

from qq_lib.batch.interface import BatchInterface
from qq_lib.batch.slurm import Slurm
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.batch.slurmlumi import SlurmLumi
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError
from qq_lib.properties.path_pattern import PathPattern
from qq_lib.properties.resubmit_host import WorkHost

USER = getpass.getuser()


@pytest.fixture
def account():
    """A project of its own for each test, because the scratch roots are shared by all tests."""
    return f"PROJ-{uuid.uuid4().hex[:8].upper()}"


@pytest.fixture
def it4i_scratch(account):
    return Path(CFG.slurm_it4i_options.scratch_root) / account.lower()


@pytest.fixture
def lumi_scratch(account):
    """The project directory on LUMI is inside the storage directory."""
    return lambda storage: (
        Path(CFG.slurm_lumi_options.scratch_root) / storage / account.lower()
    )


@pytest.fixture
def job_env(monkeypatch, account):
    """The environment Slurm gives the job, as far as creating the work directory is concerned."""
    monkeypatch.setenv(CFG.env_vars.slurm_job_account, account)
    monkeypatch.delenv(CFG.env_vars.lumi_scratch_type, raising=False)
    return monkeypatch


def test_it4i_work_dir_is_created_on_scratch_of_the_project(job_env, it4i_scratch):
    _ = job_env
    work_dir = SlurmIT4I.create_work_dir_on_scratch("123")

    assert work_dir == it4i_scratch / USER / "qq-jobs" / "job_123"
    assert work_dir.is_dir()
    # a second job of the same user shares the user directory
    assert SlurmIT4I.create_work_dir_on_scratch("124").parent == work_dir.parent


@pytest.mark.parametrize(("blocked", "expected"), [(1, f"{USER}2"), (2, f"{USER}3")])
def test_it4i_work_dir_avoids_unusable_user_directories(
    job_env, it4i_scratch, blocked, expected
):
    _ = job_env
    # e.g. a directory of the same name created by somebody else
    it4i_scratch.mkdir(parents=True, exist_ok=True)
    for name in [USER, f"{USER}2"][:blocked]:
        (it4i_scratch / name).write_text("")

    work_dir = SlurmIT4I.create_work_dir_on_scratch("123")

    assert work_dir == it4i_scratch / expected / "qq-jobs" / "job_123"


def test_it4i_work_dir_cannot_be_created(job_env, it4i_scratch):
    _ = job_env
    it4i_scratch.mkdir(parents=True, exist_ok=True)
    for name in [USER, f"{USER}2", f"{USER}3"]:
        (it4i_scratch / name).write_text("")

    with pytest.raises(QQError, match="for job '123' after 3 attempts"):
        SlurmIT4I.create_work_dir_on_scratch("123")


@pytest.mark.parametrize("batch", [SlurmIT4I, SlurmLumi])
def test_work_dir_requires_an_account(job_env, batch):
    job_env.delenv(CFG.env_vars.slurm_job_account)
    job_env.setenv(CFG.env_vars.lumi_scratch_type, "scratch")

    with pytest.raises(QQError, match="No account is defined for job '123'"):
        batch.create_work_dir_on_scratch("123")


@pytest.mark.parametrize("storage", ["scratch", "flash"])
def test_lumi_work_dir_is_created_on_the_requested_storage(
    job_env, lumi_scratch, storage
):
    job_env.setenv(CFG.env_vars.lumi_scratch_type, storage)

    work_dir = SlurmLumi.create_work_dir_on_scratch("123")

    assert work_dir == lumi_scratch(storage) / USER / "qq-jobs" / "job_123"
    assert work_dir.is_dir()


def test_lumi_work_dir_avoids_unusable_user_directories(job_env, lumi_scratch):
    job_env.setenv(CFG.env_vars.lumi_scratch_type, "flash")
    blocked = lumi_scratch("flash") / USER
    blocked.parent.mkdir(parents=True, exist_ok=True)
    blocked.write_text("")

    work_dir = SlurmLumi.create_work_dir_on_scratch("123")

    assert work_dir.parent.parent == blocked.parent / f"{USER}2"


def test_lumi_work_dir_cannot_be_created(job_env, lumi_scratch):
    job_env.setenv(CFG.env_vars.lumi_scratch_type, "flash")
    directory = lumi_scratch("flash")
    directory.mkdir(parents=True, exist_ok=True)
    for name in [USER, f"{USER}2", f"{USER}3"]:
        (directory / name).write_text("")

    with pytest.raises(QQError, match="on flash for job '123' after 3 attempts"):
        SlurmLumi.create_work_dir_on_scratch("123")


def test_lumi_work_dir_requires_the_storage_type(job_env):
    _ = job_env
    with pytest.raises(QQError, match="'LUMI_SCRATCH_TYPE' is not defined"):
        SlurmLumi.create_work_dir_on_scratch("123")


@pytest.fixture
def files(tmp_path):
    directory = tmp_path / "work"
    directory.mkdir()
    (directory / "a.txt").write_text("a")
    (directory / "b.txt").write_text("b")
    (directory / "sub").mkdir()
    (directory / "sub" / "c.txt").write_text("c")
    return directory


# the host is ignored: on IT4I and LUMI, everything is on storage shared by all nodes
HOST = "cn1.unreachable"


def test_remote_files_are_accessed_directly(files):
    SlurmIT4I.write_remote_file(HOST, files / "new.txt", "content")
    SlurmIT4I.make_remote_dir(HOST, files / "new")
    SlurmIT4I.make_remote_dir(HOST, files / "new")
    SlurmIT4I.move_remote_files(
        HOST, [files / "a.txt", files / "b.txt"], [files / "new" / "a", files / "b2"]
    )

    assert SlurmIT4I.read_remote_file(HOST, files / "new.txt") == "content"
    assert sorted(p.name for p in SlurmIT4I.list_remote_dir(HOST, files)) == [
        "b2",
        "new",
        "new.txt",
        "sub",
    ]
    assert (files / "new" / "a").read_text() == "a"

    SlurmIT4I.delete_remote_dir(HOST, files / "sub")
    assert not (files / "sub").exists()


@pytest.mark.parametrize(
    ("operation", "message"),
    [
        (
            lambda d: SlurmIT4I.read_remote_file(HOST, d / "missing"),
            "Could not read file",
        ),
        (
            lambda d: SlurmIT4I.write_remote_file(HOST, d / "x" / "y", ""),
            "Could not write file",
        ),
        (
            lambda d: SlurmIT4I.make_remote_dir(HOST, d / "x" / "y"),
            "Could not create a directory",
        ),
        (
            lambda d: SlurmIT4I.list_remote_dir(HOST, d / "missing"),
            "Could not list a directory",
        ),
        (
            lambda d: SlurmIT4I.delete_remote_dir(HOST, d / "missing"),
            "Could not delete directory",
        ),
        (
            lambda d: SlurmIT4I.move_remote_files(HOST, [d / "a.txt"], []),
            "must have the same length",
        ),
        (
            lambda d: SlurmIT4I.move_remote_files(HOST, [d / "missing"], [d / "moved"]),
            "Could not move file",
        ),
    ],
)
def test_failed_remote_operations(files, operation, message):
    with pytest.raises(QQError, match=message):
        operation(files)


@pytest.mark.parametrize(
    ("sync", "selection", "copied"),
    [
        (SlurmIT4I.sync_with_exclusions, ["a.txt"], ["b.txt", "sub", "sub/c.txt"]),
        (SlurmIT4I.sync_selected, ["a.txt"], ["a.txt"]),
    ],
)
def test_directories_are_synchronized_locally(tmp_path, files, sync, selection, copied):
    destination = tmp_path / "dest"
    destination.mkdir()

    sync(files, destination, HOST, "cn2.unreachable", [files / s for s in selection])

    assert (
        sorted(str(p.relative_to(destination)) for p in destination.rglob("*"))
        == copied
    )


def test_storage_is_always_shared(tmp_path):
    assert SlurmIT4I.is_shared(tmp_path)
    assert SlurmLumi.is_shared(tmp_path)


def test_jobs_are_resubmitted_from_the_work_host():
    assert SlurmIT4I.get_default_resubmit_hosts() == [WorkHost()]


def test_navigation_stays_on_the_current_machine(tmp_path, qq_log):
    SlurmIT4I.navigate_to_destination("cn1.qqsim", tmp_path)

    assert any("Host 'cn1.qqsim' is not reachable" in m for m in qq_log.messages)
    with pytest.raises(QQError, match="could not change directory"):
        SlurmIT4I.navigate_to_destination("cn1.qqsim", tmp_path / "missing")


@pytest.mark.parametrize(
    ("qqsim_cluster", "expected"),
    [("slurm-it4i", SlurmIT4I), ("slurm-lumi", SlurmLumi)],
    indirect=["qqsim_cluster"],
)
@pytest.mark.usefixtures("sim")
def test_batch_system_is_recognized(expected):
    assert BatchInterface.guess() is expected
    assert not Slurm.is_available()


@pytest.mark.parametrize("batch_system", [SlurmIT4I, SlurmLumi])
def test_patterns_are_expanded_directly(sim, files, batch_system):
    patterns = [PathPattern.from_str(p, files) for p in ("*.txt", "**/c.txt", "x.dat")]

    # the host is unreachable, the patterns are still expanded
    assert batch_system.expand_patterns(HOST, patterns) == [
        files / "a.txt",
        files / "b.txt",
        files / "sub" / "c.txt",
        files / "x.dat",
    ]
    assert not sim.calls("ssh")
