# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import socket

import pytest

from qq_lib.batch.pbs import PBS
from qq_lib.core.error import QQError
from qq_lib.properties.path_pattern import PathPattern

HOST = "node1.qqsim"


@pytest.fixture
def work(tmp_path):
    """A directory for the files of a test (tmp_path also contains the simulator's files)."""
    directory = tmp_path / "work"
    directory.mkdir()
    return directory


@pytest.fixture(params=["shared", "remote"])
def storage(request, monkeypatch):
    """
    Where the operations happen: on shared storage (the job was submitted from shared
    storage) or on a remote host reached over ssh. Both must give the same results.
    """
    # the simulator's environment must be in place before it is changed here
    request.getfixturevalue("sim")
    if request.param == "shared":
        monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    else:
        monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)
    return request.param


def _ssh_commands(sim) -> list[str]:
    return [argv[-1] for argv in sim.calls("ssh")]


def test_read_remote_file(sim, storage, tmp_path):
    (tmp_path / "file.txt").write_text("content")

    assert PBS.read_remote_file(HOST, tmp_path / "file.txt") == "content"
    assert bool(sim.calls("ssh")) is (storage == "remote")


@pytest.mark.usefixtures("storage")
def test_write_remote_file_creates_or_replaces_the_file(tmp_path):
    (tmp_path / "old.txt").write_text("old content")

    PBS.write_remote_file(HOST, tmp_path / "new.txt", "new")
    PBS.write_remote_file(HOST, tmp_path / "old.txt", "replaced")

    assert (tmp_path / "new.txt").read_text() == "new"
    assert (tmp_path / "old.txt").read_text() == "replaced"


@pytest.mark.usefixtures("storage")
def test_make_remote_dir_accepts_existing_directory(tmp_path):
    PBS.make_remote_dir(HOST, tmp_path / "new")
    PBS.make_remote_dir(HOST, tmp_path / "new")

    assert (tmp_path / "new").is_dir()


@pytest.mark.usefixtures("storage")
def test_list_remote_dir_lists_all_entries(work):
    for name in ("a.txt", ".hidden", "sub"):
        (work / name).touch()

    entries = PBS.list_remote_dir(HOST, work)

    assert sorted(entries) == sorted(work / n for n in ("a.txt", ".hidden", "sub"))


@pytest.mark.usefixtures("storage")
def test_move_remote_files(work):
    for name in ("a.txt", "with space.txt"):
        (work / name).write_text(name)

    PBS.move_remote_files(
        HOST,
        [work / "a.txt", work / "with space.txt"],
        [work / "b.txt", work / "moved space.txt"],
    )

    assert sorted(p.name for p in work.iterdir()) == ["b.txt", "moved space.txt"]
    assert (work / "b.txt").read_text() == "a.txt"


@pytest.mark.usefixtures("storage")
def test_moving_needs_a_destination_for_every_file(tmp_path):
    with pytest.raises(QQError, match="must have the same length"):
        PBS.move_remote_files(HOST, [tmp_path / "a", tmp_path / "b"], [tmp_path / "c"])


@pytest.mark.parametrize("host", [socket.getfqdn(), HOST])
def test_delete_remote_dir(sim, tmp_path, host):
    (tmp_path / "dir" / "sub").mkdir(parents=True)
    (tmp_path / "dir" / "sub" / "file").touch()

    PBS.delete_remote_dir(host, tmp_path / "dir")

    assert not (tmp_path / "dir").exists()
    # the directory is deleted directly when it is on this host
    assert bool(sim.calls("ssh")) is (host != socket.getfqdn())


@pytest.mark.parametrize("host", [socket.getfqdn(), HOST])
@pytest.mark.usefixtures("sim")
def test_deleting_missing_directory_fails(tmp_path, host):
    with pytest.raises(QQError, match="delete"):
        PBS.delete_remote_dir(host, tmp_path / "missing")


@pytest.fixture
def source(tmp_path):
    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    for path in ("a.txt", "b.txt", "sub/a.txt", "sub/c.txt"):
        (src / path).write_text(path)
    return src


@pytest.mark.parametrize(
    "hosts", [(None, None), (HOST, None), (None, HOST), (socket.getfqdn(), HOST)]
)
@pytest.mark.usefixtures("storage")
def test_sync_with_exclusions_copies_everything_except_the_excluded_paths(
    tmp_path, source, hosts
):
    dest = tmp_path / "dest"
    dest.mkdir()
    (dest / "kept.txt").write_text("kept")

    PBS.sync_with_exclusions(
        source, dest, *hosts, [source / "a.txt", source / "sub" / "c.txt"]
    )

    copied = sorted(str(p.relative_to(dest)) for p in dest.rglob("*") if p.is_file())
    # only the given paths are excluded, not files with the same name elsewhere
    assert copied == ["b.txt", "kept.txt", "sub/a.txt"]


@pytest.mark.parametrize("hosts", [(None, None), (HOST, None), (None, HOST)])
@pytest.mark.usefixtures("storage")
def test_sync_selected_copies_only_the_selected_paths(tmp_path, source, hosts):
    dest = tmp_path / "dest"
    dest.mkdir()

    PBS.sync_selected(source, dest, *hosts, [source / "b.txt", source / "sub"])

    copied = sorted(str(p.relative_to(dest)) for p in dest.rglob("*") if p.is_file())
    assert copied == ["b.txt", "sub/a.txt", "sub/c.txt"]


@pytest.mark.parametrize("sync", [PBS.sync_with_exclusions, PBS.sync_selected])
def test_sync_between_two_remote_hosts_is_refused(
    sim, monkeypatch, tmp_path, source, sync
):
    monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)

    with pytest.raises(QQError, match="cannot both be remote"):
        sync(source, tmp_path / "dest", HOST, "node2.qqsim", [])

    assert sim.calls("ssh") == []


@pytest.mark.parametrize(
    ("operation", "message"),
    [
        (lambda d: PBS.read_remote_file(HOST, d / "f"), "Could not read remote file"),
        (
            lambda d: PBS.write_remote_file(HOST, d / "f", "x"),
            "Could not write to remote file",
        ),
        (
            lambda d: PBS.make_remote_dir(HOST, d / "new"),
            "Could not make remote directory",
        ),
        (lambda d: PBS.list_remote_dir(HOST, d), "Could not list remote directory"),
        (lambda d: PBS.delete_remote_dir(HOST, d), "Could not delete remote directory"),
        (
            lambda d: PBS.move_remote_files(HOST, [d / "f"], [d / "g"]),
            "Could not move files",
        ),
        (
            lambda d: PBS.sync_with_exclusions(d, d / "x", HOST, None, []),
            "Could not rsync files",
        ),
    ],
)
def test_operations_on_unreachable_host_fail(
    sim, monkeypatch, tmp_path, operation, message
):
    monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)
    (tmp_path / "f").touch()
    sim.set_host_reachable(HOST, False)

    with pytest.raises(QQError, match=message):
        operation(tmp_path)


@pytest.mark.parametrize(
    "operation",
    [
        lambda d: PBS.read_remote_file(HOST, d / "missing.txt"),
        lambda d: PBS.write_remote_file(HOST, d / "dir", "content"),
        lambda d: PBS.make_remote_dir(HOST, d / "file.txt" / "sub"),
        lambda d: PBS.list_remote_dir(HOST, d / "missing"),
    ],
)
def test_failure_on_shared_storage_falls_back_to_the_host(
    sim, monkeypatch, tmp_path, qq_log, operation
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    (tmp_path / "dir").mkdir()
    (tmp_path / "file.txt").touch()

    # the operation fails on the host as well, so the error of the fallback is reported
    with pytest.raises(QQError):
        operation(tmp_path)

    assert "on shared storage" in qq_log.text
    assert len(sim.calls("ssh")) == 1


def test_after_a_failure_on_shared_storage_operations_go_through_the_host(
    sim, monkeypatch, tmp_path
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    (tmp_path / "file.txt").write_text("content")
    with pytest.raises(QQError):
        PBS.read_remote_file(HOST, tmp_path / "missing.txt")

    assert PBS.read_remote_file(HOST, tmp_path / "file.txt") == "content"

    assert len(sim.calls("ssh")) == 2


def test_failed_move_on_shared_storage_moves_only_the_remaining_files_on_the_host(
    sim, monkeypatch, tmp_path
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    (tmp_path / "a").touch()

    with pytest.raises(QQError, match="Could not move files"):
        PBS.move_remote_files(
            HOST,
            [tmp_path / "a", tmp_path / "missing"],
            [tmp_path / "b", tmp_path / "c"],
        )

    assert (tmp_path / "b").exists()
    [command] = _ssh_commands(sim)
    assert "missing" in command
    assert f"{tmp_path / 'a'}" not in command


def test_failed_sync_on_shared_storage_falls_back_to_the_host(
    sim, monkeypatch, tmp_path, source, qq_log
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    # rsync fails when the destination's parent does not exist
    dest = tmp_path / "missing" / "dest"

    with pytest.raises(QQError, match="Could not rsync files"):
        PBS.sync_with_exclusions(source, dest, HOST, None, [])

    assert "Could not sync directories on shared storage" in qq_log.text
    assert sim.calls("ssh")


@pytest.mark.usefixtures("sim")
def test_sync_that_does_not_finish_in_time_fails(sim, monkeypatch, tmp_path, source):
    monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)
    sim.hang("ssh", 10)

    with pytest.raises(QQError, match="connection timed out after 2 seconds"):
        PBS.sync_with_exclusions(source, tmp_path / "dest", HOST, None, [])


def _patterns(directory, *patterns):
    return [PathPattern.from_str(p, directory) for p in patterns]


@pytest.fixture
def tree(work):
    """Files and directories for expanding patterns."""
    for name in (
        "a.trr",
        "b.trr",
        ".hidden.trr",
        "with space.trr",
        "x$(echo injected).trr",
        "frames/1.xtc",
        "frames/deep/2.xtc",
        "notes.txt",
    ):
        (work / name).parent.mkdir(parents=True, exist_ok=True)
        (work / name).write_text("")
    return work


@pytest.mark.parametrize(
    ("patterns", "expected"),
    [
        # plain paths are returned even if they do not exist
        (["notes.txt", "missing.dat"], ["notes.txt", "missing.dat"]),
        # globs match dotfiles and file names with special characters, sorted
        (
            ["*.trr"],
            [
                ".hidden.trr",
                "a.trr",
                "b.trr",
                "with space.trr",
                "x$(echo injected).trr",
            ],
        ),
        (["?.trr", "[a].trr"], ["a.trr", "b.trr"]),
        (["**/*.xtc"], ["frames/1.xtc", "frames/deep/2.xtc"]),
        (["frames/*"], ["frames/1.xtc", "frames/deep"]),
        # a trailing slash matches only directories
        (["*/"], ["frames"]),
        # patterns that match nothing are dropped
        (["*.gro"], []),
        # duplicates are removed, the patterns keep their order
        (["b.trr", "[ab].trr", "notes.txt"], ["b.trr", "a.trr", "notes.txt"]),
        ([], []),
    ],
)
def test_expand_patterns(sim, storage, tree, patterns, expected):
    expanded = PBS.expand_patterns(HOST, _patterns(tree, *patterns))

    assert expanded == [tree / name for name in expected]
    assert bool(sim.calls("ssh")) is (storage == "remote" and bool(patterns))


@pytest.mark.usefixtures("storage")
def test_expand_patterns_outside_the_directory(tree, tmp_path):
    (tmp_path / "ff").mkdir()
    (tmp_path / "ff" / "lipid.itp").write_text("")

    assert PBS.expand_patterns(HOST, _patterns(tree, "../ff/*.itp")) == [
        tmp_path / "ff" / "lipid.itp"
    ]


def test_expand_patterns_on_the_current_host_never_uses_ssh(sim, tree, monkeypatch):
    monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)

    assert PBS.expand_patterns(socket.getfqdn(), _patterns(tree, "*.txt")) == [
        tree / "notes.txt"
    ]
    assert PBS.expand_patterns(None, _patterns(tree, "*.txt")) == [tree / "notes.txt"]
    assert not sim.calls("ssh")


def test_expand_patterns_on_unreachable_host_fails(sim, tree, monkeypatch):
    monkeypatch.delenv("QQ_SHARED_SUBMIT", raising=False)
    sim.set_host_reachable(HOST, False)

    with pytest.raises(QQError, match="Could not expand paths on 'node1.qqsim'"):
        PBS.expand_patterns(HOST, _patterns(tree, "*.trr"))


def test_expand_patterns_on_shared_storage_does_not_need_the_host(
    sim, tree, monkeypatch
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")
    sim.set_host_reachable(HOST, False)

    assert PBS.expand_patterns(HOST, _patterns(tree, "a.*", "missing.dat")) == [
        tree / "a.trr",
        tree / "missing.dat",
    ]


def test_expand_patterns_on_shared_storage_uses_the_host_for_invisible_directories(
    sim, tree, monkeypatch
):
    monkeypatch.setenv("QQ_SHARED_SUBMIT", "true")

    # the base directory of the pattern does not exist here, so it may exist on the host
    assert PBS.expand_patterns(HOST, _patterns(tree, "a.trr", "missing/*.trr")) == [
        tree / "a.trr"
    ]
    assert len(sim.calls("ssh")) == 1

    # unlike other operations, this does not stop qq from using shared storage
    (tree / "file.txt").write_text("content")
    assert PBS.read_remote_file(HOST, tree / "file.txt") == "content"
    assert len(sim.calls("ssh")) == 1
