# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import os
import subprocess
import sys
from pathlib import Path

import pytest

from qq_lib.core import logical_paths


@pytest.fixture(autouse=True)
def restore_cwd():
    """Return to the original (logical) working directory after each test."""
    original = logical_paths.logical_cwd()
    yield
    os.chdir(original)


@pytest.fixture
def fs(tmp_path):
    """
    Create a filesystem with a symlinked prefix:

        <tmp>/real/home/alice/project/run1    (physical)
        <tmp>/link -> <tmp>/real              (logical prefix)

    Returns (physical_root, logical_root), both with all symlinks
    in `tmp_path` itself resolved, so tests also work where the
    temporary directory is behind a symlink (e.g. macOS).
    """
    base = tmp_path.resolve()
    physical = base / "real"
    (physical / "home" / "alice" / "project" / "run1").mkdir(parents=True)
    logical = base / "link"
    try:
        logical.symlink_to(physical, target_is_directory=True)
    except OSError:
        # symlinks not supported
        pytest.skip()
    return physical, logical


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        # absolute paths (below the symlinked prefix), as a Path or a string
        ("/home/bob", "home/bob"),
        ("/home/./bob", "home/bob"),
        ("/home/alice/../bob", "home/bob"),
        # relative paths
        ("project", "home/alice/project"),
        ("project/run1", "home/alice/project/run1"),
        ("..", "home"),
        ("../..", ""),
        (".", "home/alice"),
        ("project/../project/run1", "home/alice/project/run1"),
    ],
)
@pytest.mark.parametrize("as_path", [True, False])
def test_chdir_keeps_the_symlinked_path(fs, target, expected, as_path):
    physical, logical = fs
    (physical / "home" / "bob").mkdir()
    os.chdir(logical / "home" / "alice")
    if target.startswith("/"):
        target = f"{logical}{target}"

    os.chdir(Path(target) if as_path else target)

    assert logical_paths.logical_cwd() == logical / expected
    # the process really is in the directory
    assert Path.cwd() == physical / expected


def test_chdir_calls_accumulate(fs):
    _, logical = fs
    os.chdir(logical / "home" / "alice")

    os.chdir("project")
    os.chdir("run1")
    os.chdir("..")

    assert logical_paths.logical_cwd() == logical / "home" / "alice" / "project"


def test_chdir_to_root():
    os.chdir("/")

    assert logical_paths.logical_cwd() == Path("/")


@pytest.mark.parametrize(
    "path, base, expected",
    [
        # already absolute path is returned as-is
        (
            Path("/mnt/shared/home/alice/file.txt"),
            None,
            Path("/mnt/shared/home/alice/file.txt"),
        ),
        # absolute path with dot components gets normalized
        (
            Path("/mnt/shared/home/alice/./subdir/../file.txt"),
            None,
            Path("/mnt/shared/home/alice/file.txt"),
        ),
        # relative path is anchored to provided base
        (
            Path("file.txt"),
            Path("/mnt/shared/home/alice"),
            Path("/mnt/shared/home/alice/file.txt"),
        ),
        # relative path with .. is resolved against base
        (
            Path("../bob/file.txt"),
            Path("/mnt/shared/home/alice"),
            Path("/mnt/shared/home/bob/file.txt"),
        ),
        # deep relative path with multiple .. components
        (
            Path("../../projects/file.txt"),
            Path("/mnt/shared/home/alice/subdir"),
            Path("/mnt/shared/home/projects/file.txt"),
        ),
        # dot-only relative path resolves to base itself
        (Path(), Path("/mnt/shared/home/alice"), Path("/mnt/shared/home/alice")),
        # relative path with redundant separators (via string construction)
        (
            Path("subdir/./nested/../file.txt"),
            Path("/mnt/shared/home/alice"),
            Path("/mnt/shared/home/alice/subdir/file.txt"),
        ),
    ],
)
def test_logical_resolve(path, base, expected):
    assert logical_paths.logical_resolve(path, base=base) == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [("file.txt", "home/alice/file.txt"), ("../bob/file.txt", "home/bob/file.txt")],
)
def test_logical_resolve_uses_logical_cwd(fs, path, expected):
    _, logical = fs
    os.chdir(logical / "home" / "alice")

    assert logical_paths.logical_resolve(Path(path)) == logical / expected


@pytest.fixture(autouse=True)
def clear_physical_cache():
    logical_paths._physical.cache_clear()
    yield
    logical_paths._physical.cache_clear()


def test_physical_returns_same_path_without_symlinks(fs):
    physical, _ = fs
    directory = physical / "home" / "alice"
    assert logical_paths._physical(directory) == directory


def test_physical_resolves_symlinks(fs):
    physical, logical = fs
    assert (
        logical_paths._physical(logical / "home" / "alice")
        == physical / "home" / "alice"
    )


def test_physical_returns_none_for_missing_path(fs):
    _, logical = fs
    assert logical_paths._physical(logical / "missing") is None


def test_physical_returns_none_for_broken_symlink(tmp_path):
    broken = tmp_path / "broken"
    try:
        broken.symlink_to(tmp_path / "nowhere")
    except OSError:
        # symlinks not supported
        pytest.skip()

    assert logical_paths._physical(broken) is None


def test_to_logical_maps_physical_path_below_anchor(fs):
    physical, logical = fs
    anchor = logical / "home" / "alice"

    result = logical_paths.to_logical(
        physical / "home" / "alice" / "project" / "run1", anchors=[anchor]
    )

    assert result == anchor / "project" / "run1"


def test_to_logical_maps_physical_anchor_itself(fs):
    physical, logical = fs
    anchor = logical / "home" / "alice"

    result = logical_paths.to_logical(physical / "home" / "alice", anchors=[anchor])

    assert result == anchor


def test_to_logical_maps_through_ancestor_of_anchor(fs):
    physical, logical = fs
    (physical / "home" / "bob").mkdir()
    anchor = logical / "home" / "alice" / "project"

    result = logical_paths.to_logical(physical / "home" / "bob", anchors=[anchor])

    assert result == logical / "home" / "bob"


def test_to_logical_maps_path_that_no_longer_exists(fs):
    physical, logical = fs
    anchor = logical / "home" / "alice"

    result = logical_paths.to_logical(
        physical / "home" / "alice" / "deleted" / "run9", anchors=[anchor]
    )

    assert result == anchor / "deleted" / "run9"


def test_to_logical_uses_existing_ancestor_of_missing_anchor(fs):
    physical, logical = fs
    anchor = logical / "home" / "alice" / "missing"

    result = logical_paths.to_logical(
        physical / "home" / "alice" / "project", anchors=[anchor]
    )

    assert result == logical / "home" / "alice" / "project"


def test_to_logical_leaves_logical_path_unchanged(fs):
    _, logical = fs
    path = logical / "home" / "alice" / "project"

    assert logical_paths.to_logical(path, anchors=[logical / "home"]) == path


def test_to_logical_leaves_unrelated_path_unchanged(fs, tmp_path):
    _, logical = fs
    other = tmp_path.resolve() / "other"
    other.mkdir()

    assert logical_paths.to_logical(other, anchors=[logical / "home"]) == other


def test_to_logical_leaves_path_unchanged_without_symlinked_anchor(fs):
    physical, _ = fs
    path = physical / "home" / "alice" / "project"

    result = logical_paths.to_logical(path, anchors=[physical / "home" / "alice"])

    assert result == path


def test_to_logical_without_anchors_leaves_path_unchanged(fs):
    physical, _ = fs
    path = physical / "home" / "alice"

    assert logical_paths.to_logical(path, anchors=[]) == path


def test_to_logical_normalizes_path(fs):
    physical, logical = fs
    anchor = logical / "home" / "alice"

    result = logical_paths.to_logical(
        physical / "home" / "alice" / "project" / ".." / "project" / "." / "run1",
        anchors=[anchor],
    )

    assert result == anchor / "project" / "run1"


def test_to_logical_anchors_relative_path_to_logical_cwd(fs):
    _, logical = fs
    os.chdir(logical / "home" / "alice")

    result = logical_paths.to_logical(Path("project/run1"), anchors=[logical])

    assert result == logical / "home" / "alice" / "project" / "run1"


def test_to_logical_first_matching_anchor_wins(fs):
    physical, _ = fs
    second_link = physical.parent / "link2"
    second_link.symlink_to(physical, target_is_directory=True)
    first_link = physical.parent / "link"

    result = logical_paths.to_logical(
        physical / "home" / "alice", anchors=[second_link, first_link]
    )

    assert result == second_link / "home" / "alice"


def test_to_logical_default_anchors_use_logical_cwd(fs, monkeypatch, tmp_path):
    physical, logical = fs
    os.chdir(logical / "home" / "alice")
    unrelated_home = tmp_path.resolve() / "unrelated_home"
    unrelated_home.mkdir()
    monkeypatch.setenv("HOME", str(unrelated_home))

    result = logical_paths.to_logical(physical / "home" / "alice" / "project")

    assert result == logical / "home" / "alice" / "project"


def test_to_logical_default_anchors_use_home(fs, monkeypatch, tmp_path):
    physical, logical = fs
    # the working directory has nothing to do with the path
    os.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(logical / "home" / "alice"))

    result = logical_paths.to_logical(physical / "home" / "alice" / "project")

    assert result == logical / "home" / "alice" / "project"


def _logical_cwd_in_subprocess(cwd: Path, pwd: Path) -> Path:
    # a fresh interpreter is needed since the logical cwd is initialized at import time
    src_dir = Path(logical_paths.__file__).parents[2]
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from qq_lib.core.logical_paths import logical_cwd; print(logical_cwd())",
        ],
        cwd=cwd,
        env={**os.environ, "PWD": str(pwd), "PYTHONPATH": str(src_dir)},
        capture_output=True,
        text=True,
        check=True,
    )
    return Path(result.stdout.strip())


def test_logical_cwd_ignores_stale_pwd(tmp_path):
    # e.g. `subprocess.run(["qq", "submit", "job.sh"], cwd=sub)` keeps the parent's PWD
    sub = tmp_path / "sub"
    sub.mkdir()

    assert _logical_cwd_in_subprocess(sub, tmp_path) == sub.resolve()


def test_logical_cwd_keeps_symlinked_pwd(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)

    assert _logical_cwd_in_subprocess(real, link) == link


def test_logical_cwd_ignores_pwd_that_does_not_exist(tmp_path):
    assert _logical_cwd_in_subprocess(tmp_path, tmp_path / "gone") == tmp_path.resolve()
