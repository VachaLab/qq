# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from pathlib import Path

import pytest

from qq_lib.core.error import QQError
from qq_lib.properties.path_pattern import (
    PathPattern,
    build_expansion_script,
    parse_expansion_output,
)

INPUT = Path("/storage/home/user/job")
WORK = Path("/scratch/user/job_1")


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("a.txt", "/storage/home/user/job/a.txt"),
        ("*.trr", "/storage/home/user/job/*.trr"),
        ("sub/**/*.trr", "/storage/home/user/job/sub/**/*.trr"),
        ("./a.txt", "/storage/home/user/job/a.txt"),
        ("../ff/*.itp", "/storage/home/user/ff/*.itp"),
        ("sub//a.txt", "/storage/home/user/job/sub/a.txt"),
        ("/elsewhere/*.itp", "/elsewhere/*.itp"),
        ("/elsewhere/../ff/x.itp", "/ff/x.itp"),
        # a trailing slash makes a glob pattern match only directories
        ("frames*/", "/storage/home/user/job/frames*/"),
        ("/", "/"),
    ],
)
def test_from_str_anchors_and_normalizes(pattern, expected):
    assert PathPattern.from_str(pattern, INPUT).pattern == expected


@pytest.mark.parametrize("pattern", ["", "a\0b"])
def test_from_str_rejects_invalid_patterns(pattern):
    with pytest.raises(QQError):
        PathPattern.from_str(pattern, INPUT)


@pytest.mark.parametrize("pattern", ["", "relative/*.trr", "/a\0b"])
def test_invalid_patterns_are_refused(pattern):
    with pytest.raises(QQError):
        PathPattern(pattern)


def test_str_is_the_pattern():
    assert str(PathPattern("/job/*.trr")) == "/job/*.trr"


@pytest.mark.parametrize(
    ("pattern", "is_glob"),
    [
        ("/job/a.txt", False),
        ("/job/*.trr", True),
        ("/job/a?.txt", True),
        ("/job/[ab].txt", True),
        ("/job/**/x", True),
    ],
)
def test_is_glob(pattern, is_glob):
    assert PathPattern(pattern).is_glob() is is_glob


@pytest.mark.parametrize(
    ("pattern", "base_dir"),
    [
        ("/job/*.trr", "/job"),
        ("/job/sub/**/*.trr", "/job/sub"),
        ("/job/run*/out/x.dat", "/job"),
        ("/*", "/"),
        ("/job/a.txt", "/job"),
        ("/", "/"),
    ],
)
def test_base_dir(pattern, base_dir):
    assert PathPattern(pattern).base_dir() == Path(base_dir)


@pytest.mark.parametrize(
    ("pattern", "relocated"),
    [
        # patterns inside the source directory keep their relative location
        (f"{INPUT}/*.tmp", f"{WORK}/*.tmp"),
        (f"{INPUT}/sub/**/*.tmp", f"{WORK}/sub/**/*.tmp"),
        (f"{INPUT}/frames*/", f"{WORK}/frames*/"),
        (f"{INPUT}/a.txt", f"{WORK}/a.txt"),
        # other patterns are matched by name
        ("/elsewhere/data/*.big", f"{WORK}/*.big"),
        ("/elsewhere/*/data.txt", f"{WORK}/data.txt"),
        # a directory merely sharing a prefix with the source is not inside it
        (f"{INPUT}2/x.txt", f"{WORK}/x.txt"),
    ],
)
def test_relocate(pattern, relocated):
    assert PathPattern(pattern).relocate(INPUT, WORK) == PathPattern(relocated)


def test_patterns_are_hashable_and_comparable():
    patterns = [PathPattern("/job/*.trr"), PathPattern("/job/*.trr"), PathPattern("/x")]

    assert list(dict.fromkeys(patterns)) == [
        PathPattern("/job/*.trr"),
        PathPattern("/x"),
    ]


def test_expansion_script_quotes_patterns():
    script = build_expansion_script(
        [PathPattern("/job/it's *.trr"), PathPattern("/job/$(rm -rf ~)")]
    )

    assert """'/job/it'"'"'s *.trr'""" in script
    assert "'/job/$(rm -rf ~)'" in script


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        (b"qq-pattern-expansion\0", []),
        (b"qq-pattern-expansion\0/a\0/b c\0", ["/a", "/b c"]),
        # anything printed by the shell's startup files is skipped
        (b"Welcome!\nqq-pattern-expansion\0/a\0", ["/a"]),
        (b"noise\0more noise\0qq-pattern-expansion\0/a\0", ["/a"]),
        # file names containing newlines are kept intact
        (b"qq-pattern-expansion\0/a\nb\0", ["/a\nb"]),
    ],
)
def test_parse_expansion_output(output, expected):
    assert parse_expansion_output(output) == [Path(p) for p in expected]


def test_parse_expansion_output_without_the_marker_fails():
    with pytest.raises(QQError, match="not valid"):
        parse_expansion_output(b"/a\0/b\0")
