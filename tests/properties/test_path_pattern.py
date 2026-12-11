# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from pathlib import Path

import pytest

from qq_lib.batch.interface import BatchInterface
from qq_lib.core.error import QQError
from qq_lib.properties.path_pattern import (
    PathPattern,
    build_expansion_script,
    expand_relocated,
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
        (f"{INPUT}/*.tmp", f"{WORK}/*.tmp"),
        (f"{INPUT}/sub/**/*.tmp", f"{WORK}/sub/**/*.tmp"),
        (f"{INPUT}/frames*/", f"{WORK}/frames*/"),
        (f"{INPUT}/a.txt", f"{WORK}/a.txt"),
    ],
)
def test_relocate_keeps_the_relative_location(pattern, relocated):
    assert PathPattern(pattern).relocate(INPUT, WORK) == PathPattern(relocated)


@pytest.mark.parametrize(
    "pattern",
    [
        "/elsewhere/data/*.big",
        # a directory merely sharing a prefix with the source is not inside it
        f"{INPUT}2/x.txt",
        # the source itself
        f"{INPUT}",
    ],
)
def test_relocate_outside_the_source(pattern):
    assert PathPattern(pattern).relocate(INPUT, WORK) is None


def test_expand_relocated(tmp_path):
    source, work, elsewhere = tmp_path / "input", tmp_path / "work", tmp_path / "else"
    for path in (
        work / "a.tmp",
        work / "sub" / "b.tmp",
        work / "x.big",
        work / "y.big",
        elsewhere / "x.big",
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    patterns = [
        PathPattern.from_str(p, source)
        for p in ("*.tmp", "sub/*.tmp", "../else/*.big", "../else/missing/*")
    ]
    calls = []

    def expand(host, patterns):
        calls.append((host, [str(p) for p in patterns]))
        return BatchInterface.expand_patterns(None, patterns)

    expanded = expand_relocated(patterns, [source], work, "worker", "origin", expand)

    # patterns inside the source are expanded in the destination,
    # other patterns where they point, and the matched files are mapped by name
    assert expanded == [work / "a.tmp", work / "sub" / "b.tmp", work / "x.big"]
    assert calls == [
        ("worker", [f"{work}/*.tmp", f"{work}/sub/*.tmp"]),
        ("origin", [f"{elsewhere}/*.big", f"{elsewhere}/missing/*"]),
    ]


def test_expand_relocated_uses_the_first_source_containing_the_pattern(tmp_path):
    source, archive, work = (
        tmp_path / "input",
        tmp_path / "input" / "storage",
        tmp_path / "work",
    )
    (work / "storage").mkdir(parents=True)
    (work / "job0002.log").touch()
    (work / "storage" / "job0002.log").touch()
    patterns = [PathPattern.from_str("storage/*.log", source)]

    expanded = expand_relocated(
        patterns, [archive, source], work, None, None, BatchInterface.expand_patterns
    )

    assert expanded == [work / "job0002.log"]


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
