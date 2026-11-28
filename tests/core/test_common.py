# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import contextlib
import io
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import types
from datetime import timedelta
from pathlib import Path
from time import sleep
from unittest.mock import patch

import pytest
from qqjob import run_in_terminal
from rich.console import Console

from qq_lib.batch.pbs import PBS, PBSJob
from qq_lib.core.common import (
    CFG,
    _kill_process_group,
    available_work_dirs,
    construct_info_file_path,
    construct_loop_job_name,
    convert_absolute_to_relative,
    delayed_spinner,
    dhhmmss_to_duration,
    equals_normalized,
    expand_paths,
    expand_pattern,
    format_duration,
    format_duration_wdhhmmss,
    get_files_with_suffix,
    get_info_file,
    get_info_files,
    get_panel_width,
    get_runtime_files,
    hhmmss_to_duration,
    hhmmss_to_wdhms,
    is_printf_pattern,
    load_yaml_dumper,
    load_yaml_loader,
    printf_to_regex,
    relocate_by_name,
    run_with_timeout,
    split_string_list,
    to_snake_case,
    translate_server,
    wdhms_to_hhmmss,
)
from qq_lib.core.error import QQError


def test_no_files_with_matching_suffix():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # files not matching the suffix
        (tmp_path / "file1.txt").write_text("hello")
        (tmp_path / "file2.doc").write_text("world")

        result = get_files_with_suffix(tmp_path, ".qqinfo")
        assert result == []


def test_multiple_files_with_matching_suffix():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        matching_files = []
        for i in range(3):
            file = tmp_path / f"file{i}.qqout"
            file.write_text(f"content {i}")
            matching_files.append(file)

        (tmp_path / "other.out").write_text("ignore me")

        result = get_files_with_suffix(tmp_path, ".qqout")

        assert sorted(result) == sorted(matching_files)


def test_get_info_file_no_info_file():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        with pytest.raises(QQError, match="No qq job info file found"):
            get_info_file(tmp_path)


def test_get_info_file_one_info_file():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        file = tmp_path / "job.qqinfo"
        file.write_text("some info")

        result = get_info_file(tmp_path)
        assert result == file


def test_get_info_file_multiple_info_files():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        file1 = tmp_path / "job1.qqinfo"
        file1.write_text("info1")
        file2 = tmp_path / "job2.qqinfo"
        file2.write_text("info2")

        with pytest.raises(QQError, match="Multiple"):
            get_info_file(tmp_path)


def test_get_info_file_no_info_files():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        result = get_info_files(tmp_path)
        assert result == []


def test_get_info_file_single_info_file():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        file1 = tmp_path / "job1.qqinfo"
        file1.write_text("info1")

        result = get_info_files(tmp_path)
        assert result == [file1]


def test_get_info_files_multiple_info_files():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        file1 = tmp_path / "job1.qqinfo"
        file1.write_text("info1")
        sleep(0.1)
        file2 = tmp_path / "job2.qqinfo"
        file2.write_text("info2")

        result = get_info_files(tmp_path)
        assert result == [file1, file2]


def test_get_info_files_ignore_non_info_files():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        qq_file = tmp_path / "job1.qqinfo"
        qq_file.write_text("info1")
        other_file = tmp_path / "readme.txt"
        other_file.write_text("not info")

        result = get_info_files(tmp_path)
        assert result == [qq_file]


def test_get_info_files_info_files_in_subdirectories_not_included():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        sub_dir = tmp_path / "sub"
        sub_dir.mkdir()
        file_in_sub = sub_dir / "job1.qqinfo"
        file_in_sub.write_text("info1")

        result = get_info_files(tmp_path)
        assert result == []


def test_get_info_files_sorted(tmp_path):
    file1 = tmp_path / "job1.qqinfo"
    file2 = tmp_path / "job2.qqinfo"
    file3 = tmp_path / "job3.qqinfo"

    file3.write_text("one")
    sleep(0.1)
    file2.write_text("two")
    sleep(0.1)
    file1.write_text("three")

    result = get_info_files(tmp_path)

    assert result == [file3, file2, file1]


def _prompt(call: str, keys: str, tmp_path) -> str:
    """
    Call a prompt of qq in a terminal and press `keys`. Returns the output.

    The prompt is redrawn several times and the keys are pressed again each time,
    since a key pressed before the prompt reads the keyboard may be lost.
    """
    code = f"from qq_lib.core.common import *; print('RESULT', repr({call}))"
    exit_code, output = run_in_terminal(
        [sys.executable, "-c", code], dict(os.environ), tmp_path, {"PROMPT": keys}
    )
    assert exit_code == 0, output
    return output


def _result(output: str) -> str:
    """What the prompt returned (keys echoed by the terminal may appear around it)."""
    match = re.search(r"RESULT.*?('[a-z]'|True|False)", output, re.DOTALL)
    assert match, output
    return match.group(1)


@pytest.mark.parametrize(
    ("key", "answer"), [("y", True), ("Y", True), ("n", False), ("x", False)]
)
def test_yes_or_no_prompt(tmp_path, key, answer):
    output = _prompt("yes_or_no_prompt('Do you agree?')", key, tmp_path)

    assert "PROMPT   Do you agree? [y/N]" in output
    assert _result(output) == str(answer)


CHOICES = [("c", "Continue"), ("r", "rerun"), ("x", "cancel")]


@pytest.mark.parametrize(
    ("keys", "choice"), [("c", "c"), ("r", "r"), ("x", "x"), ("C", "c")]
)
def test_choice_prompt_returns_the_chosen_key(tmp_path, keys, choice):
    output = _prompt(f"choice_prompt({CHOICES!r})", keys, tmp_path)

    assert _result(output) == f"'{choice}'"


def test_choice_prompt_waits_for_one_of_its_keys(tmp_path):
    output = _prompt(f"choice_prompt({CHOICES!r})", "n\r r", tmp_path)

    assert _result(output) == "'r'"


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        (CHOICES, "Continue [c], rerun [r], or cancel [x]?"),
        ([("r", "Rerun"), ("x", "cancel")], "Rerun [r] or cancel [x]?"),
    ],
)
def test_choice_prompt_text(tmp_path, options, expected):
    output = _prompt(f"choice_prompt({options!r})", "x", tmp_path)

    assert f"PROMPT   {expected}" in output


@pytest.mark.parametrize(
    "a, b",
    [
        ("hello", "hello"),
        ("Hello", "hello"),
        ("WORLD", "world"),
        ("hello-world", "helloworld"),
        ("a-b-c", "abc"),
        ("hello_world", "helloworld"),
        ("a_b_c", "abc"),
        ("Hello-World_test", "helloworldtest"),
        ("", ""),
    ],
)
def test_equals_normalized_true(a, b):
    assert equals_normalized(a, b) is True


@pytest.mark.parametrize(
    "a, b",
    [
        ("hello", "world"),
        ("hello_world", "hello-worldx"),
        ("", "nonempty"),
    ],
)
def test_equals_normalized_false(a, b):
    assert equals_normalized(a, b) is False


def test_convert_absolute_to_relative_success(tmp_path):
    target = tmp_path
    file1 = target / "a.txt"
    file2 = target / "subdir" / "b.txt"
    file2.parent.mkdir()
    file1.write_text("data1")
    file2.write_text("data2")

    result = convert_absolute_to_relative([file1, file2], target)

    assert result == [Path("a.txt"), Path("subdir") / "b.txt"]


def test_convert_absolute_to_relative_file_outside_target(tmp_path):
    target = tmp_path / "target"
    outside = tmp_path / "outside.txt"
    target.mkdir()
    outside.write_text("oops")

    with pytest.raises(QQError, match="is not in target directory"):
        convert_absolute_to_relative([outside], target)


def test_convert_absolute_to_relative_empty_list(tmp_path):
    target = tmp_path
    result = convert_absolute_to_relative([], target)
    assert result == []


def test_convert_absolute_to_relative_mixed_inside_and_outside(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    inside = target / "file.txt"
    inside.write_text("inside")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside")

    with pytest.raises(QQError):
        convert_absolute_to_relative([inside, outside], target)


@pytest.mark.parametrize(
    "input_str,expected",
    [
        ("0:00:00", "0s"),
        ("0:00:09", "9s"),
        ("0:03:00", "3m"),
        ("1:05:07", "1h5m7s"),
        ("10:00:00", "10h"),
        ("24:00:00", "1d"),
        ("168:00:00", "1w"),
        ("195:04:05", "1w1d3h4m5s"),
        ("219:04:05", "1w2d3h4m5s"),
        ("72:12:02", "3d12m2s"),
        ("170:00:48", "1w2h48s"),
        ("1:30:00", "1h30m"),
        ("49:00:00", "2d1h"),
        ("168:00:11", "1w11s"),
    ],
)
def test_hhmmss_to_wdhms(input_str, expected):
    assert hhmmss_to_wdhms(input_str) == expected


@pytest.mark.parametrize(
    "invalid_input",
    [
        "1:60:00",
        "1:00:60",
        "abc",
        "1:2",
        "1::2",
        "24:00:00:00",
        "1:2:3:4",
        "1:2:60",
        "-1:00:00",
        "1:-2:00",
        "1:00:-5",
    ],
)
def test_hhmmss_to_wdhms_invalid_strings(invalid_input):
    with pytest.raises(QQError):
        hhmmss_to_wdhms(invalid_input)


@pytest.mark.parametrize(
    "input_str,expected",
    [
        ("0:00:00", "0s"),
        ("0:00:01", "1s"),
        ("0:01:00", "1m"),
        ("1:00:00", "1h"),
        ("24:00:00", "1d"),
        ("168:00:00", "1w"),
        ("192:30:15", "1w1d30m15s"),
    ],
)
def test_hhmmss_to_wdhms_edge_cases(input_str, expected):
    assert hhmmss_to_wdhms(input_str) == expected


@pytest.mark.parametrize(
    "input_str,expected",
    [
        ("49:00:00", "2d1h"),
        ("90:00:00", "3d18h"),
        ("1:30:00", "1h30m"),
        ("3600:00:00", "21w3d"),
    ],
)
def test_hhmmss_to_wdhms_large_values(input_str, expected):
    assert hhmmss_to_wdhms(input_str) == expected


@pytest.mark.parametrize(
    "input_str,expected",
    [
        # seconds only
        ("45s", "0:00:45"),
        ("5s", "0:00:05"),
        # minutes only
        ("3m", "0:03:00"),
        # hours only
        ("10h", "10:00:00"),
        # days and weeks only
        ("1d", "24:00:00"),
        ("1w", "168:00:00"),
        # combined compact and space-separated
        ("1w2d3h4m5s", "219:04:05"),
        ("1w  2d 3h 4m 5s", "219:04:05"),
        ("1w  2d3h   4m5s", "219:04:05"),
        # case insensitive units
        ("1W 2D 3H 4M 5S", "219:04:05"),
        ("1w 2D 3h 4M 5s", "219:04:05"),
        # padding
        ("1h 5m 7s", "1:05:07"),
        ("0h 0m 9s", "0:00:09"),
        # skipped values
        ("1d 1s", "24:00:01"),
        ("3d 12m 2s", "72:12:02"),
        ("1w 2h 48s", "170:00:48"),
        # empty or whitespace treated as zero
        ("", "0:00:00"),
        ("   ", "0:00:00"),
        # multiple same units accumulate
        ("1h 2h 30m", "3:30:00"),
        ("1d 24h", "48:00:00"),
        # large values and rollover
        ("90m", "1:30:00"),
        ("3600s", "1:00:00"),
        ("1w 90m 3666s", "170:31:06"),
        # zero values
        ("0h 0m 0s", "0:00:00"),
        ("0w 0d", "0:00:00"),
    ],
)
def test_wdhms_to_hhmmss_valid(input_str, expected):
    assert wdhms_to_hhmmss(input_str) == expected


@pytest.mark.parametrize(
    "invalid_input",
    [
        "1h abc 2m",
        "foo",
        "1h2x",
        "1.5h",
        "0.5m",
    ],
)
def test_wdhms_to_hhmmss_invalid(invalid_input):
    with pytest.raises(QQError):
        wdhms_to_hhmmss(invalid_input)


@pytest.mark.parametrize(
    "pattern, test_string, should_match",
    [
        # simple zero-padded
        ("md%04d", "md0001", True),
        ("md%04d", "md1234", True),
        ("md%04d", "md123", False),
        ("md%04d", "md12345", False),
        # simple non-padded
        ("file%d", "file1", True),
        ("file%d", "file12345", True),
        ("file%d", "file", False),
        ("file%d", "file12a", False),
        # multiple placeholders
        ("file%03d_part%02d", "file001_part01", True),
        ("file%03d_part%02d", "file123_part99", True),
        ("file%03d_part%02d", "file12_part01", False),
        ("file%03d_part%02d", "file123_part1", False),
        # literal characters
        ("data(%d).txt", "data(12).txt", True),
        ("data(%d).txt", "data12.txt", False),
        # no placeholders
        ("readme.txt", "readme.txt", True),
        ("readme.txt", "readme1.txt", False),
        # adjacent placeholders
        ("%02d%03d", "01123", True),
        ("%02d%03d", "123", False),
    ],
)
def test_printf_to_regex(pattern, test_string, should_match):
    regex = printf_to_regex(pattern)
    match = re.fullmatch(regex, test_string) is not None
    assert match == should_match


@pytest.mark.parametrize(
    "pattern, expected_regex",
    [
        ("md%04d", r"md\d{4}"),
        ("file%d", r"file\d+"),
        ("file%03d_part%02d", r"file\d{3}_part\d{2}"),
        ("data(%d).txt", r"data\(\d+\)\.txt"),
        ("readme.txt", r"readme\.txt"),
        ("%02d%03d", r"\d{2}\d{3}"),
    ],
)
def test_regex_generation(pattern, expected_regex):
    assert printf_to_regex(pattern) == expected_regex


@pytest.mark.parametrize(
    "pattern, expected",
    [
        # simple cases
        ("md%04d", True),
        ("file%d", True),
        ("file%03d_part%02d", True),
        # no placeholders
        ("readme.txt", False),
        ("data_123.txt", False),
        ("md\\d{4}", False),
        # mixed text
        ("prefix%05d_suffix", True),
        ("start%0dend", True),
        ("%d", True),
        ("%0d", True),
        ("%", False),
        ("%05", False),
        ("%x", False),
    ],
)
def test_is_printf_pattern(pattern, expected):
    assert is_printf_pattern(pattern) == expected


def test_split_string_list_none_or_empty():
    # None input
    assert split_string_list(None) == []
    # empty string
    assert split_string_list("") == []


def test_split_string_list_whitespace(tmp_path):
    string = (
        f"{tmp_path / 'file1.txt'} {tmp_path / 'file2.txt'}\t{tmp_path / 'file3.txt'}"
    )
    expected = [
        str(tmp_path / "file1.txt"),
        str(tmp_path / "file2.txt"),
        str(tmp_path / "file3.txt"),
    ]
    assert split_string_list(string) == expected


def test_split_string_list_commas_and_colons(tmp_path):
    string = (
        f"{tmp_path / 'file1.txt'},{tmp_path / 'file2.txt'}:{tmp_path / 'file3.txt'}"
    )
    expected = [
        str(tmp_path / "file1.txt"),
        str(tmp_path / "file2.txt"),
        str(tmp_path / "file3.txt"),
    ]
    assert split_string_list(string) == expected


def test_split_string_list_mixed_separators(tmp_path):
    string = f"{tmp_path / 'file1.txt'}, {tmp_path / 'file2.txt'}:{tmp_path / 'file3.txt'} {tmp_path / 'file4.txt'}"
    expected = [
        str(tmp_path / "file1.txt"),
        str(tmp_path / "file2.txt"),
        str(tmp_path / "file3.txt"),
        str(tmp_path / "file4.txt"),
    ]
    assert split_string_list(string) == expected


def test_split_string_list_mixed_separators_glob_patterns(tmp_path):
    string = f"{tmp_path / 'file*.txt'}, {tmp_path / 'file2.txt'}:{tmp_path / 'file??.txt'} {tmp_path / 'file4.txt'}"
    expected = [
        str(tmp_path / "file*.txt"),
        str(tmp_path / "file2.txt"),
        str(tmp_path / "file??.txt"),
        str(tmp_path / "file4.txt"),
    ]
    assert split_string_list(string) == expected


def test_split_string_list_single_file(tmp_path):
    string = str(tmp_path / "single_file.txt")
    expected = [str(tmp_path / "single_file.txt")]
    assert split_string_list(string) == expected


@pytest.mark.parametrize(
    "input_str,expected",
    [
        # PascalCase
        ("PascalCase", "pascal_case"),
        ("SimpleTest", "simple_test"),
        ("JSONParser", "j_s_o_n_parser"),
        ("HTTPRequest", "h_t_t_p_request"),
        # kebab-case
        ("kebab-case", "kebab_case"),
        ("multi-part-string", "multi_part_string"),
        # already snake_case
        ("already_snake_case", "already_snake_case"),
        ("singleword", "singleword"),
        # mixed PascalCase and kebab-case
        ("PascalCase-with-kebab", "pascal_case_with_kebab"),
        # edge cases
        ("", ""),  # empty string
        ("A", "a"),  # single capital letter
        ("a", "a"),  # single lowercase letter
        ("UPPERCASE", "u_p_p_e_r_c_a_s_e"),  # all capitals
    ],
)
def test_to_snake_case(input_str, expected):
    assert to_snake_case(input_str) == expected


@pytest.mark.parametrize(
    "input_td,expected",
    [
        (timedelta(seconds=0), "0s"),
        (timedelta(seconds=45), "45s"),
        (timedelta(minutes=3), "3m"),
        (timedelta(hours=10), "10h"),
        (timedelta(days=1), "1d"),
        (timedelta(weeks=1), "1w"),
        (timedelta(minutes=1, seconds=5), "1m 5s"),
        (timedelta(hours=2, minutes=30), "2h 30m"),
        (timedelta(days=1, hours=2), "1d 2h"),
        (timedelta(days=8, hours=3), "1w 1d 3h"),
        (timedelta(weeks=2, days=1, hours=3, minutes=4, seconds=5), "2w 1d 3h 4m 5s"),
        (timedelta(days=15, hours=26, minutes=61, seconds=3661), "2w 2d 4h 2m 1s"),
        (timedelta(minutes=0, seconds=59), "59s"),
        (timedelta(minutes=1, seconds=0), "1m"),
        (timedelta(hours=5, seconds=30), "5h 30s"),
        (timedelta(days=1, minutes=1, seconds=1), "1d 1m 1s"),
        (timedelta(days=7), "1w"),
        (timedelta(days=14), "2w"),
        (timedelta(days=7, hours=1), "1w 1h"),
        (timedelta(days=15, minutes=10), "2w 1d 10m"),
    ],
)
def test_format_duration_valid(input_td, expected):
    assert format_duration(input_td) == expected


@pytest.mark.parametrize(
    "input_td,expected_str",
    [
        (timedelta(seconds=3600), "1h"),
        (timedelta(seconds=3661), "1h 1m 1s"),
        (timedelta(seconds=86400), "1d"),
        (timedelta(seconds=90061), "1d 1h 1m 1s"),
        (timedelta(seconds=604800), "1w"),
        (timedelta(seconds=691200), "1w 1d"),
    ],
)
def test_format_duration_rollover_boundaries(input_td, expected_str):
    assert format_duration(input_td) == expected_str


@pytest.mark.parametrize(
    "td,expected",
    [
        (timedelta(seconds=0), "00:00:00"),
        (timedelta(seconds=5), "00:00:05"),
        (timedelta(seconds=45), "00:00:45"),
        (timedelta(minutes=3), "00:03:00"),
        (timedelta(minutes=90), "01:30:00"),
        (timedelta(hours=1), "01:00:00"),
        (timedelta(hours=10), "10:00:00"),
        (timedelta(hours=36), "1d 12:00:00"),
        (timedelta(days=1), "1d 00:00:00"),
        (timedelta(days=3), "3d 00:00:00"),
        (timedelta(days=10), "1w 3d 00:00:00"),
        (timedelta(days=14), "2w 00:00:00"),
        (timedelta(days=21), "3w 00:00:00"),
        (timedelta(days=1, hours=2, minutes=3, seconds=4), "1d 02:03:04"),
        (timedelta(days=10, hours=5, minutes=6, seconds=7), "1w 3d 05:06:07"),
        (timedelta(weeks=1, days=2, hours=3, minutes=4, seconds=5), "1w 2d 03:04:05"),
        (timedelta(weeks=2, days=0, hours=12, minutes=30, seconds=15), "2w 12:30:15"),
        (timedelta(days=7), "1w 00:00:00"),
        (timedelta(days=14, hours=1), "2w 01:00:00"),
        (timedelta(hours=5, minutes=7, seconds=9), "05:07:09"),
        (timedelta(days=0, hours=0, minutes=0, seconds=1), "00:00:01"),
        (timedelta(days=0, hours=0, minutes=1, seconds=0), "00:01:00"),
        (timedelta(days=0, hours=1, minutes=0, seconds=0), "01:00:00"),
    ],
)
def test_format_duration_wdhhmmss(td, expected):
    assert format_duration_wdhhmmss(td) == expected


@pytest.mark.parametrize(
    "timestr, expected",
    [
        ("00:00:00", timedelta(0)),
        ("0:00:00", timedelta(0)),
        ("0000:00:00", timedelta(0)),
        ("00:00:01", timedelta(seconds=1)),
        ("00:01:00", timedelta(minutes=1)),
        ("01:00:00", timedelta(hours=1)),
        ("12:34:56", timedelta(hours=12, minutes=34, seconds=56)),
        ("36:15:00", timedelta(hours=36, minutes=15)),
        ("100:00:05", timedelta(hours=100, seconds=5)),
        ("999:59:59", timedelta(hours=999, minutes=59, seconds=59)),
        ("1:2:3", timedelta(hours=1, minutes=2, seconds=3)),
        ("36:15:00 ", timedelta(hours=36, minutes=15)),
        (" 36:15:00", timedelta(hours=36, minutes=15)),
        (" 36:15:00 ", timedelta(hours=36, minutes=15)),
    ],
)
def test_hhmmss_to_duration_valid(timestr, expected):
    assert hhmmss_to_duration(timestr) == expected


@pytest.mark.parametrize(
    "timestr",
    [
        "24:00",
        "12:34:56:78",
        "12-34-56",
        "abc",
        "1h23m45s",
        "",
        "   ",
    ],
)
def test_hhmmss_to_duration_invalid_format(timestr):
    with pytest.raises(QQError):
        hhmmss_to_duration(timestr)


@pytest.mark.parametrize(
    "timestr, expected",
    [
        # basic HH:MM:SS
        ("00:00:00", timedelta(0)),
        ("0:00:00", timedelta(0)),
        ("0000:00:00", timedelta(0)),
        ("00:00:01", timedelta(seconds=1)),
        ("00:01:00", timedelta(minutes=1)),
        ("01:00:00", timedelta(hours=1)),
        ("12:34:56", timedelta(hours=12, minutes=34, seconds=56)),
        ("36:15:00", timedelta(hours=36, minutes=15)),
        ("100:00:05", timedelta(hours=100, seconds=5)),
        ("999:59:59", timedelta(hours=999, minutes=59, seconds=59)),
        ("1:2:3", timedelta(hours=1, minutes=2, seconds=3)),
        ("36:15:00 ", timedelta(hours=36, minutes=15)),
        (" 36:15:00", timedelta(hours=36, minutes=15)),
        (" 36:15:00 ", timedelta(hours=36, minutes=15)),
        # day-prefixed
        ("1-00:00:00", timedelta(days=1)),
        ("2-12:34:56", timedelta(days=2, hours=12, minutes=34, seconds=56)),
        ("10-0:00:00", timedelta(days=10)),
        ("0-1:00:00", timedelta(hours=1)),
        ("3-36:15:00", timedelta(days=3, hours=36, minutes=15)),
        ("7-999:59:59", timedelta(days=7, hours=999, minutes=59, seconds=59)),
        (" 2-12:34:56 ", timedelta(days=2, hours=12, minutes=34, seconds=56)),
    ],
)
def test_dhhmmss_to_duration_valid(timestr, expected):
    assert dhhmmss_to_duration(timestr) == expected


@pytest.mark.parametrize(
    "timestr",
    [
        "24:00",
        "12:34:56:78",
        "12-34-56",
        "abc",
        "1h23m45s",
        "",
        "   ",
        "1--12:00:00",
        "-12:00:00",
        "1-12:60:00",
        "1-12:34:60",
        "1-:12:00",
        "1 -12:00:00",
        "1 - 12:00:00",
        "1--12:34:56",
        "x-12:34:56",
    ],
)
def test_dhhmmss_to_duration_invalid_format(timestr):
    with pytest.raises(QQError):
        dhhmmss_to_duration(timestr)


@pytest.mark.parametrize(
    "timestr",
    [
        "12:60:00",
        "12:00:60",
        "00:99:99",
    ],
)
def test_hhmmss_to_duration_invalid_ranges(timestr):
    with pytest.raises(QQError):
        hhmmss_to_duration(timestr)


def _make_jobinfo_with_info(info: dict[str, str]) -> PBSJob:
    job = PBSJob.__new__(PBSJob)
    job._job_id = "1234"
    job._info = info
    return job


def test_get_runtime_files_ignores_directories(tmp_path):
    (tmp_path / "job.qqinfo").touch()
    (tmp_path / "job.out").mkdir()

    assert get_runtime_files(tmp_path) == [tmp_path / "job.qqinfo"]


@pytest.mark.parametrize(
    "term_width,factor,expected",
    [(100, 2, 50), (90, 3, 30), (81, 4, 20), (200, 5, 40), (100, 1, 100)],
)
def test_get_panel_width_basic_division(term_width, factor, expected):
    console = Console(width=term_width)

    result = get_panel_width(console, factor, None, None)
    assert result == expected


@pytest.mark.parametrize(
    "term_width,factor,min_width,expected",
    [
        (100, 4, 30, 30),
        (120, 6, 10, 20),
        (80, 10, 15, 15),
    ],
)
def test_get_panel_width_respects_min_width(term_width, factor, min_width, expected):
    console = Console(width=term_width)

    result = get_panel_width(console, factor, min_width, None)
    assert result == expected


@pytest.mark.parametrize(
    "term_width,factor,max_width,expected",
    [
        (100, 2, 40, 40),
        (80, 4, 30, 20),
        (200, 3, 60, 60),
    ],
)
def test_get_panel_width_respects_max_width(term_width, factor, max_width, expected):
    console = Console(width=term_width)

    result = get_panel_width(console, factor, None, max_width)
    assert result == expected


@pytest.mark.parametrize(
    "term_width,factor,min_width,max_width,expected",
    [
        (100, 4, 10, 40, 25),  # within range
        (100, 10, 20, 40, 20),  # below min
        (100, 2, 10, 30, 30),  # above max
    ],
)
def test_get_panel_width_with_min_and_max(
    term_width, factor, min_width, max_width, expected
):
    console = Console(width=term_width)

    result = get_panel_width(console, factor, min_width, max_width)
    assert result == expected


def test_load_yaml_dumper_cdumper_available():
    fake_yaml = types.SimpleNamespace(CDumper="CDumperMock")

    load_yaml_dumper.cache_clear()

    with patch("builtins.__import__", return_value=fake_yaml):
        result = load_yaml_dumper()

    assert result == "CDumperMock"


def test_load_yaml_dumper_fallback_to_dumper():
    fake_yaml = types.SimpleNamespace(Dumper="DumperMock")

    load_yaml_dumper.cache_clear()

    def fake_import(name, *args, **kwargs):  # noqa: ARG001
        if "CDumper" in name:
            raise ImportError
        return fake_yaml

    with patch("builtins.__import__", side_effect=fake_import):
        result = load_yaml_dumper()

    assert result == "DumperMock"


def test_common_load_yaml_dumper_cache_hits():
    fake_yaml = types.SimpleNamespace(CDumper="CDumperMock")

    load_yaml_dumper.cache_clear()

    with patch("builtins.__import__", return_value=fake_yaml) as imp:
        first = load_yaml_dumper()
        second = load_yaml_dumper()

    assert first == "CDumperMock"
    assert second == "CDumperMock"
    assert imp.call_count == 1


def test_load_yaml_loader_csafe_loader_available():
    fake_yaml = types.SimpleNamespace(CSafeLoader="CSafeLoaderMock")

    load_yaml_loader.cache_clear()

    with patch("builtins.__import__", return_value=fake_yaml):
        result = load_yaml_loader()

    assert result == "CSafeLoaderMock"


def test_load_yaml_loader_fallback_to_safe_loader():
    fake_yaml = types.SimpleNamespace(SafeLoader="SafeLoaderMock")

    load_yaml_loader.cache_clear()

    def fake_import(name, *args, **kwargs):  # noqa: ARG001
        if "CSafeLoader" in name:
            raise ImportError
        return fake_yaml

    with patch("builtins.__import__", side_effect=fake_import):
        result = load_yaml_loader()

    assert result == "SafeLoaderMock"


def test_common_load_yaml_loader_cache_hits():
    fake_yaml = types.SimpleNamespace(CSafeLoader="CSafeLoaderMock")

    load_yaml_loader.cache_clear()

    with patch("builtins.__import__", return_value=fake_yaml) as imp:
        first = load_yaml_loader()
        second = load_yaml_loader()

    assert first == "CSafeLoaderMock"
    assert second == "CSafeLoaderMock"
    assert imp.call_count == 1


def test_construct_loop_job_name_no_extension():
    script_name = "loop_job"
    cycle = 134
    assert (
        construct_loop_job_name(script_name, cycle)
        == f"loop_job{CFG.loop_jobs.pattern % cycle}"
    )


def test_construct_loop_job_name_with_extension():
    script_name = "loop_job.sh"
    cycle = 134
    assert (
        construct_loop_job_name(script_name, cycle)
        == f"loop_job{CFG.loop_jobs.pattern % cycle}.sh"
    )


def test_construct_loop_job_name_with_two_extensions():
    script_name = "loop_job.py.sh"
    cycle = 134
    assert (
        construct_loop_job_name(script_name, cycle)
        == f"loop_job{CFG.loop_jobs.pattern % cycle}.py.sh"
    )


def test_construct_info_file_path_returns_expected_path():
    input_dir = Path("/tmp/jobs")
    job_name = "example"

    expected = (input_dir / job_name).with_suffix(CFG.suffixes.qq_info).resolve()

    result = construct_info_file_path(input_dir, job_name)

    assert result == expected


@pytest.mark.usefixtures("sim")
def test_available_work_dirs_of_the_batch_system():
    # the simulated cluster is a PBS cluster
    assert available_work_dirs() == ", ".join(
        f"'{t}'" for t in PBS.get_supported_work_dir_types()
    )


def test_available_work_dirs_without_a_batch_system(sim, monkeypatch):
    # only the real tools, no batch commands
    monkeypatch.setenv("PATH", sim.env["PATH"].split(":", 1)[1])

    assert available_work_dirs() == "??? (no batch system detected)"


def test_translate_server_translates_known_shortcuts():
    # the shortcut is defined in tests/qq_test_config.toml
    assert translate_server("second") == "pbs2.qqsim"


@pytest.mark.parametrize("name", ["pbs2.qqsim", "unknown-server.example.com"])
def test_translate_server_returns_other_names_unchanged(name):
    assert translate_server(name) == name


def _touch(directory: Path, *relative: str) -> None:
    """
    Create empty files under a directory, making parent directories as needed.

    Args:
        directory: Directory to create the files in.
        *relative: Paths of the files, relative to `directory`.
    """
    for rel in relative:
        path = directory / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()


def test_expand_paths_empty_input(tmp_path: Path) -> None:
    assert expand_paths([], tmp_path) == []


def test_expand_paths_relative_literals_are_prefixed(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "sub/b.txt")

    assert expand_paths(["a.txt", "sub/b.txt"], tmp_path) == [
        tmp_path / "a.txt",
        tmp_path / "sub" / "b.txt",
    ]


def test_expand_paths_absolute_literals_are_unchanged(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt")
    other = tmp_path / "elsewhere"
    other.mkdir()

    assert expand_paths([str(other / "c.txt")], tmp_path) == [other / "c.txt"]


def test_expand_paths_keeps_literals_that_do_not_exist(
    tmp_path: Path,
) -> None:
    assert expand_paths(["missing.txt"], tmp_path) == [tmp_path / "missing.txt"]


def test_expand_paths_drops_patterns_that_match_nothing(
    tmp_path: Path,
) -> None:
    _touch(tmp_path, "a.txt")

    assert expand_paths(["*.log"], tmp_path) == []


def test_expand_paths_mixes_literals_and_patterns(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "b.txt")

    assert expand_paths(["missing.dat", "*.txt"], tmp_path) == [
        tmp_path / "missing.dat",
        tmp_path / "a.txt",
        tmp_path / "b.txt",
    ]


def test_expand_paths_deduplicates_preserving_order(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "b.txt")

    assert expand_paths(["b.txt", "*.txt"], tmp_path) == [
        tmp_path / "b.txt",
        tmp_path / "a.txt",
    ]


def test_expand_paths_deduplicates_relative_and_absolute_forms(
    tmp_path: Path,
) -> None:
    _touch(tmp_path, "a.txt")

    assert expand_paths(["a.txt", str(tmp_path / "a.txt")], tmp_path) == [
        tmp_path / "a.txt"
    ]


def test_expand_paths_returns_absolute_paths(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "sub/b.txt")

    result = expand_paths(["a.txt", "**/*.txt", "missing.dat"], tmp_path)

    assert result
    assert all(path.is_absolute() for path in result)


def test_expand_paths_propagates_expansion_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _raise(_self: Path, _pattern: str) -> list[Path]:
        raise OSError("boom")

    monkeypatch.setattr(Path, "glob", _raise)

    with pytest.raises(QQError):
        expand_paths(["*.txt"], tmp_path)


def test_expand_pattern_relative_literal(tmp_path: Path) -> None:
    assert expand_pattern("a.txt", tmp_path) == [tmp_path / "a.txt"]


def test_expand_pattern_absolute_literal(tmp_path: Path) -> None:
    other = tmp_path / "elsewhere" / "a.txt"

    assert expand_pattern(str(other), tmp_path) == [other]


def test_expand_pattern_literal_does_not_require_existence(tmp_path: Path) -> None:
    missing = tmp_path / "nowhere" / "deeply" / "nested.txt"

    assert expand_pattern(str(missing), tmp_path) == [missing]


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("*.txt", ["a.txt", "ab.txt"]),
        ("a?.txt", ["ab.txt"]),
        ("[ab].txt", ["a.txt"]),
    ],
)
def test_expand_pattern_metacharacters(
    tmp_path: Path, pattern: str, expected: list[str]
) -> None:
    _touch(tmp_path, "a.txt", "ab.txt")

    assert expand_pattern(pattern, tmp_path) == [tmp_path / name for name in expected]


def test_expand_pattern_returns_sorted_matches(tmp_path: Path) -> None:
    _touch(tmp_path, "c.txt", "a.txt", "b.txt")

    assert expand_pattern("*.txt", tmp_path) == [
        tmp_path / "a.txt",
        tmp_path / "b.txt",
        tmp_path / "c.txt",
    ]


def test_expand_pattern_recursive_pattern(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "sub/b.txt", "sub/deeper/c.txt")

    assert expand_pattern("**/*.txt", tmp_path) == [
        tmp_path / "a.txt",
        tmp_path / "sub" / "b.txt",
        tmp_path / "sub" / "deeper" / "c.txt",
    ]


def test_expand_pattern_absolute_pattern(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt", "b.log")
    elsewhere = tmp_path / "elsewhere"
    _touch(elsewhere, "c.txt")

    assert expand_pattern(str(elsewhere / "*.txt"), tmp_path) == [elsewhere / "c.txt"]


def test_expand_pattern_ignores_the_directory_for_absolute_patterns(
    tmp_path: Path,
) -> None:
    _touch(tmp_path, "a.txt")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    assert expand_pattern(str(elsewhere / "*.txt"), tmp_path) == []


def test_expand_pattern_matches_directories(tmp_path: Path) -> None:
    _touch(tmp_path, "logs.txt")
    (tmp_path / "logs").mkdir()

    assert expand_pattern("log*", tmp_path) == [
        tmp_path / "logs",
        tmp_path / "logs.txt",
    ]


def test_expand_pattern_no_matches(tmp_path: Path) -> None:
    _touch(tmp_path, "a.txt")

    assert expand_pattern("*.log", tmp_path) == []


def test_expand_pattern_raises_on_glob_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _raise(_self: Path, _pattern: str) -> list[Path]:
        raise OSError("boom")

    monkeypatch.setattr(Path, "glob", _raise)

    with pytest.raises(QQError, match=r"\*\.txt"):
        expand_pattern("*.txt", tmp_path)

        expand_pattern("*.txt", tmp_path)


def test_relocate_by_name_empty_input(tmp_path: Path) -> None:
    assert relocate_by_name([], tmp_path / "work") == []


def test_relocate_by_name_single_file(tmp_path: Path) -> None:
    assert relocate_by_name([tmp_path / "input" / "start.gro"], tmp_path / "work") == [
        tmp_path / "work" / "start.gro"
    ]


def test_relocate_by_name_preserves_order(tmp_path: Path) -> None:
    files = [
        tmp_path / "input" / "c.itp",
        tmp_path / "input" / "a.itp",
        tmp_path / "input" / "b.itp",
    ]

    assert relocate_by_name(files, tmp_path / "work") == [
        tmp_path / "work" / "c.itp",
        tmp_path / "work" / "a.itp",
        tmp_path / "work" / "b.itp",
    ]


def test_relocate_by_name_flattens_nested_paths(tmp_path: Path) -> None:
    files = [
        tmp_path / "input" / "topology.pdb",
        tmp_path / "input" / "sub" / "deeper" / "params.itp",
    ]

    assert relocate_by_name(files, tmp_path / "work") == [
        tmp_path / "work" / "topology.pdb",
        tmp_path / "work" / "params.itp",
    ]


def test_relocate_by_name_flattens_files_from_unrelated_directories(
    tmp_path: Path,
) -> None:
    files = [
        tmp_path / "input" / "start.gro",
        Path("/shared/forcefield/params.itp"),
    ]

    assert relocate_by_name(files, tmp_path / "work") == [
        tmp_path / "work" / "start.gro",
        tmp_path / "work" / "params.itp",
    ]


def test_relocate_by_name_duplicate_basenames_collide(tmp_path: Path) -> None:
    files = [
        tmp_path / "first" / "params.itp",
        tmp_path / "second" / "params.itp",
    ]

    assert relocate_by_name(files, tmp_path / "work") == [
        tmp_path / "work" / "params.itp",
        tmp_path / "work" / "params.itp",
    ]


def test_relocate_by_name_relocates_directories(tmp_path: Path) -> None:
    assert relocate_by_name([tmp_path / "input" / "frames"], tmp_path / "work") == [
        tmp_path / "work" / "frames"
    ]


def test_relocate_by_name_collapses_dot_segments_in_directory(tmp_path: Path) -> None:
    directory = tmp_path / "work" / "sub" / ".." / "." / "final"

    assert relocate_by_name([tmp_path / "input" / "a.txt"], directory) == [
        tmp_path / "work" / "final" / "a.txt"
    ]


def test_relocate_by_name_does_not_expand_symlinks(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)

    assert relocate_by_name([tmp_path / "input" / "a.txt"], link) == [link / "a.txt"]

    assert relocate_by_name([tmp_path / "input" / "a.txt"], link) == [link / "a.txt"]


def test_relocate_by_name_returns_absolute_paths(tmp_path: Path) -> None:
    files = [tmp_path / "input" / "a.txt", Path("/shared/b.txt")]

    result = relocate_by_name(files, tmp_path / "work")

    assert result
    assert all(path.is_absolute() for path in result)


def _wait_for_process_exit(pid: int, timeout: float = 5.0) -> bool:
    """
    Wait until a process is no longer running.

    Zombie processes count as exited, since they are dead and only waiting to be reaped.

    Args:
        pid: ID of the process to watch.
        timeout: Maximum time in seconds to wait.

    Returns:
        True if the process exited within `timeout`, False otherwise.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except FileNotFoundError, ProcessLookupError:
            # a process that is just being reaped raises ProcessLookupError instead
            return True
        if stat.rsplit(")", 1)[1].split()[0] == "Z":
            return True
        time.sleep(0.05)
    return False


@pytest.mark.parametrize(
    ("args", "returncode", "stdout", "stderr"),
    [
        (["bash", "-c", "echo out"], 0, "out\n", ""),
        (["bash", "-c", "echo err >&2; exit 3"], 3, "", "err\n"),
        (["bash", "-c", "echo out; echo err >&2"], 0, "out\n", "err\n"),
    ],
)
def test_run_with_timeout_captures_output_and_return_code(
    args: list[str], returncode: int, stdout: str, stderr: str
) -> None:
    result = run_with_timeout(args, timeout=5)

    assert result.returncode == returncode
    assert result.stdout == stdout
    assert result.stderr == stderr


def test_run_with_timeout_does_not_raise_on_nonzero_return_code() -> None:
    result = run_with_timeout(["false"], timeout=5)

    assert result.returncode == 1


def test_run_with_timeout_returns_args() -> None:
    args = ["echo", "hello"]

    result = run_with_timeout(args, timeout=5)

    assert result.args == args


def test_run_with_timeout_passes_input_to_stdin() -> None:
    result = run_with_timeout(["bash"], timeout=5, input="echo from stdin\nexit 4\n")

    assert result.stdout == "from stdin\n"
    assert result.returncode == 4


def test_run_with_timeout_empty_input_closes_stdin() -> None:
    result = run_with_timeout(["cat"], timeout=5, input="")

    assert result.returncode == 0
    assert result.stdout == ""


def test_run_with_timeout_connects_stdin_to_devnull_without_input() -> None:
    result = run_with_timeout(["readlink", "/proc/self/fd/0"], timeout=5)

    assert result.stdout.strip() == "/dev/null"


def test_run_with_timeout_replaces_invalid_utf8() -> None:
    result = run_with_timeout(
        ["bash", "-c", r"printf 'a\xffb'; printf 'c\xffd' >&2"], timeout=5
    )

    assert result.stdout == "a\ufffdb"
    assert result.stderr == "c\ufffdd"


def test_run_with_timeout_runs_command_in_own_process_group() -> None:
    result = run_with_timeout(
        [sys.executable, "-c", "import os; print(os.getpid(), os.getpgrp())"],
        timeout=5,
    )

    pid, pgid = (int(x) for x in result.stdout.split())
    assert pgid == pid
    assert pgid != os.getpgrp()


def test_run_with_timeout_raises_on_timeout() -> None:
    args = ["sleep", "30"]

    start = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired) as e:
        run_with_timeout(args, timeout=0.5)
    elapsed = time.monotonic() - start

    assert e.value.timeout == 0.5
    assert e.value.cmd == args
    assert elapsed < 5


def test_run_with_timeout_kills_child_and_grandchildren_on_timeout(
    tmp_path: Path,
) -> None:
    bash_pid_file = tmp_path / "bash_pid"
    sleep_pid_file = tmp_path / "sleep_pid"
    command = (
        f"echo $$ > {bash_pid_file}\nsleep 30 &\necho $! > {sleep_pid_file}\nwait\n"
    )

    with pytest.raises(subprocess.TimeoutExpired):
        run_with_timeout(["bash"], timeout=1, input=command)

    assert _wait_for_process_exit(int(bash_pid_file.read_text()))
    assert _wait_for_process_exit(int(sleep_pid_file.read_text()))


def test_run_with_timeout_does_not_wait_for_grandchild_holding_pipes(
    tmp_path: Path,
) -> None:
    # the grandchild escapes the process group via setsid, so it survives the kill
    # and keeps stdout/stderr open; this simulates a process stuck on unavailable NFS
    pid_file = tmp_path / "pid"
    command = f"setsid sleep 30 &\necho $! > {pid_file}\nwait\n"

    try:
        start = time.monotonic()
        with pytest.raises(subprocess.TimeoutExpired):
            run_with_timeout(["bash"], timeout=1, input=command)
        elapsed = time.monotonic() - start

        assert elapsed < 5
    finally:
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            os.kill(int(pid_file.read_text()), signal.SIGKILL)


def test_run_with_timeout_kills_process_group_on_keyboard_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = tmp_path / "pid"
    tmp_pid_file = tmp_path / "pid.tmp"
    command = (
        f"sleep 30 & echo $! > {tmp_pid_file} && mv {tmp_pid_file} {pid_file}; wait"
    )

    def interrupted_communicate(
        self: subprocess.Popen[str],
        input: str | None = None,
        timeout: float | None = None,
    ) -> tuple[str, str]:
        _ = self, input, timeout
        deadline = time.monotonic() + 5
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        raise KeyboardInterrupt

    monkeypatch.setattr(subprocess.Popen, "communicate", interrupted_communicate)

    with pytest.raises(KeyboardInterrupt):
        run_with_timeout(["bash", "-c", command], timeout=30)

    assert _wait_for_process_exit(int(pid_file.read_text()))


def test_kill_process_group_kills_all_processes_in_group() -> None:
    proc = subprocess.Popen(
        ["bash", "-c", "sleep 30 & sleep 30 & wait"], process_group=0
    )

    _kill_process_group(proc.pid)

    assert proc.wait(timeout=5) == -signal.SIGKILL


def test_kill_process_group_ignores_missing_group() -> None:
    proc = subprocess.Popen(["true"], process_group=0)
    proc.wait()

    _kill_process_group(proc.pid)


@pytest.mark.parametrize(
    "td", [timedelta(seconds=-1), timedelta(seconds=-65), timedelta(days=-3)]
)
def test_format_duration_wdhhmmss_negative_is_zero(td):
    # e.g. a planned start time of a pending job that is already in the past
    assert format_duration_wdhhmmss(td) == "00:00:00"


@pytest.mark.parametrize(
    "string, expected",
    [
        ("a.txt,", ["a.txt"]),
        (" a.txt", ["a.txt"]),
        ("a.txt, b.txt ", ["a.txt", "b.txt"]),
        (":a.txt::b.txt:", ["a.txt", "b.txt"]),
        (" , ", []),
    ],
)
def test_split_string_list_ignores_empty_items(string, expected):
    assert split_string_list(string) == expected


def _terminal() -> tuple[Console, io.StringIO]:
    output = io.StringIO()
    return Console(file=output, force_terminal=True, width=80), output


def test_spinner_is_shown_for_a_slow_operation():
    console, output = _terminal()

    with delayed_spinner("Collecting jobs", delay=0.01, console=console):
        sleep(0.3)

    assert "Collecting jobs" in output.getvalue()


def test_spinner_is_not_shown_for_a_fast_operation():
    console, output = _terminal()

    with delayed_spinner("Collecting jobs", delay=5, console=console):
        pass

    assert output.getvalue() == ""


def test_spinner_is_not_shown_outside_a_terminal():
    output = io.StringIO()

    with delayed_spinner("Collecting jobs", delay=0, console=Console(file=output)):
        sleep(0.1)

    assert output.getvalue() == ""
