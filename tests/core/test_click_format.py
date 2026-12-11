# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


import click
import pytest

from qq_lib.core.click_format import GlobDirectoryMixin, GNUHelpColorsCommand


@click.command(cls=GNUHelpColorsCommand)
@click.option("--opt1")
@click.option("--opt2", help="The second option.\n\nIt has two paragraphs.")
@click.argument("script", required=False)
def _command(opt1, opt2, script):
    """A command for testing."""


def _parse(*args: str, completion: bool = True) -> dict[str, str | None]:
    """The values the command gets for `args`, during shell completion or a normal run."""
    ctx = _command.make_context("cmd", list(args), resilient_parsing=completion)
    return ctx.params


@pytest.mark.parametrize(
    ("args", "params"),
    [
        (["--opt1=value"], {"opt1": "value"}),
        (["--opt1=foo=bar"], {"opt1": "foo=bar"}),
        (["--opt1=foo=bar=baz"], {"opt1": "foo=bar=baz"}),
        (["--opt1="], {"opt1": None}),
        # bash splits words at '=' before it completes them
        (["--opt1", "=", "value"], {"opt1": "value"}),
        (["--opt1", "=", "foo", "=", "bar"], {"opt1": "foo=bar"}),
        (["--opt1", "foo", "=", "bar"], {"opt1": "foo=bar"}),
        (["--opt1", "=", "a", "=", "b", "=", "c"], {"opt1": "a=b=c"}),
        (
            ["--opt1", "foo", "=", "bar", "job.sh"],
            {"opt1": "foo=bar", "script": "job.sh"},
        ),
        (["job.sh"], {"script": "job.sh"}),
        (["some=value"], {"script": "some=value"}),
        (
            ["--opt1", "foo", "=", "bar", "--opt2", "=", "baz"],
            {"opt1": "foo=bar", "opt2": "baz"},
        ),
        (
            ["--opt1=val1", "--opt2", "=", "foo", "=", "bar", "job.sh"],
            {"opt1": "val1", "opt2": "foo=bar", "script": "job.sh"},
        ),
    ],
)
def test_values_split_at_equal_signs_are_joined_during_completion(args, params):
    expected = {"opt1": None, "opt2": None, "script": None} | params

    assert _parse(*args) == expected


def test_values_are_not_joined_outside_completion():
    assert _parse("--opt1", "=", "foo", completion=False) == {
        "opt1": "=",
        "opt2": None,
        "script": "foo",
    }


def test_help_lists_each_option_on_its_own_line():
    ctx = _command.make_context("cmd", [], resilient_parsing=True)

    help_text = click.unstyle(_command.get_help(ctx))

    assert help_text.startswith("Usage: cmd [OPTIONS] [SCRIPT]\n")
    assert (
        "  --opt2 TEXT\n      The second option.\n      It has two paragraphs.\n"
        in help_text
    )


def test_help_of_a_qq_command(qq, tmp_path):
    result = qq("jobs", "--help", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.text.startswith("Usage: ")
    assert " jobs [OPTIONS]\n" in result.text
    assert "  --yaml\n      Output job metadata in YAML format.\n" in result.text


class CapturingCommand(GlobDirectoryMixin):
    """Minimal concrete class that records the rewritten args instead of parsing them."""

    def __init__(self) -> None:
        self.received_args: list[str] = []

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        return super().parse_args(ctx, args)

    # super().parse_args() will call this
    def _parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        _ = ctx
        self.received_args = args
        return args


class _Base:
    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        _ = ctx
        return args


class CommandForTesting(GlobDirectoryMixin, _Base):
    def __init__(self) -> None:
        self.received_args: list[str] = []

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        result = super().parse_args(ctx, args)
        self.received_args = result
        return result


@pytest.fixture()
def ctx() -> click.Context:
    cmd = click.Command("test")
    return click.Context(cmd)


@pytest.fixture()
def command() -> CommandForTesting:
    return CommandForTesting()


def test_glob_directory_mixin_single_short_flag(command, ctx, tmp_path):
    d = tmp_path / "jobs"
    d.mkdir()

    command.parse_args(ctx, ["-d", str(d)])

    assert command.received_args == ["-d", str(d)]


def test_glob_directory_mixin_single_long_flag(command, ctx, tmp_path):
    d = tmp_path / "jobs"
    d.mkdir()

    command.parse_args(ctx, ["--dir", str(d)])

    assert command.received_args == ["-d", str(d)]


def test_glob_directory_mixin_multiple_directories(command, ctx, tmp_path):
    d1 = tmp_path / "jobs1"
    d2 = tmp_path / "jobs2"
    d1.mkdir()
    d2.mkdir()

    command.parse_args(ctx, ["-d", str(d1), str(d2)])

    assert command.received_args == ["-d", str(d1), "-d", str(d2)]


def test_glob_directory_mixin_multiple_directories_long_flag(command, ctx, tmp_path):
    d1 = tmp_path / "jobs1"
    d2 = tmp_path / "jobs2"
    d1.mkdir()
    d2.mkdir()

    command.parse_args(ctx, ["--dir", str(d1), str(d2)])

    assert command.received_args == ["-d", str(d1), "-d", str(d2)]


def test_glob_directory_mixin_glob_expands_matching_directories(command, ctx, tmp_path):
    (tmp_path / "jobs_a").mkdir()
    (tmp_path / "jobs_b").mkdir()
    (tmp_path / "other").mkdir()

    pattern = str(tmp_path / "jobs_*")
    command.parse_args(ctx, ["-d", pattern])

    assert command.received_args == [
        "-d",
        str(tmp_path / "jobs_a"),
        "-d",
        str(tmp_path / "jobs_b"),
    ]


def test_glob_directory_mixin_glob_expansion_is_sorted(command, ctx, tmp_path):
    (tmp_path / "jobs_c").mkdir()
    (tmp_path / "jobs_a").mkdir()
    (tmp_path / "jobs_b").mkdir()

    pattern = str(tmp_path / "jobs_*")
    command.parse_args(ctx, ["-d", pattern])

    assert command.received_args == [
        "-d",
        str(tmp_path / "jobs_a"),
        "-d",
        str(tmp_path / "jobs_b"),
        "-d",
        str(tmp_path / "jobs_c"),
    ]


def test_glob_directory_mixin_no_glob_match_passes_through(command, ctx, tmp_path):
    pattern = str(tmp_path / "nonexistent_*")
    command.parse_args(ctx, ["-d", pattern])

    assert command.received_args == ["-d", pattern]


def test_glob_directory_mixin_job_ids_before_flag_preserved(command, ctx, tmp_path):
    d = tmp_path / "jobs"
    d.mkdir()

    command.parse_args(ctx, ["12345", "-d", str(d)])

    assert command.received_args == ["12345", "-d", str(d)]


def test_glob_directory_mixin_flag_stops_at_next_flag(command, ctx, tmp_path):
    d = tmp_path / "jobs"
    d.mkdir()

    command.parse_args(ctx, ["-d", str(d), "--short"])

    assert command.received_args == ["-d", str(d), "--short"]


def test_glob_directory_mixin_non_directory_flags_unaffected(command, ctx):
    command.parse_args(ctx, ["--short", "--all"])

    assert command.received_args == ["--short", "--all"]


def test_glob_directory_mixin_empty_args(command, ctx):
    command.parse_args(ctx, [])

    assert command.received_args == []


def test_glob_directory_mixin_repeated_flags_each_expanded(command, ctx, tmp_path):
    d1 = tmp_path / "jobs1"
    d2 = tmp_path / "jobs2"
    d1.mkdir()
    d2.mkdir()

    command.parse_args(ctx, ["-d", str(d1), "-d", str(d2)])

    assert command.received_args == ["-d", str(d1), "-d", str(d2)]


def test_glob_directory_mixin_glob_with_job_ids(command, ctx, tmp_path):
    (tmp_path / "jobs_a").mkdir()
    (tmp_path / "jobs_b").mkdir()

    pattern = str(tmp_path / "jobs_*")
    command.parse_args(ctx, ["12345", "67890", "-d", pattern])

    assert command.received_args == [
        "12345",
        "67890",
        "-d",
        str(tmp_path / "jobs_a"),
        "-d",
        str(tmp_path / "jobs_b"),
    ]


def test_glob_directory_mixin_single_dot(command, ctx):
    command.parse_args(ctx, ["-d", "."])

    assert command.received_args == ["-d", "."]


def test_glob_directory_mixin_trailing_slash(command, ctx, tmp_path):
    pattern = str(tmp_path) + "/"

    command.parse_args(ctx, ["-d", pattern])

    assert command.received_args == ["-d", str(tmp_path)]


def test_glob_directory_mixin_double_dot(command, ctx):
    command.parse_args(ctx, ["-d", ".."])

    assert command.received_args == ["-d", ".."]
