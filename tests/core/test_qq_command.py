# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The `qq` command itself: its version, its help, and the entry point of the binary.
"""

import subprocess
import sys
from pathlib import Path

import pytest

from qq_lib import __version__
from qq_scripts import SCRIPTS


def test_version_is_printed(qq, tmp_path):
    result = qq("--version", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.stdout == f"{__version__}\n"


def test_help_is_printed_without_a_command(qq, tmp_path):
    result = qq(cwd=tmp_path)

    assert result.exit_code == 0
    assert "submit" in result.stdout
    assert "Commands" in result.text


def test_entry_point_of_the_binary(tmp_path):
    # src/main.py is what PyInstaller builds the qq binary from
    main = Path(__file__).parents[2] / "src" / "main.py"

    result = subprocess.run(
        [sys.executable, str(main), "--version"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert result.stdout == f"{__version__}\n"


def test_lazily_imported_commands_match_their_definitions():
    # `qq --help` lists the commands without importing them, from the data in `_COMMANDS`
    import importlib

    from qq_lib.qq import _COMMANDS

    for name, lazy in _COMMANDS.items():
        command = getattr(importlib.import_module(lazy.module), name)

        assert command.name == name
        assert command.get_short_help_str(1000) == lazy.short_help
        assert command.hidden is lazy.hidden


def test_help_does_not_import_the_commands(tmp_path):
    code = (
        "import sys; from qq_lib import cli\n"
        "try:\n"
        "    cli(['--help'])\n"
        "except SystemExit:\n"
        "    pass\n"
        "print(sorted(m for m in sys.modules if m.endswith('.cli')))"
    )

    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert "submit" in result.stdout
    assert result.stdout.strip().splitlines()[-1] == "[]"


@pytest.mark.parametrize("name", sorted(SCRIPTS))
def test_entry_point_runs_qq_scripts_by_name(tmp_path, name):
    # the bundle contains links to the qq executable named after the qq scripts
    main = Path(__file__).parents[2] / "src" / "main.py"
    link = tmp_path / name
    link.symlink_to(main)

    result = subprocess.run(
        [sys.executable, str(link), "--help"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.lower().startswith(f"usage: {name} ")
