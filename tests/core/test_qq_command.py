# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The `qq` command itself: its version, its help, and the entry point of the binary.
"""

import subprocess
import sys
from pathlib import Path

from qq_lib import __version__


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
