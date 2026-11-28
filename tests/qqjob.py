# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Helpers for tests that submit qq jobs to the simulated batch system.
"""

import re
from typing import TYPE_CHECKING

from qq_lib.core.config import CFG
from qq_lib.info.informer import Informer

if TYPE_CHECKING:
    from pathlib import Path

SHEBANG = f"#!/usr/bin/env -S {CFG.binary_name} run"


def write_script(
    directory: Path,
    body: str = "",
    *directives: str,
    name: str = "job.sh",
    shebang: str = SHEBANG,
) -> Path:
    """
    Write a job script with the given qq directives (without the leading '# qq') and body.

    The directory is created if needed.
    """
    directory.mkdir(parents=True, exist_ok=True)
    lines = [shebang, *(f"# qq {d}" for d in directives), body]
    script = directory / name
    script.write_text("\n".join(lines) + "\n")
    script.chmod(0o755)
    return script


def submitted_ids(result) -> list[str]:
    """IDs of the jobs that `qq submit` reported as submitted, in the order of the log."""
    return [
        m.group(1)
        for line in result.log
        if (m := re.search(r"Job '([^']+)' submitted successfully", line))
    ]


def submitted_id(result) -> str:
    """The ID of the one job that `qq submit` submitted."""
    ids = submitted_ids(result)
    assert len(ids) == 1, f"expected one submitted job: {result}"
    return ids[0]


def info(directory: Path, name: str = "job") -> Informer:
    """Read the qq info file of the job `name` in `directory`."""
    return Informer.from_file((directory / name).with_suffix(CFG.suffixes.qq_info))


def job_env(path: Path) -> dict[str, str]:
    """Read an environment saved by `env -0 > path` in a job script."""
    items = path.read_text().split("\0")
    return dict(item.split("=", 1) for item in items if "=" in item)


def files(directory: Path) -> set[str]:
    """Paths of all files and directories in `directory`, relative to it."""
    return {str(p.relative_to(directory)) for p in directory.rglob("*")}
