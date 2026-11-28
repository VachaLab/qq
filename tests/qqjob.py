# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Helpers for tests that submit qq jobs to the simulated batch system.
"""

import os
import pty
import re
import select
import subprocess
import time
from typing import TYPE_CHECKING

from qq_lib.core.config import CFG
from qq_lib.info.informer import Informer

if TYPE_CHECKING:
    from collections.abc import Callable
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


def work_dir(directory: Path, name: str = "job") -> Path:
    """The working directory recorded in the info file of the job `name` in `directory`."""
    path = info(directory, name).info.work_dir
    assert path is not None, "the job has no working directory"
    return path


def job_env(path: Path) -> dict[str, str]:
    """Read an environment saved by `env -0 > path` in a job script."""
    items = path.read_text().split("\0")
    return dict(item.split("=", 1) for item in items if "=" in item)


def files(directory: Path) -> set[str]:
    """Paths of all files and directories in `directory`, relative to it."""
    return {str(p.relative_to(directory)) for p in directory.rglob("*")}


def job_in_state(sim, qq, directory: Path, state: str, *directives: str) -> str:
    """
    Submit a job from `directory` to the `cpu` queue and bring it into a state.

    States: "queued" and "booting" (both hold all later jobs at the same point
    of their life cycle), "running" (the script waits at a barrier named after
    the directory until `sim.open_barrier` is called), "finished" and "failed".
    Returns the ID of the job.
    """
    body = {
        "running": f"qqsim-barrier {directory.name}",
        "failed": "exit 3",
    }.get(state, "")
    write_script(directory, body, "queue cpu", "ncpus 1", *directives)
    match state:
        case "queued":
            sim.pause("start")
        case "booting":
            sim.pause("exec")
    job_id = submitted_id(qq("submit", "job.sh", cwd=directory))
    match state:
        case "booting":
            sim.wait_for(job_id, "R")
        case "running":
            sim.wait_for_barrier(directory.name)
        case "finished" | "failed":
            sim.wait_for(job_id, "F")
    return job_id


_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07|\r")


def run_in_terminal(
    argv: list[str],
    env: dict[str, str],
    cwd: Path,
    answers: dict[str, str | Callable[[], str]],
    timeout: float = 20,
) -> tuple[int, str]:
    """
    Run a command in a pseudo-terminal, like a user at a keyboard.

    Whenever one of the keys of `answers` (e.g. a prompt) appears in the output,
    the corresponding value is typed; a callable is called first (to act on the
    simulator, for example) and what it returns is typed. Returns the exit code and the whole output
    without terminal control sequences.
    """
    master, slave = pty.openpty()
    process = subprocess.Popen(
        argv,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env=env | {"COLUMNS": "200", "TERM": "xterm", "NO_COLOR": "1"},
        cwd=cwd,
        start_new_session=True,
    )
    os.close(slave)
    output = b""
    answered = dict.fromkeys(answers, 0)
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.05)
            if ready:
                try:
                    chunk = os.read(master, 4096)
                except OSError:  # the terminal closes when the process exits
                    break
                if not chunk:
                    break
                output += chunk
                text = _ANSI.sub("", output.decode(errors="replace"))
                for prompt, answer in answers.items():
                    if text.count(prompt) > answered[prompt]:
                        typed = str(answer() if callable(answer) else answer)
                        os.write(master, typed.encode())
                        answered[prompt] += 1
            elif process.poll() is not None:
                break
        else:
            process.kill()
            raise TimeoutError(
                f"{argv} did not finish:\n{output.decode(errors='replace')}"
            )
        return process.wait(timeout), _ANSI.sub("", output.decode(errors="replace"))
    finally:
        os.close(master)
