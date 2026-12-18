# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The isolated environment in which qq runs against the simulator.

The environment's `PATH` contains only two directories: the simulator's `bin` directory
with the fake batch commands, and a directory with symlinks to a fixed set of real tools.
A real `qsub`, `sbatch` or `ssh` can therefore never be found, even on a machine where
they are installed.
"""

import getpass
import os
import shutil
import subprocess
from pathlib import Path

from .core import SimError

# real programs qq and the simulated jobs cannot work without
REQUIRED_TOOLS = (
    "bash",
    "env",
    "rsync",
    "stdbuf",
    "cat",
    "cp",
    "mv",
    "rm",
    "mkdir",
    "ls",
    "ln",
    "chmod",
    "touch",
    "yes",
    "uniq",
    "id",
    "sleep",
    "timeout",
)

# real programs linked if they are available, for use in job scripts
OPTIONAL_TOOLS = (
    "sh",
    "date",
    "head",
    "tail",
    "grep",
    "sed",
    "awk",
    "wc",
    "sort",
    "tr",
    "cut",
    "dirname",
    "basename",
    "readlink",
    "realpath",
    "pwd",
    "true",
    "false",
    "test",
    "tee",
    "find",
    "hostname",
    "python3",
    "zsh",
)

# commands that must never resolve to a real program
GUARDED_COMMANDS = (
    "qsub",
    "qstat",
    "qdel",
    "pbsnodes",
    "sbatch",
    "squeue",
    "scontrol",
    "sacct",
    "scancel",
    "sacctmgr",
    "sinfo",
    "it4ifree",
    "lumi-allocations",
    "ssh",
    "scp",
    "df",
    "qq",
)

# variables removed from the environment of qq: batch system state of an enclosing job,
# a user's qq setup and shell startup hooks
SCRUBBED_PREFIXES = (
    "PBS_",
    "SLURM_",
    "SBATCH_",
    "SALLOC_",
    "SRUN_",
    "QQ_",
    "QQSIM_",
    "AMS_",
    "INF_",
)
SCRUBBED_NAMES = ("SCRATCHDIR", "SCRATCH", "BASH_ENV", "ENV", "CDPATH")

# client of the simulator; every fake command is a copy of it
_CLIENT = """#!{python} -IS
import json
import os
import socket
import sys

SOCKET = {socket!r}


def cwd():
    # a job may run commands after its working directory was removed;
    # like a shell, fall back to the directory it remembers
    try:
        return os.getcwd()
    except FileNotFoundError:
        return os.environ.get("PWD", "/")


def run_in_new_session(argv):
    # like a command started by sshd, the command is not in the process group of the client
    # and keeps running if the client is killed
    pid = os.fork()
    if pid == 0:
        try:
            os.setsid()
            os.execvp(argv[0], argv)
        except OSError:
            os._exit(127)
    _, status = os.waitpid(pid, 0)
    # ssh exits with 255 if the remote command was killed by a signal
    return os.WEXITSTATUS(status) if os.WIFEXITED(status) else 255


def main():
    name = os.path.basename(sys.argv[0])
    request = {{
        "kind": "command",
        "name": name,
        "argv": sys.argv[1:],
        "cwd": cwd(),
        "env": dict(os.environ),
    }}
    try:
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.connect(SOCKET)
        connection.sendall(json.dumps(request).encode() + b"\\n")
        data = b""
        while chunk := connection.recv(65536):
            data += chunk
        reply = json.loads(data)
    except (OSError, ValueError) as e:
        sys.stderr.write(f"{{name}}: the simulated batch system is not reachable: {{e}}\\n")
        sys.exit(1)
    for stream, text in reply["output"]:
        target = sys.stdout if stream == "out" else sys.stderr
        target.write(text)
        target.flush()
    if reply.get("exec"):
        os.environ.update(reply.get("exec_env") or {{}})
        if reply.get("exec_cwd"):
            os.chdir(reply["exec_cwd"])
        if reply.get("exec_new_session"):
            sys.exit(run_in_new_session(reply["exec"]))
        os.execvp(reply["exec"][0], reply["exec"])
    sys.exit(reply["code"])


main()
"""

_QQ_LAUNCHER = """#!{python}
import sys

from qq_lib.qq import cli

sys.exit(cli(prog_name="qq"))
"""

_QQSIM_LAUNCHER = """#!{python} -I
import sys

sys.path.insert(0, {tests_dir!r})
from qqsim.cli import main

sys.exit(main())
"""


def build_tools_dir(target: Path, search_path: str) -> Path:
    """
    Create a directory with symlinks to the real tools the tests may use.

    Raises:
        SimError: If a required tool is not available.
    """
    target.mkdir(parents=True, exist_ok=True)
    missing = []
    for tool in REQUIRED_TOOLS + OPTIONAL_TOOLS:
        real = shutil.which(tool, path=search_path)
        if real is None:
            if tool in REQUIRED_TOOLS:
                missing.append(tool)
            continue
        link = target / tool
        if not link.exists():
            link.symlink_to(real)
    if missing:
        raise SimError(
            f"the simulated batch system requires these programs: {', '.join(missing)}"
        )
    return target


def write_bin_dir(
    bin_dir: Path, socket_path: Path, commands: list[str], python: str, tests_dir: Path
) -> None:
    """Write the fake commands and the `qq` and `qqsim` launchers."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    client = _CLIENT.format(python=python, socket=str(socket_path))
    for command in commands:
        _write_executable(bin_dir / command, client)
    _write_executable(bin_dir / "qq", _QQ_LAUNCHER.format(python=python))
    _write_executable(
        bin_dir / "qqsim",
        _QQSIM_LAUNCHER.format(python=python, tests_dir=str(tests_dir)),
    )


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content)
    path.chmod(0o755)


def isolated_env(
    bin_dir: Path,
    tools_dir: Path,
    home: Path,
    tmp: Path,
    qq_config: str | None,
    socket_path: Path,
) -> dict[str, str]:
    """The complete environment for running qq against the simulator."""
    user = getpass.getuser()
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{tools_dir}",
        "HOME": str(home),
        "USER": user,
        "LOGNAME": user,
        "LANG": "C.UTF-8",
        "TERM": "dumb",
        "SHELL": str(tools_dir / "bash"),
        "TMPDIR": str(tmp),
        "QQSIM_SOCKET": str(socket_path),
    }
    if qq_config:
        env["QQ_CONFIG"] = qq_config
    # all machines of a cluster share a time zone, so jobs keep the one of the tests
    if tz := os.environ.get("TZ"):
        env["TZ"] = tz
    # let coverage measure qq processes started in this environment
    env.update({k: v for k, v in os.environ.items() if k.startswith("COVERAGE_")})
    return env


def is_scrubbed(name: str) -> bool:
    if name in ("QQ_CONFIG", "QQSIM_SOCKET"):
        return False
    return name in SCRUBBED_NAMES or name.startswith(SCRUBBED_PREFIXES)


def check_isolation(env: dict[str, str], bin_dir: Path) -> None:
    """
    Make sure that no guarded command resolves to a real program.

    Raises:
        SimError: If a guarded command resolves outside the simulator's bin directory.
    """
    for command in GUARDED_COMMANDS:
        found = shutil.which(command, path=env["PATH"])
        if found is not None and Path(found).parent != bin_dir:
            raise SimError(f"'{command}' resolves to '{found}', outside the simulator")


def check_exec_allowed(directory: Path) -> None:
    """
    Make sure that scripts can be executed from `directory` (it is not mounted noexec).

    Raises:
        SimError: If a script in the directory cannot be executed.
    """
    probe = directory / ".qqsim-exec-probe"
    _write_executable(probe, "#!/bin/sh\nexit 0\n")
    try:
        subprocess.run([str(probe)], check=True, capture_output=True)
    except (OSError, subprocess.CalledProcessError) as e:
        raise SimError(
            f"scripts cannot be executed from '{directory}' (is it mounted noexec?); "
            "use pytest's --basetemp option to choose another directory"
        ) from e
    finally:
        probe.unlink(missing_ok=True)
