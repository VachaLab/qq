# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Emulation of host-level tools: `ssh`, `df -l` and the `qqsim-barrier` helper for job scripts.

`ssh` never connects anywhere. For a host the simulator knows, the client starts a local
`bash` running the remote command, so streaming tools like rsync work through it. Like a
command started by sshd without a terminal (no `-t`), it runs in its own session and keeps
running if the client is killed.
"""

from pathlib import Path
from typing import TYPE_CHECKING

from .protocol import Request, Response

if TYPE_CHECKING:
    from collections.abc import Callable

    from .core import Core

# ssh options that take an argument
_SSH_OPTIONS_WITH_ARGUMENT = set("bcDEeFIiJLlmOopQRSWw")
# ssh flags without an argument that qq or rsync may use
_SSH_FLAGS = set("46AaCfGgKkMNnqsTtVvXxYy")

# how long a job may wait at a barrier before giving up
BARRIER_TIMEOUT = 300.0


def handlers() -> dict[str, Callable[[Core, Request], Response]]:
    return {"ssh": ssh, "df": df, "qqsim-barrier": barrier}


def ssh(core: Core, req: Request) -> Response:
    response = Response()
    args = list(req.argv)
    host = None
    tty = False
    # like OpenSSH, options are accepted both before and after the destination;
    # the first other argument after the destination starts the remote command
    while args:
        arg = args[0]
        if not (arg.startswith("-") and len(arg) > 1):
            if host is not None:
                break
            host = args.pop(0).split("@", 1)[-1]
            continue
        args.pop(0)
        letter = arg[1]
        if letter in _SSH_OPTIONS_WITH_ARGUMENT:
            # the argument may be attached ("-oX=y", or "-o X=y" as one word) or separate
            if len(arg) == 2:
                if not args:
                    response.err(f"ssh: option requires an argument -- {letter}", 255)
                    return response
                args.pop(0)
        elif all(c in _SSH_FLAGS for c in arg[1:]):
            tty = tty or "t" in arg[1:]
        else:
            response.err(f"ssh: unknown option -- {arg[1:]}", 255)
            return response
    if host is None:
        response.err("usage: ssh [options] destination [command]", 255)
        return response

    with core.lock:
        reachable = host in core.known_hosts() and host not in core.unreachable_hosts
    if not reachable:
        response.err(f"ssh: connect to host {host} port 22: Connection refused", 255)
        return response

    home = core.base_env.get("HOME", "/")
    response.exec_cwd = home
    response.exec_env = {"QQSIM_HOST": host}
    if args:
        # ssh joins the remote command with spaces and runs it in the user's shell;
        # without a terminal, the remote command keeps running if the client is killed
        response.exec_argv = ["bash", "-c", " ".join(args)]
        response.exec_new_session = not tty
    else:
        response.exec_argv = ["bash", "-l"] if tty else ["bash"]
    return response


def df(core: Core, req: Request) -> Response:
    response = Response()
    if len(req.argv) != 2 or req.argv[0] != "-l":
        response.err("qqsim: df is only emulated as 'df -l PATH'", 2)
        return response
    path = Path(req.cwd) / req.argv[1]
    if not path.exists():
        response.err(f"df: {req.argv[1]}: No such file or directory", 1)
    elif core.is_shared(str(path)):
        response.err("df: no file systems processed", 1)
    else:
        response.out("Filesystem     1K-blocks  Used Available Use% Mounted on\n")
        response.out("/dev/qqsim     100000000     0 100000000   0% /\n")
    return response


def barrier(core: Core, req: Request) -> Response:
    response = Response()
    if len(req.argv) != 1:
        response.err("usage: qqsim-barrier NAME", 2)
        return response
    if not core.wait_at_barrier(req.argv[0], BARRIER_TIMEOUT):
        response.err(f"qqsim-barrier: barrier '{req.argv[0]}' was not opened", 1)
    return response
