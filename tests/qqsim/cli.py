# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Command-line interface of the simulator.

    qqsim shell [--kind pbs|slurm-it4i|slurm-lumi | --cluster FILE] [--realistic]
        Start a simulator and open a shell in which `qq` uses it. The simulator stops
        when the shell exits.

    qqsim serve [--cluster FILE] [--realistic] [--env-file FILE]
        Run a simulator in the foreground. `--env-file` writes `export` lines that
        connect another shell to it (`source FILE`).

    qqsim [--socket PATH] COMMAND ...
        Control a running simulator. Inside `qqsim shell`, the socket is found automatically.
"""

import argparse
import contextlib
import json
import os
import shlex
import subprocess
import sys
import tempfile
from dataclasses import replace
from pathlib import Path

from .config import ClusterConfig, Timing, default_pbs_cluster, default_slurm_cluster
from .core import GATES, SimError
from .simulator import TESTS_DIR, Simulator, send_control


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        if args.command in ("shell", "serve"):
            return _run_simulator(args)
        return _control(args)
    except (SimError, OSError) as e:
        print(f"qqsim: {e}", file=sys.stderr)
        return 1


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="qqsim", description="Simulated batch system for testing qq."
    )
    parser.add_argument(
        "--socket", help="socket of a running simulator (default: $QQSIM_SOCKET)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    for name, help_text in (
        ("shell", "start a simulator and open a shell connected to it"),
        ("serve", "run a simulator in the foreground"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--cluster", type=Path, help="TOML file describing the cluster")
        p.add_argument(
            "--kind",
            choices=("pbs", "slurm-it4i", "slurm-lumi"),
            default="pbs",
            help="default cluster to simulate when --cluster is not given",
        )
        p.add_argument(
            "--realistic", action="store_true", help="add delays like a real cluster"
        )
        p.add_argument("--root", type=Path, help="directory for the simulator's files")
        p.add_argument(
            "--qq-config",
            default=str(TESTS_DIR / "qq_test_config.toml"),
            help="qq configuration used inside the simulator (default: the test configuration)",
        )
        if name == "serve":
            p.add_argument(
                "--env-file", type=Path, help="write the environment to this file"
            )

    sub.add_parser("jobs", help="list all jobs")
    sub.add_parser("job", help="show one job").add_argument("id")
    sub.add_parser("pause", help="stop jobs at a gate").add_argument(
        "gate", choices=GATES
    )
    sub.add_parser("resume", help="let all jobs pass a gate").add_argument(
        "gate", choices=GATES
    )
    p = sub.add_parser("release", help="let one job pass a gate")
    p.add_argument("gate", choices=GATES)
    p.add_argument("id")
    sub.add_parser("barrier", help="open a barrier for job scripts").add_argument(
        "name"
    )
    p = sub.add_parser("node", help="set the state of a node")
    p.add_argument("name")
    p.add_argument("state", choices=("free", "down", "offline"))
    p.add_argument(
        "--kill-jobs", action="store_true", help="kill jobs running on the node"
    )
    for name in ("server", "host"):
        p = sub.add_parser(name, help=f"make a {name} reachable or unreachable")
        p.add_argument("name")
        p.add_argument("state", choices=("up", "down"))
    p = sub.add_parser("fail", help="make the next invocations of a command fail")
    p.add_argument("cmd", metavar="COMMAND")
    p.add_argument("--times", type=int, default=1)
    p.add_argument("--exit-code", type=int, default=1)
    p.add_argument("--stderr", default="")
    p.add_argument("--match", help="only fail invocations whose arguments contain this")
    p = sub.add_parser("hang", help="delay the next invocations of a command")
    p.add_argument("cmd", metavar="COMMAND")
    p.add_argument("seconds", type=float)
    p.add_argument("--times", type=int, default=1)
    sub.add_parser(
        "walltime", help="kill a job as if it exceeded its walltime"
    ).add_argument("id")
    sub.add_parser("stop", help="stop a simulator started with 'serve'")
    return parser


def _run_simulator(args: argparse.Namespace) -> int:
    if args.cluster:
        cluster = ClusterConfig.from_toml(args.cluster)
    elif args.kind == "pbs":
        cluster = default_pbs_cluster()
    else:
        cluster = default_slurm_cluster(args.kind)
    if args.realistic:
        cluster = replace(cluster, timing=Timing.realistic())
    root = args.root or Path(tempfile.mkdtemp(prefix="qqsim-root-"))
    root.mkdir(parents=True, exist_ok=True)
    # working directories on IT4I and LUMI are created under the simulator's root
    qq_config = root / "qq_config.toml"
    qq_config.write_text(
        Path(args.qq_config).read_text()
        + f"""
[slurm_it4i_options]
scratch_root = "{root / "scratch" / "it4i"}"

[slurm_lumi_options]
scratch_root = "{root / "scratch" / "lumi"}"
"""
    )

    with Simulator(cluster, root=root, qq_config=str(qq_config)) as sim:
        servers = ", ".join(s.name for s in cluster.servers)
        print(
            f"qqsim: simulated {cluster.kind} cluster with servers {servers}; files in {root}"
        )
        if args.command == "serve":
            if args.env_file:
                args.env_file.write_text(
                    "".join(
                        f"export {k}={shlex.quote(v)}\n" for k, v in sim.env.items()
                    )
                )
                print(
                    f"qqsim: run 'source {args.env_file}' to use the simulator from another shell"
                )
            print("qqsim: stop with 'qqsim stop' or Ctrl+C")
            with contextlib.suppress(KeyboardInterrupt):
                sim.serve_until_stopped()
            return 0

        print("qqsim: exit the shell to stop the simulator")
        env = sim.env | {"PS1": r"(qqsim) \w \$ "}
        return subprocess.run(
            ["bash", "--norc", "--noprofile", "-i"],
            env=env,
            cwd=Path.cwd(),
            check=False,
        ).returncode


def _control(args: argparse.Namespace) -> int:
    socket_text = args.socket or os.environ.get("QQSIM_SOCKET")
    if not socket_text:
        raise SimError(
            "no simulator socket given (use --socket or run inside 'qqsim shell')"
        )
    socket_path = Path(socket_text)

    match args.command:
        case "jobs":
            for job in send_control(socket_path, "jobs"):
                nodes = ",".join(job["nodes"]) or "-"
                exit_status = "" if job["exit_status"] is None else job["exit_status"]
                print(
                    f"{job['id']:<24} {job['state']} {job['owner']:<10} {job['queue']:<8} {nodes:<16} {exit_status}"
                )
            return 0
        case "job":
            print(
                json.dumps(send_control(socket_path, "job", {"id": args.id}), indent=2)
            )
            return 0
        case "pause" | "resume":
            send_control(socket_path, args.command, {"gate": args.gate})
        case "release":
            send_control(socket_path, "release", {"gate": args.gate, "id": args.id})
        case "barrier":
            send_control(socket_path, "barrier", {"name": args.name})
        case "node":
            send_control(
                socket_path,
                "node",
                {"name": args.name, "state": args.state, "kill_jobs": args.kill_jobs},
            )
        case "server" | "host":
            send_control(
                socket_path,
                args.command,
                {"name": args.name, "reachable": args.state == "up"},
            )
        case "fail":
            send_control(
                socket_path,
                "fail",
                {
                    "command": args.cmd,
                    "times": args.times,
                    "exit_code": args.exit_code,
                    "stderr": args.stderr,
                    "match": args.match,
                },
            )
        case "hang":
            send_control(
                socket_path,
                "hang",
                {"command": args.cmd, "seconds": args.seconds, "times": args.times},
            )
        case "walltime":
            send_control(socket_path, "walltime", {"id": args.id})
        case "stop":
            send_control(socket_path, "stop")
    return 0
