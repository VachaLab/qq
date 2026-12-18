# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The public Python interface of the simulated batch system.

    with Simulator(root=tmp_path / "sim") as sim:
        result = sim.run(["qq", "submit", "job.sh"], cwd=job_dir)
        sim.wait_for("1", "F")

`Simulator.env` is the isolated environment in which qq must run: commands started
with `Simulator.run` use it, and the pytest fixture `sim` applies it to `os.environ`
for tests that call qq in-process.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

from . import environment
from .config import ClusterConfig, default_pbs_cluster
from .core import GATES, Core, Job, SimError
from .protocol import Request, Response
from .server import SocketServer, command_handlers, dispatch, flavor

if TYPE_CHECKING:
    from datetime import datetime
    from types import TracebackType

    from .core import CommandRecord

TESTS_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class JobInfo:
    """A snapshot of a simulated job, for assertions in tests."""

    id: str
    name: str
    owner: str
    server: str
    queue: str
    # PBS state letter: H, Q, R, E or F
    state: str
    exit_status: int | None
    # short names of the nodes, one entry per chunk
    nodes: list[str]
    # one dictionary per chunk; sizes are in kilobytes
    chunks: list[dict[str, Any]]
    select: str
    place: str
    # seconds; 0 if unlimited
    walltime: int
    depend: list[tuple[str, list[str]]]
    # variables passed with `qsub -v`
    variables: dict[str, str]
    workdir: str
    submit_host: str
    output_path: str
    error_path: str
    join: str
    comment: str | None
    scratch_dir: str | None
    script_started: bool
    # exit code of the script process (negative: killed by that signal), None if it did not run
    returncode: int | None
    # Slurm: account the job is charged to
    account: str | None
    cancelled: bool

    @property
    def ncpus(self) -> int:
        return sum(int(c.get("ncpus", 0)) for c in self.chunks)

    @property
    def ngpus(self) -> int:
        return sum(int(c.get("ngpus", 0)) for c in self.chunks)

    @property
    def mem_kb(self) -> int:
        return sum(int(c.get("mem", 0)) for c in self.chunks)

    @classmethod
    def of(cls, job: Job) -> Self:
        return cls(
            id=job.id,
            name=job.name,
            owner=job.owner,
            server=job.server.name,
            queue=job.queue,
            state=job.state,
            exit_status=job.exit_status,
            nodes=[n.name for n, _ in job.exec_nodes],
            chunks=[dict(c) for c in job.chunks],
            select=job.select,
            place=job.place,
            walltime=job.walltime,
            depend=[(k, list(ids)) for k, ids in job.depend],
            variables=dict(job.variables),
            workdir=job.workdir,
            submit_host=job.submit_host,
            output_path=job.output_path,
            error_path=job.error_path,
            join=job.join,
            comment=job.comment,
            scratch_dir=str(job.scratch_dir) if job.scratch_dir else None,
            script_started=job.launched and job.process is not None,
            returncode=job.returncode,
            account=job.account,
            cancelled=job.cancelled,
        )


@dataclass
class _Paths:
    root: Path
    # Unix socket paths are limited to about 100 characters, so the socket lives
    # in a short temporary directory instead of the (possibly long) root
    socket_dir: Path | None = None
    bin: Path = field(init=False)
    tools: Path = field(init=False)
    home: Path = field(init=False)
    tmp: Path = field(init=False)

    def __post_init__(self) -> None:
        self.bin = self.root / "bin"
        self.tools = self.root / "tools"
        self.home = self.root / "home"
        self.tmp = self.root / "tmp"

    @property
    def socket(self) -> Path:
        if self.socket_dir is None:
            raise SimError("the simulator is not running")
        return self.socket_dir / "qqsim.sock"


class Simulator:
    """A simulated batch system running in a background thread of this process."""

    def __init__(
        self,
        cluster: ClusterConfig | None = None,
        *,
        root: Path,
        tools_dir: Path | None = None,
        qq_config: str | None = None,
        search_path: str | None = None,
    ):
        """
        Args:
            cluster: The simulated cluster. Defaults to `default_pbs_cluster()`.
            root: Directory for all files of the simulator (scratch, spool, home, bin).
            tools_dir: An existing directory of real tools (see `environment.build_tools_dir`).
                If not given, one is created inside `root`.
            qq_config: Value of `QQ_CONFIG` in the isolated environment.
                Defaults to the current `QQ_CONFIG`.
            search_path: Where to look for the real tools. Defaults to the current `PATH`.
        """
        self.cluster = cluster or default_pbs_cluster()
        self._paths = _Paths(root=root)
        self._tools_dir = tools_dir
        self._qq_config = (
            qq_config if qq_config is not None else os.environ.get("QQ_CONFIG")
        )
        self._search_path = search_path or os.environ.get("PATH", os.defpath)
        self._core: Core | None = None
        self._server: SocketServer | None = None
        self._env: dict[str, str] = {}
        self._errors: list[str] = []

    def start(self) -> Self:
        paths = self._paths
        paths.socket_dir = Path(tempfile.mkdtemp(prefix="qqsim-"))
        try:
            paths.root.mkdir(parents=True, exist_ok=True)
            environment.check_exec_allowed(paths.root)
            tools = self._tools_dir or environment.build_tools_dir(
                paths.tools, self._search_path
            )
            handlers = command_handlers(self.cluster.kind)
            environment.write_bin_dir(
                paths.bin, paths.socket, sorted(handlers), sys.executable, TESTS_DIR
            )
            for d in (paths.home, paths.tmp):
                d.mkdir(parents=True, exist_ok=True)
            self._env = environment.isolated_env(
                paths.bin, tools, paths.home, paths.tmp, self._qq_config, paths.socket
            )
            environment.check_isolation(self._env, paths.bin)

            self._core = Core(
                self.cluster, paths.root, self._env, flavor(self.cluster.kind)
            )
            self._core.start()
            self._server = SocketServer(
                paths.socket, self._core, handlers, self.control
            )
            self._server.start_in_thread()
        except BaseException:
            self.stop()
            raise
        return self

    def stop(self) -> None:
        # stop accepting commands, then stop the core, which releases requests waiting
        # at barriers or in delays, and only then wait for those requests to finish
        if self._server is not None:
            self._server.shutdown()
        if self._core is not None:
            self._core.stop()
            self._core = None
        if self._server is not None:
            self._server.server_close()
            self._errors.extend(self._server.errors)
            self._server = None
        if self._paths.socket_dir is not None:
            shutil.rmtree(self._paths.socket_dir, ignore_errors=True)
            self._paths.socket_dir = None

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.stop()

    @property
    def errors(self) -> list[str]:
        """Tracebacks of unexpected exceptions raised while serving commands (simulator bugs)."""
        current = self._server.errors if self._server is not None else []
        return [*self._errors, *current]

    @property
    def core(self) -> Core:
        if self._core is None:
            raise SimError("the simulator is not running")
        return self._core

    @property
    def env(self) -> dict[str, str]:
        """The isolated environment for running qq against this simulator."""
        return dict(self._env)

    @property
    def root(self) -> Path:
        return self._paths.root

    @property
    def bin_dir(self) -> Path:
        return self._paths.bin

    @property
    def home(self) -> Path:
        return self._paths.home

    @property
    def socket_path(self) -> Path:
        return self._paths.socket

    def run(
        self,
        argv: list[str],
        cwd: Path,
        input: str | None = None,
        timeout: float = 60,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run a program (e.g. `qq`) in the isolated environment and capture its output."""
        return subprocess.run(
            argv,
            cwd=cwd,
            env=self._env | (env or {}),
            input=input,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def command(
        self, name: str, argv: list[str], cwd: Path, env: dict[str, str] | None = None
    ) -> Response:
        """
        Invoke a simulated command directly, without starting a process.

        Useful to create jobs of other users:
        `sim.command("qsub", ["job.sh"], cwd, env={"USER": "alice"})`.
        """
        request = Request(
            name=name,
            argv=argv,
            cwd=str(cwd),
            env=self._env | {"PWD": str(cwd)} | (env or {}),
        )
        return dispatch(self.core, command_handlers(self.cluster.kind), request)

    def job(self, job_id: str) -> JobInfo:
        with self.core.lock:
            return JobInfo.of(self.core.require_job(job_id))

    def jobs(self) -> list[JobInfo]:
        with self.core.lock:
            return [
                JobInfo.of(j)
                for j in sorted(
                    self.core.all_jobs(), key=lambda j: (j.server.name, j.seq)
                )
            ]

    @property
    def commands(self) -> list[CommandRecord]:
        """All invocations of simulated commands so far."""
        with self.core.lock:
            return list(self.core.commands)

    def calls(self, name: str) -> list[list[str]]:
        """Arguments of all invocations of the simulated command `name`."""
        return [c.argv for c in self.commands if c.name == name]

    @property
    def events(self) -> list[tuple[float, str, str]]:
        with self.core.lock:
            return list(self.core.events)

    def wait_for(self, job_id: str, *states: str, timeout: float = 10) -> JobInfo:
        """Wait until a job is in one of `states` (PBS state letters)."""
        core = self.core

        def reached() -> bool:
            job = core.find_job(job_id)
            return job is not None and job.state in states

        def describe() -> str:
            job = core.find_job(job_id)
            current = job.state if job else "unknown"
            return f"job '{job_id}' is in state '{current}', expected one of {states}"

        core.wait_until(reached, timeout, describe)
        return self.job(job_id)

    def wait_for_script(self, job_id: str, timeout: float = 10) -> JobInfo:
        """Wait until the script of a job has been started."""
        core = self.core

        def started() -> bool:
            job = core.find_job(job_id)
            return job is not None and job.process is not None

        core.wait_until(
            started, timeout, lambda: f"the script of job '{job_id}' was not started"
        )
        return self.job(job_id)

    def wait_until_idle(self, timeout: float = 10) -> None:
        """Wait until every job has finished."""
        core = self.core
        core.wait_until(
            lambda: all(j.state == "F" for j in core.all_jobs()),
            timeout,
            lambda: (
                "jobs still active: "
                + ", ".join(
                    f"{j.id} ({j.state})" for j in core.all_jobs() if j.state != "F"
                )
            ),
        )

    def wait_for_commands(self, timeout: float = 10) -> None:
        """Wait until every invocation of a simulated command so far has finished, including delayed ones."""
        core = self.core
        core.wait_until(
            lambda: all(c.finished for c in core.commands),
            timeout,
            lambda: (
                "commands still running: "
                + ", ".join(c.name for c in core.commands if not c.finished)
            ),
        )

    def wait_for_barrier(self, name: str, timeout: float = 10) -> None:
        """Wait until a job waits at the barrier `name`."""
        core = self.core
        core.wait_until(
            lambda: core.barriers_waiting.get(name, 0) > 0,
            timeout,
            lambda: f"no job is waiting at barrier '{name}'",
        )

    def pause(self, gate: str) -> None:
        """Stop jobs at a gate ("start", "exec" or "complete") until released."""
        self.core.pause(gate)

    def resume(self, gate: str) -> None:
        """Let all jobs pass a gate again."""
        self.core.resume(gate)

    def release(self, job_id: str, gate: str) -> None:
        """Let one job pass a paused gate."""
        self.core.release(job_id, gate)

    def open_barrier(self, name: str) -> None:
        self.core.open_barrier(name)

    def fail(
        self,
        command: str,
        times: int = 1,
        exit_code: int = 1,
        stderr: str = "",
        match: str | None = None,
    ) -> None:
        """
        Make the next `times` invocations of a simulated command fail.

        With `match`, only invocations whose arguments contain that text fail.
        """
        self.core.add_failure(command, times, exit_code, stderr, 0.0, match)

    def clear_failures(self, command: str | None = None) -> None:
        """Forget the planned failures and delays of a command (or of all commands)."""
        self.core.clear_failures(command)

    def hang(
        self, command: str, seconds: float, times: int = 1, match: str | None = None
    ) -> None:
        """
        Delay the next `times` invocations of a simulated command by `seconds`.

        A delayed invocation whose client is killed before the delay ends has no effect.
        With `match`, only invocations whose arguments contain that text are delayed.
        """
        self.core.add_failure(command, times, None, "", seconds, match)

    def set_node_state(self, node: str, state: str, kill_jobs: bool = False) -> None:
        """Set the PBS state of a node ("free", "down", "offline")."""
        self.core.set_node_state(node, state, kill_jobs)

    def set_server_reachable(self, server: str, reachable: bool) -> None:
        self.core.set_server_reachable(server, reachable)

    def set_host_reachable(self, host: str, reachable: bool) -> None:
        """Make `ssh` to a host fail (or work again)."""
        self.core.set_host_reachable(host, reachable)

    def expire_walltime(self, job_id: str) -> None:
        """Kill a running job as if it exceeded its walltime."""
        self.core.expire_walltime(job_id)

    def set_estimate(self, job_id: str, start: datetime, nodes: list[str]) -> None:
        """Make the scheduler report an estimated start time and nodes for a queued job."""
        self.core.set_estimate(job_id, start, nodes)

    def set_usage(
        self, job_id: str, cpupercent: int | None = None, mem: str | None = None
    ) -> None:
        """Set the resource usage reported for a job."""
        self.core.set_usage(job_id, cpupercent, mem)

    def add_step(
        self,
        job_id: str,
        step: str,
        state: str,
        start: datetime | None,
        end: datetime | None = None,
    ) -> None:
        """
        Record a job step (Slurm), as `srun` inside the job would create it.

        A step that has not started yet (e.g. `srun` waiting for resources) has no start.
        """
        self.core.add_step(
            job_id, {"id": step, "state": state, "start": start, "end": end}
        )

    def set_min_job_age(self, seconds: float) -> None:
        """Slurm: how long scontrol keeps reporting finished jobs (MinJobAge)."""
        with self.core.lock:
            self.core.min_job_age = seconds

    def set_history_duration(self, seconds: float | None) -> None:
        """Forget finished jobs after `seconds` (None keeps them forever)."""
        with self.core.lock:
            self.core.history_duration = seconds
            self.core.changed.notify_all()

    def control(self, op: str, args: dict[str, Any]) -> Any:
        """Entry point for control requests sent by the `qqsim` command line."""
        match op:
            case "ping":
                return "pong"
            case "jobs":
                return [asdict(j) for j in self.jobs()]
            case "job":
                return asdict(self.job(args["id"]))
            case "pause":
                self.pause(args["gate"])
            case "resume":
                self.resume(args["gate"])
            case "release":
                self.release(args["id"], args["gate"])
            case "barrier":
                self.open_barrier(args["name"])
            case "node":
                self.set_node_state(
                    args["name"], args["state"], args.get("kill_jobs", False)
                )
            case "server":
                self.set_server_reachable(args["name"], args["reachable"])
            case "host":
                self.set_host_reachable(args["name"], args["reachable"])
            case "fail":
                self.fail(
                    args["command"],
                    args.get("times", 1),
                    args.get("exit_code", 1),
                    args.get("stderr", ""),
                    args.get("match"),
                )
            case "hang":
                self.hang(args["command"], args["seconds"], args.get("times", 1))
            case "walltime":
                self.expire_walltime(args["id"])
            case "stop":
                self._stop_requested = True
            case _:
                raise SimError(f"unknown control operation '{op}'")
        return None

    _stop_requested = False

    def serve_until_stopped(self) -> None:
        """Block until a `stop` control request arrives (used by `qqsim serve`)."""
        while not self._stop_requested:
            time.sleep(0.1)


def send_control(socket_path: Path, op: str, args: dict[str, Any] | None = None) -> Any:
    """Send a control request to a running simulator."""
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.connect(str(socket_path))
    with connection:
        connection.sendall(
            json.dumps({"kind": "control", "op": op, "args": args or {}}).encode()
            + b"\n"
        )
        data = b""
        while chunk := connection.recv(65536):
            data += chunk
    reply = json.loads(data)
    if not reply["ok"]:
        raise SimError(reply["error"])
    return reply["result"]


__all__ = ["GATES", "JobInfo", "Simulator", "send_control"]
