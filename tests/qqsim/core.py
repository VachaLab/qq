# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
State and behavior of the simulated batch system, independent of any command syntax.

All state is guarded by one re-entrant lock. A scheduler thread advances jobs through
their life cycle:

    H (held by a dependency) -> Q (queued) -> R (running) -> E (exiting) -> F (finished)

A running job first waits `start_delay` before its script is started, so that it is
running in the batch system while `qq run` has not started yet. After the script exits,
the job stays exiting for `end_delay` before it completes.

Three gates can stop jobs at fixed points of the life cycle, so that tests can observe
every state without relying on timing:

    "start"     a queued job does not start
    "exec"      a running job does not start its script
    "complete"  an exiting job does not complete
"""

import contextlib
import os
import shutil
import signal
import socket
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Protocol

from .units import parse_size_kb

if TYPE_CHECKING:
    from collections.abc import Callable

    from .config import ClusterConfig, NodeConfig, QueueConfig, ServerConfig, Timing

GATES = ("start", "exec", "complete")

# PBS exit status of a job killed for exceeding its walltime (JOB_EXEC_KILL_WALLTIME)
EXIT_WALLTIME = -29

# consumable integer resources of a node
COUNT_RESOURCES = ("ncpus", "ngpus")
# consumable size resources of a node, in kilobytes
SIZE_RESOURCES = ("mem", "scratch_local", "scratch_ssd", "scratch_shared")
# resources that are accepted in a chunk but do not limit placement
FREE_RESOURCES = ("mpiprocs", "ompthreads", "scratch_shm")


class SimError(Exception):
    """An operation was rejected; the message is meant for the user of the simulator."""


@dataclass
class Node:
    """A node of a simulated server and the resources currently assigned on it."""

    config: NodeConfig
    domain: str
    state: str
    comment: str | None
    assigned: dict[str, int] = field(default_factory=dict)
    # job ids running on the node
    jobs: list[str] = field(default_factory=list)

    @property
    def name(self) -> str:
        return self.config.name

    @property
    def fqdn(self) -> str:
        return f"{self.config.name}.{self.domain}"

    def available(self, resource: str) -> int | None:
        """Total amount of a consumable resource (sizes in kilobytes), or None if the node has none."""
        value = getattr(self.config, resource, None)
        if value is None:
            return None
        return parse_size_kb(value) if isinstance(value, str) else value

    def is_usable(self) -> bool:
        return not any(s in self.state for s in ("down", "offline"))


@dataclass
class Queue:
    config: QueueConfig

    @property
    def name(self) -> str:
        return self.config.name


@dataclass
class Job:
    """A job known to a simulated server."""

    seq: int
    server: Server
    name: str
    owner: str
    submit_host: str
    queue: str
    chunks: list[dict[str, Any]]
    select: str
    place: str
    walltime: int
    # variables as given with `qsub -v`, already unquoted
    variables: dict[str, str]
    # PBS_O_* variables of the submitter
    origin: dict[str, str]
    workdir: str
    script: Path
    output_path: str
    error_path: str
    join: str
    depend: list[tuple[str, list[str]]]
    state: str
    ctime: datetime
    comment: str | None = None
    hold_types: str = "n"
    qtime: datetime | None = None
    etime: datetime | None = None
    stime: datetime | None = None
    mtime: datetime | None = None
    obittime: datetime | None = None
    # monotonic times of transitions, used for delays
    queued_at: float = 0.0
    started_at: float = 0.0
    exited_at: float = 0.0
    exec_nodes: list[tuple[Node, dict[str, Any]]] = field(default_factory=list)
    # exit code of the script as returned by the process (negative: killed by a signal)
    returncode: int | None = None
    # the job was deleted by a user (qdel, scancel)
    cancelled: bool = False
    # a node of the job went down while it was running
    node_failed: bool = False
    # account the job is charged to (Slurm)
    account: str | None = None
    # attributes specific to a batch system flavor
    extra: dict[str, Any] = field(default_factory=dict)
    # job steps (Slurm), dictionaries with "id", "state", "start" and "end"
    steps: list[dict[str, Any]] = field(default_factory=list)
    process: subprocess.Popen[bytes] | None = None
    launched: bool = False
    # the script has exited (or could not be started)
    script_done: bool = False
    kill_deadline: float | None = None
    walltime_exceeded: bool = False
    scratch_dir: Path | None = None
    cpupercent: int = 0
    mem_used_kb: int = 0
    # start time and nodes predicted by the scheduler for a queued job
    estimated_start: datetime | None = None
    estimated_nodes: list[str] = field(default_factory=list)
    completed_at: float | None = None

    @property
    def id(self) -> str:
        if self.server.plain_job_ids:
            return str(self.seq)
        return f"{self.seq}.{self.server.name}"

    @property
    def exit_status(self) -> int | None:
        """Exit status as PBS reports it: 256 + N for a script killed by signal N."""
        if self.walltime_exceeded and self.returncode is not None:
            return EXIT_WALLTIME
        if self.returncode is None:
            return None
        return 256 - self.returncode if self.returncode < 0 else self.returncode

    def total(self, resource: str) -> int:
        return sum(int(c.get(resource, 0)) for c in self.chunks)


@dataclass
class Server:
    """A simulated batch server with its queues, nodes and jobs."""

    config: ServerConfig
    queues: dict[str, Queue]
    nodes: dict[str, Node]
    jobs: dict[int, Job] = field(default_factory=dict)
    next_seq: int = 1
    reachable: bool = True
    # Slurm job ids are plain numbers, PBS job ids include the server
    plain_job_ids: bool = False

    @property
    def name(self) -> str:
        return self.config.name


@dataclass
class CommandRecord:
    """One invocation of a simulated command."""

    name: str
    argv: list[str]
    cwd: str
    env: dict[str, str]
    time: float
    exit_code: int | None = None
    # the command was delayed and its client was gone when the delay ended,
    # so it had no effect
    dropped: bool = False
    finished: bool = False


@dataclass
class _Failure:
    """A planned failure of the next invocations of a command."""

    remaining: int
    # None means the command only gets delayed and then runs normally
    exit_code: int | None
    stderr: str
    delay: float
    # only invocations whose arguments contain this text fail (None: all invocations)
    match: str | None = None


class Flavor(Protocol):
    """What differs between the simulated batch systems when jobs run."""

    plain_job_ids: bool

    def job_environment(self, core: Core, job: Job) -> dict[str, str]:
        """Variables set by the batch system for the job script (added to the base environment)."""
        ...

    def job_cwd(self, core: Core, job: Job) -> str:
        """Directory in which the job script starts."""
        ...

    def open_output(self, core: Core, job: Job) -> tuple[IO[bytes], IO[bytes]]:
        """Open the files receiving standard output and standard error of the script."""
        ...

    def deliver_output(self, core: Core, job: Job) -> None:
        """Move the output of the script to its destination after the job completes."""
        ...

    def unsatisfiable_dependency(self, core: Core, job: Job, dependency: str) -> None:
        """Handle a held job whose dependency can never be satisfied."""
        ...


class Core:
    """The simulated batch system."""

    def __init__(
        self,
        cluster: ClusterConfig,
        root: Path,
        base_env: dict[str, str],
        flavor: Flavor,
    ):
        self.cluster = cluster
        self.flavor = flavor
        self.timing: Timing = cluster.timing
        self.root = root
        self.base_env = base_env
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.servers: dict[str, Server] = {}
        for s in cluster.servers:
            self.servers[s.name] = Server(
                config=s,
                queues={q.name: Queue(q) for q in s.queues},
                nodes={
                    n.name: Node(
                        config=n, domain=s.domain, state=n.state, comment=n.comment
                    )
                    for n in s.nodes
                },
                plain_job_ids=flavor.plain_job_ids,
            )
        self.paused: set[str] = set()
        self.released: set[tuple[str, str]] = set()
        self.barriers_open: set[str] = set()
        self.barriers_waiting: dict[str, int] = {}
        self.unreachable_hosts: set[str] = set()
        self.commands: list[CommandRecord] = []
        self.events: list[tuple[float, str, str]] = []
        self.failures: dict[str, list[_Failure]] = {}
        self.history_duration: float | None = None
        # Slurm: seconds for which scontrol still knows finished jobs (MinJobAge)
        self.min_job_age: float = 300.0
        self._stopping = threading.Event()
        self._thread = threading.Thread(
            target=self._loop, name="qqsim-scheduler", daemon=True
        )

    def start(self) -> None:
        for d in ("spool", "scratch", "home", "tmp"):
            (self.root / d).mkdir(parents=True, exist_ok=True)
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        with self.lock:
            for job in self.all_jobs():
                if job.process and job.process.poll() is None:
                    _signal_group(job.process, signal.SIGKILL)
            self.changed.notify_all()
        if self._thread.is_alive():
            self._thread.join(timeout=5)

    @property
    def stopping(self) -> bool:
        return self._stopping.is_set()

    @property
    def default_server(self) -> Server:
        return self.servers[self.cluster.default_server.name]

    def all_jobs(self) -> list[Job]:
        return [j for s in self.servers.values() for j in s.jobs.values()]

    def find_job(self, job_id: str) -> Job | None:
        """Find a job by its full id (`seq.server`) or by its sequence number on the default server."""
        seq_text, _, server_name = job_id.partition(".")
        if not seq_text.isdigit():
            return None
        server = self.servers.get(server_name) if server_name else self.default_server
        if server is None:
            return None
        return server.jobs.get(int(seq_text))

    def node_by_host(self, host: str) -> Node | None:
        for server in self.servers.values():
            for node in server.nodes.values():
                if host in (node.name, node.fqdn):
                    return node
        return None

    def known_hosts(self) -> set[str]:
        hosts = {"localhost", socket.gethostname(), socket.getfqdn()}
        hosts.update(self.cluster.extra_hosts)
        for server in self.servers.values():
            for node in server.nodes.values():
                hosts.update((node.name, node.fqdn))
        return hosts

    def is_shared(self, path: str) -> bool:
        resolved = Path(path).resolve()
        return any(
            resolved.is_relative_to(Path(r).resolve())
            for r in self.cluster.shared_roots
        )

    def log_event(self, job_id: str, event: str) -> None:
        self.events.append((time.monotonic(), job_id, event))

    def notify(self) -> None:
        with self.lock:
            self.changed.notify_all()

    def wait_until(
        self, predicate: Callable[[], bool], timeout: float, describe: Callable[[], str]
    ) -> None:
        """Wait until `predicate` holds; raise TimeoutError with a description of the current state otherwise."""
        with self.lock:
            if not self.changed.wait_for(predicate, timeout=timeout):
                raise TimeoutError(describe())

    def gate_open(self, job: Job, point: str) -> bool:
        return point not in self.paused or (job.id, point) in self.released

    def pause(self, point: str) -> None:
        _check_gate(point)
        with self.lock:
            self.paused.add(point)

    def resume(self, point: str) -> None:
        _check_gate(point)
        with self.lock:
            self.paused.discard(point)
            self.released = {r for r in self.released if r[1] != point}
            self.changed.notify_all()

    def release(self, job_id: str, point: str) -> None:
        _check_gate(point)
        with self.lock:
            job = self.require_job(job_id)
            self.released.add((job.id, point))
            self.changed.notify_all()

    def require_job(self, job_id: str) -> Job:
        if not (job := self.find_job(job_id)):
            raise SimError(f"unknown job '{job_id}'")
        return job

    def add_failure(
        self,
        command: str,
        times: int,
        exit_code: int | None,
        stderr: str,
        delay: float,
        match: str | None = None,
    ) -> None:
        with self.lock:
            self.failures.setdefault(command, []).append(
                _Failure(times, exit_code, stderr, delay, match)
            )

    def clear_failures(self, command: str | None = None) -> None:
        with self.lock:
            if command is None:
                self.failures.clear()
            else:
                self.failures.pop(command, None)

    def take_failure(self, command: str, argv: list[str]) -> _Failure | None:
        """The first planned failure of the command that applies to these arguments."""
        arguments = " ".join(argv)
        with self.lock:
            planned = self.failures.get(command, [])
            for failure in planned:
                if failure.match is None or failure.match in arguments:
                    failure.remaining -= 1
                    if failure.remaining <= 0:
                        planned.remove(failure)
                    return failure
            return None

    def interruptible_sleep(self, seconds: float) -> None:
        self._stopping.wait(seconds)

    def set_node_state(self, name: str, state: str, kill_jobs: bool = False) -> None:
        with self.lock:
            node = self.node_by_host(name)
            if node is None:
                raise SimError(f"unknown node '{name}'")
            node.state = state
            if kill_jobs and not node.is_usable():
                for job in self.all_jobs():
                    if job.state in "RE" and any(n is node for n, _ in job.exec_nodes):
                        self.log_event(job.id, f"node {node.name} went {state}")
                        job.node_failed = True
                        self._kill(job, signal.SIGKILL)
            self.changed.notify_all()

    def set_server_reachable(self, name: str, reachable: bool) -> None:
        with self.lock:
            if name not in self.servers:
                raise SimError(f"unknown server '{name}'")
            self.servers[name].reachable = reachable

    def set_host_reachable(self, host: str, reachable: bool) -> None:
        with self.lock:
            if reachable:
                self.unreachable_hosts.discard(host)
            else:
                self.unreachable_hosts.add(host)

    def set_estimate(self, job_id: str, start: datetime, nodes: list[str]) -> None:
        with self.lock:
            job = self.require_job(job_id)
            job.estimated_start = start
            job.estimated_nodes = list(nodes)

    def set_usage(self, job_id: str, cpupercent: int | None, mem: str | None) -> None:
        with self.lock:
            job = self.require_job(job_id)
            if cpupercent is not None:
                job.cpupercent = cpupercent
            if mem is not None:
                job.mem_used_kb = parse_size_kb(mem)

    def wait_at_barrier(self, name: str, timeout: float) -> bool:
        """Block until the barrier `name` is opened. Returns False on timeout or shutdown."""
        with self.lock:
            self.barriers_waiting[name] = self.barriers_waiting.get(name, 0) + 1
            self.changed.notify_all()
            try:
                return (
                    self.changed.wait_for(
                        lambda: name in self.barriers_open or self.stopping,
                        timeout=timeout,
                    )
                    and not self.stopping
                )
            finally:
                self.barriers_waiting[name] -= 1

    def open_barrier(self, name: str) -> None:
        with self.lock:
            self.barriers_open.add(name)
            self.changed.notify_all()

    def add_job(self, server: Server, job: Job) -> Job:
        """Register a newly submitted job (built by a command front end)."""
        with self.lock:
            server.jobs[job.seq] = job
            job.qtime = job.ctime
            job.mtime = job.ctime
            if job.depend:
                job.state = "H"
                job.hold_types = "s"
            else:
                self._make_queued(job)
            self.log_event(job.id, f"submitted to {job.queue}")
            self._resolve_dependencies()
            self.changed.notify_all()
            return job

    def _make_queued(self, job: Job) -> None:
        job.state = "Q"
        job.hold_types = "n"
        job.etime = datetime.now()
        job.queued_at = time.monotonic()

    def delete(self, job: Job, force: bool) -> None:
        """Delete a job the way `qdel` does. The caller checks that the job is not finished."""
        with self.lock:
            self.log_event(job.id, "deleted" + (" (forced)" if force else ""))
            job.cancelled = True
            if job.state in "QH" or (job.state == "R" and not job.launched):
                job.comment = "Job deleted by user"
                self.complete(job)
            elif force:
                self._kill(job, signal.SIGKILL)
                job.comment = "Job deleted by user"
            else:
                self._kill(job, signal.SIGTERM)
            self.changed.notify_all()

    def send_signal(self, job: Job, sig: signal.Signals) -> None:
        """Send a signal to the processes of a running job, without cancelling it."""
        with self.lock:
            if job.process is None or job.process.poll() is not None:
                return
            self.log_event(job.id, f"sent {sig.name} without cancelling")
            _signal_group(job.process, sig)

    def add_step(self, job_id: str, step: dict[str, Any]) -> None:
        with self.lock:
            self.require_job(job_id).steps.append(step)

    def expire_walltime(self, job_id: str) -> None:
        with self.lock:
            job = self.require_job(job_id)
            if job.state != "R" or not job.launched:
                raise SimError(f"job '{job.id}' is not running")
            job.walltime_exceeded = True
            job.comment = "job killed: walltime exceeded limit"
            self.log_event(job.id, "walltime exceeded")
            self._kill(job, signal.SIGTERM)
            self.changed.notify_all()

    def _kill(self, job: Job, sig: signal.Signals) -> None:
        job.mtime = datetime.now()
        if job.process is None or job.process.poll() is not None:
            return
        if job.state == "R":
            job.state = "E"
        self.log_event(job.id, f"sent {sig.name}")
        _signal_group(job.process, sig)
        if sig == signal.SIGTERM:
            job.kill_deadline = time.monotonic() + self.timing.kill_delay
        else:
            job.kill_deadline = None

    def _loop(self) -> None:
        while not self.stopping:
            with self.lock:
                wake_in = self._tick()
                self.changed.wait(timeout=wake_in)

    def _tick(self) -> float:
        """Advance all jobs as far as possible. Returns the time until the next timed transition."""
        now = time.monotonic()
        next_wake = 1.0
        self._resolve_dependencies()

        for server in self.servers.values():
            for job in list(server.jobs.values()):
                if job.state == "Q":
                    wait = job.queued_at + self.timing.queue_delay - now
                    if wait > 0:
                        next_wake = min(next_wake, wait)
                    elif self.gate_open(job, "start"):
                        self._try_start(job)
                if job.state == "R" and not job.launched:
                    wait = job.started_at + self.timing.start_delay - now
                    if wait > 0:
                        next_wake = min(next_wake, wait)
                    elif self.gate_open(job, "exec"):
                        self._launch(job)
                if job.kill_deadline is not None:
                    wait = job.kill_deadline - now
                    if wait > 0:
                        next_wake = min(next_wake, wait)
                    else:
                        self.log_event(job.id, "kill delay expired")
                        self._kill(job, signal.SIGKILL)
                if job.state == "E" and job.script_done:
                    wait = job.exited_at + self.timing.end_delay - now
                    if wait > 0:
                        next_wake = min(next_wake, wait)
                    elif self.gate_open(job, "complete"):
                        self.complete(job)

        self._purge_history(now)
        # wake up everybody waiting for a state change
        self.changed.notify_all()
        return max(next_wake, 0.001)

    def _purge_history(self, now: float) -> None:
        if self.history_duration is None:
            return
        for server in self.servers.values():
            for seq, job in list(server.jobs.items()):
                if (
                    job.completed_at is not None
                    and now - job.completed_at > self.history_duration
                ):
                    del server.jobs[seq]

    def _resolve_dependencies(self) -> None:
        for job in self.all_jobs():
            if job.state != "H" or not job.depend:
                continue
            outcome = self._dependency_outcome(job)
            if outcome is True:
                self.log_event(job.id, "dependencies satisfied")
                self._make_queued(job)
            elif outcome is False and not job.extra.get("never_satisfied"):
                job.extra["never_satisfied"] = True
                self.flavor.unsatisfiable_dependency(
                    self, job, self._failed_dependency(job)
                )

    def _dependency_outcome(self, job: Job) -> bool | None:
        """True if all dependencies are satisfied, False if one can never be, None if undecided."""
        result: bool | None = True
        for kind, ids in job.depend:
            for dep_id in ids:
                state = self._single_dependency(kind, dep_id)
                if state is False:
                    return False
                if state is None:
                    result = None
        return result

    def _failed_dependency(self, job: Job) -> str:
        for kind, ids in job.depend:
            for dep_id in ids:
                if self._single_dependency(kind, dep_id) is False:
                    return dep_id
        return "?"

    def _single_dependency(self, kind: str, dep_id: str) -> bool | None:
        dep = self.find_job(dep_id)
        if dep is None:
            # the job left the history; PBS treats it as satisfied
            return True
        if kind == "after":
            return True if dep.stime is not None or dep.state == "F" else None
        if dep.state != "F":
            return None
        succeeded = dep.exit_status == 0
        if kind == "afterok":
            return succeeded
        if kind == "afternotok":
            return not succeeded
        return True  # afterany

    def _try_start(self, job: Job) -> None:
        placement = self._place(job)
        if placement is None:
            job.comment = "Not Running: Insufficient amount of resource"
            return
        for node, chunk in placement:
            for res in COUNT_RESOURCES + SIZE_RESOURCES:
                if res in chunk:
                    node.assigned[res] = node.assigned.get(res, 0) + int(chunk[res])
            if job.id not in node.jobs:
                node.jobs.append(job.id)
        job.exec_nodes = placement
        job.state = "R"
        job.stime = datetime.now()
        job.mtime = job.stime
        job.started_at = time.monotonic()
        job.comment = f"Job run at {job.stime:%a %b %d at %H:%M} on " + "+".join(
            f"({n.name}:ncpus={c.get('ncpus', 0)})" for n, c in placement
        )
        self.log_event(job.id, "started on " + "+".join(n.name for n, _ in placement))

    def _place(self, job: Job) -> list[tuple[Node, dict[str, Any]]] | None:
        nodes = [
            n
            for n in job.server.nodes.values()
            if n.is_usable() and n.config.queue in (None, job.queue)
        ]
        tentative: dict[str, dict[str, int]] = {n.name: dict(n.assigned) for n in nodes}
        placement: list[tuple[Node, dict[str, Any]]] = []
        used: list[Node] = []
        for chunk in job.chunks:
            for node in nodes:
                if job.place in ("scatter", "vscatter") and node in used:
                    continue
                if job.place == "pack" and used and node is not used[0]:
                    continue
                if _fits(node, chunk, tentative[node.name]):
                    for res in COUNT_RESOURCES + SIZE_RESOURCES:
                        if res in chunk:
                            tentative[node.name][res] = tentative[node.name].get(
                                res, 0
                            ) + int(chunk[res])
                    placement.append((node, chunk))
                    used.append(node)
                    break
            else:
                return None
        return placement

    def _launch(self, job: Job) -> None:
        """Start the job script on the main node."""
        job.launched = True
        env = dict(self.base_env)
        env.update(self.flavor.job_environment(self, job))
        out, err = self.flavor.open_output(self, job)
        command = [str(job.script)]
        if not job.script.read_bytes().startswith(b"#!"):
            command = [
                shutil.which("bash", path=env.get("PATH")) or "bash",
                str(job.script),
            ]
        try:
            job.process = subprocess.Popen(
                command,
                cwd=self.flavor.job_cwd(self, job),
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                start_new_session=True,
            )
        except OSError as e:
            err.write(f"qqsim: could not execute the job script: {e}\n".encode())
            self._script_exited(job, 127)
            return
        finally:
            out.close()
            if err is not out:
                err.close()
        self.log_event(job.id, "script started")
        threading.Thread(
            target=self._watch, args=(job, job.process), daemon=True
        ).start()

    def _watch(self, job: Job, process: subprocess.Popen[bytes]) -> None:
        returncode = process.wait()
        with self.lock:
            self._script_exited(job, returncode)

    def _script_exited(self, job: Job, returncode: int) -> None:
        job.returncode = returncode
        job.state = "E"
        job.script_done = True
        job.kill_deadline = None
        job.exited_at = time.monotonic()
        job.mtime = datetime.now()
        self.log_event(job.id, f"script exited with {returncode}")
        self.changed.notify_all()

    def complete(self, job: Job) -> None:
        """Finish a job: free its resources and mark it as finished."""
        for node, chunk in job.exec_nodes:
            for res in COUNT_RESOURCES + SIZE_RESOURCES:
                if res in chunk:
                    node.assigned[res] = node.assigned.get(res, 0) - int(chunk[res])
            if job.id in node.jobs:
                node.jobs.remove(job.id)
        if job.launched:
            self.flavor.deliver_output(self, job)
        job.state = "F"
        job.kill_deadline = None
        job.obittime = datetime.now()
        job.mtime = job.obittime
        job.completed_at = time.monotonic()
        self.log_event(job.id, "completed")
        self._resolve_dependencies()
        self.changed.notify_all()


def _check_gate(point: str) -> None:
    if point not in GATES:
        raise SimError(f"unknown gate '{point}', expected one of: {', '.join(GATES)}")


def _signal_group(process: subprocess.Popen[bytes], sig: signal.Signals) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, sig)


def uses_scratch(chunk: dict[str, Any]) -> bool:
    return any(k.startswith("scratch_") for k in chunk)


def _fits(node: Node, chunk: dict[str, Any], assigned: dict[str, int]) -> bool:
    """Check whether a chunk fits on a node given the resources already assigned there."""
    for res, value in chunk.items():
        if res in COUNT_RESOURCES or res in SIZE_RESOURCES:
            total = node.available(res)
            if int(value) > 0 and (
                total is None or assigned.get(res, 0) + int(value) > total
            ):
                return False
        elif res == "gpu_mem":
            total = node.available(res)
            if total is None or int(value) > total:
                return False
        elif res in ("host", "vnode"):
            if value != node.name:
                return False
        elif res in FREE_RESOURCES:
            continue
        elif not _matches_property(node.config, res, str(value)):
            return False
    return True


def _matches_property(node: NodeConfig, name: str, value: str) -> bool:
    has = name in node.properties
    if value.lower() == "true":
        return has
    if value.lower() == "false":
        return not has
    return False
