# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Emulation of the Slurm client commands used by qq: `sbatch`, `scancel`, `squeue`,
`sacct`, `scontrol` and `sacctmgr`, plus the marker commands `it4ifree` and
`lumi-allocations` that identify the IT4I and LUMI flavors.

The output follows Slurm 24.05: `scontrol show ... -o` prints one line of `Key=Value`
pairs per object (values are printed as they are, even when they contain spaces), and
`sacct --parsable2` separates fields with `|`.

Differences from PBS that matter for qq: job ids are plain numbers, the output files are
written directly while the job runs, a job whose dependency can never be satisfied stays
pending, `scancel --signal` signals only job steps unless `--batch` or `--full` is given,
and `scontrol` forgets finished jobs after `MinJobAge` while `sacct` keeps them.
"""

import os
import pwd
import re
import signal
import socket
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .core import Core, Job, Node, Queue, Server
from .protocol import Request, Response
from .units import parse_duration, parse_size_kb

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import IO

SLURM_VERSION = "24.05.4"
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S"
DEPENDENCY_TYPES = ("after", "afterok", "afternotok", "afterany")
SACCT_FIELDS = (
    "JobID",
    "Account",
    "State",
    "User",
    "JobName",
    "Partition",
    "WorkDir",
    "AllocCPUs",
    "ReqCPUs",
    "AllocTRES",
    "ReqTRES",
    "AllocNodes",
    "ReqNodes",
    "Submit",
    "Start",
    "End",
    "Elapsed",
    "TimeLimit",
    "NodeList",
    "Reason",
    "ExitCode",
)


class _Rejected(Exception):
    def __init__(self, message: str, code: int = 1):
        super().__init__(message)
        self.code = code


class SlurmFlavor:
    """How Slurm runs jobs: environment, output files and dependencies."""

    plain_job_ids = True

    def job_environment(self, core: Core, job: Job) -> dict[str, str]:
        _ = core
        nodes = [n for n, _ in job.exec_nodes]
        env = dict(job.extra["environment"])
        env.update(
            {
                "SLURM_JOB_ID": job.id,
                "SLURM_JOBID": job.id,
                "SLURM_JOB_NAME": job.name,
                "SLURM_JOB_USER": job.owner,
                "SLURM_JOB_PARTITION": job.queue,
                "SLURM_JOB_ACCOUNT": job.account or "",
                "SLURM_SUBMIT_DIR": job.extra["submit_dir"],
                "SLURM_SUBMIT_HOST": job.submit_host,
                "SLURM_JOB_NODELIST": compress_hostlist([n.name for n in nodes]),
                "SLURM_JOB_NUM_NODES": str(len(nodes)),
                "SLURM_NNODES": str(len(nodes)),
                "SLURM_CPUS_PER_TASK": str(job.chunks[0].get("ncpus", 1)),
                "SLURMD_NODENAME": nodes[0].name,
                "SLURM_CLUSTER_NAME": job.server.name.split(".")[0],
            }
        )
        return env

    def job_cwd(self, core: Core, job: Job) -> str:
        _ = core
        return job.workdir

    def open_output(self, core: Core, job: Job) -> tuple[IO[bytes], IO[bytes]]:
        # Slurm writes the output files directly, while the job runs
        handles: dict[str, IO[bytes]] = {}
        for path in (job.output_path, job.error_path):
            if path not in handles:
                try:
                    handles[path] = Path(path).open("wb")  # noqa: SIM115
                except OSError as e:
                    core.log_event(job.id, f"could not open output file '{path}': {e}")
                    handles[path] = Path(os.devnull).open("wb")  # noqa: SIM115
        return handles[job.output_path], handles[job.error_path]

    def deliver_output(self, core: Core, job: Job) -> None:
        _ = core, job

    def unsatisfiable_dependency(self, core: Core, job: Job, dependency: str) -> None:
        # without kill_invalid_depend, Slurm keeps the job pending forever
        _ = dependency
        core.log_event(job.id, "dependency can never be satisfied")


def handlers(kind: str) -> dict[str, Callable[[Core, Request], Response]]:
    commands: dict[str, Callable[[Core, Request], Response]] = {
        "sbatch": sbatch,
        "scancel": scancel,
        "squeue": squeue,
        "sacct": sacct,
        "scontrol": scontrol,
        "sacctmgr": sacctmgr,
    }
    if kind == "slurm-it4i":
        commands["it4ifree"] = _marker("it4ifree")
    elif kind == "slurm-lumi":
        commands["lumi-allocations"] = _marker("lumi-allocations")
    return commands


def _marker(name: str) -> Callable[[Core, Request], Response]:
    def run(core: Core, req: Request) -> Response:
        _ = req
        response = Response()
        response.out(f"{name}: allocations of projects on {core.default_server.name}\n")
        return response

    return run


def _run(
    command: Callable[[Core, Request, Response], None], core: Core, req: Request
) -> Response:
    response = Response()
    try:
        with core.lock:
            if not core.default_server.reachable:
                raise _Rejected(
                    f"{req.name}: error: Unable to contact slurm controller (connect failure)"
                )
            command(core, req, response)
    except _Rejected as e:
        response.err(str(e), e.code)
    return response


def _parse_options(
    argv: list[str], with_value: dict[str, str], flags: dict[str, str], command: str
) -> tuple[dict[str, list[str]], list[str]]:
    """
    Parse Slurm-style options (`--opt=value`, `--opt value`, `-o value`, `-ovalue`).

    `with_value` and `flags` map option spellings to canonical names. Parsing stops
    at the first positional argument when `command` is sbatch (the script).
    """
    options: dict[str, list[str]] = {}
    positional: list[str] = []
    args = list(argv)
    while args:
        arg = args.pop(0)
        if not arg.startswith("-") or arg == "-":
            positional.append(arg)
            if command == "sbatch":
                positional.extend(args)
                break
            continue
        if arg.startswith("--"):
            name, separator, value = arg.partition("=")
            has_value = bool(separator)
        else:
            name, value = arg[:2], arg[2:]
            has_value = bool(value)
        if name in flags and not has_value:
            options.setdefault(flags[name], []).append("")
        elif name in with_value:
            if not has_value:
                if not args:
                    raise _Rejected(f"{command}: option '{name}' requires an argument")
                value = args.pop(0)
            options.setdefault(with_value[name], []).append(value)
        else:
            raise _Rejected(
                f"{command}: unrecognized option '{arg}'\nTry \"{command} --help\" for more information"
            )
    return options, positional


def _last(options: dict[str, list[str]], name: str) -> str | None:
    values = options.get(name)
    return values[-1] if values else None


def _require_job(core: Core, command: str, job_id: str) -> Job:
    if (
        not job_id.isdigit()
        or (job := core.default_server.jobs.get(int(job_id))) is None
    ):
        raise _Rejected(f"{command}: error: Invalid job id specified")
    return job


_SBATCH_VALUES = {
    "-J": "name",
    "--job-name": "name",
    "-p": "partition",
    "--partition": "partition",
    "-e": "error",
    "--error": "error",
    "-o": "output",
    "--output": "output",
    "-A": "account",
    "--account": "account",
    "--export": "export",
    "-N": "nodes",
    "--nodes": "nodes",
    "--ntasks-per-node": "ntasks_per_node",
    "-c": "cpus_per_task",
    "--cpus-per-task": "cpus_per_task",
    "--mem": "mem",
    "--mem-per-cpu": "mem_per_cpu",
    "--gpus-per-node": "gpus_per_node",
    "-C": "constraint",
    "--constraint": "constraint",
    "-t": "time",
    "--time": "time",
    "-d": "dependency",
    "--dependency": "dependency",
    "-D": "chdir",
    "--chdir": "chdir",
}


def sbatch(core: Core, req: Request) -> Response:
    return _run(_sbatch, core, req)


def _sbatch(core: Core, req: Request, response: Response) -> None:
    options, positional = _parse_options(req.argv, _SBATCH_VALUES, {}, "sbatch")
    if not positional:
        raise _Rejected("sbatch: error: Batch script is empty!")
    server = core.default_server
    cwd = Path(req.cwd)
    workdir = Path(_last(options, "chdir") or req.cwd)
    script = cwd / positional[0]
    if not script.is_file():
        raise _Rejected(f"sbatch: error: Unable to open file {positional[0]}")

    def failed(reason: str) -> _Rejected:
        return _Rejected(f"sbatch: error: Batch job submission failed: {reason}")

    partition_name = _last(options, "partition") or server.config.default_queue
    if (partition := server.queues.get(partition_name)) is None:
        raise failed("Invalid partition name specified")
    if _partition_state(partition) != "UP":
        raise failed("Requested partition configuration not available now")

    user = req.user
    account = _last(options, "account")
    user_accounts = core.cluster.accounts_of(user)
    if account is None and core.cluster.require_account:
        raise failed("Invalid account or account/partition combination specified")
    if account is not None and account.lower() not in [
        a.lower() for a in user_accounts
    ]:
        raise failed("Invalid account or account/partition combination specified")
    account = account or (user_accounts[0] if user_accounts else None)

    nodes = int(_number(_last(options, "nodes") or "1", "nodes"))
    if nodes < 1:
        raise failed("Node count specification invalid")
    if partition.config.max_nodes is not None and nodes > partition.config.max_nodes:
        raise failed("Node count specification invalid")
    tasks = int(_number(_last(options, "ntasks_per_node") or "1", "ntasks-per-node"))
    cpus = int(_number(_last(options, "cpus_per_task") or "1", "cpus-per-task")) * tasks
    if (mem := _last(options, "mem")) is not None:
        mem_kb = _parse_slurm_size(mem)
    elif (mem_per_cpu := _last(options, "mem_per_cpu")) is not None:
        mem_kb = _parse_slurm_size(mem_per_cpu) * cpus
    else:
        default = (
            partition.config.defaults.get("mem_per_cpu") or core.cluster.def_mem_per_cpu
        )
        mem_kb = int(default) * 1024 * cpus if default else 0
    gpus = int(_number(_last(options, "gpus_per_node") or "0", "gpus-per-node"))
    features = [f for f in (_last(options, "constraint") or "").split("&") if f]
    known_features = {p for n in server.nodes.values() for p in n.config.properties}
    if any(f not in known_features for f in features):
        raise failed("Invalid feature specification")

    walltime = _walltime(partition, _last(options, "time"))
    if (limit := partition.config.max_walltime) and walltime > parse_duration(limit):
        raise failed("Requested time limit is invalid (missing or exceeds some limit)")

    chunk: dict[str, Any] = {"ncpus": cpus, "mem": mem_kb}
    if gpus:
        chunk["ngpus"] = gpus
    chunk.update(dict.fromkeys(features, "true"))
    candidates = [
        n for n in server.nodes.values() if n.config.queue in (None, partition.name)
    ]
    if not any(_could_fit(n, chunk) for n in candidates) or len(candidates) < nodes:
        raise failed("Requested node configuration is not available")

    depend = _parse_dependency(core, _last(options, "dependency"))
    environment = _parse_export(_last(options, "export") or "ALL", req.env)

    seq = server.next_seq
    server.next_seq += 1
    spool = core.root / "spool" / server.name
    spool.mkdir(parents=True, exist_ok=True)
    spooled_script = spool / f"{seq}.SC"
    spooled_script.write_bytes(script.read_bytes())
    spooled_script.chmod(0o700)

    def output_path(value: str | None) -> str:
        pattern = (value or "slurm-%j.out").replace("%j", str(seq))
        return str(workdir / pattern)

    output = output_path(_last(options, "output"))
    job = Job(
        seq=seq,
        server=server,
        name=_last(options, "name") or script.name,
        owner=user,
        submit_host=req.env.get("QQSIM_HOST") or socket.getfqdn(),
        queue=partition.name,
        chunks=[dict(chunk) for _ in range(nodes)],
        select=f"{nodes}:" + ":".join(f"{k}={v}" for k, v in chunk.items()),
        place="scatter",
        walltime=walltime,
        variables={
            k: v for k, v in environment.items() if k not in req.env or req.env[k] != v
        },
        origin={},
        workdir=str(workdir),
        script=spooled_script,
        output_path=output,
        error_path=output_path(_last(options, "error"))
        if _last(options, "error")
        else output,
        join="n",
        depend=depend,
        state="Q",
        ctime=datetime.now(),
        account=account,
    )
    job.extra.update(
        {
            "environment": environment,
            "submit_dir": req.cwd,
            "command": str(script),
            "features": features,
            "tasks_per_node": tasks,
            "qos": (core.cluster.qos_of(user) or ["normal"])[0],
        }
    )
    core.add_job(server, job)
    response.out(f"Submitted batch job {job.id}\n")


def _number(text: str, option: str) -> str:
    if not text.isdigit():
        raise _Rejected(
            f'sbatch: error: Invalid numeric value "{text}" for --{option}.'
        )
    return text


def _parse_slurm_size(text: str) -> int:
    """Parse a Slurm memory size (default unit MB) into kilobytes."""
    match = re.fullmatch(r"(\d+)([KMGT]?)B?", text.strip(), re.IGNORECASE)
    if not match:
        raise _Rejected("sbatch: error: Invalid --mem specification")
    value, unit = int(match.group(1)), match.group(2).upper() or "M"
    return value * {"K": 1, "M": 1024, "G": 1024**2, "T": 1024**3}[unit]


def _parse_slurm_time(text: str) -> int:
    """Parse a Slurm time (`min`, `min:sec`, `h:min:sec`, `d-h`, `d-h:min`, `d-h:min:sec`)."""
    days = 0
    if "-" in text:
        day_text, _, text = text.partition("-")
        if not day_text.isdigit():
            raise ValueError(text)
        days = int(day_text)
        parts = [int(p) for p in text.split(":")]
        parts += [0] * (3 - len(parts))
        hours, minutes, seconds = parts
    else:
        parts = [int(p) for p in text.split(":")]
        if len(parts) == 1:
            hours, minutes, seconds = 0, parts[0], 0
        elif len(parts) == 2:
            hours, minutes, seconds = 0, parts[0], parts[1]
        else:
            hours, minutes, seconds = parts
    return ((days * 24 + hours) * 60 + minutes) * 60 + seconds


def _walltime(partition: Queue, requested: str | None) -> int:
    try:
        if requested is not None:
            return _parse_slurm_time(requested)
    except ValueError as e:
        raise _Rejected("sbatch: error: Invalid --time specification") from e
    if default := partition.config.defaults.get("walltime"):
        return parse_duration(default)
    if limit := partition.config.max_walltime:
        return parse_duration(limit)
    return 0


def _could_fit(node: Node, chunk: dict[str, Any]) -> bool:
    config = node.config
    if chunk.get("ncpus", 0) > config.ncpus or chunk.get("ngpus", 0) > config.ngpus:
        return False
    if chunk.get("mem", 0) > parse_size_kb(config.mem):
        return False
    return all(k in config.properties for k, v in chunk.items() if v == "true")


def _parse_dependency(core: Core, text: str | None) -> list[tuple[str, list[str]]]:
    if not text:
        return []
    depend = []
    for spec in text.split(","):
        kind, *ids = spec.split(":")
        if kind not in DEPENDENCY_TYPES or not ids or not all(i.isdigit() for i in ids):
            raise _Rejected(
                "sbatch: error: Batch job submission failed: Job dependency problem"
            )
        for job_id in ids:
            if core.default_server.jobs.get(int(job_id)) is None:
                raise _Rejected(
                    "sbatch: error: Batch job submission failed: Job dependency problem"
                )
        depend.append((kind, ids))
    return depend


def _parse_export(text: str, env: dict[str, str]) -> dict[str, str]:
    """
    Build the job environment from `--export`: a comma-separated list of `ALL`, `NONE`,
    `NAME` or `NAME=value`. Values cannot contain commas.
    """
    environment: dict[str, str] = {}
    for item in text.split(","):
        if item == "ALL":
            environment.update(env)
        elif item in ("NONE", "NIL"):
            continue
        elif "=" in item:
            name, value = item.split("=", 1)
            environment[name] = value
        elif item in env:
            environment[item] = env[item]
    return environment


def _partition_state(partition: Queue) -> str:
    config = partition.config
    if "State" in config.extra:
        return config.extra["State"]
    if not config.enabled:
        return "INACTIVE"
    if not config.started:
        return "DOWN"
    return "UP"


def scancel(core: Core, req: Request) -> Response:
    return _run(_scancel, core, req)


def _scancel(core: Core, req: Request, response: Response) -> None:
    options, ids = _parse_options(
        req.argv,
        {"-s": "signal", "--signal": "signal"},
        {"-b": "batch", "--batch": "batch", "-f": "full", "--full": "full"},
        "scancel",
    )
    if not ids:
        raise _Rejected("scancel: error: No job identification provided")
    signal_name = _last(options, "signal")
    for job_id in ids:
        prefix = f"scancel: error: Kill job error on job id {job_id}"
        if (
            not job_id.isdigit()
            or (job := core.default_server.jobs.get(int(job_id))) is None
        ):
            response.err(f"{prefix}: Invalid job id specified", 1)
            continue
        if job.owner != req.user:
            response.err(f"{prefix}: Access/permission denied", 1)
            continue
        if job.state in "EF":
            response.err(f"{prefix}: Job/step already completing or completed", 1)
            continue
        if signal_name is None:
            core.delete(job, force=False)
            continue
        sig = _signal(signal_name)
        if sig is None:
            response.err(f"scancel: error: Invalid job signal: {signal_name}", 1)
            continue
        if "batch" in options or "full" in options:
            core.send_signal(job, sig)
        else:
            # without --batch or --full, the signal goes to job steps only,
            # never to the batch script
            core.log_event(job.id, f"{sig.name} sent to job steps only")


def _signal(name: str) -> signal.Signals | None:
    name = name.upper().removeprefix("SIG")
    if name.isdigit():
        try:
            return signal.Signals(int(name))
        except ValueError:
            return None
    return getattr(signal.Signals, f"SIG{name}", None)


def squeue(core: Core, req: Request) -> Response:
    return _run(_squeue, core, req)


def _squeue(core: Core, req: Request, response: Response) -> None:
    _ = req
    options, positional = _parse_options(
        req.argv,
        {
            "-u": "user",
            "--user": "user",
            "-p": "partition",
            "--partition": "partition",
            "-t": "states",
            "--states": "states",
            "-o": "format",
            "--format": "format",
            "-j": "jobs",
            "--jobs": "jobs",
        },
        {"-h": "noheader", "--noheader": "noheader", "--array": "array", "-r": "array"},
        "squeue",
    )
    if positional:
        raise _Rejected(f"squeue: error: Unrecognized argument: {positional[0]}")
    fmt = _last(options, "format") or "%.18i %.9P %.8j %.8u %.2t %.10M %.6D %R"
    users = {u for v in options.get("user", []) for u in v.split(",")}
    partitions = {p for v in options.get("partition", []) for p in v.split(",")}
    states = {s.upper() for v in options.get("states", []) for s in v.split(",")}
    jobs = {j for v in options.get("jobs", []) for j in v.split(",")}

    lines = []
    for job in sorted(core.default_server.jobs.values(), key=lambda j: j.seq):
        state = job_state(core, job)
        if state in ("COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL"):
            continue
        if users and job.owner not in users:
            continue
        if partitions and job.queue not in partitions:
            continue
        if states and state not in states:
            continue
        if jobs and job.id not in jobs:
            continue
        lines.append(_squeue_line(fmt, job, state))
    if "noheader" not in options:
        lines.insert(0, _squeue_line(fmt, None, "STATE"))
    response.out("".join(line + "\n" for line in lines))


def _squeue_line(fmt: str, job: Job | None, state: str) -> str:
    def field(match: re.Match[str]) -> str:
        spec = match.group(2)
        if job is None:
            return {"i": "JOBID", "T": "STATE"}.get(spec, spec.upper())
        if spec == "i":
            return job.id
        if spec == "T":
            return state
        if spec == "j":
            return job.name
        if spec == "u":
            return job.owner
        if spec == "P":
            return job.queue
        return "N/A"

    return re.sub(r"%(\.?\d*)([a-zA-Z])", field, fmt)


def sacct(core: Core, req: Request) -> Response:
    return _run(_sacct, core, req)


def _sacct(core: Core, req: Request, response: Response) -> None:
    options, positional = _parse_options(
        req.argv,
        {
            "-j": "jobs",
            "--jobs": "jobs",
            "-u": "user",
            "--user": "user",
            "-s": "state",
            "--state": "state",
            "-o": "format",
            "--format": "format",
        },
        {
            "-X": "allocations",
            "--allocations": "allocations",
            "-n": "noheader",
            "--noheader": "noheader",
            "-P": "parsable2",
            "--parsable2": "parsable2",
            "-a": "allusers",
            "--allusers": "allusers",
            "--array": "array",
        },
        "sacct",
    )
    if positional:
        raise _Rejected(f"sacct: error: Unrecognized argument: {positional[0]}")
    if "parsable2" not in options:
        raise _Rejected("qqsim: sacct is only emulated with --parsable2", 2)
    fields = [
        f
        for v in options.get(
            "format", ["JobID,JobName,Partition,Account,AllocCPUs,State,ExitCode"]
        )
        for f in v.split(",")
        if f
    ]
    for name in fields:
        if name not in SACCT_FIELDS:
            raise _Rejected(f'sacct: error: Invalid field requested: "{name}"')
    jobs_filter = {j for v in options.get("jobs", []) for j in v.split(",") if j}
    users = {u for v in options.get("user", []) for u in v.split(",")}
    if not users and not jobs_filter and "allusers" not in options:
        users = {req.user}
    states = {s.upper() for v in options.get("state", []) for s in v.split(",")}

    lines = []
    if "noheader" not in options:
        lines.append("|".join(fields))
    for job in sorted(core.default_server.jobs.values(), key=lambda j: j.seq):
        if jobs_filter and job.id not in jobs_filter:
            continue
        if users and job.owner not in users:
            continue
        state = job_state(core, job)
        if states and state not in states:
            continue
        lines.append(_sacct_line(fields, _sacct_values(core, job, state)))
        if "allocations" not in options and job.stime is not None:
            for step in _implicit_steps(job, state) + job.steps:
                lines.append(_sacct_line(fields, _step_values(job, step)))
    response.out("".join(line + "\n" for line in lines))


def _sacct_line(fields: list[str], values: dict[str, str]) -> str:
    return "|".join(values.get(f, "") for f in fields)


def _sacct_values(core: Core, job: Job, state: str) -> dict[str, str]:
    started = job.stime is not None
    nodes = [n.name for n, _ in job.exec_nodes]
    tres = _tres(job)
    state_text = f"CANCELLED by {_uid(job.owner)}" if state == "CANCELLED" else state
    _ = core
    return {
        "JobID": job.id,
        "Account": job.account or "",
        "State": state_text,
        "User": job.owner,
        "JobName": job.name,
        "Partition": job.queue,
        "WorkDir": job.workdir,
        "AllocCPUs": str(job.total("ncpus")) if started else "0",
        "ReqCPUs": str(job.total("ncpus")),
        "AllocTRES": tres if started else "",
        "ReqTRES": tres,
        "AllocNodes": str(len(job.chunks)) if started else "0",
        "ReqNodes": str(len(job.chunks)),
        "Submit": _time(job.ctime),
        "Start": _time(job.stime),
        "End": _time(job.obittime),
        "Elapsed": _elapsed(job),
        "TimeLimit": format_time_limit(job.walltime),
        "NodeList": compress_hostlist(nodes) if nodes else "None assigned",
        "Reason": _reason(job) if state == "PENDING" else "None",
        "ExitCode": _exit_code(job),
    }


def _implicit_steps(job: Job, state: str) -> list[dict[str, Any]]:
    """The steps Slurm creates for every batch job."""
    end = job.obittime if job.state == "F" else None
    return [
        {"id": "batch", "state": state, "start": job.stime, "end": end},
        {"id": "extern", "state": state, "start": job.stime, "end": end},
    ]


def _step_values(job: Job, step: dict[str, Any]) -> dict[str, str]:
    return {
        "JobID": f"{job.id}.{step['id']}",
        "State": step["state"],
        "Start": _time(step.get("start")),
        "End": _time(step.get("end")),
        "Account": job.account or "",
        "JobName": str(step["id"]),
        "Partition": job.queue,
    }


def scontrol(core: Core, req: Request) -> Response:
    return _run(_scontrol, core, req)


def _scontrol(core: Core, req: Request, response: Response) -> None:
    args = [a for a in req.argv if a not in ("-o", "--oneliner")]
    one_line = len(args) != len(req.argv)
    if len(args) < 2 or args[0] != "show":
        raise _Rejected(
            "qqsim: scontrol is only emulated as 'scontrol show ENTITY [NAME]'", 2
        )
    entity, names = args[1], args[2:]
    server = core.default_server

    def emit(records: list[list[tuple[str, str]]]) -> None:
        separator = " " if one_line else "\n   "
        text = "".join(separator.join(f"{k}={v}" for k, v in r) + "\n" for r in records)
        response.out(text if one_line else text.replace("\n" + "JobId", "\n\nJobId"))

    match entity:
        case "job" | "jobs":
            if not names:
                jobs = [
                    j for j in server.jobs.values() if _known_to_controller(core, j)
                ]
            else:
                job = _require_job(core, "slurm_load_jobs", names[0])
                if not _known_to_controller(core, job):
                    raise _Rejected("slurm_load_jobs error: Invalid job id specified")
                jobs = [job]
            emit([_job_record(core, j) for j in sorted(jobs, key=lambda j: j.seq)])
        case "partition" | "partitions":
            if names:
                if (partition := server.queues.get(names[0])) is None:
                    raise _Rejected(f"Partition {names[0]} not found")
                partitions = [partition]
            else:
                partitions = list(server.queues.values())
            emit([_partition_record(core, server, p) for p in partitions])
        case "node" | "nodes":
            if names:
                if (node := server.nodes.get(names[0])) is None:
                    raise _Rejected(f"Node {names[0]} not found")
                nodes = [node]
            else:
                nodes = list(server.nodes.values())
            emit([_node_record(core, server, n) for n in nodes])
        case "config":
            def_mem = core.cluster.def_mem_per_cpu
            lines = [
                f"Configuration data as of {_time(datetime.now())}",
                "AccountingStorageType   = accounting_storage/slurmdbd",
                f"ClusterName             = {server.name.split('.')[0]}",
                f"DefMemPerCPU            = {def_mem if def_mem is not None else 'UNLIMITED'}",
                f"MinJobAge               = {int(core.min_job_age)} sec",
                f"SLURM_VERSION           = {SLURM_VERSION}",
            ]
            response.out("\n".join(lines) + "\n")
        case "hostnames" | "hostname":
            if not names:
                raise _Rejected("scontrol: error: no hostlist given")
            response.out("".join(f"{h}\n" for h in expand_hostlist(names[0])))
        case _:
            raise _Rejected(f"invalid entity:{entity} for keyword:show")


def _known_to_controller(core: Core, job: Job) -> bool:
    """scontrol forgets finished jobs after MinJobAge."""
    if job.completed_at is None:
        return True
    return time.monotonic() - job.completed_at < core.min_job_age


def _job_record(core: Core, job: Job) -> list[tuple[str, str]]:
    state = job_state(core, job)
    nodes = [n.name for n, _ in job.exec_nodes]
    started = job.stime is not None
    start = job.stime or (job.estimated_start if job.state in "QH" else None)
    end = job.obittime or (
        job.stime + timedelta(seconds=job.walltime)
        if job.stime and job.walltime
        else None
    )
    features = "&".join(job.extra.get("features", [])) or "(null)"
    record = [
        ("JobId", job.id),
        ("JobName", job.name),
        ("UserId", f"{job.owner}({_uid(job.owner)})"),
        ("GroupId", f"{job.owner}({_uid(job.owner)})"),
        ("MCS_label", "N/A"),
        ("Priority", "1"),
        ("Nice", "0"),
        ("Account", job.account or "(null)"),
        ("QOS", job.extra.get("qos", "normal")),
        ("JobState", state),
        ("Reason", _reason(job) if state == "PENDING" else "None"),
        ("Dependency", _dependency_text(core, job)),
        ("Requeue", "1"),
        ("Restarts", "0"),
        ("BatchFlag", "1"),
        ("Reboot", "0"),
        ("ExitCode", _exit_code(job)),
        ("RunTime", _elapsed(job)),
        ("TimeLimit", format_time_limit(job.walltime)),
        ("TimeMin", "N/A"),
        ("SubmitTime", _time(job.ctime)),
        ("EligibleTime", _time(job.etime)),
        ("AccrueTime", _time(job.etime)),
        ("StartTime", _time(start)),
        ("EndTime", _time(end)),
        ("Deadline", "N/A"),
        ("SuspendTime", "None"),
        ("SecsPreSuspend", "0"),
        ("Scheduler", "Main"),
        ("Partition", job.queue),
        ("AllocNode:Sid", f"{job.submit_host}:1"),
        ("ReqNodeList", "(null)"),
        ("ExcNodeList", "(null)"),
        ("NodeList", compress_hostlist(nodes) if nodes else "(null)"),
    ]
    if started and nodes:
        record.append(("BatchHost", nodes[0]))
    if job.state in "QH" and job.estimated_nodes:
        record.append(("SchedNodeList", compress_hostlist(job.estimated_nodes)))
    cpus_per_node = job.chunks[0].get("ncpus", 1)
    tasks = job.extra.get("tasks_per_node", 1)
    record += [
        ("NumNodes", str(len(job.chunks))),
        ("NumCPUs", str(job.total("ncpus"))),
        ("NumTasks", str(tasks * len(job.chunks))),
        ("CPUs/Task", str(cpus_per_node // max(tasks, 1))),
        ("ReqB:S:C:T", "0:0:*:*"),
        ("ReqTRES", _tres(job)),
        ("AllocTRES", _tres(job) if started else "(null)"),
        ("Socks/Node", "*"),
        ("NtasksPerN:B:S:C", f"{tasks}:0:*:*"),
        ("CoreSpec", "*"),
        ("MinCPUsNode", str(cpus_per_node)),
        ("MinMemoryNode", _format_mem(job.chunks[0].get("mem", 0))),
        ("MinTmpDiskNode", "0"),
        ("Features", features),
        ("DelayBoot", "00:00:00"),
        ("OverSubscribe", "OK"),
        ("Contiguous", "0"),
        ("Licenses", "(null)"),
        ("Network", "(null)"),
        ("Command", job.extra.get("command", str(job.script))),
        ("WorkDir", job.workdir),
        ("StdErr", job.error_path),
        ("StdIn", "/dev/null"),
        ("StdOut", job.output_path),
    ]
    return record


def _partition_record(
    core: Core, server: Server, partition: Queue
) -> list[tuple[str, str]]:
    config = partition.config
    nodes = [
        n for n in server.nodes.values() if n.config.queue in (None, partition.name)
    ]
    total_cpus = sum(n.config.ncpus * n.config.threads_per_core for n in nodes)
    default_time = config.defaults.get("walltime")
    mem_per_cpu = config.defaults.get("mem_per_cpu")
    record = [
        ("PartitionName", partition.name),
        ("AllowGroups", ",".join(config.acl_groups) if config.acl_groups else "ALL"),
        ("AllowAccounts", "ALL"),
        ("AllowQos", "ALL"),
        ("AllocNodes", "ALL"),
        ("Default", "YES" if partition.name == server.config.default_queue else "NO"),
        ("QoS", "N/A"),
        (
            "DefaultTime",
            format_time_limit(parse_duration(default_time)) if default_time else "NONE",
        ),
        ("DisableRootJobs", "NO"),
        ("ExclusiveUser", "NO"),
        ("GraceTime", "0"),
        ("Hidden", "NO"),
        (
            "MaxNodes",
            str(config.max_nodes) if config.max_nodes is not None else "UNLIMITED",
        ),
        (
            "MaxTime",
            format_time_limit(parse_duration(config.max_walltime))
            if config.max_walltime
            else "UNLIMITED",
        ),
        ("MinNodes", "0"),
        ("LLN", "NO"),
        ("MaxCPUsPerNode", "UNLIMITED"),
        ("Nodes", compress_hostlist([n.name for n in nodes])),
        ("PriorityJobFactor", "1"),
        ("PriorityTier", str(config.priority if config.priority is not None else 1)),
        ("RootOnly", "NO"),
        ("ReqResv", "NO"),
        ("OverSubscribe", "NO"),
        ("OverTimeLimit", "NONE"),
        ("PreemptMode", "OFF"),
        ("State", _partition_state(partition)),
        ("TotalCPUs", str(total_cpus)),
        ("TotalNodes", str(len(nodes))),
        ("SelectTypeParameters", "NONE"),
        ("JobDefaults", "(null)"),
        (
            "DefMemPerCPU" if mem_per_cpu else "DefMemPerNode",
            mem_per_cpu or "UNLIMITED",
        ),
        ("MaxMemPerNode", "UNLIMITED"),
    ]
    overrides = dict(config.extra)
    overrides.pop("State", None)
    record = [(k, overrides.pop(k, v)) for k, v in record]
    record += list(overrides.items())
    _ = core
    return record


def _node_record(core: Core, server: Server, node: Node) -> list[tuple[str, str]]:
    config = node.config
    threads = config.threads_per_core
    alloc_cpus = node.assigned.get("ncpus", 0) * threads
    total_cpus = config.ncpus * threads
    mem_mb = parse_size_kb(config.mem) // 1024
    alloc_mem_mb = node.assigned.get("mem", 0) // 1024
    alloc_gpus = node.assigned.get("ngpus", 0)
    partitions = [
        q.name for q in server.queues.values() if config.queue in (None, q.name)
    ]
    cfg_tres = f"cpu={total_cpus},mem={mem_mb}M,billing={total_cpus}"
    alloc_tres = []
    if alloc_cpus:
        alloc_tres += [f"cpu={alloc_cpus}", f"mem={alloc_mem_mb}M"]
    if config.ngpus:
        cfg_tres += f",gres/gpu={config.ngpus}"
        if alloc_gpus:
            alloc_tres.append(f"gres/gpu={alloc_gpus}")
    record = [
        ("NodeName", node.name),
        ("Arch", "x86_64"),
        ("CoresPerSocket", str(max(config.ncpus // 2, 1))),
        ("CPUAlloc", str(alloc_cpus)),
        ("CPUEfctv", str(total_cpus)),
        ("CPUTot", str(total_cpus)),
        ("CPULoad", "0.00"),
        ("AvailableFeatures", ",".join(config.properties) or "(null)"),
        ("ActiveFeatures", ",".join(config.properties) or "(null)"),
        ("Gres", f"gpu:{config.ngpus}" if config.ngpus else "(null)"),
        ("NodeAddr", node.name),
        ("NodeHostName", node.name),
        ("Version", SLURM_VERSION),
        ("OS", "Linux"),
        ("RealMemory", str(mem_mb)),
        ("AllocMem", str(alloc_mem_mb)),
        ("FreeMem", str(mem_mb - alloc_mem_mb)),
        ("Sockets", "2"),
        ("Boards", "1"),
        ("State", _node_state(node)),
        ("ThreadsPerCore", str(threads)),
        (
            "TmpDisk",
            str(parse_size_kb(config.scratch_local) // 1024)
            if config.scratch_local
            else "0",
        ),
        ("Weight", "1"),
        ("Owner", "N/A"),
        ("MCS_label", "N/A"),
        ("Partitions", ",".join(partitions)),
        ("CfgTRES", cfg_tres),
        ("AllocTRES", ",".join(alloc_tres)),
        ("CapWatts", "n/a"),
        ("CurrentWatts", "0"),
        ("AveWatts", "0"),
    ]
    if node.comment:
        record.append(("Reason", node.comment))
    _ = core
    return record


def _node_state(node: Node) -> str:
    match node.state:
        case "down":
            return "DOWN+NOT_RESPONDING"
        case "offline" | "drain":
            return "IDLE+DRAIN"
    used = node.assigned.get("ncpus", 0)
    if used == 0:
        return "IDLE"
    return "ALLOCATED" if used >= node.config.ncpus else "MIXED"


def sacctmgr(core: Core, req: Request) -> Response:
    return _run(_sacctmgr, core, req)


def _sacctmgr(core: Core, req: Request, response: Response) -> None:
    args = [a for a in req.argv if a not in ("-n", "--noheader", "-P", "--parsable2")]
    if len(args) < 2 or args[0] not in ("show", "list"):
        raise _Rejected(
            "qqsim: sacctmgr is only emulated as 'sacctmgr show ENTITY ...'", 2
        )
    entity = args[1]
    conditions = dict(a.split("=", 1) for a in args[2:] if "=" in a)
    user = conditions.get("user") or next((a for a in args[2:] if "=" not in a), None)
    field = conditions.get("format", "").lower()
    if user is None:
        raise _Rejected("qqsim: sacctmgr needs a user", 2)
    match (entity, field):
        case ("user", "qos"):
            response.out(",".join(core.cluster.qos_of(user)) + "\n")
        case ("assoc" | "association" | "associations", "account"):
            response.out("".join(f"{a}\n" for a in core.cluster.accounts_of(user)))
        case _:
            raise _Rejected(
                f"qqsim: sacctmgr show {entity} format={field} is not emulated", 2
            )


def job_state(core: Core, job: Job) -> str:
    """The Slurm state name of a job."""
    _ = core
    match job.state:
        case "Q" | "H":
            return "PENDING"
        case "R":
            return "RUNNING" if job.launched else "CONFIGURING"
        case "E":
            return "COMPLETING"
    if job.cancelled:
        return "CANCELLED"
    if job.walltime_exceeded:
        return "TIMEOUT"
    if job.node_failed:
        return "NODE_FAIL"
    if job.returncode == 0:
        return "COMPLETED"
    return "FAILED"


def _reason(job: Job) -> str:
    if job.state == "H":
        return (
            "DependencyNeverSatisfied"
            if job.extra.get("never_satisfied")
            else "Dependency"
        )
    if job.comment and job.comment.startswith("Not Running"):
        return "Resources"
    return "Priority"


def _dependency_text(core: Core, job: Job) -> str:
    if not job.depend:
        return "(null)"
    parts = []
    for kind, ids in job.depend:
        for job_id in ids:
            dep = core.find_job(job_id)
            status = (
                "unfulfilled"
                if job.state == "H" and dep and dep.state != "F"
                else "fulfilled"
            )
            parts.append(f"{kind}:{job_id}({status})")
    return ",".join(parts)


def _exit_code(job: Job) -> str:
    if job.returncode is None:
        return "0:0"
    if job.returncode < 0:
        return f"0:{-job.returncode}"
    return f"{job.returncode}:0"


def _tres(job: Job) -> str:
    parts = [
        f"cpu={job.total('ncpus')}",
        f"mem={_format_mem(job.total('mem'))}",
        f"node={len(job.chunks)}",
        f"billing={job.total('ncpus')}",
    ]
    if gpus := job.total("ngpus"):
        parts.append(f"gres/gpu={gpus}")
    return ",".join(parts)


def _format_mem(kb: int) -> str:
    mb = kb // 1024
    if mb and mb % 1024 == 0:
        return f"{mb // 1024}G"
    return f"{mb}M"


def _time(moment: datetime | None) -> str:
    return moment.strftime(DATE_FORMAT) if moment else "Unknown"


def _elapsed(job: Job) -> str:
    if job.stime is None:
        return "00:00:00"
    end = job.obittime or datetime.now()
    return format_time_limit(int((end - job.stime).total_seconds()), zero="00:00:00")


def format_time_limit(seconds: int, zero: str = "UNLIMITED") -> str:
    """Format seconds as Slurm does: `[D-]HH:MM:SS`."""
    if seconds <= 0:
        return zero
    days, rest = divmod(seconds, 86400)
    text = f"{rest // 3600:02d}:{rest % 3600 // 60:02d}:{rest % 60:02d}"
    return f"{days}-{text}" if days else text


def _uid(user: str) -> int:
    try:
        return pwd.getpwnam(user).pw_uid
    except KeyError:
        return 10000


def compress_hostlist(names: list[str]) -> str:
    """Compress host names into a Slurm host list (`cn[1-3],acn1`)."""
    groups: dict[str, list[tuple[int, str]]] = {}
    order: list[str] = []
    for name in names:
        match = re.fullmatch(r"(.*?)(\d+)", name)
        prefix, number = (match.group(1), match.group(2)) if match else (name, "")
        if prefix not in groups:
            groups[prefix] = []
            order.append(prefix)
        if number:
            groups[prefix].append((int(number), number))
    parts = []
    for prefix in order:
        numbers = groups[prefix]
        if not numbers:
            parts.append(prefix)
            continue
        if len(numbers) == 1:
            parts.append(prefix + numbers[0][1])
            continue
        width = len(numbers[0][1])
        values = sorted(n for n, _ in numbers)
        ranges = []
        start = prev = values[0]
        for value in [*values[1:], None]:
            if value is not None and value == prev + 1:
                prev = value
                continue
            ranges.append(
                f"{start:0{width}d}"
                if start == prev
                else f"{start:0{width}d}-{prev:0{width}d}"
            )
            if value is not None:
                start = prev = value
        parts.append(f"{prefix}[{','.join(ranges)}]")
    return ",".join(parts)


def expand_hostlist(text: str) -> list[str]:
    """Expand a Slurm host list (`cn[1-3],acn1`) into host names."""
    hosts = []
    for prefix, ranges, plain in re.findall(r"([^,\[]+)\[([^\]]+)\]|([^,\[\]]+)", text):
        if plain:
            hosts.append(plain)
            continue
        for part in ranges.split(","):
            start, _, end = part.partition("-")
            width = len(start)
            for value in range(int(start), int(end or start) + 1):
                hosts.append(f"{prefix}{value:0{width}d}")
    return hosts
