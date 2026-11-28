# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Emulation of the PBS Pro client commands used by qq: `qsub`, `qstat`, `qdel` and `pbsnodes`.

The commands parse their arguments like the real ones and reject what they do not
understand. Like the real tools (which use glibc's getopt), `qstat`, `qdel` and `pbsnodes`
accept options after positional arguments; `qsub` stops at the script. Their output follows the PBS Pro formats for the options qq uses
(`qstat -f -w`, `qstat -Q -f -w`, `pbsnodes -a`, `pbsnodes -v`).
"""

import getopt
import grp
import os
import pwd
import re
import shutil
import socket
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .core import (
    COUNT_RESOURCES,
    SIZE_RESOURCES,
    Core,
    Job,
    Node,
    Queue,
    Server,
    uses_scratch,
)
from .protocol import Request, Response
from .units import (
    format_duration,
    format_pbs_time,
    format_size_kb,
    parse_duration,
    parse_size_kb,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import IO

PBS_VERSION = "2024.1.0"
DEPENDENCY_TYPES = ("after", "afterok", "afternotok", "afterany")
INT_RESOURCES = ("ncpus", "ngpus", "mpiprocs", "ompthreads")
SIZE_CHUNK_RESOURCES = (
    "mem",
    "gpu_mem",
    "scratch_local",
    "scratch_ssd",
    "scratch_shared",
)
STRING_RESOURCES = ("host", "vnode")
PLACE_TYPES = ("free", "pack", "scatter", "vscatter")
ORIGIN_VARIABLES = ("HOME", "LANG", "LOGNAME", "PATH", "MAIL", "SHELL")
JOB_ID_RE = re.compile(r"^\d+(\.[A-Za-z0-9.-]+)?$")


class _Rejected(Exception):
    """A command fails with the given message on standard error."""

    def __init__(self, message: str, code: int = 1):
        super().__init__(message)
        self.code = code


class PBSFlavor:
    """How PBS Pro runs jobs: environment, output delivery and dependencies."""

    plain_job_ids = False

    def job_environment(self, core: Core, job: Job) -> dict[str, str]:
        env = dict(job.origin)
        env.update(job.variables)
        env.update(
            {
                "PBS_JOBID": job.id,
                "PBS_JOBNAME": job.name,
                "PBS_QUEUE": job.queue,
                "PBS_ENVIRONMENT": "PBS_BATCH",
                "PBS_NODEFILE": str(_write_nodefile(job)),
                "PBS_O_QUEUE": job.origin.get("PBS_O_QUEUE", job.queue),
                "TMPDIR": str(core.root / "tmp"),
                "HOME": str(core.root / "home"),
            }
        )
        if any(uses_scratch(c) for c in job.chunks):
            # Metacentrum-style scratch directory allocated by the batch system
            main_node = job.exec_nodes[0][0]
            job.scratch_dir = (
                core.root / "scratch" / main_node.name / job.owner / f"job_{job.id}"
            )
            job.scratch_dir.mkdir(parents=True, exist_ok=True)
            env["SCRATCHDIR"] = str(job.scratch_dir)
        return env

    def job_cwd(self, core: Core, job: Job) -> str:
        _ = job
        return str(core.root / "home")

    def open_output(self, core: Core, job: Job) -> tuple[IO[bytes], IO[bytes]]:
        _ = core
        # PBS writes the output into its spool and delivers it when the job ends
        spool = job.script.parent
        if job.join == "oe":
            out = (spool / f"{job.seq}.OU").open("wb")
            return out, out
        if job.join == "eo":
            err = (spool / f"{job.seq}.ER").open("wb")
            return err, err
        return (spool / f"{job.seq}.OU").open("wb"), (spool / f"{job.seq}.ER").open(
            "wb"
        )

    def deliver_output(self, core: Core, job: Job) -> None:
        spool = job.script.parent
        targets = []
        if job.join == "eo":
            targets.append((spool / f"{job.seq}.ER", job.error_path))
        elif job.join == "oe":
            targets.append((spool / f"{job.seq}.OU", job.output_path))
        else:
            targets.append((spool / f"{job.seq}.OU", job.output_path))
            targets.append((spool / f"{job.seq}.ER", job.error_path))
        for source, destination in targets:
            host, _, path = destination.rpartition(":")
            if host and host not in core.known_hosts():
                core.log_event(
                    job.id, f"could not deliver output to unknown host '{host}'"
                )
                continue
            try:
                shutil.copyfile(source, path)
            except OSError as e:
                core.log_event(job.id, f"could not deliver output to '{path}': {e}")

    def unsatisfiable_dependency(self, core: Core, job: Job, dependency: str) -> None:
        # PBS deletes a job whose dependency can never be satisfied
        job.comment = f"Job deleted as result of dependency on job {dependency}"
        core.log_event(job.id, "deleted because of a dependency")
        core.complete(job)


def _write_nodefile(job: Job) -> Path:
    path = job.script.parent / f"{job.seq}.nodes"
    lines = []
    for node, chunk in job.exec_nodes:
        lines.extend([node.fqdn] * max(1, int(chunk.get("mpiprocs", 1))))
    path.write_text("\n".join(lines) + "\n")
    return path


def handlers() -> dict[str, Callable[[Core, Request], Response]]:
    return {"qsub": qsub, "qstat": qstat, "qdel": qdel, "pbsnodes": pbsnodes}


def _run(
    command: Callable[[Core, Request, Response], None], core: Core, req: Request
) -> Response:
    response = Response()
    try:
        with core.lock:
            command(core, req, response)
    except _Rejected as e:
        response.err(str(e), e.code)
    return response


def _connection_error(command: str, server: str) -> _Rejected:
    return _Rejected(f"{command}: cannot connect to server {server} (errno=15010)", 1)


def _server(core: Core, command: str, name: str | None) -> Server:
    """Return a reachable server by name (or the default server)."""
    if not name:
        server = core.default_server
    elif (server := core.servers.get(name)) is None:
        raise _connection_error(command, name)
    if not server.reachable:
        raise _connection_error(command, server.name)
    return server


def qsub(core: Core, req: Request) -> Response:
    return _run(_qsub, core, req)


def _qsub(core: Core, req: Request, response: Response) -> None:
    try:
        opts, args = getopt.getopt(req.argv, "N:q:j:e:o:v:l:W:")
    except getopt.GetoptError as e:
        raise _Rejected(
            f"qsub: {e}\nusage: qsub [-N name] [-q queue] [-l resources] script", 2
        ) from e
    if len(args) != 1:
        raise _Rejected("usage: qsub [-N name] [-q queue] [-l resources] script", 2)

    host = req.env.get("QQSIM_HOST") or socket.getfqdn()
    script = Path(req.cwd) / args[0]
    if not script.is_file():
        raise _Rejected("qsub: script file:: No such file or directory")

    name = script.name
    destination = ""
    join = "n"
    error_path = output_path = None
    variables: dict[str, str] = {}
    resources: list[str] = []
    depend: list[tuple[str, list[str]]] = []
    depend_text = None

    for opt, value in opts:
        match opt:
            case "-N":
                if not value or any(c.isspace() for c in value) or len(value) > 236:
                    raise _Rejected("qsub: illegal -N value")
                name = value
            case "-q":
                destination = value
            case "-j":
                if value not in ("oe", "eo", "n"):
                    raise _Rejected("qsub: illegal -j value")
                join = value
            case "-e":
                error_path = value
            case "-o":
                output_path = value
            case "-v":
                variables.update(_parse_variable_list(value, req.env))
            case "-l":
                resources.append(value)
            case "-W":
                key, _, text = value.partition("=")
                if key != "depend" or not text:
                    raise _Rejected(f"qsub: illegal -W value: {value}")
                depend_text = text

    queue_name, _, server_name = destination.partition("@")
    server = _server(core, "qsub", server_name or None)
    if depend_text:
        depend = _parse_depend(core, server, depend_text)

    chunks, select, place, walltime = _parse_resources(server, resources)
    owner = req.user
    queue = _route(
        server,
        queue_name or server.config.default_queue,
        owner,
        host,
        walltime,
        len(chunks),
    )
    if walltime is None and (default := queue.config.defaults.get("walltime")):
        walltime = parse_duration(default)

    seq = server.next_seq
    server.next_seq += 1
    spool = core.root / "spool" / server.name
    spool.mkdir(parents=True, exist_ok=True)
    spooled_script = spool / f"{seq}.SC"
    shutil.copyfile(script, spooled_script)
    spooled_script.chmod(0o700)

    origin = {f"PBS_O_{v}": req.env[v] for v in ORIGIN_VARIABLES if v in req.env}
    origin.update(
        {
            "PBS_O_WORKDIR": req.cwd,
            "PBS_O_HOST": host,
            "PBS_O_QUEUE": queue_name or server.config.default_queue,
            "PBS_O_SYSTEM": "Linux",
        }
    )
    job = Job(
        seq=seq,
        server=server,
        name=name,
        owner=owner,
        submit_host=host,
        queue=queue.name,
        chunks=chunks,
        select=select,
        place=place,
        walltime=walltime or 0,
        variables=variables,
        origin=origin,
        workdir=req.cwd,
        script=spooled_script,
        output_path=_output_path(output_path, host, req.cwd, f"{name}.o{seq}"),
        error_path=_output_path(error_path, host, req.cwd, f"{name}.e{seq}"),
        join=join,
        depend=depend,
        state="Q",
        ctime=datetime.now(),
    )
    core.add_job(server, job)
    response.out(job.id + "\n")


def _parse_variable_list(text: str, env: dict[str, str]) -> dict[str, str]:
    """
    Parse the argument of `qsub -v`: a comma-separated list of `NAME` or `NAME=value`.

    Values containing commas must be quoted with single or double quotes.
    A name without a value takes the value from the submitter's environment.
    """
    items: list[str] = []
    current = ""
    quote = None
    for char in text:
        if quote:
            if char == quote:
                quote = None
            else:
                current += char
        elif char in "'\"":
            quote = char
        elif char == ",":
            items.append(current)
            current = ""
        else:
            current += char
    if quote:
        raise _Rejected("qsub: illegal -v value: unterminated quote")
    items.append(current)

    variables = {}
    for item in items:
        name, has_value, value = item.partition("=")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise _Rejected(f"qsub: illegal -v value: {item}")
        variables[name] = value if has_value else env.get(name, "")
    return variables


def _parse_depend(core: Core, server: Server, text: str) -> list[tuple[str, list[str]]]:
    depend = []
    for spec in text.split(","):
        kind, *ids = spec.split(":")
        if kind not in DEPENDENCY_TYPES or not ids:
            raise _Rejected(f"qsub: illegal -W value: depend={text}")
        full_ids = []
        for job_id in ids:
            job = core.find_job(job_id if "." in job_id else f"{job_id}.{server.name}")
            if job is None or job.server is not server:
                raise _Rejected(f"qsub: Unknown Job Id {job_id}")
            full_ids.append(job.id)
        depend.append((kind, full_ids))
    return depend


def _parse_resources(
    server: Server, specs: list[str]
) -> tuple[list[dict[str, Any]], str, str, int | None]:
    """Parse all `-l` arguments into chunks, the select string, the placement and the walltime."""
    select_text = None
    place = "free"
    walltime = None
    old_style: dict[str, Any] = {}
    for spec in specs:
        for item in spec.split(","):
            key, has_value, value = item.partition("=")
            if not has_value or not value:
                raise _Rejected(f"qsub: illegal -l value: {item}")
            if key == "select":
                select_text = value
            elif key == "place":
                kind = value.split(":")[0]
                if kind not in PLACE_TYPES:
                    raise _Rejected(
                        "qsub: Illegal attribute or resource value Resource_List.place"
                    )
                place = kind
            elif key == "walltime":
                try:
                    walltime = parse_duration(value)
                except ValueError as e:
                    raise _Rejected(
                        "qsub: Illegal attribute or resource value Resource_List.walltime"
                    ) from e
            else:
                old_style[key] = _chunk_value(server, key, value)

    if select_text is not None:
        if old_style:
            raise _Rejected(
                'qsub: Illegal attribute or resource value: "-lselect" cannot be used with '
                f'"-l{next(iter(old_style))}"'
            )
        chunks = []
        for part in select_text.split("+"):
            count_text, *items = part.split(":")
            if not count_text.isdigit() or int(count_text) < 1:
                raise _Rejected(
                    "qsub: Illegal attribute or resource value Resource_List.select"
                )
            chunk: dict[str, Any] = {}
            for item in items:
                key, has_value, value = item.partition("=")
                if not has_value or not value:
                    raise _Rejected(
                        "qsub: Illegal attribute or resource value Resource_List.select"
                    )
                chunk[key] = _chunk_value(server, key, value)
            chunk.setdefault("ncpus", 1)
            chunks.extend(dict(chunk) for _ in range(int(count_text)))
        return chunks, select_text, place, walltime

    old_style.setdefault("ncpus", 1)
    select = "1:" + ":".join(
        f"{k}={_format_chunk_value(k, v)}" for k, v in old_style.items()
    )
    return [old_style], select, place, walltime


def _chunk_value(server: Server, key: str, value: str) -> Any:
    try:
        if key in INT_RESOURCES:
            return int(value)
        if key in SIZE_CHUNK_RESOURCES:
            return parse_size_kb(value)
    except ValueError as e:
        raise _Rejected(
            f"qsub: Illegal attribute or resource value Resource_List.{key}"
        ) from e
    if key in STRING_RESOURCES:
        return value
    if key == "scratch_shm" or any(
        key in n.config.properties for n in server.nodes.values()
    ):
        if value.lower() not in ("true", "false"):
            raise _Rejected(
                f"qsub: Illegal attribute or resource value Resource_List.{key}"
            )
        return value.lower()
    raise _Rejected(f"qsub: Unknown resource Resource_List.{key}")


def _format_chunk_value(key: str, value: Any) -> str:
    if key in SIZE_CHUNK_RESOURCES:
        return format_size_kb(value)
    return str(value)


def _route(
    server: Server,
    name: str,
    owner: str,
    host: str,
    walltime: int | None,
    nodect: int,
) -> Queue:
    """Find the execution queue a job submitted to `name` ends up in."""
    queue = server.queues.get(name)
    if queue is None:
        raise _Rejected(f"qsub: Unknown queue {name}")
    _check_access(queue, owner, host)
    if queue.config.from_route_only:
        raise _Rejected("qsub: Unauthorized Request")
    if queue.config.kind != "route":
        _check_limits(queue, walltime, nodect)
        return queue
    for destination in queue.config.destinations:
        candidate = server.queues[destination]
        try:
            _check_access(candidate, owner, host)
            _check_limits(candidate, walltime, nodect)
        except _Rejected:
            continue
        return candidate
    raise _Rejected("qsub: Job violates queue and/or server resource limits")


def _check_access(queue: Queue, owner: str, host: str) -> None:
    config = queue.config
    if not config.enabled:
        raise _Rejected("qsub: Queue is not enabled")
    if config.acl_users is not None and owner not in config.acl_users:
        raise _Rejected("qsub: Unauthorized Request")
    if config.acl_groups is not None and not set(config.acl_groups) & set(
        _groups_of(owner)
    ):
        raise _Rejected("qsub: Unauthorized Request")
    if config.acl_hosts is not None and host not in config.acl_hosts:
        raise _Rejected("qsub: Unauthorized Request")


def _check_limits(queue: Queue, walltime: int | None, nodect: int) -> None:
    config = queue.config
    if (
        config.max_walltime
        and walltime is not None
        and walltime > parse_duration(config.max_walltime)
    ):
        raise _Rejected("qsub: Job violates queue and/or server resource limits")
    if config.max_nodes is not None and nodect > config.max_nodes:
        raise _Rejected("qsub: Job violates queue and/or server resource limits")


def _groups_of(user: str) -> list[str]:
    try:
        entry = pwd.getpwnam(user)
    except KeyError:
        return []
    return [grp.getgrgid(g).gr_name for g in os.getgrouplist(user, entry.pw_gid)]


def _output_path(value: str | None, host: str, cwd: str, default_name: str) -> str:
    if value is None:
        return f"{host}:{Path(cwd) / default_name}"
    target_host, _, path = value.rpartition(":")
    absolute = Path(cwd) / path
    return f"{target_host or host}:{absolute}"


def qstat(core: Core, req: Request) -> Response:
    return _run(_qstat, core, req)


def _qstat(core: Core, req: Request, response: Response) -> None:
    try:
        opts, args = getopt.gnu_getopt(req.argv, "fxwtQu:")
    except getopt.GetoptError as e:
        raise _Rejected(
            f"qstat: {e}\nusage: qstat [-f] [-x] [-w] [-t] [-u user] [job_id...]", 2
        ) from e
    flags = {o for o, _ in opts}
    users = [v for o, v in opts if o == "-u"]
    if "-f" not in flags:
        raise _Rejected("qqsim: qstat is only emulated with -f", 2)
    if "-Q" in flags:
        _qstat_queues(core, args, response)
    else:
        _qstat_jobs(core, args, "-x" in flags, users, response)


def _qstat_jobs(
    core: Core, args: list[str], history: bool, users: list[str], response: Response
) -> None:
    ids = [a for a in args if not a.startswith("@")]
    servers = [a[1:] for a in args if a.startswith("@")]
    blocks: list[str] = []

    def emit(job: Job) -> None:
        blocks.append(_job_block(job))

    if not ids:
        server = _server(core, "qstat", servers[0] if servers else None)
        for job in sorted(server.jobs.values(), key=lambda j: j.seq):
            if (history or job.state != "F") and (not users or job.owner in users):
                emit(job)
        response.out("\n".join(blocks) + ("\n" if blocks else ""))
        return

    # jobs given by id are reported in order, interleaving errors on standard error
    for job_id in ids:
        if not JOB_ID_RE.match(job_id):
            _flush(blocks, response)
            response.err(f"qstat: illegally formed job identifier: {job_id}", 1)
            continue
        seq, _, server_name = job_id.partition(".")
        try:
            server = _server(core, "qstat", server_name or None)
        except _Rejected as e:
            _flush(blocks, response)
            response.err(str(e), e.code)
            continue
        job = server.jobs.get(int(seq))
        if job is None:
            _flush(blocks, response)
            response.err(f"qstat: Unknown Job Id {seq}.{server.name}", 153)
        elif job.state == "F" and not history:
            _flush(blocks, response)
            response.err(
                f"qstat: {job.id} Job has finished, use -x or -H to obtain historical job information",
                35,
            )
        else:
            emit(job)
    _flush(blocks, response)


def _flush(blocks: list[str], response: Response) -> None:
    for block in blocks:
        response.out(block + "\n")
    blocks.clear()


def _job_block(job: Job) -> str:
    now = datetime.now()
    attrs: list[tuple[str, str]] = [
        ("Job_Name", job.name),
        ("Job_Owner", f"{job.owner}@{job.submit_host}"),
    ]
    if job.stime is not None:
        end = job.obittime or now
        attrs += [
            ("resources_used.cpupercent", str(job.cpupercent)),
            ("resources_used.cput", "00:00:00"),
            ("resources_used.mem", f"{job.mem_used_kb}kb"),
            ("resources_used.ncpus", str(job.total("ncpus"))),
            ("resources_used.vmem", f"{job.mem_used_kb}kb"),
            (
                "resources_used.walltime",
                format_duration((end - job.stime).total_seconds()),
            ),
        ]
    attrs += [
        ("job_state", job.state),
        ("queue", job.queue),
        ("server", job.server.name),
        ("Checkpoint", "u"),
        ("ctime", format_pbs_time(job.ctime)),
    ]
    if job.depend:
        attrs.append(
            (
                "depend",
                ",".join(
                    kind + ":" + ":".join(f"{i}@{job.server.name}" for i in ids)
                    for kind, ids in job.depend
                ),
            )
        )
    attrs.append(("Error_Path", job.error_path))
    if job.exec_nodes:
        attrs += [
            (
                "exec_host",
                "+".join(
                    f"{n.name}/{i}*{c.get('ncpus', 0)}"
                    for i, (n, c) in enumerate(job.exec_nodes)
                ),
            ),
            (
                "exec_host2",
                "+".join(
                    f"{n.fqdn}:15002/{i}*{c.get('ncpus', 0)}"
                    for i, (n, c) in enumerate(job.exec_nodes)
                ),
            ),
            (
                "exec_vnode",
                "+".join(
                    f"({n.name}:{_vnode_resources(c)})" for n, c in job.exec_nodes
                ),
            ),
        ]
    attrs += [
        ("Hold_Types", job.hold_types),
        ("Join_Path", job.join),
        ("Keep_Files", "n"),
        ("Mail_Points", "a"),
    ]
    if job.mtime is not None:
        attrs.append(("mtime", format_pbs_time(job.mtime)))
    attrs += [
        ("Output_Path", job.output_path),
        ("Priority", "0"),
        ("qtime", format_pbs_time(job.qtime or job.ctime)),
        ("Rerunable", "False"),
    ]
    attrs += [(f"Resource_List.{k}", v) for k, v in _resource_list(job)]
    if job.stime is not None:
        attrs.append(("stime", format_pbs_time(job.stime)))
    if job.process is not None:
        attrs.append(("session_id", str(job.process.pid)))
    attrs += [
        ("jobdir", job.origin.get("PBS_O_HOME", "/")),
        ("substate", _substate(job)),
        ("Variable_List", _variable_list(job)),
    ]
    if job.comment:
        attrs.append(("comment", job.comment))
    if job.etime is not None:
        attrs.append(("etime", format_pbs_time(job.etime)))
    if (
        job.state == "F"
        and job.exit_status is not None
        or job.state == "E"
        and job.script_done
    ):
        attrs.append(("Exit_status", str(job.exit_status)))
    if job.obittime is not None:
        attrs.append(("obittime", format_pbs_time(job.obittime)))
    if job.state == "Q" and job.estimated_start is not None:
        attrs += [
            (
                "estimated.exec_vnode",
                "+".join(
                    f"({n}:ncpus={job.total('ncpus')})" for n in job.estimated_nodes
                ),
            ),
            ("estimated.start_time", format_pbs_time(job.estimated_start)),
        ]
    attrs += [
        ("eligible_time", "00:00:00"),
        ("run_count", "1" if job.stime is not None else "0"),
        ("project", "_pbs_project_default"),
        ("Submit_Host", job.submit_host),
    ]
    lines = [f"Job Id: {job.id}"] + [f"    {k} = {v}" for k, v in attrs]
    return "\n".join(lines) + "\n"


def _vnode_resources(chunk: dict[str, Any]) -> str:
    parts = []
    for key in COUNT_RESOURCES + SIZE_RESOURCES:
        if key in chunk:
            value = chunk[key]
            parts.append(
                f"{key}={format_size_kb(value) if key in SIZE_RESOURCES else value}"
            )
    return ":".join(parts)


def _resource_list(job: Job) -> list[tuple[str, str]]:
    totals: dict[str, str] = {}
    for key in (
        "mem",
        "mpiprocs",
        "ncpus",
        "ngpus",
        "scratch_local",
        "scratch_shared",
        "scratch_ssd",
    ):
        if any(key in c for c in job.chunks):
            total = job.total(key)
            totals[key] = format_size_kb(total) if key in SIZE_RESOURCES else str(total)
    if any("scratch_shm" in c for c in job.chunks):
        totals["scratch_shm"] = "True"
    totals["nodect"] = str(len(job.chunks))
    totals["place"] = job.place
    totals["select"] = job.select
    if job.walltime:
        totals["walltime"] = format_duration(job.walltime)
    return sorted(totals.items())


def _substate(job: Job) -> str:
    return {"Q": "10", "H": "20", "R": "42", "E": "51", "F": "92"}.get(job.state, "0")


def _variable_list(job: Job) -> str:
    # PBS escapes commas inside values with a backslash
    merged = job.origin | job.variables
    return ",".join(f"{k}={v.replace(',', chr(92) + ',')}" for k, v in merged.items())


def _qstat_queues(core: Core, args: list[str], response: Response) -> None:
    if not args:
        args = ["@"]
    blocks = []
    for arg in args:
        name, _, server_name = arg.partition("@")
        server = _server(core, "qstat", server_name or None)
        if not name:
            blocks.extend(_queue_block(server, q) for q in server.queues.values())
            continue
        if (queue := server.queues.get(name)) is None:
            _flush(blocks, response)
            response.err(f"qstat: Unknown queue {name}", 170)
            continue
        blocks.append(_queue_block(server, queue))
    _flush(blocks, response)


def _queue_block(server: Server, queue: Queue) -> str:
    config = queue.config
    counts = {"Q": 0, "H": 0, "R": 0, "E": 0}
    assigned = {"mem": 0, "ncpus": 0, "nodect": 0}
    for job in server.jobs.values():
        if job.queue == queue.name and job.state in counts:
            counts[job.state] += 1
            if job.state in "RE":
                assigned["mem"] += job.total("mem")
                assigned["ncpus"] += job.total("ncpus")
                assigned["nodect"] += len(job.chunks)
    attrs: list[tuple[str, str]] = [
        ("queue_type", "Route" if config.kind == "route" else "Execution")
    ]
    if config.priority is not None:
        attrs.append(("Priority", str(config.priority)))
    attrs += [
        ("total_jobs", str(sum(counts.values()))),
        (
            "state_count",
            (
                f"Transit:0 Queued:{counts['Q']} Held:{counts['H']} Waiting:0 "
                f"Running:{counts['R']} Exiting:{counts['E']} Begun:0 "
            ),
        ),
    ]
    if config.max_walltime:
        attrs.append(
            (
                "resources_max.walltime",
                format_duration(parse_duration(config.max_walltime)),
            )
        )
    if config.max_nodes is not None:
        attrs.append(("resources_max.nodect", str(config.max_nodes)))
    attrs += [(f"resources_default.{k}", v) for k, v in config.defaults.items()]
    if config.kind != "route":
        attrs += [
            ("resources_assigned.mem", f"{assigned['mem']}kb"),
            ("resources_assigned.ncpus", str(assigned["ncpus"])),
            ("resources_assigned.nodect", str(assigned["nodect"])),
        ]
    for kind, values in (
        ("user", config.acl_users),
        ("group", config.acl_groups),
        ("host", config.acl_hosts),
    ):
        if values is not None:
            attrs += [
                (f"acl_{kind}_enable", "True"),
                (f"acl_{kind}s", ",".join(values)),
            ]
    if config.from_route_only:
        attrs.append(("from_route_only", "True"))
    if config.destinations:
        attrs.append(("route_destinations", ",".join(config.destinations)))
    if config.comment:
        attrs.append(("comment", config.comment))
    attrs += [("enabled", str(config.enabled)), ("started", str(config.started))]
    return (
        "\n".join([f"Queue: {queue.name}"] + [f"    {k} = {v}" for k, v in attrs])
        + "\n"
    )


def qdel(core: Core, req: Request) -> Response:
    return _run(_qdel, core, req)


def _qdel(core: Core, req: Request, response: Response) -> None:
    try:
        opts, args = getopt.gnu_getopt(req.argv, "W:")
    except getopt.GetoptError as e:
        raise _Rejected(
            f"qdel: {e}\nusage: qdel [-W force] job_identifier...", 2
        ) from e
    force = False
    for _, value in opts:
        if value != "force":
            raise _Rejected(f"qdel: illegal -W value: {value}", 2)
        force = True
    if not args:
        raise _Rejected("usage: qdel [-W force] job_identifier...", 2)

    for job_id in args:
        if not JOB_ID_RE.match(job_id):
            response.err(f"qdel: illegally formed job identifier: {job_id}", 1)
            continue
        seq, _, server_name = job_id.partition(".")
        try:
            server = _server(core, "qdel", server_name or None)
        except _Rejected as e:
            response.err(str(e), e.code)
            continue
        job = server.jobs.get(int(seq))
        full_id = f"{seq}.{server.name}"
        if job is None:
            response.err(f"qdel: Unknown Job Id {full_id}", 153)
        elif job.owner != req.user:
            response.err(f"qdel: Unauthorized Request  {full_id}", 159)
        elif job.state == "F":
            response.err(f"qdel: Job has finished {full_id}", 35)
        elif job.state == "E" and not force:
            response.err(f"qdel: Request invalid for state of job {full_id}", 168)
        else:
            core.delete(job, force)


def pbsnodes(core: Core, req: Request) -> Response:
    return _run(_pbsnodes, core, req)


def _pbsnodes(core: Core, req: Request, response: Response) -> None:
    try:
        opts, args = getopt.gnu_getopt(req.argv, "avs:")
    except getopt.GetoptError as e:
        raise _Rejected(
            f"pbsnodes: {e}\nusage: pbsnodes [-a | -v node...] [-s server]", 2
        ) from e
    flags = {o for o, _ in opts}
    server_name = next((v for o, v in opts if o == "-s"), None)
    server = _server(core, "pbsnodes", server_name)
    if "-a" in flags:
        nodes = list(server.nodes.values())
    elif "-v" in flags and args:
        nodes = []
        for name in args:
            node = server.nodes.get(name) or next(
                (n for n in server.nodes.values() if n.fqdn == name), None
            )
            if node is None:
                response.err(f"pbsnodes: Unknown node {name}", 1)
                return
            nodes.append(node)
    else:
        raise _Rejected("qqsim: pbsnodes is only emulated with -a or -v NODE", 2)
    response.out("\n".join(_node_block(n) for n in nodes))


def _node_block(node: Node) -> str:
    config = node.config
    total_cpus = config.ncpus
    used_cpus = node.assigned.get("ncpus", 0)
    if not node.is_usable():
        state = node.state
    elif used_cpus >= total_cpus:
        state = "job-busy"
    else:
        state = "free"
    attrs: list[tuple[str, str]] = [
        ("Mom", node.fqdn),
        ("Port", "15002"),
        ("pbs_version", PBS_VERSION),
        ("ntype", "PBS"),
        ("state", state),
        ("pcpus", str(total_cpus)),
    ]
    if node.jobs:
        attrs.append(("jobs", ", ".join(f"{j}/{i}" for i, j in enumerate(node.jobs))))
    attrs += [
        ("resources_available.arch", "linux"),
        ("resources_available.host", node.name),
        ("resources_available.mem", config.mem),
        ("resources_available.ncpus", str(total_cpus)),
    ]
    if config.ngpus:
        attrs.append(("resources_available.ngpus", str(config.ngpus)))
    if config.gpu_mem:
        attrs.append(("resources_available.gpu_mem", config.gpu_mem))
    for scratch in ("scratch_local", "scratch_ssd", "scratch_shared"):
        if (value := getattr(config, scratch)) is not None:
            attrs.append((f"resources_available.{scratch}", value))
    attrs += [(f"resources_available.{p}", "True") for p in config.properties]
    attrs.append(("resources_available.vnode", node.name))
    attrs += [
        ("resources_assigned.mem", f"{node.assigned.get('mem', 0)}kb"),
        ("resources_assigned.ncpus", str(used_cpus)),
    ]
    if config.ngpus:
        attrs.append(("resources_assigned.ngpus", str(node.assigned.get("ngpus", 0))))
    for scratch in ("scratch_local", "scratch_ssd", "scratch_shared"):
        if getattr(config, scratch) is not None:
            attrs.append(
                (f"resources_assigned.{scratch}", f"{node.assigned.get(scratch, 0)}kb")
            )
    if config.queue:
        attrs.append(("queue", config.queue))
    if node.comment:
        attrs.append(("comment", node.comment))
    attrs += [("resv_enable", "True"), ("sharing", "default_shared")]
    return "\n".join([node.name] + [f"     {k} = {v}" for k, v in attrs]) + "\n"
