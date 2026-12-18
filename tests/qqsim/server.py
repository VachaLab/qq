# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The socket server of the simulator and the dispatch of command invocations.
"""

import contextlib
import json
import select
import socket
import socketserver
import threading
import time
import traceback
from typing import TYPE_CHECKING, Any, cast

from . import hosts, pbs, slurm
from .core import CommandRecord, Core, Flavor, SimError
from .protocol import Request, Response

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


def command_handlers(kind: str) -> dict[str, Callable[[Core, Request], Response]]:
    """All simulated commands of a cluster of the given kind."""
    handlers = hosts.handlers()
    if kind == "pbs":
        handlers |= pbs.handlers()
    elif kind.startswith("slurm"):
        handlers |= slurm.handlers(kind)
    else:
        raise SimError(f"unsupported cluster kind '{kind}'")
    return handlers


def flavor(kind: str) -> Flavor:
    """How jobs run on a cluster of the given kind."""
    if kind == "pbs":
        return pbs.PBSFlavor()
    if kind.startswith("slurm"):
        return slurm.SlurmFlavor()
    raise SimError(f"unsupported cluster kind '{kind}'")


def dispatch(
    core: Core,
    handlers: dict[str, Callable[[Core, Request], Response]],
    req: Request,
    client_gone: Callable[[], bool] | None = None,
) -> Response:
    """
    Run one simulated command, applying planned failures first.

    `client_gone` tells whether the process that invoked the command has disconnected.
    A delayed command whose client is gone when the delay ends is dropped, like a command
    that was killed before it reached the batch system.
    """
    record = CommandRecord(
        req.name, list(req.argv), req.cwd, dict(req.env), time.time()
    )
    with core.lock:
        core.commands.append(record)

    try:
        return _dispatch(core, handlers, req, record, client_gone)
    finally:
        with core.lock:
            record.finished = True
            core.changed.notify_all()


def _dispatch(
    core: Core,
    handlers: dict[str, Callable[[Core, Request], Response]],
    req: Request,
    record: CommandRecord,
    client_gone: Callable[[], bool] | None,
) -> Response:
    if (failure := core.take_failure(req.name, req.argv)) is not None:
        if failure.delay:
            core.interruptible_sleep(failure.delay)
            if core.stopping:
                # the simulator stopped during the delay; do not act on a stopped simulator
                response = Response()
                response.err(f"{req.name}: the simulated batch system was stopped", 1)
                return response
            if client_gone is not None and client_gone():
                # the client was killed during the delay, e.g. after a timeout
                record.dropped = True
                response = Response()
                response.err(f"{req.name}: the client is gone", 1)
                record.exit_code = response.code
                return response
        if failure.exit_code is not None:
            response = Response()
            response.err(
                failure.stderr or f"{req.name}: simulated failure", failure.exit_code
            )
            record.exit_code = response.code
            return response

    if (handler := handlers.get(req.name)) is None:
        response = Response()
        response.err(f"qqsim: '{req.name}' is not a simulated command", 127)
    else:
        response = handler(core, req)
    record.exit_code = response.code
    return response


class SocketServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    """Serves command invocations and control requests over a Unix socket."""

    # `server_close` waits for all request threads, so that errors raised while
    # a request finishes are recorded before the simulator reports its errors
    daemon_threads = False
    block_on_close = True

    def __init__(
        self,
        path: Path,
        core: Core,
        handlers: dict[str, Callable[[Core, Request], Response]],
        control: Callable[[str, dict[str, Any]], Any],
    ):
        self.core = core
        self.handlers = handlers
        self.control = control
        # unexpected exceptions raised while serving requests (bugs in the simulator)
        self.errors: list[str] = []
        super().__init__(str(path), _RequestHandler)
        self._thread: threading.Thread | None = None

    def start_in_thread(self) -> None:
        # a short poll interval keeps `shutdown` fast; the default of 0.5 s slows down every test
        self._thread = threading.Thread(
            target=self.serve_forever,
            kwargs={"poll_interval": 0.01},
            name="qqsim-server",
            daemon=True,
        )
        self._thread.start()

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Record an exception raised by a request handler instead of only printing it."""
        _ = request, client_address
        self.errors.append(traceback.format_exc())


class _RequestHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        server = cast("SocketServer", self.server)
        line = self.rfile.readline()
        if not line:
            return
        data = json.loads(line)
        if data.get("kind") == "control":
            try:
                reply: dict[str, Any] = {
                    "ok": True,
                    "result": server.control(data["op"], data.get("args", {})),
                }
            except (SimError, TimeoutError, ValueError, KeyError) as e:
                reply = {"ok": False, "error": str(e)}
        else:
            request = Request(
                name=data["name"], argv=data["argv"], cwd=data["cwd"], env=data["env"]
            )
            reply = dispatch(
                server.core, server.handlers, request, self._client_gone
            ).to_json()
        # the client may be gone by now, e.g. a job script killed by `qdel` while waiting
        # at a barrier, or a command that timed out; its reply is then simply dropped
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            self.wfile.write(json.dumps(reply).encode() + b"\n")

    def _client_gone(self) -> bool:
        # the client sends nothing after its request, so a readable connection means it was closed
        readable, _, _ = select.select([self.connection], [], [], 0)
        if not readable:
            return False
        try:
            return not self.connection.recv(1, socket.MSG_PEEK)
        except ConnectionResetError:
            return True
