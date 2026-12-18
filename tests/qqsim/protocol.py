# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Messages exchanged between the fake commands and the simulator.

Every connection carries one JSON request line and one JSON response line.
"""

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Request:
    """An invocation of a simulated command."""

    name: str
    argv: list[str]
    cwd: str
    env: dict[str, str]

    @property
    def user(self) -> str:
        return self.env.get("USER") or self.env.get("LOGNAME") or "unknown"


@dataclass
class Response:
    """What a simulated command prints and returns."""

    # (stream, text) pairs in the order they are written; stream is "out" or "err"
    output: list[tuple[str, str]] = field(default_factory=list)
    code: int = 0
    # if set, the client replaces itself with this command after printing the output
    exec_argv: list[str] | None = None
    exec_env: dict[str, str] = field(default_factory=dict)
    exec_cwd: str | None = None
    # if True, the command is started in a new session instead of replacing the client,
    # so killing the client (and its process group) does not kill the command
    exec_new_session: bool = False

    def out(self, text: str) -> None:
        self.output.append(("out", text))

    def err(self, text: str, code: int | None = None) -> None:
        self.output.append(("err", text if text.endswith("\n") else text + "\n"))
        if code is not None:
            self.code = code

    @property
    def stdout(self) -> str:
        return "".join(t for s, t in self.output if s == "out")

    @property
    def stderr(self) -> str:
        return "".join(t for s, t in self.output if s == "err")

    def to_json(self) -> dict[str, Any]:
        return {
            "output": self.output,
            "code": self.code,
            "exec": self.exec_argv,
            "exec_env": self.exec_env,
            "exec_cwd": self.exec_cwd,
            "exec_new_session": self.exec_new_session,
        }
