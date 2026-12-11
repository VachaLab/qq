# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import atexit
import contextlib
import importlib
import logging
import os
import pkgutil
import re
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import pytest

# qq reads its configuration once, when `qq_lib.core.config` is first imported.
# The test configuration must therefore be selected before anything imports qq_lib.
if any(name == "qq_lib" or name.startswith("qq_lib.") for name in sys.modules):
    raise RuntimeError(
        "qq_lib was imported before tests/conftest.py could select the test configuration"
    )

# the configuration used by tests: the settings in qq_test_config.toml plus the scratch
# roots of IT4I and LUMI, which point into a temporary directory of this test session
_SESSION_DIR = Path(tempfile.mkdtemp(prefix="qq-tests-"))
atexit.register(shutil.rmtree, _SESSION_DIR, ignore_errors=True)
SCRATCH_ROOT = _SESSION_DIR / "scratch"
TEST_CONFIG = _SESSION_DIR / "qq_config.toml"
TEST_CONFIG.write_text(
    (Path(__file__).parent / "qq_test_config.toml").read_text()
    + f"""
[slurm_it4i_options]
scratch_root = "{SCRATCH_ROOT / "it4i"}"

[slurm_lumi_options]
scratch_root = "{SCRATCH_ROOT / "lumi"}"
"""
)
os.environ["QQ_CONFIG"] = str(TEST_CONFIG)

# fixtures for tests using the simulated batch system (`sim`, `qqsim_cluster`)
pytest_plugins = ["qqsim.pytest_plugin"]

# external programs the test suite cannot run without
REQUIRED_PROGRAMS = ["bash", "rsync"]


def pytest_sessionstart(session: pytest.Session) -> None:
    _ = session
    if missing := [p for p in REQUIRED_PROGRAMS if shutil.which(p) is None]:
        pytest.exit(
            f"The test suite requires these programs, which were not found on PATH: {', '.join(missing)}",
            returncode=pytest.ExitCode.USAGE_ERROR,
        )


def _reset_process_state() -> None:
    """Forget what qq remembers for the lifetime of the process."""
    from qq_lib.batch.interface.interface import _BatchMeta
    from qq_lib.batch.pbs import PBS
    from qq_lib.batch.pbs.node import QueuesAvailability
    from qq_lib.batch.pbs.queue import ACLData
    from qq_lib.batch.slurm.queue import UserGroups

    _BatchMeta.guess.cache_clear()
    PBS._shared_storage_failed = False
    QueuesAvailability._queues = {}
    ACLData._groups = {}
    ACLData._host = None
    UserGroups._groups = {}
    UserGroups._qos = {}
    UserGroups._accounts = {}


@pytest.fixture(autouse=True)
def reset_process_state():
    """
    Forget what qq remembers for the lifetime of the process before and after each test.

    qq caches the guessed batch system, PBS remembers that an operation on shared
    storage failed, and both backends cache the availability of queues and the groups,
    accounts and QOS of users. Without resetting these, one test could change the
    behavior of later tests.

    Resetting before the test matters as well: importing qq's command line interface
    guesses the batch system to build help texts, and when that happens while the test
    modules are collected, the guess is made with the real PATH of the machine.
    """
    _reset_process_state()
    yield
    _reset_process_state()


@pytest.fixture(autouse=True)
def empty_scratch():
    """
    Start each test with empty scratch storages of IT4I and LUMI.

    The scratch roots are shared by all tests of this process, but the simulated batch
    system numbers the jobs of each test from 1, and a working directory is named after
    its job. A test could therefore get the working directory another test left behind
    (e.g. one that never transfers its files), containing the files of the other job.
    """
    shutil.rmtree(SCRATCH_ROOT, ignore_errors=True)


@pytest.fixture
def qq_log(caplog: pytest.LogCaptureFixture):
    """
    Capture the log messages of qq, like `caplog`.

    qq's loggers do not propagate to the root logger, so `caplog` alone does not see them.
    """
    # qq loads its modules lazily, so all of them are imported here to create their loggers
    import qq_lib

    for module in pkgutil.walk_packages(qq_lib.__path__, "qq_lib."):
        importlib.import_module(module.name)

    loggers = [
        logging.getLogger(name)
        for name in logging.root.manager.loggerDict
        if name.startswith("qq_lib")
    ]
    for logger in loggers:
        logger.addHandler(caplog.handler)
    yield caplog
    for logger in loggers:
        logger.removeHandler(caplog.handler)


_ANSI = re.compile(r"\x1b\[[0-9;]*m")


@dataclass(frozen=True)
class QQResult:
    """The outcome of a qq command run by the `qq` fixture."""

    exit_code: int
    stdout: str
    stderr: str
    # log messages of qq as 'LEVEL message'
    log: list[str]

    @property
    def text(self) -> str:
        """The standard output without terminal control sequences (colors)."""
        return _ANSI.sub("", self.stdout)

    def rows(self) -> list[list[str]]:
        """The words of each non-empty line of `text`, without the borders of panels."""
        rows = []
        for line in self.text.splitlines():
            if line.lstrip().startswith(("╭", "╰")):
                continue
            if words := line.replace("│", " ").split():
                rows.append(words)
        return rows

    def logged(self, text: str, level: str | None = None) -> bool:
        """Whether a log message (of the given level) contains `text`."""
        return any(
            text in line and (level is None or line.startswith(f"{level} "))
            for line in self.log
        )


@pytest.fixture
def qq(qq_log: pytest.LogCaptureFixture):
    """
    Run a qq command in the current process, like `qq <args>` on the command line.

    Use together with the `sim` fixture, which makes the simulated batch system the one
    qq finds. Returns a `QQResult`; the output is plain text, 200 characters wide.
    """
    from click.testing import CliRunner

    from qq_lib.qq import cli

    def invoke(
        *args: object, cwd: Path | None = None, input: str | None = None
    ) -> QQResult:
        start = len(qq_log.records)
        with contextlib.chdir(cwd or Path.cwd()):
            result = CliRunner().invoke(
                cli,
                [str(a) for a in args],
                input=input,
                env={"COLUMNS": "200", "NO_COLOR": "1"},
                catch_exceptions=False,
            )
        return QQResult(
            exit_code=result.exit_code,
            stdout=result.stdout,
            stderr=result.stderr,
            log=[f"{r.levelname} {r.getMessage()}" for r in qq_log.records[start:]],
        )

    return invoke
