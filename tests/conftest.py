# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import logging
import os
import shutil
import sys
from pathlib import Path

import pytest

# qq reads its configuration once, when `qq_lib.core.config` is first imported.
# The test configuration must therefore be selected before anything imports qq_lib.
if any(name == "qq_lib" or name.startswith("qq_lib.") for name in sys.modules):
    raise RuntimeError(
        "qq_lib was imported before tests/conftest.py could select the test configuration"
    )

TEST_CONFIG = Path(__file__).parent / "qq_test_config.toml"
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


@pytest.fixture(autouse=True)
def reset_process_state():
    """
    Forget what qq remembers for the lifetime of the process after each test.

    qq caches the guessed batch system, PBS remembers that an operation on shared
    storage failed and caches the availability of queues and the groups of users. Without resetting these,
    one test could change the behavior of later tests.
    """
    yield
    from qq_lib.batch.interface.interface import _BatchMeta
    from qq_lib.batch.pbs import PBS
    from qq_lib.batch.pbs.node import QueuesAvailability
    from qq_lib.batch.pbs.queue import ACLData

    _BatchMeta.guess.cache_clear()
    PBS._shared_storage_failed = False
    QueuesAvailability._queues = {}
    ACLData._groups = {}
    ACLData._host = None


@pytest.fixture
def qq_log(caplog: pytest.LogCaptureFixture):
    """
    Capture the log messages of qq, like `caplog`.

    qq's loggers do not propagate to the root logger, so `caplog` alone does not see them.
    """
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
