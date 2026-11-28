# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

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
