# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
pytest fixtures for tests that run qq against the simulated batch system.

`sim` starts a simulator with the cluster from the `qqsim_cluster` fixture (the default
PBS cluster unless a test module overrides that fixture) and applies the simulator's
isolated environment to `os.environ`, so that qq code called in-process uses the
simulator as well. Everything is undone when the test ends. A test fails if the
simulator itself raised an unexpected exception while serving a command.
"""

import os
from typing import TYPE_CHECKING

import pytest

from .config import ClusterConfig, default_pbs_cluster
from .environment import build_tools_dir, is_scrubbed
from .simulator import Simulator

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


@pytest.fixture(scope="session")
def qqsim_tools(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Directory with symlinks to the real tools available inside the simulator."""
    return build_tools_dir(
        tmp_path_factory.mktemp("qqsim-tools"), os.environ.get("PATH", os.defpath)
    )


@pytest.fixture
def qqsim_cluster() -> ClusterConfig:
    """The simulated cluster. Override this fixture to use a different one."""
    return default_pbs_cluster()


@pytest.fixture
def sim(
    qqsim_cluster: ClusterConfig,
    qqsim_tools: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Simulator]:
    """A running simulator whose isolated environment is applied to `os.environ`."""
    simulator = Simulator(qqsim_cluster, root=tmp_path / "qqsim", tools_dir=qqsim_tools)
    simulator.start()
    try:
        for name in list(os.environ):
            if is_scrubbed(name):
                monkeypatch.delenv(name)
        for name, value in simulator.env.items():
            monkeypatch.setenv(name, value)
        yield simulator
    finally:
        simulator.stop()
    # an exception inside the simulator is a bug that would otherwise only be printed
    if simulator.errors:
        pytest.fail(
            "the simulated batch system raised:\n" + "\n".join(simulator.errors),
            pytrace=False,
        )
