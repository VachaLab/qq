# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Fixtures for the tests of the Python API.

The tests use `qq_lib` the way a user's script would, in-process against the simulated
batch system. Every test runs on PBS and on the IT4I and LUMI flavors of Slurm, because
the API is meant to work the same way on all of them.
"""

from typing import TYPE_CHECKING

import pytest
from qqjob import write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.submit import SubmitterFactory

if TYPE_CHECKING:
    from pathlib import Path

# qq directives that let a job be submitted on each simulated cluster
_DIRECTIVES = {
    "pbs": ["queue cpu", "ncpus 1"],
    "slurm-it4i": ["queue qcpu", "account proj-1", "ncpus 1"],
    "slurm-lumi": ["queue small", "account proj-1", "ncpus 1"],
}


@pytest.fixture(params=list(_DIRECTIVES))
def kind(request) -> str:
    """The kind of the simulated cluster."""
    return request.param


@pytest.fixture
def qqsim_cluster(kind):
    return default_pbs_cluster() if kind == "pbs" else default_slurm_cluster(kind)


@pytest.fixture
def directives(kind) -> list[str]:
    """The qq directives every job script on the cluster needs."""
    return _DIRECTIVES[kind]


@pytest.fixture
def job_dir(tmp_path) -> Path:
    return tmp_path / "job"


@pytest.fixture
def submit(sim, directives):
    """
    Write a job script into a directory and submit it with `SubmitterFactory`.

    Takes the directory, the body of the script and additional qq directives,
    and keyword arguments for `SubmitterFactory`. Returns the ID of the job.
    """
    _ = sim

    def _submit(directory: Path, body: str = "", *extra: str, **options) -> str:
        script = write_script(directory, body, *directives, *extra)
        return SubmitterFactory(script, **options).make_submitter().submit()

    return _submit


@pytest.fixture
def job_in_state(sim, submit):
    """
    Submit a job from a directory and bring it into a state.

    States: "queued" and "booting" (both hold all later jobs at the same point of their
    life cycle), "running" (the script waits at a barrier named after the directory
    until `sim.open_barrier` is called), "finished" and "failed" (with exit code 3).
    Returns the ID of the job.
    """

    def _job_in_state(directory: Path, state: str, *extra: str) -> str:
        body = {
            "running": f"qqsim-barrier {directory.name}",
            "failed": "exit 3",
        }.get(state, "")
        match state:
            case "queued":
                sim.pause("start")
            case "booting":
                sim.pause("exec")
        job_id = submit(directory, body, *extra)
        match state:
            case "booting":
                sim.wait_for(job_id, "R")
            case "running":
                sim.wait_for_barrier(directory.name)
            case "finished" | "failed":
                sim.wait_for(job_id, "F")
        return job_id

    return _job_in_state
