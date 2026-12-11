# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqsim import default_slurm_cluster


@pytest.fixture
def qqsim_cluster(request):
    """The Karolina-like cluster, or the cluster of the kind given as an indirect parameter."""
    return default_slurm_cluster(getattr(request, "param", "slurm-it4i"))


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    for name, body in (
        ("ok.sh", "exit 0"),
        ("fail.sh", "exit 3"),
        ("wait.sh", "qqsim-barrier wait"),
    ):
        script = directory / name
        script.write_text(f"#!/bin/bash\n{body}\n")
        script.chmod(0o755)
    return directory


@pytest.fixture
def sbatch(sim, job_dir):
    """Submit a job to the simulator directly and return its id."""

    def submit(*argv: str, user: str | None = None) -> str:
        env = {"USER": user} if user else None
        response = sim.command("sbatch", ["-A", "proj-1", *argv], job_dir, env=env)
        assert response.code == 0, response.stderr
        return response.stdout.split()[-1]

    return submit
