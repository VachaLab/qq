# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Fixtures for the workflow tests.

A workflow test is a user scenario. It drives qq only through its command line, with
every command a separate `qq` process started in the isolated environment of the
simulated batch system, and checks what a user would see: the output of the commands,
the files in the input, working and archive directories, and the jobs the batch system
ran. Every scenario runs on PBS and on the IT4I and LUMI flavors of Slurm, unless the
feature exists on only some of them.

The tests are marked `e2e` and are not part of the default run. Run them with
`uv run pytest -m e2e`.
"""

import re
import subprocess
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest
from qqjob import write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

if TYPE_CHECKING:
    from pathlib import Path


@dataclass(frozen=True)
class Cluster:
    """What a job script needs on a simulated cluster, and the names of its commands."""

    kind: str
    # qq directives that let a job be submitted
    directives: tuple[str, ...]
    submit_command: str
    kill_command: str

    @property
    def is_pbs(self) -> bool:
        return self.kind == "pbs"


CLUSTERS = {
    "pbs": Cluster("pbs", ("queue cpu", "ncpus 1"), "qsub", "qdel"),
    "slurm-it4i": Cluster(
        "slurm-it4i", ("queue qcpu", "account proj-1", "ncpus 1"), "sbatch", "scancel"
    ),
    "slurm-lumi": Cluster(
        "slurm-lumi", ("queue small", "account proj-1", "ncpus 1"), "sbatch", "scancel"
    ),
}


@pytest.fixture(params=list(CLUSTERS))
def cluster(request) -> Cluster:
    """The simulated cluster the scenario runs on."""
    return CLUSTERS[request.param]


@pytest.fixture
def qqsim_cluster(cluster):
    if cluster.is_pbs:
        return default_pbs_cluster()
    return default_slurm_cluster(cluster.kind)


@dataclass(frozen=True)
class Run:
    """The outcome of one `qq` process."""

    exit_code: int
    stdout: str
    stderr: str

    @property
    def output(self) -> str:
        """Everything the command printed, with its long lines joined."""
        return " ".join((self.stdout + self.stderr).replace("│", " ").split())

    def says(self, text: str) -> bool:
        """Whether the command printed `text` (whitespace and line breaks are ignored)."""
        return " ".join(text.split()) in self.output

    def submitted(self) -> list[str]:
        """IDs of the jobs the command reported as submitted or respawned, in order."""
        return [
            m.group(1) or m.group(2)
            for m in re.finditer(
                r"Job '([^']+)' submitted successfully|successfully respawned as '([^']+)'",
                self.stderr,
            )
        ]

    def states(self) -> dict[str, str]:
        """Job IDs and real states from the output of `qq info --brief`."""
        result = {}
        for line in self.stdout.splitlines():
            if parts := [p.strip() for p in line.split("   ") if p.strip()]:
                result[parts[0]] = parts[1]
        return result

    def job_id(self) -> str:
        """The ID of the one job the command submitted or respawned."""
        ids = self.submitted()
        assert len(ids) == 1, f"expected one job: {self}"
        return ids[0]


@pytest.fixture
def qq(sim):
    """
    Run `qq` with arguments in a directory, as a separate process in the environment
    of the simulated batch system. Returns a `Run`.
    """

    def run(
        *args: object,
        cwd: Path,
        input: str | None = None,
        env: dict[str, str] | None = None,
    ) -> Run:
        process = subprocess.run(
            ["qq", *map(str, args)],
            cwd=cwd,
            env=sim.env | {"COLUMNS": "200", "NO_COLOR": "1"} | (env or {}),
            input=input,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        return Run(process.returncode, process.stdout, process.stderr)

    return run


@pytest.fixture
def job_dir(tmp_path) -> Path:
    return tmp_path / "job"


@pytest.fixture
def script(cluster):
    """
    Write a job script into a directory: the body and qq directives (without '# qq')
    in addition to those the cluster needs. Returns the path to the script.
    """

    def write(
        directory: Path, body: str = "", *directives: str, name: str = "job.sh"
    ) -> Path:
        return write_script(
            directory, body, *cluster.directives, *directives, name=name
        )

    return write
