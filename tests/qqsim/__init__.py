# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
qqsim: a simulated batch system for testing qq.

qqsim keeps the state of a small PBS cluster in memory and provides fake batch commands
(`qsub`, `qstat`, `qdel`, `pbsnodes`) together with fake `ssh` and `df`. qq runs against
it with its real PBS backend. Jobs are real: their scripts run as local processes.

qqsim uses only the standard library and does not import qq.

Python:

    from qqsim import Simulator

    with Simulator(root=tmp_path / "sim") as sim:
        sim.run(["qq", "submit", "job.sh", "-q", "cpu"], cwd=job_dir)
        sim.wait_for("1", "F")

Command line (see `python tests/qqsim --help`):

    python tests/qqsim shell        # a shell with qq connected to a simulated cluster
"""

from .config import (
    ClusterConfig,
    NodeConfig,
    QueueConfig,
    ServerConfig,
    Timing,
    default_pbs_cluster,
    default_slurm_cluster,
)
from .core import GATES, SimError
from .simulator import JobInfo, Simulator, send_control

__all__ = [
    "GATES",
    "ClusterConfig",
    "JobInfo",
    "NodeConfig",
    "QueueConfig",
    "ServerConfig",
    "SimError",
    "Simulator",
    "Timing",
    "default_pbs_cluster",
    "default_slurm_cluster",
    "send_control",
]
