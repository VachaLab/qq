# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Core implementation of the qq command-line tool.

This package provides the internal logic behind qq's job-submission and
job-management workflow. It defines the abstractions for batch systems, concrete
backends (PBS, Slurm, and site-specific variants), utilities for preparing and
synchronizing working directories, loop-job handling, and helpers for inspecting
jobs, queues, and nodes. All qq CLI commands ultimately delegate to the
functionality implemented here.
"""

# qq imports its modules lazily, so a module is only loaded when it is first used.
# The exception are modules that must run when they are imported:
# - `logical_paths` patches `os.chdir` to keep track of the logical working directory,
#   which must happen before anything changes the working directory,
# - `qq_lib.batch` imports the batch systems so that they register themselves.
from .core import logical_paths as _logical_paths  # noqa: F401
lazy from .qq import __version__, cli

__all__ = [
    "__version__",
    "archive",
    "batch",
    "cd",
    "clear",
    "cli",
    "core",
    "go",
    "info",
    "jobs",
    "kill",
    "nodes",
    "properties",
    "queues",
    "respawn",
    "resubmit",
    "run",
    "submit",
    "sync",
    "wipe",
]
