# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Abstractions for integrating qq with HPC batch scheduling systems.

This module defines the core interfaces that allow qq to interact with
multiple batch systems through a unified API. It provides:

- `BatchInterface`: the central abstract interface that every batch-system
  backend implements. It defines operations such as job submission, job
  querying, directory synchronization, remote file access, resubmission, and
  navigation to compute nodes.

- `BatchJobInterface`, `BatchNodeInterface`, and `BatchQueueInterface`:
  lightweight abstractions representing jobs, nodes, and queues as reported
  by the underlying scheduler. These interfaces expose normalized metadata
  and allow qq to present consistent job/queue/node information regardless
  of scheduler differences.

- `AnyBatchClass`: a type alias for batch system implementations.
"""

lazy from .interface import AnyBatchClass, BatchInterface
lazy from .job import BatchJobInterface
lazy from .node import BatchNodeInterface
lazy from .queue import BatchQueueInterface

__all__ = [
    "AnyBatchClass",
    "BatchInterface",
    "BatchJobInterface",
    "BatchNodeInterface",
    "BatchQueueInterface",
]
