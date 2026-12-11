# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING, Self

from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.interface import BatchInterface, BatchJobInterface
lazy from qq_lib.core.common import construct_info_file_path
lazy from qq_lib.core.error import QQError, QQJobMismatchError
lazy from qq_lib.properties.info import Info
lazy from qq_lib.properties.states import BatchState, NaiveState, RealState

if TYPE_CHECKING:
    from datetime import datetime
    from pathlib import Path

logger = get_logger(__name__)


class Informer:
    """
    Provides an interface to access and manipulate qq job information.
    """

    def __init__(self, info: Info):
        """
        Initialize the informer with job information.

        Args:
            info: An Info object containing raw job data.
        """
        self.info = info
        self._batch_info: BatchJobInterface | None = None
        # machine from which the info file was read, `None` if read from the current machine
        self._host: str | None = None

    @property
    def batch_system(self) -> type[BatchInterface]:
        """
        Return the batch system class used for this job.

        Returns:
            The batch system class used for this job.
        """
        return self.info.batch_system

    @classmethod
    def from_file(cls, file: Path, host: str | None = None) -> Self:
        """
        Create an Informer by loading job information from a file.

        If 'host' is provided, the file is read from the remote host; otherwise, it is read locally.

        Args:
            file: Path to a YAML file containing job information.
            host: Optional remote host from which to read the file.

        Returns:
            An instance initialized with the loaded Info.

        Raises:
            QQError: If the file cannot be read, reached, or parsed correctly.
        """
        informer = cls(Info.from_file(file, host))
        informer._host = host
        return informer

    @classmethod
    def from_job_id(cls, job_id: str) -> Self:
        """
        Load an `Informer` from a job ID.

        Retrieves batch metadata for the given job and loads its qq info file.
        This is more efficient than resolving the info-file path separately,
        as it also sets `_batch_info` without additional batch-system queries.

        Args:
            job_id: The job identifier.

        Returns:
            The loaded informer.

        Raises:
            QQError: If the job does not exist or is not a valid qq job.
            QQJobMismatchError: If the info file does not correspond to the job's ID.
        """
        BatchSystem = BatchInterface.from_env_var_or_guess()
        batch_job: BatchJobInterface = BatchSystem.get_batch_job(job_id)

        if batch_job.is_empty():
            raise QQError(f"Job '{job_id}' does not exist")

        return cls.from_batch_job(batch_job)

    @classmethod
    def from_batch_job(cls, batch_job: BatchJobInterface) -> Self:
        """
        Load an `Informer` from batch job information.

        Raises an exception if the job is not a qq job.
        This is more efficient than resolving the info-file path separately,
        as it also sets `_batch_info` without additional batch-system queries.

        Args:
            batch_job: The job info provided by the batch system.

        Returns:
            The loaded informer.

        Raises:
            QQError: If the job is not a valid qq job (missing info file).
            QQJobMismatchError: If the info file does not correspond to the job's ID.
        """
        if batch_job.is_empty():
            raise QQError(f"Job '{batch_job.get_id()}' does not exist")

        if not (path := batch_job.get_info_file()):
            raise QQError(f"Job '{batch_job.get_id()}' is not a valid qq job")

        informer = cls.from_file(path)

        # check that the loaded info file actually corresponds to the batch job's ID
        if not informer.matches_job(batch_job.get_id()):
            raise QQJobMismatchError(
                f"Info file for job '{batch_job.get_id()}' does not exist or is not reachable"
            )

        informer._batch_info = batch_job
        return informer

    @staticmethod
    def set_batch_info_in_bulk(informers: list[Informer]) -> None:
        """
        Set the batch info for a list of informers in bulk,
        by querying the batch system as few times as possible.

        If the corresponding batch job no longer exists, batch info is still set,
        but the BatchJobInterface is empty.

        Args:
            informers: The list of informers to set the batch info for.
        """
        if not informers:
            return

        job_ids = [informer.info.job_id for informer in informers]
        batch_jobs = informers[0].batch_system.get_batch_jobs_from_ids(job_ids)
        for informer, batch_job in zip(informers, batch_jobs):
            informer._batch_info = batch_job

    def to_file(self, file: Path, host: str | None = None) -> None:
        """
        Export the job information to a file.

        If `host` is provided, the file is written to the remote host; otherwise, it is written locally.

        Args:
            file: Path to the output YAML file.
            host: Optional remote host where the file should be written.

        Raises:
            QQError: If the file cannot be created, reached, or written to.
        """
        self.info.to_file(file, host)

    def matches_job(self, job_id: str) -> bool:
        """
        Determine whether this informer corresponds to the specified job ID.

        Args:
            job_id: The job ID to compare against (e.g., "12345" or "12345.cluster.domain").

        Returns:
            True if both job IDs refer to the same job (same numeric/job part),
                False otherwise.
        """
        return self.info.job_id.split(".", 1)[0] == job_id.split(".", 1)[0]

    def set_running(
        self, time: datetime, main_node: str, all_nodes: list[str], work_dir: Path
    ) -> None:
        """
        Mark the job as running and set associated metadata.

        Args:
            time: Job start time.
            main_node: Main node assigned to the job.
            work_dir: Working directory used by the job.
        """
        self.info.job_state = NaiveState.RUNNING
        self.info.start_time = time
        self.info.main_node = main_node
        self.info.all_nodes = all_nodes
        self.info.work_dir = work_dir

    def set_finished(self, time: datetime) -> None:
        """
        Mark the job as finished successfully.

        Args:
            time: Job completion time.
        """
        self.info.job_state = NaiveState.FINISHED
        self.info.completion_time = time
        self.info.job_exit_code = 0

    def set_failed(self, time: datetime, exit_code: int) -> None:
        """
        Mark the job as failed.

        Args:
            time: Job completion (failure) time.
            exit_code: Exit code of the failed job.
        """
        self.info.job_state = NaiveState.FAILED
        self.info.completion_time = time
        self.info.job_exit_code = exit_code

    def set_killed(self, time: datetime) -> None:
        """
        Mark the job as killed.

        Args:
            time: Time when the job was killed.
        """
        self.info.job_state = NaiveState.KILLED
        self.info.completion_time = time
        # no exit code is intentionally set

    def uses_scratch(self) -> bool:
        """
        Determine if the job uses a scratch directory.

        Returns:
            True if a scratch is used, False if it is not.
        """
        return self.info.resources.uses_scratch()

    def get_destination(self) -> tuple[str, Path] | None:
        """
        Retrieve the job's main node and working directory.

        Returns:
            A tuple of (main_node, work_dir)
                if both are set, otherwise None.
        """
        if (main_node := self.info.main_node) and (work_dir := self.info.work_dir):
            return main_node, work_dir
        return None

    def load_batch_info(self) -> None:
        """
        Load the batch job information from the batch system if it's not already loaded.
        """
        if self._batch_info is None:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

    def set_batch_info(self, batch_info: BatchJobInterface) -> None:
        """
        Set the batch job information.
        """
        self._batch_info = batch_info

    def get_batch_state(self) -> BatchState:
        """
        Return the job's state as reported by the batch system.

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            The job's state according to the batch system.
        """
        if not self._batch_info:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

        return self._batch_info.get_state()

    def get_real_state(self) -> RealState:
        """
        Get the job's real state by combining the internal state (`NaiveState`)
        with the state reported by the batch system (`BatchState`).

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            The job's real state obtained by combining information
            from qq and the batch system. `RealState.UNKNOWN` if the batch
            system could not be asked about the job.
        """
        # shortcut: if the naive state is unknown, there is no need to check batch state
        if self.info.job_state in {
            NaiveState.UNKNOWN,
        }:
            logger.debug(
                "Short-circuiting get_real_state: the batch state will not affect the result."
            )
            return RealState.from_states(self.info.job_state, BatchState.UNKNOWN)

        batch_state = self.get_batch_state()

        # if the batch system could not be asked, the real state cannot be determined;
        # the job must not be mistaken for a job that no longer exists in the batch system
        if batch_state == BatchState.UNKNOWN and self.get_batch_info().is_unreachable():
            logger.debug(
                f"Could not get information about job '{self.info.job_id}' from the batch system."
            )
            return RealState.UNKNOWN

        return RealState.from_states(self.info.job_state, batch_state)

    def get_comment(self) -> str | None:
        """
        Return the job's comment as reported by the batch system.

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            The job comment if available, otherwise None.
        """
        if not self._batch_info:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

        return self._batch_info.get_comment()

    def get_estimated(self) -> tuple[datetime, str] | None:
        """
        Return the estimated start time and execution node for the job.

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            A tuple containing the estimated start time
            (as a datetime) and the execution node (as a string), or None if the
            information is not available.
        """
        if not self._batch_info:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

        return self._batch_info.get_estimated()

    def get_main_node(self) -> str | None:
        """
        Return the main execution node for the job.

        Note that this obtains the node information from the batch system itself!

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            The hostname of the main execution node, or None if the
            information is not available.
        """
        if not self._batch_info:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

        return self._batch_info.get_main_node()

    def get_nodes(self) -> list[str] | None:
        """
        Retrieve the list of execution nodes on which the job is running.

        Note that this obtains the node information from the batch system itself!

        Uses cached information if available; otherwise queries the batch system
        via `batch_system.get_batch_job`. This avoids unnecessary remote calls.

        Returns:
            A list of hostnames (or node identifiers) where the job is running,
            or `None` if the job has not started or node information is unavailable.
        """
        if not self._batch_info:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)

        return self._batch_info.get_nodes()

    def get_batch_info(self) -> BatchJobInterface:
        """
        Return cached batch job information if available; otherwise fetch it from
        the batch system, cache it, and return the result.

        Returns:
            The information about the job from the batch system.
        """
        if self._batch_info is None:
            self._batch_info = self.batch_system.get_batch_job(self.info.job_id)
        return self._batch_info

    def get_info_file(self) -> Path:
        """
        Get absolute path to the info file associated with this job.

        Be aware that the info file does not have to exist.

        Returns:
            Absolute path to the info file.
        """
        return construct_info_file_path(self.info.input_dir, self.info.job_name)

    def get_host(self) -> str | None:
        """
        Get the machine from which the info file of this job was read.

        Returns:
            Hostname of the machine, or `None` if the info file was read from
            the current machine or the informer was not created from a file.
        """
        return self._host

    def should_transfer_files(self, exit_code: int) -> bool:
        """
        Determine whether files should be transferred from the working directory.

        Checks the configured transfer mode to decide if files should be transferred
        from the job's working directory to the input directory based on the job's
        exit code.

        Args:
            exit_code: The exit code of the completed job.

        Returns:
            True if files should be transferred, False otherwise.
        """
        return any(mode.should_transfer(exit_code) for mode in self.info.transfer_mode)

    def should_archive_files(self, exit_code: int) -> bool:
        """
        Determine whether files should be archived from the working directory to the archive directory.

        Checks the configured archive mode to decide if files should be archived
        from the job's working directory. This only applies to loop jobs.

        Args:
            exit_code: The exit code of the completed job iteration.

        Returns:
            True if files should be archived, False if the job is not a loop job or
            the archive mode does not trigger on the given exit code.
        """
        if (loop_info := self.info.loop_info) is None:
            return False

        return any(mode.should_transfer(exit_code) for mode in loop_info.archive_mode)
