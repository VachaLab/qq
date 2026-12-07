# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import re
from typing import TYPE_CHECKING
lazy import getpass
lazy import os
lazy import socket
lazy from datetime import datetime
lazy from pathlib import Path

from qq_lib.core.logger import get_logger
lazy import qq_lib
lazy from qq_lib.core.common import (
    construct_info_file_path,
    construct_loop_job_name,
    get_info_file,
    hhmmss_to_duration,
)
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.info.informer import Informer
lazy from qq_lib.properties.info import Info
lazy from qq_lib.properties.job_type import JobType
lazy from qq_lib.properties.path_pattern import PathPattern
lazy from qq_lib.properties.states import NaiveState
lazy from qq_lib.properties.transfer_mode import TransferMode

if TYPE_CHECKING:
    from qq_lib.batch.interface import AnyBatchClass
    from qq_lib.properties.depend import Depend
    from qq_lib.properties.interpreter import Interpreter
    from qq_lib.properties.loop import LoopInfo
    from qq_lib.properties.resources import Resources
    from qq_lib.properties.resubmit_host import ResubmitHost

logger = get_logger(__name__)

# a custom job name is used as the stem of the qq runtime files
# and must not contain a dot, since everything after the dot would be treated as a suffix
_VALID_JOB_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")


class Submitter:
    """
    Class to submit jobs to a batch system.

    Responsibilities:
        - Validate that the script exists and has a proper shebang.
        - Guard against multiple submissions from the same directory.
        - Set environment variables required for `qq run`.
        - Create a qq info file for tracking job state and metadata.

    Note that Submitter ignores qq directives in the submitted script.
    To handle them, you have to build a Submitter using the SubmitterFactory.
    """

    def __init__(
        self,
        batch_system: AnyBatchClass,
        queue: str,
        account: str | None,
        script: Path,
        job_type: JobType,
        resources: Resources,
        loop_info: LoopInfo | None = None,
        exclude: list[str] | None = None,
        include: list[str] | None = None,
        ignore: list[str] | None = None,
        depend: list[Depend] | None = None,
        transfer_mode: list[TransferMode] | None = None,
        server: str | None = None,
        interpreter: Interpreter | None = None,
        resubmit_from: list[ResubmitHost] | None = None,
        skip_checks: bool = False,
        name: str | None = None,
    ):
        """
        Initialize a Submitter instance.

        Args:
            batch_system: The batch system class implementing
                the BatchInterface used for job submission.
            queue: The name of the batch system queue to which the job will be submitted.
            account: The name of the account to use for the job.
            script: Path to the job script to submit. May be relative to the current directory.
            job_type: Type of the job to submit (e.g. standard, loop).
            resources: Job resource requirements (e.g., CPUs, memory, walltime).
            loop_info: Optional information for loop jobs. Pass None if not applicable.
            exclude: Optional list of files or glob patterns which should not be copied to the working directory.
                Paths are provided relative to the input directory or absolute.
            include: Optional list of files or glob patterns which should be copied to the working directory
                even though they are not part of the job's input directory.
                Paths are provided either absolute or relative to the input directory.
            ignore: Optional list of files or glob patterns which should be ignored completely.
                These files will not be copied to the working directory and if they are created in the working directory, they are also not copied back.
                Paths are provided either absolute or relative to the input directory.
            depend: Optional list of job dependencies.
            transfer_mode: Mode specifying when files whould be transferred from the
                working directory to the input directory. Defaults to [`Success()`].
            server: Optional name of the server to which the job should be submitted.
                If `None`, the default batch server, as configured by the batch system is used.
            intepreter: Optional interpreter specification to use to execute the script.
                If not specified, the config default is used.
            resubmit_from: List of hosts from which a loop/continuous job should be resubmitted.
                Must only be specified for loop/continuous jobs!
            skip_checks: If `True`, the script is not checked for availability and validity before submitting the job.
            name: Optional custom name of the job. If not specified, the job is named after the script.
                For loop jobs, the cycle number is appended to the name.

        Raises:
            QQError: If the script does not exist, has an invalid shebang line, or the job name is invalid.
        """

        self._batch_system = batch_system
        self._job_type = job_type
        self._queue = queue
        self._server = server
        self._account = account
        self._loop_info = loop_info
        # a relative path would be wrong once the batch system changes to the input directory
        self._script = logical_resolve(script)
        self._input_dir = self._script.parent
        self._script_name = script.name
        self._name = Submitter._check_name(name)
        self._job_name = self._construct_job_name()
        self._info_file = construct_info_file_path(self._input_dir, self._job_name)
        self._resources = resources
        # patterns are not expanded at submission but whenever they are used,
        # so that they match the files existing at that moment
        self._exclude = Submitter._to_patterns(exclude, self._input_dir)
        self._include = Submitter._to_patterns(include, self._input_dir)
        self._ignore = Submitter._to_patterns(ignore, self._input_dir)
        self._depend = depend or []
        self._transfer_mode = transfer_mode or TransferMode.multi_from_str(
            CFG.transfer_files_options.default_transfer_mode
        )
        self._interpreter = interpreter
        self._resubmit_from = resubmit_from or []

        # script must exist
        if not skip_checks and not self._script.is_file():
            raise QQError(f"Script '{script}' does not exist or is not a file")

        # script must have a valid qq shebang
        if not skip_checks and not self._has_valid_shebang(self._script):
            raise QQError(
                f"Script '{self._script}' has an invalid shebang. The first line of the script should be '#!/usr/bin/env -S {CFG.binary_name} run'"
            )

    def submit(self, remote: str | None = None) -> str:
        """
        Submit the script to the batch system.

        Sets required environment variables, calls the batch system's
        job submission mechanism, and creates an info file with job metadata.

        This method is thread-safe, if the submission is done from the current machine.

        Args:
            remote: Name of the machine from which the job should be submitted.
                If `None`, the current machine is used.

        Returns:
            The job ID of the submitted job.

        Raises:
            QQError: If job submission fails.
        """
        job_id = self._batch_system.job_submit(
            self._resources,
            self._queue,
            self._script,
            self._job_name,
            self._depend,
            self._create_env_vars_dict(remote),
            self._account,
            self._server,
            remote_host=remote,
        )

        # create job qq info file
        # we create the info file from the current machine no matter
        # whether we are submiting from the current machine or from the remote machine
        # the input directory should be available on both concerned machines,
        # so this should be okay
        try:
            self._write_info_file(job_id, remote)
        except QQError as e:
            # the job would fail at start without its info file,
            # and a retried submission would create a duplicate job
            _kill_job_without_info_file(self._batch_system, job_id)
            raise QQError(
                f"Job '{job_id}' was submitted but its qq info file could not be written, so the job was killed: {e}"
            ) from e

        return job_id

    def _write_info_file(self, job_id: str, remote: str | None) -> None:
        """
        Create the qq info file of a newly submitted job.

        Args:
            job_id: The job ID assigned by the batch system.
            remote: Name of the machine from which the job was submitted.
                If `None`, the current machine was used.

        Raises:
            QQError: If the info file cannot be written.
        """
        Info(
            batch_system=self._batch_system,
            qq_version=qq_lib.__version__,
            username=getpass.getuser(),
            job_id=job_id,
            job_name=self._job_name,
            script_name=self._script_name,
            custom_name=self._name,
            queue=self._queue,
            job_type=self._job_type,
            input_machine=socket.getfqdn(remote or ""),
            input_dir=self._input_dir,
            job_state=NaiveState.QUEUED,
            submission_time=datetime.now(),
            stdout_file=str(Path(self._job_name).with_suffix(CFG.suffixes.stdout)),
            stderr_file=str(Path(self._job_name).with_suffix(CFG.suffixes.stderr)),
            resources=self._resources,
            loop_info=self._loop_info,
            excluded_files=self._exclude,
            included_files=self._include,
            ignored_files=self._ignore,
            depend=self._depend,
            account=self._account,
            transfer_mode=self._transfer_mode,
            server=self._server,
            interpreter=self._interpreter,
            resubmit_from=self._resubmit_from,
        ).to_file(self._info_file, host=remote)

    def continues_loop(self) -> bool:
        """
        Determine whether the submitted job is a continuation of a loop/continuous job.

        Returns:
            True if the job is a valid continuation of a previous loop/continuous job,
            False otherwise.

        Raises:
            QQError: If the job would continue a previous loop/continuous job
                but its name does not match the name of the previous job.
        """
        try:
            # there should only be one info file for both loop jobs (runtime files are archived)
            # and continuous jobs (runtime files overwrite each other)
            info_file = get_info_file(self._input_dir)
            informer = Informer.from_file(info_file)
        except QQError as e:
            logger.debug(f"Could not read an info file: {e}")
            return False

        if not self._loop_job_continues_loop(
            informer
        ) and not self._continuous_job_continues_loop(informer):
            logger.debug(
                "Detected info file does not correspond to a resubmittable job."
            )
            return False

        # the runtime files of the previous job are found using its name,
        # so the job must keep its name
        if (previous_name := informer.info.base_name) != self._get_base_name():
            hint = (
                f"Use '-n {informer.info.custom_name}'"
                if informer.info.custom_name
                else f"Submit '{informer.info.script_name}' without a custom name"
            )
            raise QQError(
                f"The previous job in the submission directory was named '{previous_name}', "
                f"but this job would be named '{self._get_base_name()}'. "
                f"Loop and continuous jobs must keep their name. {hint}"
            )

        logger.debug("Valid loop job with a correct cycle or a continuous job.")
        return True

    def _loop_job_continues_loop(self, previous: Informer) -> bool:
        """
        Determine whether the submitted job is a continuation of a loop job.

        Args:
            previous: Informer associated with the previous job.

        Returns:
            True if the job is a valid continuation of a previous loop job, False otherwise.
        """
        return (
            # both the previous job and the current job must be loop jobs
            previous.info.loop_info is not None
            and self._loop_info is not None
            # previous job must be successfully finished
            and previous.info.job_state == NaiveState.FINISHED
            # the cycle of the current job is one more than the cycle of the previous job
            and previous.info.loop_info.current == self._loop_info.current - 1
        )

    def _continuous_job_continues_loop(self, previous: Informer) -> bool:
        """
        Determine whether the submitted job is a continuation of a continuous job.

        Args:
            previous: Informer associated with the previous job.

        Returns:
            True if the job is a valid continuation of a previous continuous job, False otherwise.
        """
        return (
            # both the previous and the current job must be continuous jobs
            previous.info.job_type == JobType.CONTINUOUS
            and self._job_type == JobType.CONTINUOUS
            # previous job must be successfully finished
            and previous.info.job_state == NaiveState.FINISHED
        )

    def get_input_dir(self) -> Path:
        """
        Get path to the job's input directory.

        Returns:
            Path to the job's input directory.
        """
        return self._input_dir

    def get_batch_system(self) -> AnyBatchClass:
        """Get the batch system used for submiting."""
        return self._batch_system

    def get_job_name(self) -> str:
        """Get the name of the job."""
        return self._job_name

    def get_queue(self) -> str:
        """Get the submission queue."""
        return self._queue

    def get_account(self) -> str | None:
        """Get the user's account."""
        return self._account

    def get_script(self) -> Path:
        """Get absolute (logical) path to the submitted script."""
        return self._script

    def get_job_type(self) -> JobType:
        """Get type of the job."""
        return self._job_type

    def get_resources(self) -> Resources:
        """Get resources requested for the job."""
        return self._resources

    def get_loop_info(self) -> LoopInfo | None:
        """Get loop job information."""
        return self._loop_info

    def get_exclude(self) -> list[PathPattern]:
        """Get a list of patterns matching excluded files."""
        return self._exclude

    def get_include(self) -> list[PathPattern]:
        """Get a list of patterns matching included files."""
        return self._include

    def get_ignore(self) -> list[PathPattern]:
        """Get a list of patterns matching ignored files."""
        return self._ignore

    def get_depend(self) -> list[Depend]:
        """Get the list of dependencies."""
        return self._depend

    def get_transfer_mode(self) -> list[TransferMode]:
        """Get the list of transfer modes."""
        return self._transfer_mode

    def get_server(self) -> str | None:
        """Get the submission server."""
        return self._server

    def get_interpreter(self) -> Interpreter | None:
        """Get the interpreter to use for running the script."""
        return self._interpreter

    def get_resubmit_from(self) -> list[ResubmitHost] | None:
        """Get the list of hosts to resubmit the job from."""
        return self._resubmit_from

    def _create_env_vars_dict(self, remote: str | None = None) -> dict[str, str]:
        """
        Create a dictionary of environment variables provided to qq runtime.

        Args:
            remote: Name of the machine from which the job is being submitted.
                If `None`, the current machine is used.

        Returns
            dict[str, str]: Dictionary of environment variables and their values.
        """
        env_vars = {}

        # propagate qq debug environment
        if os.environ.get(CFG.env_vars.debug_mode):
            env_vars[CFG.env_vars.debug_mode] = "true"

        # indicates that the job is running in a qq environment
        env_vars[CFG.env_vars.guard] = "true"

        # contains a path to the qq info file
        env_vars[CFG.env_vars.info_file] = str(self._info_file)

        # contains the name of the input host
        env_vars[CFG.env_vars.input_machine] = (
            socket.getfqdn() if remote is None else remote
        )

        # contains the name of the used batch system
        env_vars[CFG.env_vars.batch_system] = str(self._batch_system)

        # contains the path to the input directory
        env_vars[CFG.env_vars.input_dir] = str(self._input_dir)

        # environment variables for resources
        nnodes = self._resources.nnodes or 1
        if ncpus := self._resources.ncpus:
            env_vars[CFG.env_vars.ncpus] = str(ncpus)
        elif ncpus_per_node := self._resources.ncpus_per_node:
            env_vars[CFG.env_vars.ncpus] = str(ncpus_per_node * nnodes)
        else:
            env_vars[CFG.env_vars.ncpus] = "1"

        if ngpus := self._resources.ngpus:
            env_vars[CFG.env_vars.ngpus] = str(ngpus)
        elif ngpus_per_node := self._resources.ngpus_per_node:
            env_vars[CFG.env_vars.ngpus] = str(ngpus_per_node * nnodes)
        else:
            env_vars[CFG.env_vars.ngpus] = "0"

        env_vars[CFG.env_vars.nnodes] = str(nnodes)
        env_vars[CFG.env_vars.walltime] = str(
            hhmmss_to_duration(self._resources.walltime or "00:00:00").total_seconds()
            / 3600
        )

        # loop job-specific environment variables
        if self._loop_info:
            env_vars[CFG.env_vars.loop_current] = str(self._loop_info.current)
            env_vars[CFG.env_vars.loop_next] = str(self._loop_info.current + 1)
            env_vars[CFG.env_vars.loop_start] = str(self._loop_info.start)
            env_vars[CFG.env_vars.loop_end] = str(self._loop_info.end)
            env_vars[CFG.env_vars.archive_format] = self._loop_info.archive_format
            env_vars[CFG.env_vars.archive_current] = self._make_pattern(
                self._loop_info.archive_format, self._loop_info.current
            )
            env_vars[CFG.env_vars.archive_next] = self._make_pattern(
                self._loop_info.archive_format, self._loop_info.current + 1
            )

        # loop job- or continuous job-specific environment variables
        if self._job_type in [JobType.LOOP, JobType.CONTINUOUS]:
            env_vars[CFG.env_vars.no_resubmit] = str(CFG.exit_codes.qq_run_no_resubmit)

        return env_vars

    @staticmethod
    def _make_pattern(archive_format: str, cycle: int) -> str:
        """
        Create a pattern for archived files in the specified cycle.

        Args:
            archive_format: The printf-style archive format.
            cycle: Cycle number to use.

        Returns:
            The archive format with the cycle number filled in.
        """
        return archive_format % cycle

    def _has_valid_shebang(self, script: Path) -> bool:
        """
        Verify that the script has a valid shebang for qq run.

        Args:
            script: Path to the script file.

        Returns:
            True if the first line starts with '#!' and ends with 'qq run'.
        """
        with Path.open(script) as file:
            first_line = file.readline()
            return first_line.startswith("#!") and first_line.strip().endswith(
                f"{CFG.binary_name} run"
            )

    def _construct_job_name(self) -> str:
        """
        Construct the job name for submission.

        Returns:
            The constructed job name.
        """
        base_name = self._get_base_name()

        # for standard jobs, use the base name as is
        if not self._loop_info:
            return base_name

        # for loop jobs, use the base name with cycle number
        return construct_loop_job_name(base_name, self._loop_info.current)

    def _get_base_name(self) -> str:
        """
        Get the name of the job without the cycle number.

        Returns:
            The custom job name if provided, otherwise the name of the script.
        """
        return self._name or self._script_name

    @staticmethod
    def _to_patterns(paths: list[str] | None, input_dir: Path) -> list[PathPattern]:
        """
        Convert paths or glob patterns provided by the user into absolute patterns.

        Args:
            paths: Paths or glob patterns, relative to the input directory or absolute.
            input_dir: The input directory of the job.

        Returns:
            Absolute patterns without duplicates.

        Raises:
            QQError: If any of the patterns is invalid.
        """
        return list(
            dict.fromkeys(PathPattern.from_str(p, input_dir) for p in paths or [])
        )

    @staticmethod
    def _check_name(name: str | None) -> str | None:
        """
        Check that a custom job name is valid.

        Args:
            name: The custom job name or `None`.

        Returns:
            The provided name.

        Raises:
            QQError: If the name is invalid.
        """
        if name is not None and not _VALID_JOB_NAME.fullmatch(name):
            raise QQError(
                f"Invalid job name '{name}': the name can only contain letters, digits, underscores, and dashes, "
                "and must start with a letter or a digit"
            )

        return name


def _kill_job_without_info_file(batch_system: AnyBatchClass, job_id: str) -> None:
    """
    Kill a submitted job whose qq info file could not be written.

    Failures are only logged, since the caller reports the original error.

    Args:
        batch_system: The batch system the job was submitted to.
        job_id: The ID of the job to kill.
    """
    try:
        batch_system.job_kill(job_id)
    except QQError as e:
        logger.error(
            f"Could not kill job '{job_id}' which has no qq info file. Please kill it manually: {e}"
        )
