# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING
lazy from dataclasses import fields

from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.interface import AnyBatchClass, BatchInterface
lazy from qq_lib.core.common import (
    is_printf_pattern,
    split_string_list,
    translate_server,
)
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.properties.depend import Depend
lazy from qq_lib.properties.interpreter import Interpreter
lazy from qq_lib.properties.job_type import JobType
lazy from qq_lib.properties.loop import LoopInfo
lazy from qq_lib.properties.resources import Resources
lazy from qq_lib.properties.resubmit_host import ResubmitHost
lazy from qq_lib.properties.transfer_mode import TransferMode

lazy from .parser import Parser
lazy from .submitter import Submitter

if TYPE_CHECKING:
    from pathlib import Path

logger = get_logger(__name__)


class SubmitterFactory:
    """
    Factory class to construct a Submitter instance based on parameters from
    the command-line and from the script itself.
    """

    def __init__(self, script: Path, **kwargs):
        """
        Initialize the factory with the script, command-line parameters, and additional options.

        Args:
            script: Path to the script to submit. May be relative to the current directory.
            **kwargs: Keyword arguments from the command line.
        """
        from qq_lib.submit.cli import submit

        # a relative path would be wrong once the batch system changes to the input directory
        script = logical_resolve(script)
        self._parser = Parser(script, submit.params)
        self._script = script
        self._input_dir = script.parent
        self._kwargs = kwargs

    def make_submitter(self) -> Submitter:
        """
        Construct and return a Submitter instance.

        Returns:
            A fully initialized submitter object ready to submit a job.

        Raises:
            QQError: If required information, such as the submission queue, is missing.
        """
        self._parser.parse()
        self._warn_about_duplicated_options()

        BatchSystem = self._get_batch_system()
        queue = self._get_queue()

        if (job_type := self._get_job_type()) == JobType.LOOP:
            loop_info = self._get_loop_info()
        else:
            # tell the user that any loop job-specific options will be ignored
            # because the job is not a loop job
            self._print_warning_if_loop_info_defined(job_type)
            loop_info = None

        if job_type not in (JobType.LOOP, JobType.CONTINUOUS):
            # tell the user that 'resubmit_from' will be ignored if the
            # job type is not 'loop' or 'continuous'
            self._print_warning_if_resubmit_from_defined(job_type)

        server = self._get_server()

        return Submitter(
            batch_system=BatchSystem,
            queue=queue,
            account=self._get_account(),
            script=self._script,
            name=self._get_name(),
            job_type=job_type,
            resources=self._get_resources(BatchSystem, queue, server),
            loop_info=loop_info,
            exclude=self._get_exclude(),
            include=self._get_include(),
            ignore=self._get_ignore(),
            depend=self._get_depend(),
            transfer_mode=self._get_transfer_mode(),
            server=server,
            interpreter=self._get_interpreter(),
            resubmit_from=self._get_resubmit_from(BatchSystem)
            if job_type in {JobType.LOOP, JobType.CONTINUOUS}
            else None,
        )

    def _warn_about_duplicated_options(self) -> None:
        """
        Print a warning for each option specified multiple times in the script.

        Options overridden on the command line are skipped.
        """
        for option, (key, value) in self._parser.get_duplicated_options().items():
            if not self._is_overridden_on_command_line(option):
                logger.warning(
                    f"Option '{key}' is specified multiple times in '{self._script!s}'. Using the last value '{value}'."
                )

    def _is_overridden_on_command_line(self, option: str) -> bool:
        """
        Check whether the value of an option from the script is replaced
        by a value specified on the command line.

        For coupled resources (e.g., `mem` and `mem_per_cpu`), setting any field
        of the coupling on the command line overrides all fields of the coupling
        from the script, since the merged resources take the whole coupling
        from the command line (see `Resources.merge_resources`).

        An empty value on the command line does not override the script.

        Args:
            option: Name of the option in snake case.

        Returns:
            True if the option is overridden on the command line, False otherwise.
        """
        coupling = Resources.get_coupling_for_field(option)
        options = coupling.get_fields() if coupling else (option,)
        return any(self._kwargs.get(name) not in (None, "") for name in options)

    def _get_batch_system(self) -> type[BatchInterface]:
        """
        Determine which batch system to use for the job submission.

        Priority:
            1. Command-line specification
            2. Batch system specified in the script
            3. Environment variable
            4. Guessed batch system

        Returns:
            The selected batch system class.
        """
        if batch_system := self._kwargs.get("batch_system"):
            return BatchInterface.from_str(batch_system)
        return self._parser.get_batch_system() or BatchInterface.from_env_var_or_guess()

    def _get_job_type(self) -> JobType:
        """
        Determine the type of job to submit.

        Priority:
            1. Command-line specification
            2. Job type specified in the script
            3. Default to `JobType.STANDARD`

        Returns:
            The determined job type.
        """
        if job_type := self._kwargs.get("job_type"):
            return JobType.from_str(job_type)
        return self._parser.get_job_type() or JobType.STANDARD

    def _get_queue(self) -> str:
        """
        Determine the submission queue to use.

        Priority:
            1. Command-line specification
            2. Queue specified in the script

        Returns:
            Name of the submission queue.

        Raises:
            QQError: If no queue is specified either in kwargs or in the script.
        """
        if not (queue := self._kwargs.get("queue") or self._parser.get_queue()):
            raise QQError("Submission queue not specified")
        return queue

    def _get_resources(
        self, BatchSystem: type[BatchInterface], queue: str, server: str | None
    ) -> Resources:
        """
        Get the resource requirements for the job by merging the requirements specified on the command
        line with requirements specified inside the submitted script.

        The resources are then further modified to conform to the provided `BatchSystem` and submission `queue`.

        Args:
            BatchSystem: The batch system class to use.
            queue: The submission queue.
            server: The submission server. `None` = the current main server.

        Returns:
            A merged Resources object containing the final resource requirements.
        """
        field_names = {f.name for f in fields(Resources)}
        command_line_resources = Resources(
            **{k: v for k, v in self._kwargs.items() if k in field_names}
        )

        return BatchSystem.transform_resources(
            queue,
            server,
            Resources.merge_resources(
                command_line_resources, self._parser.get_resources()
            ),
        )

    def _get_loop_info(self) -> LoopInfo:
        """
        Construct LoopInfo holding information about the loop job.

        Returns:
            An object containing loop job parameters.

        Raises:
            QQError: If required loop job parameters are missing or invalid.
        """
        # `or` cannot be used here, since an invalid zero would be silently replaced
        start = _first_not_none(
            self._kwargs.get("loop_start"), self._parser.get_loop_start()
        )
        end = _first_not_none(self._kwargs.get("loop_end"), self._parser.get_loop_end())

        archive_format = (
            self._kwargs.get("archive_format")
            or self._parser.get_archive_format()
            or CFG.loop_jobs.archive_format
        )
        if not is_printf_pattern(archive_format):
            raise QQError(
                f"Archive format '{archive_format}' is not a printf-style pattern such as 'job%04d'"
            )

        return LoopInfo(
            1 if start is None else start,
            end,
            self._input_dir
            / (
                self._kwargs.get("archive")
                or self._parser.get_archive()
                or CFG.loop_jobs.archive_dir
            ),
            archive_format,
            input_dir=self._input_dir,
            archive_mode=TransferMode.multi_from_str(
                self._kwargs.get("archive_mode") or ""
            )
            or self._parser.get_archive_mode(),
        )

    def _print_warning_if_loop_info_defined(self, job_type: JobType) -> None:
        """
        Print warning(s) if any of the loop-job specific options
        are defined either on the command line or in the script itself.
        This should only be used if the job is not a loop job.
        """
        for option, parser_func in zip(
            ["loop_start", "loop_end", "archive", "archive_format", "archive_mode"],
            [
                self._parser.get_loop_start,
                self._parser.get_loop_end,
                self._parser.get_archive,
                self._parser.get_archive_format,
                self._parser.get_archive_mode,
            ],
        ):
            if self._kwargs.get(option) or parser_func():
                logger.warning(
                    f"Option '{option}' is specified but job type is '{job_type!s}', not 'loop' - '{option}' will be ignored."
                )

    def _print_warning_if_resubmit_from_defined(self, job_type: JobType) -> None:
        """
        Print a warning if the 'resubmit_from' option is defined but the job type is not 'loop' or 'continuous'.
        """
        if self._kwargs.get("resubmit_from") or self._parser.get_resubmit_from():
            logger.warning(
                f"Option 'resubmit_from' is specified but job type is '{job_type!s}', not 'loop' or 'continuous' - 'resubmit_from' will be ignored."
            )

    def _get_exclude(self) -> list[str]:
        """
        Determine the files to exclude from being copied to the job's working directory.

        Priority:
            1. Excluded files specified on the command line.
            2. Excluded files specified inside the submitted script.

        The lists are NOT merged.

        Returns:
            List of files or glob patterns to exclude.
        """
        return (
            split_string_list(self._kwargs.get("exclude")) or self._parser.get_exclude()
        )

    def _get_include(self) -> list[str]:
        """
        Determine the files to explicitly copy to the job's working directory.

        Priority:
            1. Included files specified on the command line.
            2. Included files specified inside the submitted script.

        The lists are NOT merged.

        Returns:
            List of files or glob patterns to include.
        """
        return (
            split_string_list(self._kwargs.get("include")) or self._parser.get_include()
        )

    def _get_ignore(self) -> list[str]:
        """
        Determine the files that transfer operations should ignore completely.

        Priority:
            1. Ignored files specified on the command line.
            2. Ignored files specified inside the submitted script.

        The lists are NOT merged.

        Returns:
            List of files or glob patterns to ignore.
        """
        return (
            split_string_list(self._kwargs.get("ignore")) or self._parser.get_ignore()
        )

    def _get_depend(self) -> list[Depend]:
        """
        Determine the list of dependencies.

        Priority:
            1. Dependencies specified on the command line.
            2. Dependencies specified inside the submitted script.

        The lists are NOT merged.

        Returns:
            List of job dependencies.
        """
        return (
            Depend.multi_from_str(self._kwargs.get("depend") or "")
            or self._parser.get_depend()
        )

    def _get_account(self) -> str | None:
        """
        Determine the account name to use for the job.

        Returns:
            The account name or None if not defined.
        """
        return self._kwargs.get("account") or self._parser.get_account()

    def _get_name(self) -> str | None:
        """
        Determine the custom name of the job.

        Priority:
            1. Command-line specification
            2. Name specified in the script

        Returns:
            The custom job name or None if not defined.
        """
        # `or` cannot be used here, since an invalid empty name would be silently replaced
        return _first_not_none(self._kwargs.get("name"), self._parser.get_name())

    def _get_transfer_mode(self) -> list[TransferMode]:
        """
        Determine the mode specifying when files should be
        transferred from the working directory to the input directory.

        Priority:
            1. Transfer modes specified on the command line.
            2. Transfer modes specified inside the submitted script.

        The lists are NOT merged.

        Returns:
            List of transfer modes.
        """
        return (
            TransferMode.multi_from_str(self._kwargs.get("transfer_mode") or "")
            or self._parser.get_transfer_mode()
        )

    def _get_server(self) -> str | None:
        """
        Determine the batch server to submit the job to.

        Priority:
            1. Command-line specification
            2. Batch server specified in the script
            3. None - the current batch server

        Returns:
            The full name of the batch server to use,
                or `None` for the current batch server.
        """
        if raw := (self._kwargs.get("server") or self._parser.get_server()):
            return translate_server(raw)

        return None

    def _get_interpreter(self) -> Interpreter | None:
        """
        Determine the interpreter to use for running the script.

        Priority:
            1. Command-line specification
            2. Interpreter specified in the script
            3. None - the default intepreter

        Returns:
            The interpreter to use for running the script
                or `None` to use the default intepreter.
        """
        if (raw := self._kwargs.get("interpreter")) is not None:
            return Interpreter.from_str(raw)

        return self._parser.get_interpreter()

    def _get_resubmit_from(self, BatchSystem: AnyBatchClass) -> list[ResubmitHost]:
        """
        Determine the list of resubmission hosts to be used to resubmit loop/continuous job.

        Priority:
            1. Resubmission hosts specified on the command line.
            2. Resubmission hosts specified inside the submitted script.
            3. Resubmission hosts specified in the configuration file.
            4. Default resubmission hosts provided by the batch system.

        The lists are NOT merged.

        Args:
            BatchSystem: The batch system used for job submission.

        Returns:
            List of resubmission hosts.
        """
        return (
            ResubmitHost.multi_from_str(self._kwargs.get("resubmit_from") or "")
            or self._parser.get_resubmit_from()
            or ResubmitHost.multi_from_str(CFG.resubmitter.default_resubmit_hosts or "")
            or BatchSystem.get_default_resubmit_hosts()
        )


def _first_not_none[T](*values: T | None) -> T | None:
    """
    Return the first value that is not `None`.

    Unlike chaining with `or`, falsy values such as `0` are kept.

    Args:
        *values: Values in the order of precedence.

    Returns:
        The first value that is not `None`, or `None` if all values are `None`.
    """
    return next((value for value in values if value is not None), None)
