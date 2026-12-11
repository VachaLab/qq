# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING, NoReturn
lazy import os
lazy import shutil
lazy import signal
lazy import socket
lazy import subprocess
lazy import sys
lazy from datetime import datetime
lazy from pathlib import Path
lazy from time import sleep

lazy from packaging.version import InvalidVersion, Version

from qq_lib.core.logger import get_logger
lazy import qq_lib
lazy from qq_lib.archive.archiver import Archiver
lazy from qq_lib.batch.interface import BatchInterface
lazy from qq_lib.core.common import (
    construct_loop_job_name,
    relocate_by_name,
    relocate_by_relative_path,
)
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import (
    QQError,
    QQJobMismatchError,
    QQRunCommunicationError,
    QQRunFatalError,
    terminate,
)
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.core.retryer import Retryer
lazy from qq_lib.info.informer import Informer
lazy from qq_lib.properties.interpreter import Interpreter
lazy from qq_lib.properties.job_type import JobType
lazy from qq_lib.properties.path_pattern import expand_relocated
lazy from qq_lib.properties.states import NaiveState
lazy from qq_lib.resubmit.resubmitter import Resubmitter

if TYPE_CHECKING:
    from types import FrameType

logger = get_logger(__name__, show_time=True)


class Runner:
    """
    Manages the setup, execution, and cleanup of scripts within the qq batch environment.

    The Runner class is responsible for:
      - Preparing a working directory (shared or scratch space)
      - Executing a provided job script
      - Updating the job info file with run state, success, or failure
      - Cleaning up resources when execution is finished
    """

    def __init__(self, info_file: Path, host: str):
        """
        Initialize a new Runner instance.

        Args:
            info_file: Path to the qq info file that contains job metadata.
            host: The hostname of the input machine from which the job was submitted.

        Raises:
            QQRunFatalError: If loading the QQ info file fails fatally during initialization.
        """
        # install a signal handler
        signal.signal(signal.SIGTERM, self._handle_sigterm)

        # process running the wrapped script
        self._process: subprocess.Popen[str] | None = None

        self._info_file = Path(info_file)
        logger.debug(f"Info file: '{self._info_file}'.")

        self._input_machine = host
        logger.debug(f"Input machine: '{self._input_machine}'.")

        # load the info file or raise a fatal qq error if this fails
        try:
            # get the batch system from the environment variable (or guess it)
            self._batch_system = BatchInterface.from_env_var_or_guess()
            logger.debug(f"Batch system: {self._batch_system!s}.")

            # get the id of the job from the batch system
            if not (job_id := self._batch_system.get_job_id()):
                raise QQError("Job has no associated job id")

            # load the info file
            self._informer: Informer = Retryer(
                Informer.from_file,
                self._info_file,
                host=self._input_machine,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()

            # check that the id of this job matches the job id in the info file
            if not self._informer.matches_job(job_id):
                raise QQJobMismatchError(
                    "Info file does not correspond to the current job"
                )

            # check that the batch system in info file matches the one loaded from the environment variable
            if self._batch_system != self._informer.batch_system:
                raise QQError(
                    f"Batch system mismatch - env var: '{self._batch_system!s}', info file: '{self._informer.batch_system}'"
                )

        except Exception as e:
            raise QQRunFatalError(
                f"Unable to load valid qq info file '{self._info_file}' on '{self._input_machine}': {e}"
            ) from e

        logger.info(
            f"[qq-{self._batch_system!s} v{qq_lib.__version__}] Initializing "
            f"job '{self._informer.info.job_id}' on host '{socket.getfqdn()}'."
        )
        logger.info(f"Running with qq from '{_qq_location()}'.")
        self._warn_if_submitted_with_newer_version()

        # get input directory
        self._input_dir = Path(self._informer.info.input_dir)
        logger.debug(f"Input directory: {self._input_dir}.")

        # files explicitly included via the `include` submission option
        # that were actually copied to the working directory (see `_set_up_scratch_dir`)
        self._included_files: list[Path] = []

        # should the scratch directory be used?
        self._use_scratch = self._informer.uses_scratch()
        logger.debug(f"Use scratch: {self._use_scratch}.")

        # initialize archiver, if this is a loop job
        if loop_info := self._informer.info.loop_info:
            self._archiver = Archiver(
                archive=loop_info.archive,
                archive_format=loop_info.archive_format,
                input_machine=self._informer.info.input_machine,
                input_dir=self._informer.info.input_dir,
                batch_system=self._batch_system,
                excluded_files=self._informer.info.excluded_files,
                ignored_files=self._informer.info.ignored_files,
                runtime_files=[
                    self._informer.info.stdout_file,
                    self._informer.info.stderr_file,
                ],
            )
            self._should_resubmit = True
        else:
            self._archiver = None

        if self._informer.info.job_type == JobType.CONTINUOUS:
            self._should_resubmit = True

    def prepare(self) -> None:
        """
        Prepare the script for execution, setting up the archive
        and archiving run time files (if this is a loop job) and
        preparing working directory.

        Raises:
            QQError: If working directory setup fails.
        """
        if self._archiver:
            assert self._informer.info.loop_info is not None
            # prepare the directory for archiving
            self._archiver.make_archive_dir()

            # archive runtime files from the previous cycle
            # this has to be done before the working directory is prepared,
            # otherwise the runtime files would get copied to the working directory
            logger.debug(
                f"Archiving run time files from cycle {self._informer.info.loop_info.current - 1}."
            )
            self._archiver.archive_runtime_files(
                # we need to escape the '+' character
                construct_loop_job_name(
                    self._informer.info.base_name,
                    self._informer.info.loop_info.current - 1,
                ).replace("+", "\\+"),
                self._informer.info.loop_info.current - 1,
            )

        if self._use_scratch:
            self._set_up_scratch_dir()
        else:
            self._set_up_shared_dir()

        if self._archiver:
            assert self._informer.info.loop_info is not None
            # fetch files for the current cycle of the loop job from the archive
            self._archiver.from_archive(
                self._work_dir, self._informer.info.loop_info.current
            )

    def execute(self) -> int:
        """
        Execute the job script in the working directory.

        Returns:
            The exit code from the executed script.

        Raises:
            QQError: If execution fails or info file cannot be updated.
        """
        # update the qqinfo file
        self._update_info_running()

        # get the actual name of the script to execute
        script = logical_resolve(Path(self._informer.info.script_name))

        # get paths to output files
        stdout_log = self._informer.info.stdout_file
        stderr_log = self._informer.info.stderr_file

        logger.info(f"Executing script '{script}'.")

        # get intepreter if configured, otherwise use the default
        interpreter = self._informer.info.interpreter or Interpreter()

        # get the command to execute
        command_list = [*interpreter.to_command_list(), str(script)]
        logger.debug(f"Command executed using subprocess.Popen: {command_list}")

        try:
            with Path(stdout_log).open("w") as out, Path(stderr_log).open("w") as err:
                self._process = subprocess.Popen(
                    command_list,
                    stdout=out,
                    stderr=err,
                    text=True,
                )

                # wait for the process to finish in a non-blocking manner
                while self._process.poll() is None:
                    sleep(CFG.runner.subprocess_checks_wait_time)

        except Exception as e:
            raise QQError(f"Failed to execute script '{script}': {e}") from e

        # if the script returns an exit code corresponding to CFG.exit_codes.qq_run_no_resubmit,
        # do not submit the next cycle of the job but return 0
        if (
            self._informer.info.job_type in [JobType.LOOP, JobType.CONTINUOUS]
            and self._process.returncode == CFG.exit_codes.qq_run_no_resubmit
        ):
            logger.debug(
                f"Detected an exit code of '{self._process.returncode}'. Replacing with '0' and will not submit the next cycle of the job."
            )
            self._process.returncode = 0
            self._should_resubmit = False

        return self._process.returncode

    def finalize(self) -> None:
        """
        Finalize the execution of the job script.

        Handles post-processing of the job based on the script's exit code and the
        configured transfer and archive modes. The specific actions taken depend on
        the job's transfer mode, archive mode, and whether scratch directory is being used.

        Specifically, this method:

        1. Archives files from the working directory if archiving is enabled and the
            archive mode allows it for the given exit code (loop jobs only).
        2. Transfers or handles files based on whether scratch directory is used:
            - If using scratch and transfer mode allows: Syncs the entire working
                directory back to the input directory (excluding explicitly included files)
                and removes the working directory from scratch.
            - If using scratch and transfer mode disallows: Copies only runtime files
                to the input directory and preserves the working directory.
            - If not using scratch: No file operations are performed.
        3. Updates the qq info file to "finished" (exit code 0) or "failed" (non-zero
            exit code).
        4. Resubmits the job if it is a loop or continuous job and was completed successfully.

        Raises:
            QQError: If copying, deletion, or archiving of files fails or if the resubmission fails.
        """
        logger.info("Finalizing the execution.")
        assert self._process is not None

        # archive files
        if self._archiver and self._informer.should_archive_files(
            self._process.returncode
        ):
            logger.debug(
                f"Script exit code is '{self._process.returncode}'. Archiving files."
            )
            # the next cycle is only prepared if the current cycle succeeded
            self._archive_files_from_work_dir(
                create_init_file=self._process.returncode == 0
            )

        # transfer files back to the input (submission) directory
        if self._use_scratch:
            if self._informer.should_transfer_files(self._process.returncode):
                logger.debug(
                    f"Script exit code is '{self._process.returncode}'. Transferring files from working directory."
                )

                Retryer(
                    self._batch_system.sync_with_exclusions,
                    self._work_dir,
                    self._input_dir,
                    socket.getfqdn(),
                    self._informer.info.input_machine,
                    # exclude files that were specifically included via the `--include` option
                    # and files that were specifically chosen to be ignored via `--ignore` option
                    self._get_excluded_from_input_dir(),
                    max_tries=CFG.runner.retry_tries,
                    wait_seconds=CFG.runner.retry_wait,
                ).run()

                # remove the working directory from scratch
                self._delete_work_dir()
            else:
                # copy only the runtime files to input directory
                # and keep the working directory
                self._copy_runtime_files_to_input_dir(retry=True)

        if self._process.returncode == 0:
            # update the qqinfo file
            self._update_info_finished()

            # if this is a loop/continuous job
            if self._informer.info.job_type in [JobType.LOOP, JobType.CONTINUOUS]:
                self._resubmit()
        else:
            # update the qqinfo file
            self._update_info_failed(self._process.returncode)

        logger.info(f"Job completed with an exit code of {self._process.returncode}.")

    def log_failure_and_exit(self, exception: BaseException) -> NoReturn:
        """
        Record a failure state into the qq info file and exit the program.

        Args:
            exception: The exception to log.

        Raises:
            SystemExit: Always exits with the exit code associated with the given exception.
        """
        exit_code = getattr(exception, "exit_code", CFG.exit_codes.unexpected_error)
        try:
            self._update_info_failed(exit_code)
            logger.error(terminate(str(exception)))
            sys.exit(exit_code)
        except Exception as e:
            # unable to log the current state into the info file
            log_fatal_error_and_exit(e)  # exits here

    def _set_up_shared_dir(self) -> None:
        """
        Configure the input directory as the working directory.
        """
        # set qq working directory to the input dir
        self._work_dir = self._input_dir

        # move to the working directory
        Retryer(
            os.chdir,
            self._work_dir,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

    def _set_up_scratch_dir(self) -> None:
        """
        Configure a scratch directory as the working directory.

        Copies all files from the job directory to the working directory
        (excluding the qq info file).

        Raises:
            QQError: If scratch directory cannot be determined.
        """
        # get path to the working directory (created by the batch system)
        self._work_dir: Path = Retryer(
            self._batch_system.create_work_dir_on_scratch,
            self._informer.info.job_id,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        logger.info(f"Setting up working directory in '{self._work_dir}'.")

        # move to the working directory
        Retryer(
            os.chdir,
            self._work_dir,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        # files excluded from copying to the working directory
        excluded = self._get_excluded_from_work_dir()
        logger.debug(
            f"Files excluded from being copied to the working directory: {excluded}."
        )

        # copy files from the input directory to the working directory
        Retryer(
            self._batch_system.sync_with_exclusions,
            self._input_dir,
            self._work_dir,
            self._informer.info.input_machine,
            socket.getfqdn(),
            excluded,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        # copy explicitly included files to the working directory
        # this will copy files that were specified with the --include option, even if they are also in the list of excluded files
        included: list[Path] = Retryer(
            self._batch_system.expand_patterns,
            self._informer.info.input_machine,
            self._informer.info.included_files,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()
        logger.debug(
            f"Files explicitly requested to be copied to the working directory: {included}."
        )
        Retryer(
            self._copy_files,
            included,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        # Unlike all other patterns, the patterns of included files are NOT expanded again
        # when they are used later (when archiving and when copying files back to the input directory).
        # Included files are copied to the root of the working directory and they must not be
        # archived or copied back. However, expanding the patterns again could match a file that
        # appeared in its source directory while the job was running. Such a file was never copied
        # to the working directory, but a file with the same name created by the job would then not
        # be archived or copied back. We therefore keep the list of files that were actually copied.
        self._included_files = included

    def _delete_work_dir(self) -> None:
        """
        Delete the entire working directory.

        Used only after successful execution in scratch space.
        """
        logger.debug(f"Removing working directory '{self._work_dir}'.")
        Retryer(
            shutil.rmtree,
            self._work_dir,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

    def _update_info_running(self) -> None:
        """
        Update the qq info file to mark the job as running.

        Raises:
            QQRunCommunicationError: If the job was killed without informing Runner.
            QQError: If the info file cannot be updated.
        """
        logger.debug(f"Updating '{self._info_file}' at job start.")
        self._reload_info_and_ensure_valid()

        try:
            nodes = Retryer(
                self._get_nodes,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()

            self._informer.set_running(
                datetime.now(),
                socket.getfqdn(),
                nodes,
                self._work_dir,
            )

            Retryer(
                self._informer.to_file,
                self._info_file,
                host=self._input_machine,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()
        except Exception as e:
            raise QQError(
                f"Could not update qqinfo file '{self._info_file}' at JOB START: {e}"
            ) from e

    def _get_nodes(self) -> list[str]:
        """
        Get a list of nodes used to execute this job. The nodes are obtained by
        querying the batch system.

        If the batch server is not available and only one node was requested, uses
        `socket.getfqdn()` instead and prints warning.

        Returns:
            Names of nodes used to execute the job.

        Raises:
            QQError: If the batch system is unable to provide information about the nodes after retries
                and more than one node is used.
        """
        nodes = self._informer.get_nodes()
        if not nodes:
            # if the batch server is not reachable but the requested number of nodes is one,
            # we assume that only one node is actually being used and Runner thus runs on this node
            # we can then get the node name from socket
            # this avoids issues with occasional inaccessibility of the batch server in
            # the unstable Metacentrum environment
            if self._informer.info.resources.nnodes == 1:
                node = socket.getfqdn()
                logger.warning(
                    f"Could not get the list of used nodes from the batch server. Assuming the only node is the current node '{node}'."
                )
                return [node]

            raise QQError("Could not get the list of used nodes from the batch server")

        return nodes

    def _update_info_finished(self) -> None:
        """
        Update the qq info file to mark the job as successfully finished.

        Logs errors as warnings if updating fails.

        Raises:
            QQRunCommunicationError: If the job was killed without informing Runner.
        """
        logger.debug(f"Updating '{self._info_file}' at job completion.")
        self._reload_info_and_ensure_valid()

        try:
            self._informer.set_finished(datetime.now())
            Retryer(
                self._informer.to_file,
                self._info_file,
                host=self._input_machine,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()
        except Exception as e:
            logger.warning(
                f"Could not update qqinfo file '{self._info_file}' at JOB COMPLETION: {e}."
            )

    def _update_info_failed(self, return_code: int) -> None:
        """
        Update the qq info file to mark the job as failed.

        Args:
            return_code: Exit code from the failed job.

        Logs errors as warnings if updating fails.

        Raises:
            QQRunCommunicationError: If the job was killed without informing Runner.
        """
        logger.debug(f"Updating '{self._info_file}' at job failure.")
        self._reload_info_and_ensure_valid()

        try:
            self._informer.set_failed(datetime.now(), return_code)
            Retryer(
                self._informer.to_file,
                self._info_file,
                host=self._input_machine,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()
        except Exception as e:
            logger.warning(
                f"Could not update qqinfo file '{self._info_file}' at JOB FAILURE: {e}."
            )

    def _update_info_killed(self) -> None:
        """
        Update the qq info file to mark the job as killed.

        Used during SIGTERM cleanup.

        Logs errors as warnings if updating fails.

        No retrying since there is no time for that.
        """
        logger.debug(f"Updating '{self._info_file}' at job kill.")

        try:
            # no retrying here since we cannot afford multiple attempts here
            self._reload_info_and_ensure_valid(retry=False)
            self._informer.set_killed(datetime.now())
            self._informer.to_file(self._info_file, host=self._input_machine)
        except QQRunCommunicationError:
            # `qq kill` has already marked the job as killed (and locked the info file)
            logger.debug("Job has already been marked as killed in the info file.")
        except Exception as e:
            logger.warning(
                f"Could not update qqinfo file '{self._info_file}' at JOB KILL: {e}."
            )

    def _copy_runtime_files_to_input_dir(self, retry: bool = True) -> None:
        """
        Copy .out and .err runtime files from the working directory to the input directory.

        Args:
            retry: Retry the copying if it fails.

        Raises:
            QQError: If the files could not be copied after retrying.
        """
        files_to_copy = [
            logical_resolve(Path(self._informer.info.stdout_file)),
            logical_resolve(Path(self._informer.info.stderr_file)),
        ]

        logger.debug(f"Copying runtime files '{files_to_copy}' to input directory.")

        if retry:
            Retryer(
                self._batch_system.sync_selected,
                self._work_dir,
                self._input_dir,
                socket.getfqdn(),
                self._informer.info.input_machine,
                include_files=files_to_copy,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()
        else:
            self._batch_system.sync_selected(
                self._work_dir,
                self._input_dir,
                socket.getfqdn(),
                self._informer.info.input_machine,
                files_to_copy,
            )

    def _reload_info(self, retry: bool = True) -> None:
        """
        Reload the qq job info file for this job.

        Args:
            retry: Retry the loading operation if it fails.

        Raises:
            QQError: If the qq info file cannot be reach or read after retrying.
        """
        if retry:
            self._informer = Retryer(
                Informer.from_file,
                self._info_file,
                host=self._input_machine,
                max_tries=CFG.runner.retry_tries,
                wait_seconds=CFG.runner.retry_wait,
            ).run()
        else:
            self._informer = Informer.from_file(self._info_file, self._input_machine)

    def _warn_if_submitted_with_newer_version(self) -> None:
        """
        Log a warning if the job was submitted using a newer version of qq
        than the one running it.

        Older versions are not reported, since qq is typically backwards compatible.
        """
        submitted = self._informer.info.qq_version
        running = qq_lib.__version__
        logger.debug(f"Submitted with qq {submitted}, running with qq {running}.")

        try:
            is_newer = Version(submitted) > Version(running)
        except InvalidVersion:
            logger.debug(
                f"Could not compare qq versions '{submitted}' (submission) and '{running}' (run)."
            )
            return

        if is_newer:
            logger.warning(
                f"Job was submitted using qq {submitted}, but it is run by an older version of qq ({running}). "
                "The job may not work as expected. Update qq on this machine."
            )

    def _ensure_matches_job(self, job_id: str) -> None:
        """
        Ensure that the provided job_id matches the job id in the wrapped informer.

        Raises:
            QQJobMismatchError: If the info file corresponds to a different job.
        """
        if not self._informer.matches_job(job_id):
            raise QQJobMismatchError(
                f"Info file '{self._info_file}' does not correspond to job '{job_id}'"
            )

    def _ensure_not_killed(self) -> None:
        """
        Ensure that the job has not been killed.

        Raises:
            QQRunCommunicationError: If the job state is `KILLED`.
        """
        if self._informer.info.job_state == NaiveState.KILLED:
            raise QQRunCommunicationError(
                "Job has been killed without informing qq run. Aborting the job"
            )

    def _reload_info_and_ensure_valid(self, retry: bool = False) -> None:
        """
        Reload the qq job info file and check that it corresponds to the current job
        by comparing job ids.

        Then check the job's state and ensure it is not killed.

        Args:
            retry: Retry the loading operation if it fails.

        Raises:
            QQJobMismatchError: If the info file corresponds to a different job.
            QQRunCommunicationError: If the job state is `KILLED`.
            QQError: If the qq info file cannot be reached or read.
        """
        job_id = self._informer.info.job_id
        self._reload_info(retry)
        self._ensure_matches_job(job_id)
        self._ensure_not_killed()

    def _resubmit(self) -> None:
        """
        Resubmit the current job if either of the following is true:
            a) it is a loop job and additional cycles remain,
            b) it is a continuous job that should be resubmitted.

        Raises:
            QQError: If the job cannot be resubmitted.
        """
        if not self._should_resubmit:
            logger.info(
                f"The script finished with an exit code of '{CFG.exit_codes.qq_run_no_resubmit}' indicating that the next cycle of the job should not be submitted. Not resubmitting."
            )
            return

        if self._informer.info.job_type == JobType.LOOP:
            if not (loop_info := self._informer.info.loop_info):
                raise QQError(
                    "Loop info is undefined while resubmiting a loop job. This is a bug, please report it"
                )
                return

            if loop_info.current >= loop_info.end:
                logger.info(
                    "This was the final cycle of the loop job. Not resubmitting."
                )
                return

        logger.info("Resubmitting the job.")
        resubmitter = Resubmitter.from_informer(self._informer)
        job_id = resubmitter.resubmit()

        logger.info(f"Job resubmitted successfully as '{job_id}'.")

    def _archive_files_from_work_dir(self, create_init_file: bool = True) -> None:
        """
        Archive files from the working directory.

        If no file exists for the next loop cycle and `create_init_file` is True,
        creates an empty init file to ensure the loop job continues normally.

        Args:
            create_init_file: Whether to create an init file for the next cycle
                if no file for it exists. Should be False if the current cycle failed.
        """
        if not self._archiver:
            raise QQError(
                "Archiver is undefined while archiving files. This is a bug, please report it"
            )

        if not (loop_info := self._informer.info.loop_info):
            raise QQError(
                "Loop info is undefined while archiving files. This is a bug, please report it"
            )

        # get the files to archive corresponding to the next loop job cycle
        files_matching_pattern = self._archiver.get_files_matching_pattern(
            self._work_dir,
            None,
            loop_info.archive_format,
            loop_info.current + 1,
            False,
        )
        exclude = self._get_excluded_from_input_dir()
        logger.debug(f"Files excluded from archiving: {exclude}.")
        files = [f for f in files_matching_pattern if f not in exclude]

        if not files and create_init_file:
            # if there are no files matching the next loop job cycle
            # (which are not excluded via `--include` or `--ignore` options)
            # create an empty .init file
            # so that the loop job continues normally
            logger.debug(
                f"Creating .init file for loop job cycle {loop_info.current + 1}."
            )
            self._archiver.create_init_file(loop_info.current + 1)

        # archive all files matching the archive format
        # note that if the .init file created in the previous block of code
        # is in a list of ignored files, it will not be included in the archive
        # thus, its creation is pointless
        self._archiver.to_archive(self._work_dir, self._included_files)

    def _copy_files(self, files: list[Path]):
        """
        Copy files and directories using the provided absolute paths to the working directory.
        """
        for file in files:
            # we rsync each file or directory individually because each file can be provided in a different directory
            # this may be very slow if there is a large amount of files/directories to include
            self._batch_system.sync_selected(
                file.parent,
                self._work_dir,
                self._informer.info.input_machine,
                socket.getfqdn(),
                [file],
            )

    def _get_excluded_from_work_dir(self) -> list[Path]:
        """
        Return paths that must not be copied to the working directory.

        Collects the files excluded and ignored by the user, the qq info file,
        the qq output file, and the archive if the job is a loop job.
        Duplicates are removed, preserving the order of first occurrence.

        Returns:
            Paths that should not be copied to the working directory.
        """
        info = self._informer.info

        qq_out = (info.input_dir / info.job_name).with_suffix(CFG.suffixes.qq_out)

        # the patterns are expanded in the input directory right before the files are copied
        excluded_and_ignored: list[Path] = Retryer(
            self._batch_system.expand_patterns,
            info.input_machine,
            [*info.excluded_files, *info.ignored_files],
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        # files outside the input directory are never copied to the working directory,
        # so there is nothing to exclude, and the transfer would refuse such paths
        excluded = [
            *(p for p in excluded_and_ignored if p.is_relative_to(info.input_dir)),
            self._info_file,
            qq_out,
        ]

        if self._archiver:
            excluded.append(self._archiver.archive)

        return list(dict.fromkeys(excluded))

    def _get_excluded_from_input_dir(self) -> list[Path]:
        """
        Return paths that must not be copied to the input directory.

        Collects explicitly included files and ignored files, and the
        archive if the job is a loop job. Duplicates are removed,
        preserving the order of first occurrence.

        The patterns of ignored files are expanded in the working directory
        at the moment of the call, so they also match files created by the job.

        Returns:
            Paths that should not be copied to the input directory.
        """
        info = self._informer.info

        # the working directory mirrors the input directory
        # and is always available from the current machine
        ignored: list[Path] = Retryer(
            expand_relocated,
            info.ignored_files,
            [info.input_dir],
            self._work_dir,
            None,
            info.input_machine,
            self._batch_system.expand_patterns,
            max_tries=CFG.runner.retry_tries,
            wait_seconds=CFG.runner.retry_wait,
        ).run()

        # the standard output and error files of the job are qq runtime files, not results
        # of the job, so they are always copied back, even if an ignored pattern matches them
        runtime_files = {
            logical_resolve(self._work_dir / info.stdout_file),
            logical_resolve(self._work_dir / info.stderr_file),
        }
        ignored = [p for p in ignored if p not in runtime_files]

        # explicitly included files were copied to the root of the working directory
        # we use the files that were actually copied, not the patterns (see `_set_up_scratch_dir`)
        excluded = [*ignored, *relocate_by_name(self._included_files, self._work_dir)]

        # the archive keeps its location relative to the input directory
        if self._archiver:
            excluded.extend(
                relocate_by_relative_path(
                    [self._archiver.archive], info.input_dir, self._work_dir
                )
            )

        return list(dict.fromkeys(excluded))

    def _cleanup(self) -> None:
        """
        Clean up after execution is interrupted or killed.

        - Copies .out and .err file to the input directory.
        - Marks job as killed in the info file.
        - Terminates the subprocess.
        """
        # update the qq info file
        self._update_info_killed()

        # send SIGTERM to the running process, if there is any
        # this may potentially not even be called -- the subprocess might be already terminated
        if self._process and self._process.poll() is None:
            logger.info("Cleaning up: terminating subprocess.")
            self._process.terminate()

            # wait for the subprocess to exit, then SIGKILL it
            sleep(CFG.runner.sigterm_to_sigkill)
            if self._process and self._process.poll() is None:
                self._process.kill()

        # copy runtime files to input dir without retrying
        if self._use_scratch:
            self._copy_runtime_files_to_input_dir(retry=False)

    def _handle_sigterm(self, _signum: int, _frame: FrameType | None) -> NoReturn:
        """
        Signal handler for SIGTERM.

        Performs cleanup, logs termination, and exits.
        """
        logger.info("Received SIGTERM, initiating shutdown.")
        self._cleanup()
        logger.error("Execution was terminated by SIGTERM.")
        # this may get ignored by the batch system
        # so you should not rely on this specific exit code
        sys.exit(143)


def log_fatal_error_and_exit(exception: BaseException) -> NoReturn:
    """
    Log an error that cannot be recorded in the info file, then exit.

    This function is used when even the failure state cannot be persisted to
    the job info file (e.g., if the info file path is missing or corrupted).

    Args:
        exception: The error to log.

    Raises:
        SystemExit: Exits with an exit code associated with the exception.
    """
    logger.error(f"Fatal qq run error: {exception}.")
    logger.error("Failure state was NOT logged into the job info file.")

    if isinstance(exception, (QQRunFatalError, QQRunCommunicationError, QQError)):
        sys.exit(exception.exit_code)

    logger.critical(exception, stack_info=True)
    sys.exit(CFG.exit_codes.unexpected_error)


def _qq_location() -> str:
    """
    Return the location of the qq this job runs with.

    For the qq executable built by PyInstaller, this is the executable itself, with
    all links resolved. It is the path qq reads its files from while the job runs,
    so it shows which installed version of qq runs the job. When qq is run from its
    source code, this is the directory of `qq_lib`.
    """
    if getattr(sys, "frozen", False):
        return sys.executable
    return str(Path(qq_lib.__file__).parent)
