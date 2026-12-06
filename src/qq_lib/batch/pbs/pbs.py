# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


from typing import TYPE_CHECKING, ClassVar
lazy import os
lazy import shlex
lazy import shutil
lazy import socket
lazy import subprocess
lazy from functools import partial
lazy from pathlib import Path

from qq_lib.batch.interface import BatchInterface
from qq_lib.batch.pbs.node import PBSNode
from qq_lib.batch.pbs.queue import PBSQueue
from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.pbs.common import parse_multi_pbs_dump_to_dictionaries
lazy from qq_lib.core.common import equals_normalized, run_with_timeout
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.properties.depend import Depend
lazy from qq_lib.properties.resources import Resources

from .job import PBSJob

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from qq_lib.properties.path_pattern import PathPattern

logger = get_logger(__name__)


class PBS(BatchInterface[PBSJob, PBSQueue, PBSNode]):
    """
    Implementation of BatchInterface for PBS Pro batch system.
    """

    # all standard scratch directory (excl. in RAM scratch) types supported by PBS
    SUPPORTED_SCRATCHES: ClassVar[list[str]] = [
        "scratch_local",
        "scratch_ssd",
        "scratch_shared",
    ]

    # indicates that an operation with shared storage failed
    _shared_storage_failed: bool = False

    @classmethod
    def env_name(cls) -> str:
        return "PBS"

    @classmethod
    def is_available(cls) -> bool:
        return shutil.which("qsub") is not None

    @classmethod
    def get_job_id(cls) -> str | None:
        return os.environ.get("PBS_JOBID")

    @classmethod
    def create_work_dir_on_scratch(cls, job_id: str) -> Path:
        scratch_dir = cls._get_scratch_dir(job_id)

        # create working directory inside the scratch directory allocated by the batch system
        # we create this directory because other processes may write files
        # into the allocated scratch directory and we do not want these files
        # to affect the job execution or be copied back to input_dir
        # this also simplifies deletion of the working directory
        # (the allocated scratch dir cannot be deleted)
        work_dir = logical_resolve(scratch_dir / CFG.pbs_options.scratch_dir_inner)

        logger.debug(f"Creating working directory '{work_dir!s}'.")
        work_dir.mkdir(exist_ok=True)

        return work_dir

    @classmethod
    def job_submit(
        cls,
        res: Resources,
        queue: str,
        script: Path,
        job_name: str,
        depend: list[Depend],
        env_vars: dict[str, str],
        account: str | None = None,
        server: str | None = None,
        remote_host: str | None = None,
    ) -> str:
        # account unused
        _ = account

        input_dir = script.parent
        logger.debug(f"Job submission: input directory is '{input_dir!s}'.")

        cls._shared_guard(input_dir, res, env_vars, server, remote_host)

        # set env vars required for Infinity modules
        # this can be removed once Infinity stops being supported
        env_vars.update(cls._collect_ams_env_vars())

        # if we are submitting to a different server, we need to change the AMS site
        # this can be removed once Infinity stops being supported
        if server:
            cls._modify_ams_env_vars(env_vars, server)

        # get the submission command
        command = cls._translate_submit(
            res,
            queue,
            server,
            script.parent,
            str(script),
            job_name,
            depend,
            env_vars,
        )
        logger.debug(command)

        try:
            if not remote_host:
                # submit the script from the current host
                result = run_with_timeout(["bash"], CFG.timeouts.submit, input=command)
            else:
                # submit the script from the remote host
                logger.debug(
                    f"Navigating to '{remote_host}' to execute the submission command '{command}'."
                )
                result = run_with_timeout(
                    [
                        "ssh",
                        "-o PasswordAuthentication=no",
                        "-o GSSAPIAuthentication=yes",
                        "-o StrictHostKeyChecking=no",  # allow unknown hosts
                        f"-o ConnectTimeout={CFG.timeouts.ssh}",
                        "-q",  # suppress some SSH messages
                        remote_host,
                        command,
                    ],
                    CFG.timeouts.submit,
                )
        except subprocess.TimeoutExpired as e:
            raise QQError(
                f"Submission of script '{script!s}' timed out after {CFG.timeouts.submit} seconds. "
                "The job may or may not have been submitted. "
                "Check that the input directory is accessible and that the batch server is responding."
            ) from e

        if result.returncode != 0:
            raise QQError(
                f"Failed to submit script '{script!s}': {result.stderr.strip()}"
            )

        return result.stdout.strip()

    @classmethod
    def job_kill(cls, job_id: str) -> None:
        command = cls._translate_kill(job_id)
        logger.debug(command)

        # run the kill command
        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            raise QQError(f"Failed to kill job '{job_id}': {result.stderr.strip()}")

    @classmethod
    def job_kill_force(cls, job_id: str) -> None:
        command = cls._translate_kill_force(job_id)
        logger.debug(command)

        # run the kill command
        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            raise QQError(f"Failed to kill job '{job_id}': {result.stderr.strip()}")

    @classmethod
    def get_batch_job(cls, job_id: str) -> PBSJob:
        return PBSJob(job_id)

    @classmethod
    def get_batch_jobs_from_ids(cls, job_ids: list[str]) -> list[PBSJob]:
        if not job_ids:
            return []

        command = f"qstat -fxw {' '.join(job_ids)}"
        logger.debug(command)
        return cls._get_batch_jobs_using_command(
            command,
            include_completed=True,
            include_top_level_array=True,
            ignore_exit_code=True,
        )

    @classmethod
    def get_unfinished_batch_jobs(
        cls, user: str, server: str | None = None
    ) -> list[PBSJob]:
        command = f"qstat -fwtu {user}"
        if server:
            command += f" @{server}"
        logger.debug(command)
        return cls._get_batch_jobs_using_command(
            command,
            include_completed=False,
            include_top_level_array=False,
            ignore_exit_code=False,
        )

    @classmethod
    def get_batch_jobs(cls, user: str, server: str | None = None) -> list[PBSJob]:
        command = f"qstat -fwxtu {user}"
        if server:
            command += f" @{server}"
        logger.debug(command)
        return cls._get_batch_jobs_using_command(
            command,
            include_completed=True,
            include_top_level_array=False,
            ignore_exit_code=False,
        )

    @classmethod
    def get_all_unfinished_batch_jobs(cls, server: str | None = None) -> list[PBSJob]:
        command = "qstat -fwt"
        if server:
            command += f" @{server}"
        logger.debug(command)
        return cls._get_batch_jobs_using_command(
            command,
            include_completed=False,
            include_top_level_array=False,
            ignore_exit_code=False,
        )

    @classmethod
    def get_all_batch_jobs(cls, server: str | None = None) -> list[PBSJob]:
        command = "qstat -fxwt"
        if server:
            command += f" @{server}"
        logger.debug(command)
        return cls._get_batch_jobs_using_command(
            command,
            include_completed=True,
            include_top_level_array=False,
            ignore_exit_code=False,
        )

    @classmethod
    def get_queues(cls, server: str | None = None) -> list[PBSQueue]:
        command = "qstat -Qfw"
        if server:
            command += f" @{server}"
        logger.debug(command)

        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            raise QQError(
                f"Could not retrieve information about queues: {result.stderr.strip()}"
            )

        queues = []
        for data, name in parse_multi_pbs_dump_to_dictionaries(
            result.stdout.strip(), "Queue"
        ):
            queues.append(PBSQueue.from_dict(name, server, data))

        return queues

    @classmethod
    def get_nodes(cls, server: str | None = None) -> list[PBSNode]:
        command = "pbsnodes -a"
        if server:
            command += f" -s {server}"
        logger.debug(command)

        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            raise QQError(
                f"Could not retrieve information about nodes: {result.stderr.strip()}"
            )

        queues = []
        for data, name in parse_multi_pbs_dump_to_dictionaries(
            result.stdout.strip(), None
        ):
            queues.append(PBSNode.from_dict(name, server, data))

        return queues

    @classmethod
    def get_supported_work_dir_types(cls) -> list[str]:
        return cls.SUPPORTED_SCRATCHES + [
            "scratch_shm",
            "input_dir",
            "job_dir",  # same as input_dir
        ]

    @classmethod
    def is_valid_dependency(cls, job_id: str) -> bool:
        return not cls.get_batch_job(job_id).is_empty()

    @classmethod
    def read_remote_file(cls, host: str, file: Path) -> str:
        if cls._using_shared_storage():
            # file is on shared storage, we can read it directly
            # this assumes that this method is only used to read files in input_dir
            logger.debug(f"Reading a file '{file}' from shared storage.")
            return cls._with_shared_fallback(
                file.read_text,
                partial(super().read_remote_file, host, file),
                cls._disable_shared_storage,
                f"read file '{file}'",
                f"reading on '{host}'",
            )

        # otherwise, we fall back to the default implementation
        logger.debug(f"Reading a remote file '{file}' on '{host}'.")
        return super().read_remote_file(host, file)

    @classmethod
    def write_remote_file(cls, host: str, file: Path, content: str) -> None:
        if cls._using_shared_storage():
            # file should be written to shared storage
            # this assumes that the method is only used to write files into input_dir
            logger.debug(f"Writing a file '{file}' to shared storage.")
            cls._with_shared_fallback(
                partial(file.write_text, content),
                partial(super().write_remote_file, host, file, content),
                cls._disable_shared_storage,
                f"write file '{file}'",
                f"writing on '{host}'",
            )
        else:
            # otherwise, we fall back to the default implementation
            logger.debug(f"Writing a remote file '{file}' on '{host}'.")
            super().write_remote_file(host, file, content)

    @classmethod
    def make_remote_dir(cls, host: str, directory: Path) -> None:
        if cls._using_shared_storage():
            # assuming the directory is created in input_dir
            logger.debug(f"Creating a directory '{directory}' on shared storage.")
            cls._with_shared_fallback(
                partial(directory.mkdir, exist_ok=True),
                partial(super().make_remote_dir, host, directory),
                cls._disable_shared_storage,
                f"create directory '{directory}'",
                f"creating on '{host}'",
            )
        else:
            # otherwise we fall back to the default implementation
            logger.debug(f"Creating a directory '{directory}' on '{host}'.")
            super().make_remote_dir(host, directory)

    @classmethod
    def list_remote_dir(cls, host: str, directory: Path) -> list[Path]:
        if cls._using_shared_storage():
            # assuming we are listing input_dir or another directory on shared storage
            logger.debug(f"Listing a directory '{directory}' on shared storage.")
            return cls._with_shared_fallback(
                lambda: list(directory.iterdir()),
                partial(super().list_remote_dir, host, directory),
                cls._disable_shared_storage,
                f"list directory '{directory}'",
                f"listing on '{host}'",
            )

        # otherwise we fall back to the default implementation
        logger.debug(f"Listing a directory '{directory}' on '{host}'.")
        return super().list_remote_dir(host, directory)

    @classmethod
    def expand_patterns(
        cls, host: str | None, patterns: Iterable[PathPattern]
    ) -> list[Path]:
        patterns = list(patterns)
        if (
            host is not None
            and host != socket.getfqdn()
            and cls._using_shared_storage()
            # the patterns can be expanded locally only if they point to directories visible here,
            # otherwise the expansion would silently match nothing
            and all(p.base_dir().is_dir() for p in patterns if p.is_glob())
        ):
            logger.debug(f"Expanding patterns {patterns} on shared storage.")
            try:
                return cls._expand_patterns_locally(patterns)
            except QQError as e:
                # unlike other operations on shared storage, a failed expansion does not
                # disable shared storage, since the patterns may point anywhere
                logger.debug(f"{e}. Falling back to expanding on '{host}'.")

        return super().expand_patterns(host, patterns)

    @classmethod
    def delete_remote_dir(cls, host: str, directory: Path) -> None:
        if host == socket.getfqdn():
            # directory is available on the current host
            logger.debug(f"Deleting a directory '{directory}' on local host.")
            try:
                shutil.rmtree(directory)
            except Exception as e:
                raise QQError(f"Could not delete directory '{directory}': {e}") from e
        else:
            # otherwise we fall back to the default implementation
            logger.debug(f"Deleting a directory '{directory}' on '{host}'.")
            return super().delete_remote_dir(host, directory)

    @classmethod
    def move_remote_files(
        cls, host: str, files: list[Path], moved_files: list[Path]
    ) -> None:
        if len(files) != len(moved_files):
            raise QQError(
                "The provided 'files' and 'moved_files' must have the same length."
            )

        if cls._using_shared_storage():
            # assuming we are moving files inside input_dir or another directory on shared storage
            logger.debug(
                f"Moving files '{files}' -> '{moved_files}' on a shared storage."
            )
            # only the files that were not moved on shared storage are passed to the fallback
            done: list[Path] = []
            remote_move = super().move_remote_files
            cls._with_shared_fallback(
                partial(cls._move_local_files, files, moved_files, done),
                lambda: remote_move(host, files[len(done) :], moved_files[len(done) :]),
                cls._disable_shared_storage,
                f"move files '{files}' -> '{moved_files}'",
                f"moving on '{host}'",
            )
        else:
            # otherwise we fall back to the default implementation
            logger.debug(f"Moving files '{files}' -> '{moved_files}' on '{host}'.")
            super().move_remote_files(host, files, moved_files)

    @classmethod
    def sync_with_exclusions(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        exclude_files: list[Path] | None = None,
    ) -> None:
        cls._sync_directories(
            src_dir,
            dest_dir,
            src_host,
            dest_host,
            exclude_files,
            super().sync_with_exclusions,
        )

    @classmethod
    def sync_selected(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        include_files: list[Path] | None = None,
    ) -> None:
        cls._sync_directories(
            src_dir,
            dest_dir,
            src_host,
            dest_host,
            include_files,
            super().sync_selected,
        )

    @classmethod
    def transform_resources(
        cls, queue: str, server: str | None, provided_resources: Resources
    ) -> Resources:
        # default resources of the queue
        default_queue_resources = PBSQueue(queue, server).get_default_resources()
        # default hard-coded resources
        default_batch_resources = cls._get_default_server_resources()

        # fill in default parameters
        resources = Resources.merge_resources(
            provided_resources, default_queue_resources, default_batch_resources
        )
        if not resources.work_dir:
            raise QQError(
                "Work-dir is not set after filling in default attributes. This is a bug, please report it"
            )

        # sanity check input_dir
        if equals_normalized(resources.work_dir, "job_dir") or equals_normalized(
            resources.work_dir, "input_dir"
        ):
            # work-size should not be used with job_dir
            if (
                provided_resources.work_size
                or provided_resources.work_size_per_cpu
                or provided_resources.work_size_per_node
            ):
                logger.warning(
                    "Setting work-size is not supported for work-dir='job_dir' or 'input_dir'.\n"
                    "Job will run in the submission directory with unlimited capacity.\n"
                    "The work-size attribute will be ignored."
                )

            resources.work_dir = "input_dir"
            resources.work_size = None
            resources.work_size_per_cpu = None
            resources.work_size_per_node = None
            return resources

        # scratch in RAM (https://docs.metacentrum.cz/en/docs/computing/infrastructure/scratch-storages#scratch-in-ram)
        if equals_normalized(resources.work_dir, "scratch_shm"):
            # work-size should not be used with scratch_shm
            if (
                provided_resources.work_size
                or provided_resources.work_size_per_cpu
                or provided_resources.work_size_per_node
            ):
                logger.warning(
                    "Setting work-size is not supported for work-dir='scratch_shm'.\n"
                    "Size of the in-RAM scratch is specified using the --mem property.\n"
                    "The work-size attribute will be ignored."
                )

            resources.work_dir = "scratch_shm"
            resources.work_size = None
            resources.work_size_per_cpu = None
            resources.work_size_per_node = None
            return resources

        # if work-dir matches any of the "standard" scratches supported by PBS
        if match := next(
            (
                x
                for x in cls.SUPPORTED_SCRATCHES
                if equals_normalized(x, resources.work_dir)
            ),
            None,
        ):
            resources.work_dir = match
            return resources

        # unknown work-dir type
        raise QQError(
            f"Unknown working directory type specified: work-dir='{resources.work_dir}'. Supported types for {cls.env_name()} are: '{' '.join(cls.get_supported_work_dir_types())}'"
        )

    @classmethod
    def sort_jobs(cls, jobs: list[PBSJob]) -> None:
        # jobs with invalid ID get assigned an ID of 0 for sorting => they are sorted to the start
        # and therefore are displayed at the top in the qq jobs / qq stat output
        jobs.sort(key=lambda job: job.get_id_int() or 0)

    @classmethod
    def _get_scratch_dir(cls, job_id: str) -> Path:
        """
        Get the path to the scratch directory allocated by PBS.
        """
        scratch_dir = os.environ.get(CFG.env_vars.pbs_scratch_dir)
        if not scratch_dir:
            raise QQError(f"Scratch directory for job '{job_id}' is undefined")

        return Path(scratch_dir)

    @classmethod
    def _shared_guard(
        cls,
        input_dir: Path,
        res: Resources,
        env_vars: dict[str, str],
        server: str | None,
        remote_host: str | None,
    ) -> None:
        """
        Ensure correct handling of shared vs. local submission directories.

        If the job's input directory is on shared storage, adds the
        environment variable `SHARED_SUBMIT` to the list of env vars to propagate to the job.
        This environment variable is later used e.g. to select the appropriate data copying method.

        If the job is configured to use the submission directory as a working directory
        (`work-dir=input_dir` or 'job_dir') but that directory is not shared, a `QQError` is raised.

        If the job is to be submitted to a potentially non-local server,
        but the input directory is not shared, a `QQError` is raised.

        If the job is to be submitted on a remote host,
        but the input directory is not shared, a `QQError` is raised.

        Args:
            input_dir: Path to the input directory of the job.
            res: The job's resource configuration.
            env_vars: Dictionary of environment variables to propagate to the job.
            server: The target PBS server, or None if submitting to the default server.
            remote_host: Host from which the submission is performed, or None if sumitting from the current machine.

        Raises:
            QQError: If the job is set to run directly in the submission
                    directory while submission is from a non-shared filesystem.
            QQError: If the job is set to run on a non-default server while
                submission is from a non-shared filesystem.
        """
        if cls.is_shared(input_dir):
            env_vars[CFG.env_vars.shared_submit] = "true"
        elif not res.uses_scratch():
            # if job directory is used as working directory, it must always be shared
            raise QQError(
                "Job was requested to run directly in the submission directory (work-dir='job_dir' or 'input_dir'), but submission is done from a local filesystem"
            )
        elif server is not None:
            # if we are submitting to a different server
            raise QQError(
                f"Job was requested to be submitted to server '{server}' which is potentially non-local, but the submission is done from a local filesystem"
            )
        elif (
            remote_host is not None and socket.getfqdn(remote_host) != socket.getfqdn()
        ):
            # if we are submitting from a different host than the current one
            raise QQError(
                f"Job was requested to be submitted from host '{remote_host}', but the submission is done from a local filesystem"
            )

    @classmethod
    def _translate_submit(
        cls,
        res: Resources,
        queue: str,
        server: str | None,
        input_dir: Path,
        script: str,
        job_name: str,
        depend: list[Depend],
        env_vars: dict[str, str],
    ) -> str:
        """
        Generate the PBS submission command for a job.

        Args:
            res: The resources requested for the job.
            queue: The queue name to submit to.
            server: Optional name of the server to submit the job to.
            input_dir: The directory from which the job is being submitted.
            script: Path to the job script.
            job_name: Name of the job.
            depend: List of dependencies of the job.
            env_vars: Dictionary of environment variables to set.

        Returns:
            The fully constructed qsub command string.
        """
        command = f"qsub -N {shlex.quote(job_name)} {cls._translate_queue_server(queue, server)} {cls._translate_output_server(input_dir, job_name, server)} "

        # translate environment variables
        if env_vars:
            command += f"-v {cls._translate_env_vars(env_vars)} "

        # handle per-chunk resources, incl. workdir
        translated = cls._translate_per_chunk_resources(res)

        # handle properties
        if res.props:
            translated.extend([f"{k}={v}" for k, v in res.props.items()])

        if len(translated) > 0 and res.nnodes and res.nnodes > 1:
            # we only use the select syntax when multiple nodes are requested
            command += f"-l select={res.nnodes}:"
            join_char = ":"
        else:
            command += "-l "
            join_char = ","

        command += join_char.join(translated) + " "

        # handle walltime
        if res.walltime:
            command += f"-l walltime={res.walltime} "

        if res.nnodes and res.nnodes > 1:
            # 'place=scatter' causes each chunk to be placed on a different node
            command += "-l place=vscatter "

        # handle dependencies
        if converted_depend := cls._translate_dependencies(depend):
            command += f"-W depend={converted_depend} "

        # add script
        command += shlex.quote(str(input_dir / script))

        return command

    @classmethod
    def _translate_queue_server(cls, queue: str, server: str | None) -> str:
        """
        Build the PBS queue destination argument for qsub.

        Constructs the `-q` string from the queue name and optional server.
        If a server is specified, the destination is formatted as `-q queue@server`,
        otherwise only the queue name is used.

        Args:
            queue: The name of the target queue.
            server: The target PBS server, or None if submitting to the default server.

        Returns:
            The PBS queue destination argument, e.g. `-q queue@server` or `-q queue`.
        """
        if server:
            return f"-q {queue}@{server}"

        return f"-q {queue}"

    @classmethod
    def _translate_output_server(
        cls, input_dir: Path, job_name: str, server: str | None
    ) -> str:
        """
        Build the PBS output redirection arguments for qsub.

        Constructs the `-j eo -e` string pointing to the job's `.qqout` file.
        If a server is specified and has a configured output host, that host is
        prepended to the path as `host:path`. Otherwise, PBS will default to
        delivering the output file to the submitting host.

        Args:
            input_dir: Directory in which the output file will be placed.
            job_name: Name of the job, used to construct the output filename.
            server: The target PBS server, or None if submitting to the default server.

        Returns:
            The PBS output redirection arguments.
        """
        qq_output = str((input_dir / job_name).with_suffix(CFG.suffixes.qq_out))
        if server:
            if output_host := CFG.batch_servers_options.known_output_hosts.get(server):
                logger.debug(
                    f"Using output host '{output_host}' for server '{server}'."
                )
                return f"-j eo -e {shlex.quote(f'{output_host}:{qq_output}')}"

            logger.warning(
                f"No output host configured for server '{server}'. "
                "PBS will deliver qqout file to the submitting host (this desktop), "
                "which may fail if it is not accessible from the working node."
            )

        return f"-j eo -e {shlex.quote(qq_output)}"

    @classmethod
    def _translate_env_vars(cls, env_vars: dict[str, str]) -> str:
        """
        Convert a dictionary of environment variables into a formatted string.

        Args:
            env_vars: A mapping of environment variable names
                to their corresponding values.

        Returns:
            A comma-separated string of environment variable assignments,
                suitable for inclusion in the qsub command.
        """
        converted = []
        for key, value in env_vars.items():
            converted.append(f"\"{key}='{value}'\"")

        return ",".join(converted)

    @classmethod
    def _translate_per_chunk_resources(cls, res: Resources) -> list[str]:
        """
        Convert a Resources object into a list of per-node resource specifications.

        Each resource that can be divided by the number of nodes (nnodes) is split
        accordingly.

        Args:
            res: The resource specification for the job.

        Returns:
            A list of per-node resource strings suitable for inclusion
            in a PBS submission command.

        Raises:
            QQError: If sanity checks fail or required memory attributes are missing.
        """

        trans_res = []

        # sanity checking per-chunk resources
        if res.nnodes is None:
            raise QQError(
                "Attribute 'nnodes' should not be undefined. This is a bug, please report it"
            )
        if res.nnodes == 0:
            raise QQError("Attribute 'nnodes' cannot be 0")

        if res.ncpus and res.ncpus != 0 and res.ncpus % res.nnodes != 0:
            raise QQError(
                f"Attribute 'ncpus' ({res.ncpus}) must be divisible by 'nnodes' ({res.nnodes})"
            )
        if res.ngpus and res.ngpus != 0 and res.ngpus % res.nnodes != 0:
            raise QQError(
                f"Attribute 'ngpus' ({res.ngpus}) must be divisible by 'nnodes' ({res.nnodes})"
            )

        # translate per-chunk resources
        if res.ncpus:
            trans_res.append(f"ncpus={res.ncpus // res.nnodes}")
            # we need to specify the number of MPI processes so that mpirun uses the correct
            # number of sockets; this does not mean that the run script has to use one MPI
            # process per CPU core, this value can be overriden
            trans_res.append(f"mpiprocs={res.ncpus // res.nnodes}")
        elif res.ncpus_per_node:
            trans_res.append(f"ncpus={res.ncpus_per_node}")
            trans_res.append(f"mpiprocs={res.ncpus_per_node}")

        if res.mem:
            trans_res.append(f"mem={(res.mem // res.nnodes).to_str_exact()}")
        elif res.mem_per_node:
            trans_res.append(f"mem={res.mem_per_node.to_str_exact()}")
        elif res.mem_per_cpu:
            if res.ncpus:
                trans_res.append(
                    f"mem={(res.mem_per_cpu * res.ncpus // res.nnodes).to_str_exact()}"
                )
            elif res.ncpus_per_node:
                trans_res.append(
                    f"mem={(res.mem_per_cpu * res.ncpus_per_node).to_str_exact()}"
                )
            else:
                raise QQError(
                    "Attribute 'mem-per-cpu' requires attributes 'ncpus' or 'ncpus-per-node' to be defined"
                )
        else:
            # memory not set in any way
            raise QQError(
                "None of the attributes 'mem', 'mem-per-node', or 'mem-per-cpu' is defined"
            )

        if res.ngpus:
            trans_res.append(f"ngpus={res.ngpus // res.nnodes}")
        elif res.ngpus_per_node:
            trans_res.append(f"ngpus={res.ngpus_per_node}")

        # translate work-dir
        if workdir := cls._translate_work_dir(res):
            trans_res.append(workdir)

        return trans_res

    @classmethod
    def _translate_work_dir(cls, res: Resources) -> str | None:
        """
        Translate the working directory and its requested size into a PBS resource string.

        Args:
            res: The resources requested for the job.

        Returns:
            Resource string specifying the working directory, or None if input_dir is used.
        """
        assert res.nnodes is not None

        if res.work_dir == "job_dir" or res.work_dir == "input_dir":
            return None

        if res.work_dir == "scratch_shm":
            return f"{res.work_dir}=true"

        if res.work_size:
            return f"{res.work_dir}={(res.work_size // res.nnodes).to_str_exact()}"
        if res.work_size_per_node:
            return f"{res.work_dir}={res.work_size_per_node.to_str_exact()}"
        if res.work_size_per_cpu:
            if res.ncpus:
                return f"{res.work_dir}={(res.work_size_per_cpu * res.ncpus // res.nnodes).to_str_exact()}"
            if res.ncpus_per_node:
                return f"{res.work_dir}={(res.work_size_per_cpu * res.ncpus_per_node).to_str_exact()}"

            raise QQError(
                "Attribute 'work-size-per-cpu' requires attributes 'ncpus' or 'ncpus-per-node' to be defined"
            )

        raise QQError(
            "None of the attributes 'work-size', 'work-size-per-node', or 'work-size-per-cpu' is defined"
        )

    @classmethod
    def _translate_dependencies(cls, depend: list[Depend]) -> str | None:
        """
        Convert a list of `Depend` objects into a PBS-compatible dependency string.

        Args:
            depend: List of dependency objects to translate.

        Returns:
            PBS-style dependency string (e.g., "after:12345,afterok:1:2:3"),
            or None if the input list is empty.
        """
        if not depend:
            return None

        return ",".join(Depend.to_str(x).replace("=", ":") for x in depend)

    @classmethod
    def _collect_ams_env_vars(cls) -> dict[str, str]:
        """
        Collect environment variables for Infinity AMS.
        This allows importing Infinity AMS modules in qq jobs.

        Returns:
            Dictionary of AMS environment variables and their values.
        """
        ams_vars = {
            key: value
            for key, value in os.environ.items()
            if key
            in {
                "AMS_ACTIVE_MODULES",
                "AMS_SITE",
                "AMS_SITE_SUPPORT",
                "AMS_EXIT_CODE",
                "AMS_USER_CONFIG_DIR",
                "AMS_GROUPNS",
                "AMS_BUNDLE_NAME",
                "AMS_HOST_GROUP",
                "AMS_ROOT",
                "AMS_ROOT_V9",
                "AMS_BUNDLE_PATH",
            }
        }
        logger.debug(f"AMS vars: {ams_vars}")

        return ams_vars

    @classmethod
    def _modify_ams_env_vars(cls, env_vars: dict[str, str], server: str) -> None:
        """
        Modify environment variables for Infinity AMS if the job is submitted to a different server.
        """
        # bleh, seriously can't wait to get rid of having to support AMS...
        # this is so needlessly complicated

        ams_site_converter = {
            "robox-pro.ceitec.muni.cz": "robox",
            "sokar-pbs.ncbr.muni.cz": "sokar",
            "pbs-m1.metacentrum.cz": "metavo24",
        }

        if server not in ams_site_converter:
            logger.warning(
                f"Server '{server}' is not supported by the qq-AMS translation layer. The job will not have access to AMS modules. Please report this issue."
            )
            return

        if "AMS_SITE" in env_vars:
            env_vars["AMS_SITE"] = ams_site_converter[server]

        ams_site_support_converter = {
            "robox-pro.ceitec.muni.cz": "linuxsupport@ics.muni.cz",
            "sokar-pbs.ncbr.muni.cz": "support@lcc.ncbr.muni.cz",
            "pbs-m1.metacentrum.cz": "support@lcc.ncbr.muni.cz",
        }

        if "AMS_SITE_SUPPORT" in env_vars:
            env_vars["AMS_SITE_SUPPORT"] = ams_site_support_converter[server]

        ams_groupns_converter = {
            "robox-pro.ceitec.muni.cz": "uvt",
            "sokar-pbs.ncbr.muni.cz": "ncbr",
            "pbs-m1.metacentrum.cz": "ics",
        }

        if "AMS_GROUPNS" in env_vars:
            env_vars["AMS_GROUPNS"] = ams_groupns_converter[server]

    @classmethod
    def _get_default_server_resources(cls) -> Resources:
        """
        Return a Resources object representing the default resources for a batch job.

        Returns:
            Default batch job resources with predefined settings.
        """
        return Resources(
            nnodes=1,
            ncpus=1,
            mem_per_cpu="1gb",
            work_dir="scratch_local",
            work_size_per_cpu="1gb",
            walltime="1d",
        )

    @classmethod
    def _translate_kill_force(cls, job_id: str) -> str:
        """
        Generate the PBS force kill command for a job.

        Args:
            job_id: The ID of the job to kill.

        Returns:
            The qdel command with force flag.
        """
        return f"qdel -W force {job_id}"

    @classmethod
    def _translate_kill(cls, job_id: str) -> str:
        """
        Generate the standard PBS kill command for a job.

        Args:
            job_id: The ID of the job to kill.

        Returns:
            The qdel command without force flag.
        """
        return f"qdel {job_id}"

    def _move_local_files(
        files: list[Path], moved_files: list[Path], done: list[Path]
    ) -> None:
        """
        Move files on a locally accessible filesystem, recording each source once it has been moved.

        Args:
            files: Files to move.
            moved_files: Destinations, one per file in `files`.
            done: Filled with the sources that were moved successfully,
                so that the caller can resume after a failure.

        Raises:
            OSError: If any move fails. Files moved before the failure stay moved.
        """
        for src, dst in zip(files, moved_files):
            shutil.move(str(src), str(dst))
            done.append(src)

    @classmethod
    def _with_shared_fallback[T](
        cls,
        shared_op: Callable[[], T],
        remote_op: Callable[[], T],
        disable_shared: Callable[[], None],
        description: str,
        fallback: str,
    ) -> T:
        """
        Run an operation on shared storage and fall back to a remote operation if it fails.

        Args:
            shared_op: Operation performed directly on shared storage.
            remote_op: Operation performed through the remote host. Called only if `shared_op` fails.
            disable_shared: Called after `shared_op` fails, before `remote_op` is attempted.
            description: What the operation does, used in the warning (e.g. "read file 'x'").
            fallback: What the fallback does, used in the warning (e.g. "reading on 'host'").

        Returns:
            Result of `shared_op`, or of `remote_op` if `shared_op` failed.

        Raises:
            QQError: If `remote_op` fails. Any other exception raised by `remote_op` is propagated as well.
        """
        try:
            return shared_op()
        except Exception as e:
            logger.warning(
                f"Could not {description} on shared storage: {e}. Falling back to {fallback}."
            )
            disable_shared()
            return remote_op()

    @classmethod
    def _sync_directories(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        files: list[Path] | None,
        sync_function: Callable[
            [Path, Path, str | None, str | None, list[Path] | None], None
        ],
    ) -> None:
        """
        Synchronize directories either locally or across remote hosts, depending on the environment and setup.

        Args:
            src_dir: Source directory to sync from.
            dest_dir: Destination directory to sync to.
            src_host: Hostname of the source machine if remote; None if local.
            dest_host: Hostname of the destination machine if remote; None if local.
            files: Optional list of file paths to include or exclude, depending on `sync_function`.
            sync_function: Function to perform the actual synchronization.

        Raises:
            QQError: If both source and destination hosts are remote and cannot be
                accessed simultaneously, or if syncing fails internally.
        """
        if cls._using_shared_storage():
            # input_dir is on shared storage -> we can copy files from/to it without connecting to the remote host
            logger.debug("Syncing directories on local and shared filesystem.")
            cls._with_shared_fallback(
                partial(sync_function, src_dir, dest_dir, None, None, files),
                partial(
                    cls._sync_remote_directories,
                    src_dir,
                    dest_dir,
                    src_host,
                    dest_host,
                    files,
                    sync_function,
                ),
                cls._disable_shared_storage,
                "sync directories",
                "remote synchronization",
            )
        else:
            # input_dir is not on shared storage
            logger.debug("Syncing directories on local filesystems.")
            cls._sync_remote_directories(
                src_dir, dest_dir, src_host, dest_host, files, sync_function
            )

    @classmethod
    def _sync_remote_directories(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        files: list[Path] | None,
        sync_function: Callable[
            [Path, Path, str | None, str | None, list[Path] | None], None
        ],
    ) -> None:
        """
        Synchronize directories between remote hosts using the provided sync function.

        Raises:
            QQError: If the source and destination hosts are both remote.
        """
        # convert local hosts to none
        local_hostname = socket.getfqdn()
        src = None if src_host == local_hostname else src_host
        dest = None if dest_host == local_hostname else dest_host

        if src is None or dest is None:
            sync_function(src_dir, dest_dir, src, dest, files)
        else:
            raise QQError(
                f"The source '{src_host}' and destination '{dest_host}' cannot both be remote"
            )

    @classmethod
    def _get_batch_jobs_using_command(
        cls,
        command: str,
        include_completed: bool,
        include_top_level_array: bool,
        ignore_exit_code: bool,
    ) -> list[PBSJob]:
        """
        Execute a shell command to retrieve information about PBS jobs and parse it.

        Args:
            command: The shell command to execute, typically a PBS query command.
            include_completed: Include both completed and uncompleted jobs.
                If `False`, completed jobs are filtered out from the output.
            include_top_level_array: Include top-level array jobs in the output.
                If `False`, top-level array jobs are filtered out from the output.
            ignore_exit_code: Ignore the exit code of the command.
                If `False`, the command must return a zero exit code.

        Returns:
            A list of `PBSJob` instances corresponding to the jobs
            returned by the command.

        Raises:
            QQError: If the command fails (non-zero return code) or if the output
                    cannot be parsed into valid job information.
        """
        result = subprocess.run(
            # -oL (line-buffer stdout), -eL (line-buffer stderr)
            # necessary for stdout and stderr merging
            ["stdbuf", "-oL", "-eL", "bash"],
            input=command,
            text=True,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            errors="replace",
        )

        if not ignore_exit_code and result.returncode != 0:
            raise QQError(
                # standard error is written to stdout
                f"Could not retrieve information about jobs: {result.stdout.strip()}"
            )

        jobs = []
        for data, job_id in parse_multi_pbs_dump_to_dictionaries(
            result.stdout.strip(), "Job Id"
        ):
            job = PBSJob.from_dict(job_id, data)

            if not include_top_level_array and job.is_array_job():
                continue

            # unless all jobs are to be shown, filter out completed jobs
            # this is necessary because the output from PBS will always contain
            # completed job tasks from array jobs that are uncompleted
            # we do not want qq to show them
            if not include_completed and job.is_completed():
                continue

            jobs.append(job)

        return jobs

    @classmethod
    def _using_shared_storage(cls) -> bool:
        """Return whether we are working on shared storage."""
        return (
            # if an operation with shared storage already failed, return False
            not cls._shared_storage_failed
            and os.environ.get(CFG.env_vars.shared_submit) is not None
        )

    @classmethod
    def _disable_shared_storage(cls) -> None:
        """Stop using shared storage for the rest of this process after a failed operation."""
        cls._shared_storage_failed = True
