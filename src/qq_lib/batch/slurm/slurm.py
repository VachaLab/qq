# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING
lazy import os
lazy import shlex
lazy import shutil
lazy import subprocess
lazy from concurrent.futures import ThreadPoolExecutor, as_completed

from qq_lib.batch.interface import BatchInterface
from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.pbs.pbs import PBS
lazy from qq_lib.core.common import run_with_timeout
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.properties.depend import Depend
lazy from qq_lib.properties.resources import Resources
lazy from qq_lib.properties.states import BatchState

from .job import SlurmJob
from .node import SlurmNode
from .queue import SlurmQueue
lazy from .common import (
    SACCT_FIELDS,
    default_resources_from_dict,
    parse_slurm_dump_to_dictionary,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from qq_lib.properties.path_pattern import PathPattern

logger = get_logger(__name__)


class Slurm(BatchInterface[SlurmJob, SlurmQueue, SlurmNode]):
    """
    Implementation of BatchInterface for Slurm batch system.
    """

    @classmethod
    def env_name(cls) -> str:
        return "Slurm"

    @classmethod
    def is_available(cls) -> bool:
        return (
            shutil.which("sbatch") is not None
            and shutil.which("it4ifree") is None
            and shutil.which("lumi-allocations") is None
        )

    @classmethod
    def get_job_id(cls) -> str | None:
        return os.environ.get("SLURM_JOB_ID")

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
        # server is unused
        if server:
            logger.warning("The 'server' option is ignored for Slurm.")

        input_dir = script.parent
        logger.debug(f"Job submission: input directory is '{input_dir!s}'.")

        # intentionally using PBS
        PBS._shared_guard(input_dir, res, env_vars, server, remote_host)

        command = cls._translate_submit(
            res, queue, script.parent, str(script), job_name, depend, env_vars, account
        )

        try:
            if not remote_host:
                logger.debug(f"Submitting job using '{command}'.")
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

        return result.stdout.split()[-1]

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
    def get_batch_job(cls, job_id: str) -> SlurmJob:
        return SlurmJob(job_id)

    @classmethod
    def get_batch_jobs_from_ids(cls, job_ids: list[str]) -> list[SlurmJob]:
        command = f"sacct --allocations --noheader --parsable2 -j {','.join(job_ids)} --format={SACCT_FIELDS}"
        logger.debug(command)

        # sacct ignores IDs of nonexistent jobs - it will just not print any output for them
        sacct_jobs = cls._get_batch_jobs_using_sacct_command(command)
        sacct_jobs_dict = {
            job.get_id(): job
            for job in sacct_jobs
            # filter out pending (queued) jobs - we want to use scontrol for them
            if job.get_state() not in {BatchState.QUEUED, BatchState.HELD}
        }

        # get information about the remaining jobs using scontrol
        scontrol_jobs = cls._get_jobs_in_parallel(
            [id for id in job_ids if id not in sacct_jobs_dict]
        )
        scontrol_jobs_dict = {job.get_id(): job for job in scontrol_jobs}

        # merge all jobs but maintain their original order
        all_jobs = []
        for id in job_ids:
            if (job := sacct_jobs_dict.get(id)) or (job := scontrol_jobs_dict.get(id)):
                all_jobs.append(job)

        return all_jobs

    @classmethod
    def get_unfinished_batch_jobs(
        cls, user: str, server: str | None = None
    ) -> list[SlurmJob]:
        # server unused
        _ = server

        # get running jobs from sacct (faster than using squeue and scontrol)
        command = f"sacct -u {user} --state RUNNING --allocations --noheader --parsable2 --array --format={SACCT_FIELDS}"
        logger.debug(command)

        sacct_jobs = cls._get_batch_jobs_using_sacct_command(command)

        # get pending jobs using squeue
        command = f'squeue -u {user} --array -t PENDING -h -o "%i"'
        logger.debug(command)

        squeue_jobs = cls._get_batch_jobs_using_squeue_command(command)

        # filter out duplicate jobs
        merged = {job.get_id(): job for job in sacct_jobs + squeue_jobs}
        return list(merged.values())

    @classmethod
    def get_batch_jobs(cls, user: str, server: str | None = None) -> list[SlurmJob]:
        # server unused
        _ = server

        # get all jobs, except pending for which full information is not available using sacct
        command = f"sacct -u {user} --allocations --noheader --parsable2 --array --format={SACCT_FIELDS}"
        logger.debug(command)

        sacct_jobs = cls._get_batch_jobs_using_sacct_command(command)

        # get pending jobs using squeue
        command = f'squeue -u {user} --array -t PENDING -h -o "%i"'
        logger.debug(command)

        squeue_jobs = cls._get_batch_jobs_using_squeue_command(command)

        # filter out duplicate jobs
        merged = {job.get_id(): job for job in sacct_jobs + squeue_jobs}
        return list(merged.values())

    @classmethod
    def get_all_unfinished_batch_jobs(cls, server: str | None = None) -> list[SlurmJob]:
        # server unused
        _ = server

        # get running jobs using sacct (faster than using squeue and scontrol)
        command = f"sacct --state RUNNING --allusers --allocations --noheader --parsable2 --array --format={SACCT_FIELDS}"
        logger.debug(command)

        sacct_jobs = cls._get_batch_jobs_using_sacct_command(command)

        # get pending jobs using squeue
        command = 'squeue --array -t PENDING -h -o "%i"'
        logger.debug(command)

        squeue_jobs = cls._get_batch_jobs_using_squeue_command(command)

        # filter out duplicate jobs
        merged = {job.get_id(): job for job in sacct_jobs + squeue_jobs}
        return list(merged.values())

    @classmethod
    def get_all_batch_jobs(cls, server: str | None = None) -> list[SlurmJob]:
        # server unused
        _ = server

        # get all jobs, except pending which are not available from sacct
        command = f"sacct --allusers --allocations --noheader --parsable2 --array --format={SACCT_FIELDS}"
        logger.debug(command)

        sacct_jobs = cls._get_batch_jobs_using_sacct_command(command)

        # get pending jobs using squeue
        command = 'squeue --array -t PENDING -h -o "%i"'
        logger.debug(command)

        squeue_jobs = cls._get_batch_jobs_using_squeue_command(command)

        # filter out duplicate jobs
        merged = {job.get_id(): job for job in sacct_jobs + squeue_jobs}
        return list(merged.values())

    @classmethod
    def get_queues(cls, server: str | None = None) -> list[SlurmQueue]:
        # server unused
        _ = server

        command = "scontrol show partition -o"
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
        for line in result.stdout.splitlines():
            info = parse_slurm_dump_to_dictionary(line)
            queues.append(SlurmQueue.from_dict(info["PartitionName"], info))

        return queues

    @classmethod
    def get_nodes(cls, server: str | None = None) -> list[SlurmNode]:
        # server unused
        _ = server

        command = "scontrol show node -o"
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

        nodes = []
        for line in result.stdout.splitlines():
            info = parse_slurm_dump_to_dictionary(line)
            nodes.append(SlurmNode.from_dict(info["NodeName"], info))

        return nodes

    @classmethod
    def is_valid_dependency(cls, job_id: str) -> bool:
        # only slurmctld's view matters here; sacct would also report
        # jobs that slurmctld has already purged and sbatch would reject
        command = f"scontrol show job {job_id} -o"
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
            logger.debug(
                f"Job '{job_id}' is not known to slurmctld and is not a valid dependency: {result.stderr.strip()}"
            )
            return False

        return True

    @classmethod
    def read_remote_file(cls, host: str, file: Path) -> str:
        return PBS.read_remote_file(host, file)

    @classmethod
    def write_remote_file(cls, host: str, file: Path, content: str) -> None:
        PBS.write_remote_file(host, file, content)

    @classmethod
    def make_remote_dir(cls, host: str, directory: Path) -> None:
        PBS.make_remote_dir(host, directory)

    @classmethod
    def list_remote_dir(cls, host: str, directory: Path) -> list[Path]:
        return PBS.list_remote_dir(host, directory)

    @classmethod
    def expand_patterns(
        cls, host: str | None, patterns: Iterable[PathPattern]
    ) -> list[Path]:
        return PBS.expand_patterns(host, patterns)

    @classmethod
    def delete_remote_dir(cls, host: str, directory: Path) -> None:
        PBS.delete_remote_dir(host, directory)

    @classmethod
    def move_remote_files(
        cls, host: str, files: list[Path], moved_files: list[Path]
    ) -> None:
        PBS.move_remote_files(host, files, moved_files)

    @classmethod
    def sync_with_exclusions(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        exclude_files: list[Path] | None = None,
    ) -> None:
        PBS.sync_with_exclusions(src_dir, dest_dir, src_host, dest_host, exclude_files)

    @classmethod
    def sync_selected(
        cls,
        src_dir: Path,
        dest_dir: Path,
        src_host: str | None,
        dest_host: str | None,
        include_files: list[Path] | None = None,
    ) -> None:
        PBS.sync_selected(src_dir, dest_dir, src_host, dest_host, include_files)

    @classmethod
    def sort_jobs(cls, jobs: list[SlurmJob]) -> None:
        jobs.sort(key=lambda job: job.get_ids_for_sorting())

    @classmethod
    def jobs_presenter_columns_to_show(cls) -> set[str]:
        return {
            "S",
            "Job ID",
            "User",
            "Job Name",
            "Queue",
            "NCPUs",
            "NGPUs",
            "NNodes",
            "Times",
            "Node",
            "Exit",
        }

    @classmethod
    def _translate_kill(cls, job_id: str) -> str:
        """
        Generate the Slurm kill command for a job using SIGTERM.

        Args:
            job_id: The ID of the job to kill.

        Returns:
            The scancel command sending SIGTERM.
        """
        return f"scancel {job_id}"

    @classmethod
    def _translate_kill_force(cls, job_id: str) -> str:
        """
        Generate the Slurm kill command for a job using SIGKILL.

        Args:
            job_id: The ID of the job to kill.

        Returns:
            The scancel command sending SIGKILL.
        """
        # without --full, the signal only reaches the job steps, not the batch script
        return f"scancel --signal=KILL --full {job_id}"

    @classmethod
    def _translate_submit(
        cls,
        res: Resources,
        queue: str,
        input_dir: Path,
        script: str,
        job_name: str,
        depend: list[Depend],
        env_vars: dict[str, str],
        account: str | None,
    ) -> str:
        """
        Generate the Slurm submission command for a job.

        Args:
            res: The resources requested for the job.
            queue: The queue name to submit to.
            input_dir: The directory from which the job is being submitted.
            script: Path to the job script.
            job_name: Name of the job.
            depend: List of dependencies of the job.
            env_vars: Dictionary of environment variables and their values to propagate to the job's environment.
            account: Optional name of the account to use for the job.

        Returns:
            The fully constructed sbatch command string.
        """
        qq_output = str((input_dir / job_name).with_suffix(CFG.suffixes.qq_out))
        command = f"sbatch -J {shlex.quote(job_name)} -p {queue} -e {shlex.quote(qq_output)} -o {shlex.quote(qq_output)} "

        if account:
            command += f"--account {account} "

        # sbatch splits the values given in --export at commas, so the variables
        # are instead set for sbatch itself and exported with the rest of its environment
        if env_vars:
            command = f"env {cls._translate_env_vars(env_vars)} {command}"
        command += "--export ALL "

        # handle number of nodes
        command += f"--nodes {res.nnodes} "

        # handle per-chunk resources
        translated = cls._translate_per_chunk_resources(res)
        command += " ".join(translated) + " "

        # handle properties
        if res.props:
            constraints = []
            for k, v in res.props.items():
                if v != "true":
                    raise QQError(
                        f"Slurm only supports properties with a value of 'true', not '{k}={v}'"
                    )
                constraints.append(k)

            command += f'--constraint="{"&".join(constraints)}" '

        # handle walltime
        if res.walltime:
            command += f"--time={res.walltime} "

        # handle dependencies
        if converted_depend := cls._translate_dependencies(depend):
            command += f"--dependency={converted_depend} "

        # set input directory for the job
        command += f"--chdir={shlex.quote(str(input_dir))} "

        # add script
        command += shlex.quote(str(input_dir / script))

        return command

    @classmethod
    def _translate_env_vars(cls, env_vars: dict[str, str]) -> str:
        """
        Convert a dictionary of environment variables into assignments for `env`.

        The variables are set in the environment of sbatch itself and passed to
        the job by `--export ALL`. They are not listed in `--export`, because
        sbatch splits that list at every comma, including commas inside values.

        Args:
            env_vars: A mapping of environment variable names
                to their corresponding values.

        Returns:
            A space-separated string of shell-quoted `KEY=value` assignments,
                suitable for placing after `env` in front of the sbatch command.
        """
        return " ".join(
            f"{key}={shlex.quote(value)}" for key, value in env_vars.items()
        )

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
            in the sbatch command.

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
            # we set MPI ranks and OpenMP threads here, but these can be overriden
            # in the body of the script
            # this setup is here only to allow for better accounting by Slurm
            trans_res.append("--ntasks-per-node=1")
            trans_res.append(f"--cpus-per-task={res.ncpus // res.nnodes}")
        elif res.ncpus_per_node:
            trans_res.append("--ntasks-per-node=1")
            trans_res.append(f"--cpus-per-task={res.ncpus_per_node}")

        if res.mem:
            trans_res.append(f"--mem={(res.mem // res.nnodes).to_str_exact_slurm()}")
        elif res.mem_per_node:
            trans_res.append(f"--mem={res.mem_per_node.to_str_exact_slurm()}")
        elif res.mem_per_cpu:
            trans_res.append(f"--mem-per-cpu={res.mem_per_cpu.to_str_exact_slurm()}")
        else:
            # memory not set in any way
            raise QQError(
                "None of the attributes 'mem', 'mem-per-node', or 'mem-per-cpu' is defined"
            )

        if res.ngpus:
            trans_res.append(f"--gpus-per-node={res.ngpus // res.nnodes}")
        elif res.ngpus_per_node:
            trans_res.append(f"--gpus-per-node={res.ngpus_per_node}")

        return trans_res

    @classmethod
    def _translate_dependencies(cls, depend: list[Depend]) -> str | None:
        """
        Convert a list of `Depend` objects into a Slurm-compatible dependency string.

        Args:
            depend: List of dependency objects to translate.

        Returns:
            Slurm-style dependency string (e.g., "after:12345,afterok:1:2:3"),
            or None if the input list is empty.
        """
        if not depend:
            return None

        return ",".join(Depend.to_str(x).replace("=", ":") for x in depend)

    @classmethod
    def _get_default_server_resources(cls) -> Resources:
        """
        Return a Resources object representing the default resources for a batch job.

        Returns:
            Default batch job resources obtained from `slurm.conf`.
        """
        command = "scontrol show config"

        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            logger.debug("Could not get server resources. Using the defaults of qq.")
            return cls._get_default_resources()

        info = parse_slurm_dump_to_dictionary(result.stdout, "\n")
        server_resources = default_resources_from_dict(info)

        return Resources.merge_resources(server_resources, cls._get_default_resources())

    @classmethod
    def _get_default_resources(cls) -> Resources:
        """
        Return a Resources object representing the default, hard-coded resources for a batch job.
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
    def _get_batch_jobs_using_sacct_command(cls, command: str) -> list[SlurmJob]:
        """
        Execute `sacct` to retrieve information about Slurm jobs and parse it.

        Args:
            command: A Slurm command to get the relevant jobs.

        Returns:
            A list of `SlurmJob` instances corresponding to the jobs
            returned by the command.

        Raises:
            QQError: If the command fails (non-zero return code) or if the output
                    cannot be parsed into valid job information.
        """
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
                f"Could not retrieve information about jobs: {result.stderr.strip()}"
            )

        jobs = []
        for sacct_string in result.stdout.split("\n"):
            if sacct_string.strip() == "":
                continue

            jobs.append(SlurmJob.from_sacct_string(sacct_string))

        return jobs

    @classmethod
    def _get_batch_jobs_using_squeue_command(cls, command: str) -> list[SlurmJob]:
        """
        Execute `squeue` and `scontrol show job` to retrieve information about Slurm jobs.

        Multiple `scontrol` commands are executed in parallel
        to increase the speed of collecting the information about jobs.

        Note that the jobs are returned in an arbitrary order.

        Args:
            command: A Slurm command to get the relevant job IDs.

        Returns:
            A list of `SlurmJob` instances corresponding to the jobs
            returned by the command.

        Raises:
            QQError: If the command fails (non-zero return code) or if the output
                    cannot be parsed into valid job information.
        """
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
                f"Could not retrieve information about jobs: {result.stderr.strip()}"
            )

        ids = [line.strip() for line in result.stdout.split("\n") if line.strip()]

        return Slurm._get_jobs_in_parallel(ids)

    @classmethod
    def _get_jobs_in_parallel(cls, job_ids: list[str]) -> list[SlurmJob]:
        """
        Constructs Slurm jobs in parallel.

        Args:
            job_ids: A list of job IDs to collect.

        Returns:
            A list of SlurmJob objects.
        """

        def get_job(job_id: str) -> SlurmJob:
            return SlurmJob(job_id)

        jobs: list[SlurmJob] = []

        with ThreadPoolExecutor(
            max_workers=CFG.slurm_options.jobs_scontrol_nthreads
        ) as executor:
            future_to_id = {executor.submit(get_job, id): id for id in job_ids}

            for future in as_completed(future_to_id):
                try:
                    jobs.append(future.result())
                except Exception as e:
                    id = future_to_id[future]
                    raise QQError(f"Failed to load job {id}: {e}") from e

        return jobs
