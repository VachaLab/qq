# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING, ClassVar, Self
lazy import re
lazy import subprocess
lazy from datetime import datetime, timedelta
lazy from pathlib import Path

lazy import yaml

from qq_lib.batch.interface.job import BatchJobInterface
from qq_lib.core.logger import get_logger
from qq_lib.properties.states import BatchState
lazy from qq_lib.core.common import dhhmmss_to_duration, load_yaml_dumper
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.properties.size import Size

lazy from .common import SACCT_FIELDS, SACCT_STEP_FIELDS, parse_slurm_dump_to_dictionary

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = get_logger(__name__)


class SlurmJob(BatchJobInterface):
    """
    Implementation of BatchJobInterface for Slurm.
    Stores metadata for a single Slurm job.
    """

    # converts from Slurm state names to qq BatchStates
    # (Slurm reports some job flags instead of the base state, e.g. COMPLETING or CONFIGURING)
    _STATE_CONVERTER: ClassVar[dict[str, BatchState]] = {
        "BOOT_FAIL": BatchState.FAILED,
        "CANCELLED": BatchState.FAILED,
        "COMPLETED": BatchState.FINISHED,
        "COMPLETING": BatchState.EXITING,
        "CONFIGURING": BatchState.RUNNING,
        "DEADLINE": BatchState.FAILED,
        "FAILED": BatchState.FAILED,
        "NODE_FAIL": BatchState.FAILED,
        "OUT_OF_MEMORY": BatchState.FAILED,
        "PENDING": BatchState.QUEUED,
        # PREEMPTED is a terminal state; suspended jobs are reported as SUSPENDED
        "PREEMPTED": BatchState.FAILED,
        "REQUEUED": BatchState.QUEUED,
        "REQUEUE_FED": BatchState.QUEUED,
        "REQUEUE_HOLD": BatchState.HELD,
        "RESIZING": BatchState.RUNNING,
        "RESV_DEL_HOLD": BatchState.HELD,
        "RUNNING": BatchState.RUNNING,
        "SIGNALING": BatchState.RUNNING,
        "SPECIAL_EXIT": BatchState.FAILED,
        "STAGE_OUT": BatchState.EXITING,
        "STOPPED": BatchState.SUSPENDED,
        "SUSPENDED": BatchState.SUSPENDED,
        "TIMEOUT": BatchState.FAILED,
    }

    def __init__(self, job_id: str):
        """Query the batch system for information about the job with the specified ID."""
        self._job_id = job_id
        self._info: dict[str, str] = {}
        self._unreachable: bool = False

        self.update()

    def is_empty(self) -> bool:
        return not self._info

    def is_unreachable(self) -> bool:
        return self._unreachable

    def get_id(self) -> str:
        return self._job_id

    def get_account(self) -> str | None:
        return self._info.get("Account")

    def update(self) -> None:
        # first try `scontrol`
        command = f"scontrol show job {self._job_id} -o"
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
                f"scontrol failed for job '{self._job_id}' ({result.stderr.strip()}); trying sacct"
            )
        else:
            self._info: dict[str, str] = parse_slurm_dump_to_dictionary(result.stdout)
            self._unreachable = False
            return

        # if `scontrol` fails, try `sacct`
        command = f"sacct --allocations --noheader --parsable2 -j {self._job_id} --format={SACCT_FIELDS} "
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
            # if sacct fails, information is empty
            logger.debug(
                f"both scontrol and sacct failed: no information about job '{self._job_id}' is available: {result.stderr.strip()}"
            )
            self._info: dict[str, str] = {}
            # sacct prints nothing and exits with zero for jobs it does not know,
            # so a failure means that the batch system could not be asked
            self._unreachable = True
        elif not (lines := result.stdout.strip().splitlines()):
            # sacct prints nothing and exits with zero for jobs it does not know
            logger.debug(
                f"both scontrol and sacct have no information about job '{self._job_id}'"
            )
            self._info: dict[str, str] = {}
            self._unreachable = False
        else:
            # sacct prints one line per component for heterogeneous and array jobs
            job: SlurmJob = SlurmJob.from_sacct_string(lines[0])
            self._info: dict[str, str] = job._info
            self._unreachable = False

    def get_state(self) -> BatchState:
        if not (raw_state := self._info.get("JobState")):
            return BatchState.UNKNOWN

        converted_state = SlurmJob._STATE_CONVERTER.get(raw_state) or BatchState.UNKNOWN

        # if the job is queued due to depending on another job or due to a user/admin hold,
        # it should be considered "held"
        if (
            converted_state == BatchState.QUEUED
            and (comment := self.get_comment())
            and ("Dependency" in comment or "JobHeld" in comment)
        ):
            return BatchState.HELD

        return converted_state

    def get_comment(self) -> str | None:
        if (reason := self._info.get("Reason")) and reason != "None":
            return f"Reason: {reason}"

        return None

    def get_estimated(self) -> tuple[datetime, str] | None:
        # use "StartTime" as an estimate
        if not (time := self.get_start_time()) or time == "None":
            return None

        if not (node_list := self._info.get("SchedNodeList")) or "None" in node_list:
            return None

        return (time, node_list)

    def get_main_node(self) -> str | None:
        if main_node := self._get_nodes_property("BatchHost"):
            return main_node

        # if BatchHost does not exist, use the first node from NodeList
        if nodes := self.get_nodes():
            return nodes[0]

        return None

    def get_nodes(self) -> list[str] | None:
        if node_list := self._get_nodes_property("NodeList"):
            return SlurmJob._expand_node_list(node_list)

        return None

    def get_short_nodes(self) -> list[str] | None:
        # treat all nodes a single node, without expanding
        # this assumes that get_short_nodes is only used in qq jobs and qq stat
        if node_list := self._get_nodes_property("NodeList"):
            return [node_list]

        return None

    def get_name(self) -> str | None:
        if not (name := self._info.get("JobName")):
            logger.debug(f"Could not get job name for '{self._job_id}'.")
            return None

        return name

    def get_n_cpus(self) -> int | None:
        min_cpus = (
            self._get_int_property("MinCPUsNode", "the minimum number of CPUs per node")
            or 0
        ) * (self.get_n_nodes() or 0)

        if not (cpus := self._get_int_property("NumCPUs", "the number of CPUs")):
            return None

        return max(min_cpus, cpus)

    def get_n_gpus(self) -> int | None:
        tres = self._get_tres()
        for item in tres.split(","):
            if item.startswith(("gpu", "gres/gpu")):
                try:
                    return int(item.split("=")[1])
                except ValueError as e:
                    logger.warning(
                        f"Could not parse the number of GPUs from '{item}': {e}."
                    )
                    return None

        return None

    def get_n_nodes(self) -> int | None:
        return self._get_int_property("NumNodes", "the number of nodes")

    def get_mem(self) -> Size | None:
        tres = self._get_tres()
        for item in tres.split(","):
            if item.startswith("mem="):
                try:
                    return Size.from_string(item.split("=", 1)[1])
                except Exception as e:
                    logger.warning(f"Could not parse memory for '{self._job_id}': {e}.")
                    return None

        logger.debug(f"Memory not available for '{self._job_id}'.")
        return None

    def get_start_time(self) -> datetime | None:
        return self._get_datetime_property("StartTime", "the job start time")

    def get_submission_time(self) -> datetime | None:
        return self._get_datetime_property("SubmitTime", "the job submission time")

    def get_completion_time(self) -> datetime | None:
        # the property EndTime is available for running jobs as well (estimated completion time)
        # but that should not matter for our purposes
        return self._get_datetime_property("EndTime", "the job completion time")

    def get_modification_time(self) -> datetime | None:
        # assuming this is only used for completed jobs
        return self.get_completion_time() or self.get_submission_time()

    def get_user(self) -> str | None:
        if not (user := self._info.get("UserId")):
            logger.debug(f"Could not get user for '{self._job_id}'.")
            return None

        return user.split("(")[0]

    def get_walltime(self) -> timedelta | None:
        if not (walltime := self._info.get("TimeLimit")):
            logger.debug(f"Could not get walltime for '{self._job_id}'.")
            return None

        try:
            return dhhmmss_to_duration(walltime)
        except QQError as e:
            logger.warning(f"Could not parse walltime for '{self._job_id}': {e}.")
            return None

    def get_queue(self) -> str | None:
        if not (queue := self._info.get("Partition")):
            logger.debug(f"Could not get queue for '{self._job_id}'.")
            return None

        return queue

    def get_util_cpu(self) -> int | None:
        # not available in Slurm
        return None

    def get_util_mem(self) -> int | None:
        # not available in Slurm
        return None

    def get_exit_code(self) -> int | None:
        if not (raw_exit := self._info.get("ExitCode")):
            return None

        try:
            # Slurm reports two exit codes; the first one is exit code of the script
            # the second one is a signal
            # we return the first non-zero exit code or 0 if both exit codes are 0
            code, signal = map(int, raw_exit.split(":"))
            return code or signal
        except Exception as e:
            logger.debug(f"Could not parse exit codes '{raw_exit}': {e}.")
            return None

    def get_input_machine(self) -> str | None:
        # not available for Slurm
        return None

    def get_input_dir(self) -> Path | None:
        if not (raw_dir := self._info.get("WorkDir")):
            logger.debug(f"Could not obtain input directory for '{self._job_id}'.")
            return None

        return logical_resolve(Path(raw_dir))

    def get_info_file(self) -> Path | None:
        if not (input_dir := self.get_input_dir()) or not (name := self.get_name()):
            return None

        info_file = (input_dir / name).with_suffix(CFG.suffixes.qq_info)

        # we need to check whether the info file actually exists
        # (or rather if it is available to the user)
        try:
            if not info_file.is_file():
                return None
        except PermissionError:
            return None

        return info_file

    def to_yaml(self) -> str:
        return yaml.dump(
            self._info,
            default_flow_style=False,
            sort_keys=False,
            Dumper=load_yaml_dumper(),
        )

    def get_steps(self) -> Sequence[SlurmJob]:
        command = f"sacct -j {self._job_id} --parsable2 --format={SACCT_STEP_FIELDS}"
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
            logger.debug(f"Could not get steps for a job '{self._job_id}'.")
            return []

        jobs = []
        for sacct_string in result.stdout.split("\n"):
            if sacct_string.strip() == "":
                continue

            job = SlurmJob._step_from_sacct_string(sacct_string)
            # only consider job steps with numeric indices
            if (step_id := job.get_step_id()) and step_id.isnumeric():
                jobs.append(job)

        return jobs

    def get_step_id(self) -> str | None:
        try:
            (_, step) = self._job_id.split(".", maxsplit=1)
            return step
        except ValueError:
            return None

    def is_array_job(self) -> bool:
        return False

    @classmethod
    def from_dict(cls, job_id: str, info: dict[str, str]) -> Self:
        """
        Construct a new instance of SlurmJob from a job ID and a dictionary of job information.

        This method bypasses the standard initializer and directly sets the `_job_id` and `_info`
        attributes of the new instance.

        Args:
            job_id: The unique identifier of the job.
            info: A dictionary containing Slurm job metadata as key-value pairs.

        Returns:
            A new instance of SlurmJob.

        Note:
            This method does not perform any validation or processing of the provided dictionary.
        """
        job_info = cls.__new__(cls)
        job_info._job_id = job_id
        job_info._info = info

        return job_info

    @classmethod
    def from_sacct_string(cls, string: str) -> Self:
        """
        Construct a new instance of SlurmJob using a string from sacct.

        Args:
            string: String describing the job properties obtained using sacct.

        Returns:
            A new instance of SlurmJob.
        """
        fields: list[str] = [
            "JobId",
            "Account",
            "JobState",
            "UserId",
            "JobName",
            "Partition",
            "WorkDir",
            "AllocCPUs",
            "ReqCPUs",
            "AllocTRES",
            "ReqTRES",
            "AllocNodes",
            "ReqNodes",
            "SubmitTime",
            "StartTime",
            "EndTime",
            "TimeLimit",
            "NodeList",
            "Reason",
            "ExitCode",
        ]

        split = string.split("|")
        if len(fields) != len(split):
            raise QQError(
                f"Number of items in a sacct string '{string}' ('{len(split)}') does not match the expected number of items ('{len(fields)}'). This is a bug, please report it"
            )

        info: dict[str, str] = dict(zip(fields, split))

        # only take the first word from JobState
        # other words may contain useless additional information
        info["JobState"] = info["JobState"].split()[0]

        SlurmJob._assign_if_allocated(info, "AllocCPUs", "ReqCPUs", "NumCPUs")
        SlurmJob._assign_if_allocated(info, "AllocNodes", "ReqNodes", "NumNodes")

        return cls.from_dict(info["JobId"], info)

    @classmethod
    def _step_from_sacct_string(cls, string: str) -> Self:
        """
        Construct a new instance of SlurmJob step using a string from sacct.

        Args:
            string: String describing the job properties obtained using sacct.

        Returns:
            A new instance of SlurmJob for a job step.
        """
        fields: list[str] = [
            "JobId",
            "JobState",
            "StartTime",
            "EndTime",
        ]

        split = string.split("|")
        if len(fields) != len(split):
            raise QQError(
                f"Number of items in a sacct string for a slurm step '{string}' ('{len(split)}') does not match the expected number of items ('{len(fields)}'). This is a bug, please report it"
            )

        info: dict[str, str] = dict(zip(fields, split))

        # only take the first word from JobState
        # other words may contain useless additional information
        info["JobState"] = info["JobState"].split()[0]

        return cls.from_dict(info["JobId"], info)

    def get_ids_for_sorting(self) -> list[int]:
        """
        Extract numeric components of the job ID for sorting.

        The method retrieves the leading numeric portion of the job ID, which may
        contain multiple integer groups separated by underscores. Parsing stops
        when a non-digit and non-underscore character is encountered.

        Returns:
            A list of integer components extracted from the job ID,
                or [0] if no valid numeric portion is found.
        """
        # get the numerical portion of the job ID (may contain underscores)
        match = re.match(r"(\d+(?:_\d+)*)", self.get_id())
        if not match:
            return [0]

        # split the matched portion into digit groups
        groups = match.group(1).split("_")
        return [int(g) for g in groups]

    @staticmethod
    def _expand_node_list(compact: str) -> list[str]:
        """
        Expand a compact Slurm node list expression into individual hostnames.

        This method uses the Slurm `scontrol show hostnames` command to translate
        a compact node list (e.g., "node[01-03]") into an explicit list of node names.
        If the expansion fails, the original compact string is returned as a single-element list.

        Args:
            compact: The compact Slurm node list expression to expand.

        Returns:
            A list of fully expanded node hostnames. If expansion fails,
                returns a list containing the original input string.
        """
        command = f"scontrol show hostnames {compact}"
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
            logger.warning(
                f"Could not expand '{compact}' into a list of nodes: {result.stderr.strip()}"
            )
            # use unexpanded string
            return [compact]

        return result.stdout.strip().split("\n")

    def _get_int_property(self, property: str, property_name: str) -> int | None:
        """
        Retrieve an integer property value from the job information.

        If the property contains a range (e.g., "MIN-MAX"), only the minimum value
        is returned. If the property cannot be retrieved or converted to an integer,
        `None` is returned.

        Args:
            property: The key identifying the property in the job information.
            property_name: A human-readable name of the property for logging.

        Returns:
            The integer value of the property, or `None` if unavailable or invalid.
        """
        try:
            # we split by '-' because pending jobs may have this property shown as MIN-MAX
            # we show the value of the minimum
            return int(self._info[property].split("-")[0])
        except Exception:
            logger.debug(
                f"Could not get information about {property_name} from the batch system for '{self._job_id}'."
            )
            return None

    def _get_datetime_property(
        self, property: str, property_name: str
    ) -> datetime | None:
        """
        Retrieve and parse a datetime property from the job information.

        If the property is missing, empty, or marked as unknown, None is returned.
        A warning is logged if parsing fails.

        Args:
            property: The key identifying the property in the job information.
            property_name: A human-readable name of the property for logging.

        Returns:
            A datetime object if parsing succeeds, otherwise None.
        """
        if not (raw_datetime := self._info.get(property)) or raw_datetime.lower() in [
            "unknown",
            "n/a",
            "none",
            "",
        ]:
            return None

        try:
            return datetime.strptime(raw_datetime, CFG.date_formats.slurm)
        except Exception as e:
            logger.warning(
                f"Could not parse information about {property_name} for '{self._job_id}': {e}."
            )
            return None

    def _get_tres(self) -> str:
        """
        Return the AllocTRES property or ReqTRES property, depending on which of them is available.
        Note that the resources specified in ReqTRES can potentially be different than the resources in AllocTRES.
        """
        tres = self._info.get("AllocTRES")
        if not tres or "null" in tres or "None" in tres or "N/A" in tres:
            tres = self._info.get("ReqTRES", "")

        return tres

    @staticmethod
    def _assign_if_allocated(
        info: dict[str, str], alloc_key: str, req_key: str, target_key: str
    ) -> None:
        """
        Assigns a value to a target key in the `info` dictionary, preferring an allocated value
        if it exists and is valid; otherwise, falls back to the requested value.

        Args:
            info: The dictionary containing allocation and request data.
            alloc_key: The key for the allocated resource (e.g., "AllocCPUs").
            req_key: The key for the requested resource (e.g., "ReqCPUs").
            target_key: The key under which the resolved value should be stored (e.g., "NumCPUs").

        Notes:
            - A value is considered invalid if it is `None`, an empty string `""`, or `"0"`.
            - The function updates `info` in place.
        """
        value = info.get(alloc_key)
        info[target_key] = (
            value if value not in (None, "None", "", "0") else info.get(req_key, "0")
        )

    def _get_nodes_property(self, property: str) -> str | None:
        """
        Return a property listing nodes, or None if no nodes are assigned.

        Jobs without nodes are reported as '(null)' by scontrol and as 'None assigned' by sacct.
        """
        if (
            not (nodes := self._info.get(property))
            or nodes == "(null)"
            or "None" in nodes
        ):
            return None

        return nodes
