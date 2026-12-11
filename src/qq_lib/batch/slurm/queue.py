# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING, ClassVar, Self
lazy import subprocess

lazy import yaml

from qq_lib.batch.interface.queue import BatchQueueInterface
from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.slurm.common import (
    default_resources_from_dict,
    parse_slurm_dump_to_dictionary,
)
lazy from qq_lib.core.common import dhhmmss_to_duration, load_yaml_dumper
lazy from qq_lib.core.error import QQError

if TYPE_CHECKING:
    from datetime import timedelta

    from qq_lib.properties.resources import Resources

logger = get_logger(__name__)


class UserGroups:
    """
    Utility class for caching and retrieving user groups and QOS.
    """

    _groups: ClassVar[dict[str, list[str]]] = {}
    _qos: ClassVar[dict[str, str]] = {}
    _accounts: ClassVar[dict[str, list[str]]] = {}

    @staticmethod
    def get_groups_or_init(user: str) -> list[str]:
        """
        Retrieve the cached group memberships for a user, initializing them if needed.

        Args:
            user: The username whose group memberships should be retrieved.

        Returns:
            A list of group names the user belongs to.
            Returns an empty list if the system command fails.
        """
        if groups := UserGroups._groups.get(user):
            return groups

        result = subprocess.run(
            ["bash"],
            input=f"id -nG {user}",
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            UserGroups._groups[user] = []
            return []

        groups = result.stdout.split()
        UserGroups._groups[user] = groups
        logger.debug(f"Initialized groups for user '{user}': {groups}.")
        return groups

    @staticmethod
    def get_qos_or_init(user: str) -> str:
        """
        Retrieve the cached QOS of a user, initializing it if needed.

        Args:
            user: The username whose QOS should be retrieved.

        Returns:
            The first QOS the user has access to, or "normal"
            if the QOS could not be determined.
        """
        if qos := UserGroups._qos.get(user):
            return qos

        result = subprocess.run(
            ["bash"],
            input=f"sacctmgr show user {user} format=qos -n -P",
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        # if multiple QOS are available, use the first one
        qos_list = []
        if result.returncode == 0:
            qos_list = [q.strip() for q in result.stdout.split(",") if q.strip()]

        qos = qos_list[0] if qos_list else "normal"
        UserGroups._qos[user] = qos
        logger.debug(f"Initialized QOS for user '{user}': {qos}.")
        return qos

    @staticmethod
    def get_accounts_or_init(user: str) -> list[str]:
        """
        Retrieve the cached Slurm accounts of a user, initializing them if needed.

        Args:
            user: The username whose Slurm accounts should be retrieved.

        Returns:
            A list of lowercase names of accounts the user has an association with.
            Returns an empty list if the accounts could not be determined.
        """
        if (accounts := UserGroups._accounts.get(user)) is not None:
            return accounts

        result = subprocess.run(
            ["bash"],
            input=f"sacctmgr show assoc user={user} format=account -n -P",
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            UserGroups._accounts[user] = []
            return []

        accounts = list(
            dict.fromkeys(
                line.strip().lower()
                for line in result.stdout.splitlines()
                if line.strip()
            )
        )
        UserGroups._accounts[user] = accounts
        logger.debug(f"Initialized Slurm accounts for user '{user}': {accounts}.")
        return accounts


class SlurmQueue(BatchQueueInterface):
    """
    Implementation of BatchQueueInterface for Slurm.
    Stores metadata for a single Slurm queue.
    """

    def __init__(self, name: str):
        self._name = name
        self._info: dict[str, str] = {}

        self.update()

    def update(self) -> None:
        # get queue info from Slurm
        command = f"scontrol show partition {self._name} -o"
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
            raise QQError(f"Queue '{self._name}' does not exist")

        self._info = parse_slurm_dump_to_dictionary(result.stdout)
        self._set_job_numbers()

    def get_name(self) -> str:
        return self._name

    def get_priority(self) -> str | None:
        if not (tier := self._info.get("PriorityTier")):
            return None

        if not (job_factor := self._info.get("PriorityJobFactor")):
            return None

        return f"T{tier} ({job_factor})"

    def get_total_jobs(self) -> int | None:
        return self._running_jobs + self._queued_jobs + self._other_jobs

    def get_running_jobs(self) -> int | None:
        return self._running_jobs

    def get_queued_jobs(self) -> int | None:
        return self._queued_jobs

    def get_other_jobs(self) -> int | None:
        return self._other_jobs

    def get_max_walltime(self) -> timedelta | None:
        if not (raw := self._info.get("MaxTime")) or raw == "UNLIMITED":
            return None

        try:
            return dhhmmss_to_duration(raw)
        except QQError as e:
            logger.debug(f"Could not parse the 'MaxTime' property: {e}.")
            return None

    def get_max_n_nodes(self) -> int | None:
        if not (raw := self._info.get("MaxNodes")):
            return None

        try:
            return int(raw)
        except ValueError as e:
            logger.debug(f"Could not parse the 'MaxNodes' property as integer: {e}.")
            return None

    def get_comment(self) -> str | None:
        return None

    def is_available_to_user(self, user: str) -> bool:
        # check the queue's state
        # partitions in the DRAIN state do not accept new jobs
        if self._info.get("State", "DOWN") != "UP":
            return False

        def parse_list(value):
            if not value or value == "(null)" or value == "ALL":
                return None
            return [item.strip() for item in value.split(",")]

        # check allowed and denied accounts
        # AllowAccounts and DenyAccounts list Slurm accounts (projects), not users;
        # the user needs at least one account that is allowed and not denied
        allow_accounts = parse_list(self._info.get("AllowAccounts", "ALL"))
        deny_accounts = parse_list(self._info.get("DenyAccounts", "(null)"))
        if (allow_accounts or deny_accounts) and (
            user_accounts := UserGroups.get_accounts_or_init(user)
        ):
            allowed = {a.lower() for a in allow_accounts or []}
            denied = {a.lower() for a in deny_accounts or []}
            if not any(
                (not allowed or account in allowed) and account not in denied
                for account in user_accounts
            ):
                return False

        # check allowed groups
        user_groups = UserGroups.get_groups_or_init(user)
        allow_groups = parse_list(self._info.get("AllowGroups", "ALL"))
        if allow_groups and not any(group in allow_groups for group in user_groups):
            return False

        # check denied groups
        deny_groups = parse_list(self._info.get("DenyGroups", "(null)"))
        if deny_groups and any(group in deny_groups for group in user_groups):
            return False

        # check allowed QOS
        user_qos = UserGroups.get_qos_or_init(user)
        allow_qos = parse_list(self._info.get("AllowQos", "ALL"))
        if allow_qos and user_qos not in allow_qos:
            return False

        # check denies QOS
        deny_qos = parse_list(self._info.get("DenyQos", "(null)"))
        return not (deny_qos and user_qos in deny_qos)

    def get_destinations(self) -> list[str]:
        # no destinations
        return []

    def from_route_only(self) -> bool:
        return False

    def to_yaml(self) -> str:
        return yaml.dump(
            self._info,
            default_flow_style=False,
            sort_keys=False,
            Dumper=load_yaml_dumper(),
        )

    def get_default_resources(self) -> Resources:
        return default_resources_from_dict(self._info)

    @classmethod
    def from_dict(cls, name: str, info: dict[str, str]) -> Self:
        """
        Construct a new instance of SlurmQueue from a queue name and a dictionary of queue information.


        Args:
            name: The unique name of the queue.
            info: A dictionary containing Slurm queue metadata as key-value pairs.

        Returns:
            A new instance of SlurmQueue.

        Note:
            This method does not perform any validation or processing of the provided dictionary.
        """
        queue = cls.__new__(cls)
        queue._name = name
        queue._info = info
        queue._set_job_numbers()

        return queue

    def _set_job_numbers(self) -> None:
        """
        Get and set the numbers of jobs in this queue.
        """
        self._running_jobs = 0
        self._queued_jobs = 0
        self._other_jobs = 0

        # get the numbers of jobs in the queue by individual states
        # without pipefail, the exit code of uniq would hide a failure of squeue
        command = f'set -o pipefail; squeue -p {self._name} -h -o "%T" | uniq -c'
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
                f"Could not get job numbers for queue '{self._name}': {result.stderr.strip()}"
            )

        for line in result.stdout.splitlines():
            if not line.strip():
                continue

            try:
                count_str, job_type = line.split()
                count = int(count_str)
            except ValueError as e:
                logger.warning(
                    f"Could not parse line '{line}' when obtaining job numbers for queue '{self._name}': {e}."
                )
                continue

            match job_type:
                case "RUNNING":
                    self._running_jobs += count
                case "PENDING":
                    self._queued_jobs += count
                case "SUSPENDED" | "PREEMPTED":
                    self._other_jobs += count
                # ignore other jobs
