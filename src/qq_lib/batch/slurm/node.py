# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import Self
lazy import subprocess

lazy import yaml

from qq_lib.batch.interface.node import BatchNodeInterface
from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.slurm.common import parse_slurm_dump_to_dictionary
lazy from qq_lib.core.common import load_yaml_dumper
lazy from qq_lib.core.error import QQError
lazy from qq_lib.properties.size import Size

logger = get_logger(__name__)


class SlurmNode(BatchNodeInterface):
    """
    Implementation of BatchNodeInterface for Slurm.
    Stores metadata for a single Slurm node.
    """

    def __init__(self, name: str):
        self._name = name
        self._info: dict[str, str] = {}

        self.update()

    def update(self) -> None:
        # get node info from Slurm
        command = f"scontrol show node {self._name} -o"

        result = subprocess.run(
            ["bash"],
            input=command,
            text=True,
            check=False,
            capture_output=True,
            errors="replace",
        )

        if result.returncode != 0:
            raise QQError(f"Node '{self._name}' does not exist")

        self._info = parse_slurm_dump_to_dictionary(result.stdout)

    def get_name(self) -> str:
        return self._name

    def get_n_cpus(self) -> int | None:
        return self._get_int_resource("CPUTot")

    def get_n_free_cpus(self) -> int | None:
        if not (cpus := self.get_n_cpus()):
            return None

        return cpus - (self._get_int_resource("CPUAlloc") or 0)

    def get_n_gpus(self) -> int | None:
        return self._get_int_from_tres("CfgTRES", "gpu")

    def get_n_free_gpus(self) -> int | None:
        if not (gpus := self.get_n_gpus()):
            return None

        return gpus - (self._get_int_from_tres("AllocTRES", "gpu") or 0)

    def get_cpu_memory(self) -> Size | None:
        # RealMemory corresponds to memory configured in slurm.conf
        return self._get_size_resource("RealMemory")

    def get_free_cpu_memory(self) -> Size | None:
        if not (mem := self.get_cpu_memory()):
            return None

        # we do not use the FreeMem property as it corresponds to the ACTUAL free memory on the machine
        # and can be higher than RealMemory - AllocMem (e.g. if the jobs don't use all the allocated memory)
        return mem - (self._get_size_resource("AllocMem") or Size(0, "kb"))

    def get_gpu_memory(self) -> Size | None:
        return None

    def get_free_gpu_memory(self) -> Size | None:
        return None

    def get_local_scratch(self) -> Size | None:
        return self._get_size_resource("TmpDisk")

    def get_free_local_scratch(self) -> Size | None:
        return self._get_size_resource("TmpDisk")

    def get_ssd_scratch(self) -> Size | None:
        return None

    def get_free_ssd_scratch(self) -> Size | None:
        return None

    def get_shared_scratch(self) -> Size | None:
        return None

    def get_free_shared_scratch(self) -> Size | None:
        return None

    def get_properties(self) -> list[str]:
        # nodes without features are reported as '(null)'
        if not (raw := self._info.get("AvailableFeatures")) or raw == "(null)":
            return []

        return raw.split(",")

    def is_available_to_user(self, user: str) -> bool:
        _ = user

        if not (state := self._info.get("State")):
            logger.debug(f"Could not get state information for node '{self._name}'.")
            return False

        invalid_states = {
            "DOWN",
            "DRAIN",
            "DRAINED",
            "DRAINING",
            "FAIL",
            "FUTURE",
            "INVAL",
            "INVALID_REG",
            "MAINT",
            "MAINTENANCE",
            "NOT_RESPONDING",
            "PERFCTRS",
            "POWERED_DOWN",
            "POWERING_DOWN",
            "RESERVED",
            "UNKNOWN",
        }

        # scontrol reports the base state followed by '+'-separated flags
        # (e.g., 'IDLE+DRAIN', 'DOWN+NOT_RESPONDING')
        return not any(flag in invalid_states for flag in state.split("+"))

    @classmethod
    def from_dict(cls, name: str, info: dict[str, str]) -> Self:
        """
        Construct a new instance of SlurmNode from node name and a dictionary of node information.

        Args:
            name: The unique name of the node.
            info: A dictionary containing Slurm node metadata as key-value pairs.

        Returns:
            A new instance of SlurmNode.

        Note:
            This method does not perform any validation or processing of the provided dictionary.
        """
        node = cls.__new__(cls)
        node._name = name
        node._info = info

        return node

    def to_yaml(self) -> str:
        return yaml.dump(
            self._info,
            default_flow_style=False,
            sort_keys=False,
            Dumper=load_yaml_dumper(),
        )

    def _get_int_resource(self, res: str) -> int | None:
        """
        Retrieve an integer-valued resource from the node information.

        Args:
            res: The resource key to retrieve.

        Returns:
            The integer value of the resource, or `None` if unavailable or invalid.
        """
        if not (val := self._info.get(res)):
            return None
        try:
            return int(val)
        except Exception as e:
            logger.debug(f"Could not parse the value '{val}' of resource '{res}': {e}.")
            return None

    def _get_int_from_tres(self, tres_key: str, res: str) -> int | None:
        """
        Retrieve an integer-valued resources from TRES.

        Args:
            tres_key: The tres key to use.
            res: The resource key to retrieve.

        Returns:
            The integer value of the resources, or `None` if unavailable or invalid.
        """
        tres = self._info.get(tres_key, "")

        for item in tres.split(","):
            if res in item:
                try:
                    return int(item.split("=")[1])
                except ValueError as e:
                    logger.debug(
                        f"Could not parse the property '{res}' from '{item}': {e}."
                    )

        return None

    def _get_size_resource(self, res: str) -> Size | None:
        """
        Retrieve a Size resource from the node information.

        Args:
            res: The resource key to retrieve.

        Returns:
            The parsed Size, or `None` if unavailable or invalid.
        """
        if not (val := self._info.get(res)):
            return None

        try:
            if val.isnumeric():
                val += "M"
            return Size.from_string(val)
        except Exception as e:
            logger.debug(f"Could not parse the value '{val}' of resource '{res}': {e}.")
            return None
