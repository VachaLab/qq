# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Structured storage and serialization of qq job metadata.

This module defines the `Info` dataclass, which provides a representation
of qq job information: submission parameters, resource requests, job state,
timing data, dependencies, and execution context. It handles
loading and exporting YAML info files both locally and from remote hosts, and
offers minimal helpers such as command-line reconstruction for resubmission.

`Info` focuses strictly on data representation and safe serialization; higher-level
logic (state interpretation, batch-system interaction, consistency checks) is
implemented in `Informer` and related components.
"""

from dataclasses import dataclass, field, fields
from typing import Self
lazy from datetime import datetime
lazy from pathlib import Path

lazy import yaml

from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.interface import AnyBatchClass, BatchInterface
lazy from qq_lib.core.common import load_yaml_dumper, load_yaml_loader
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.properties.depend import Depend
lazy from qq_lib.properties.interpreter import Interpreter
lazy from qq_lib.properties.path_pattern import PathPattern
lazy from qq_lib.properties.resubmit_host import ResubmitHost
lazy from qq_lib.properties.transfer_mode import Success, TransferMode

lazy from .job_type import JobType
lazy from .loop import LoopInfo
lazy from .resources import Resources
lazy from .states import NaiveState

logger = get_logger(__name__)


@dataclass
class Info:
    """
    Dataclass storing information about a qq job.

    Exposes only minimal functionality for loading, exporting, and basic access.
    More complex operations, such as transforming or combining the data
    should be implemented in Informer.
    """

    # The batch system class used
    batch_system: AnyBatchClass

    # Version of qq that submitted the job
    qq_version: str

    # Name of the user who submitted the job
    username: str

    # Job identifier inside the batch system
    job_id: str

    # Job name
    job_name: str

    # Name of the script executed
    script_name: str

    # Queue the job was submitted to
    queue: str

    # Type of the qq job
    job_type: JobType

    # Host from which the job was submitted
    input_machine: str

    # Directory from which the job was submitted
    input_dir: Path

    # Job state according to qq
    job_state: NaiveState

    # Job submission timestamp
    submission_time: datetime

    # Name of the file for storing standard output of the executed script
    stdout_file: str

    # Name of the file for storing error output of the executed script
    stderr_file: str

    # Resources allocated to the job
    resources: Resources

    # Files and directories to not copy to the working directory.
    # Stored as patterns which are expanded whenever they are used.
    excluded_files: list[PathPattern] = field(default_factory=list)

    # Files and directories to explicitly copy to the working directory.
    # Stored as patterns which are expanded whenever they are used.
    included_files: list[PathPattern] = field(default_factory=list)

    # Files and directories to ignore completely.
    # Stored as patterns which are expanded whenever they are used.
    ignored_files: list[PathPattern] = field(default_factory=list)

    # Mode of transferring files from the working directory to the input directory after job completion.
    transfer_mode: list[TransferMode] = field(default_factory=lambda: [Success()])

    # List of dependencies.
    depend: list[Depend] = field(default_factory=list)

    # Custom job name provided at submission
    # `None` indicates that the job is named after its script
    custom_name: str | None = None

    # Loop job-associated information.
    loop_info: LoopInfo | None = None

    # Account associated with the job
    account: str | None = None

    # Batch server the job was submitted to
    # Can be `None` which indicates the job was submitted
    # to the default (main) batch server the input machine is connected to
    server: str | None = None

    # Hosts from which a loop job or a continuous job should be resubmitted
    resubmit_from: list[ResubmitHost] = field(default_factory=list)

    # Interpreter to use for running the submitted script
    interpreter: Interpreter | None = None

    # Job start time
    start_time: datetime | None = None

    # Main node assigned to the job
    main_node: str | None = None

    # All nodes assigned to the job
    all_nodes: list[str] | None = None

    # Working directory
    work_dir: Path | None = None

    # Job completion time
    completion_time: datetime | None = None

    # Exit code of qq run
    job_exit_code: int | None = None

    @property
    def base_name(self) -> str:
        """
        Name of the job without the cycle number of a loop job.

        Returns:
            The custom job name if provided at submission, otherwise the name of the script.
        """
        return self.custom_name or self.script_name

    @classmethod
    def from_file(cls, file: Path, host: str | None = None) -> Self:
        """
        Load an Info instance from a YAML file, either locally or on a remote host.

        If `host` is provided, the file will be read from the remote host using
        the batch system's `read_remote_file` method. Otherwise, the file is read locally.

        Args:
            file: Path to the YAML qq info file.
            host: Optional hostname of the remote machine where the file resides.
                If None, the file is assumed to be local.

        Returns:
            Instance constructed from the file.

        Raises:
            QQError: If the file does not exist, cannot be reached, cannot be parsed,
                    or does not contain all mandatory information.
        """
        try:
            if host:
                # remote file
                logger.debug(f"Loading qq info from '{file}' on '{host}'.")

                BatchSystem = BatchInterface.from_env_var_or_guess()
                data: dict[str, object] = yaml.load(
                    BatchSystem.read_remote_file(host, file),
                    Loader=load_yaml_loader(),
                )
            else:
                # local file
                logger.debug(f"Loading qq info from '{file}'.")

                try:
                    with file.open("r") as input:
                        data: dict[str, object] = yaml.load(
                            input, Loader=load_yaml_loader()
                        )
                except FileNotFoundError:
                    raise QQError(f"qq info file '{file}' does not exist")
                except PermissionError:
                    raise QQError(
                        f"No permission to read file '{file}' or access its parent directory"
                    )
                except IsADirectoryError:
                    raise QQError(f"Expected a file but path is a directory: {file}")
                except UnicodeDecodeError as e:
                    raise QQError(f"File is not valid UTF-8 text: {file}") from e
                except yaml.YAMLError as e:
                    raise QQError(f"Failed to parse YAML in {file}: {e}") from e

            return cls._from_dict(data)
        except yaml.YAMLError as e:
            raise QQError(f"Could not parse the qq info file '{file}': {e}") from e
        except TypeError as e:
            raise QQError(f"Invalid qq info file '{file}': {e}") from e

    def to_file(self, file: Path, host: str | None = None) -> None:
        """
        Export this Info instance to a YAML file, either locally or on a remote host.

        If `host` is provided, the file will be written to the remote host using
        the batch system's `write_remote_file` method. Otherwise, the file is written locally.

        Args:
            file: Path to write the YAML file.
            host: Optional hostname of the remote machine where the file should be written.
                If None, the file is written locally.

        Raises:
            QQError: If the file cannot be created, reached, or written to.
        """
        try:
            content = "# qq job info file\n" + self._to_yaml() + "\n"

            if host:
                # remote file
                logger.debug(f"Exporting qq info into '{file}' on '{host}'.")
                self.batch_system.write_remote_file(host, file, content)
            else:
                # local file
                logger.debug(f"Exporting qq info into '{file}'.")
                with file.open("w") as output:
                    output.write(content)
        except Exception as e:
            raise QQError(f"Cannot create or write to file '{file}': {e}") from e

    def _to_yaml(self) -> str:
        """
        Serialize the Info instance to a YAML string.

        Returns:
            YAML representation of the Info object.
        """
        return yaml.dump(
            self._to_dict(),
            default_flow_style=False,
            sort_keys=False,
            Dumper=load_yaml_dumper(),
        )

    def _to_dict(self) -> dict[str, object]:
        """
        Convert the Info instance into a dictionary of string-object pairs.
        Fields that are None are ignored.

        Returns:
            Dictionary containing all fields with non-None values,
            converting enums and nested objects appropriately.
        """
        result: dict[str, object] = {}

        for f in fields(self):
            value = getattr(self, f.name)
            # ignore None fields
            if value is None:
                continue

            # empty lists are ignored
            if isinstance(value, list) and not value:
                continue

            # convert job type
            if f.type == JobType:
                result[f.name] = str(value)
            # convert resources
            elif f.type == Resources or f.type == LoopInfo | None:
                result[f.name] = value.to_dict()
            # convert the state and the batch system
            elif (
                f.type == NaiveState
                or f.type == AnyBatchClass
                or f.type == Path
                or f.type == Path | None
            ):
                result[f.name] = str(value)
            # convert lists of excluded/included/ignored files
            elif f.type == list[PathPattern]:
                result[f.name] = [str(x) for x in value]
            # convert transfer modes, resubmit hosts, and dependencies
            elif (
                f.type == list[TransferMode]
                or f.type == list[ResubmitHost]
                or f.type == list[Depend]
            ):
                result[f.name] = [x.to_str() for x in value]
            # convert interpreter
            elif f.type == Interpreter or f.type == Interpreter | None:
                result[f.name] = value.to_dict()
            # convert timestamp
            elif f.type == datetime or f.type == datetime | None:
                result[f.name] = value.strftime(CFG.date_formats.standard)
            else:
                result[f.name] = value

        return result

    @classmethod
    def _from_dict(cls, data: dict[str, object]) -> Self:
        """
        Construct an Info instance from a dictionary.

        Args:
            data: Dictionary containing field names and values.

        Returns:
            An Info instance.

        Raises:
            TypeError: If required fields are missing.
        """
        init_kwargs = {}
        for f in fields(cls):
            name = f.name
            # skip undefined fields
            if name not in data:
                continue

            value = data[name]

            # convert job type
            if f.type == JobType and isinstance(value, str):
                init_kwargs[name] = JobType.from_str(value)
            # convert optional loop job info
            elif f.type == LoopInfo | None and isinstance(value, dict):
                init_kwargs[name] = LoopInfo.from_dict(value)
            # convert resources
            elif f.type == Resources:
                init_kwargs[name] = Resources(**value)  # ty: ignore[invalid-argument-type]
            # convert the batch system
            elif f.type == AnyBatchClass and isinstance(value, str):
                init_kwargs[name] = BatchInterface.from_str(value)
            # convert the job state
            elif f.type == NaiveState and isinstance(value, str):
                init_kwargs[name] = (
                    NaiveState.from_str(value) if value else NaiveState.UNKNOWN
                )
            # convert paths (incl. optional paths)
            elif f.type == Path or f.type == Path | None:
                init_kwargs[name] = Path(value)  # ty: ignore[invalid-argument-type]
            # convert lists of excluded/included/ignored files
            # info files written by qq older than v0.15 contain expanded absolute paths,
            # which are loaded as patterns matching only themselves
            elif f.type == list[PathPattern] and isinstance(value, list):
                init_kwargs[name] = [PathPattern(str(v)) for v in value]
            # convert transfer modes
            elif f.type == list[TransferMode] and isinstance(value, list):
                init_kwargs[name] = [TransferMode.from_str(x) for x in value]
            # convert dependencies
            elif f.type == list[Depend] and isinstance(value, list):
                init_kwargs[name] = [Depend.from_str(x) for x in value]
            # convert resubmit hosts
            elif f.type == list[ResubmitHost] and isinstance(value, list):
                init_kwargs[name] = [ResubmitHost.from_str(x) for x in value]
            # convert interpreter from string (legacy)
            elif (f.type == Interpreter or f.type == Interpreter | None) and isinstance(
                value, str
            ):
                init_kwargs[name] = Interpreter.from_str(value)
            # convert interpreter from dict
            elif (f.type == Interpreter or f.type == Interpreter | None) and isinstance(
                value, dict
            ):
                init_kwargs[name] = Interpreter.from_dict(value)
            # convert timestamp
            elif (f.type == datetime or f.type == datetime | None) and isinstance(
                value, str
            ):
                init_kwargs[name] = datetime.strptime(value, CFG.date_formats.standard)
            else:
                init_kwargs[name] = value

        return cls(**init_kwargs)  # ty: ignore[invalid-argument-type]
