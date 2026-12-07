# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING
lazy import re
lazy from dataclasses import fields
lazy from pathlib import Path

lazy import click
lazy from click_option_group import GroupedOption

from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.interface import BatchInterface
lazy from qq_lib.core.common import split_string_list, to_snake_case
lazy from qq_lib.core.error import QQError
lazy from qq_lib.properties.depend import Depend
lazy from qq_lib.properties.interpreter import Interpreter
lazy from qq_lib.properties.job_type import JobType
lazy from qq_lib.properties.resources import Resources
lazy from qq_lib.properties.resubmit_host import ResubmitHost
lazy from qq_lib.properties.transfer_mode import TransferMode

if TYPE_CHECKING:
    from click import Parameter

logger = get_logger(__name__)


class Parser:
    """
    Parser for qq job submission options (qq directives) specified in a script.
    """

    def __init__(self, script: Path, params: list[Parameter]):
        """
        Initialize the parser.

        Args:
            script: Path to the qq job script to parse.
            params: List of click Parameter objects defining
                valid options. Only `GroupedOption` names are considered.
        """
        self._script = script
        self._known_options = {
            p.name
            for p in params
            if isinstance(p, GroupedOption) and p.name is not None
        }
        logger.debug(
            f"Known options for Parser: {self._known_options} ({len(self._known_options)} options)."
        )
        # only values of integer options are converted to numbers;
        # other values (e.g., a file named '007') are kept as written
        self._integer_options = {
            p.name
            for p in params
            if isinstance(p, GroupedOption)
            and p.name is not None
            and isinstance(p.type, click.types.IntParamType)
        }
        logger.debug(
            f"Integer options for Parser: {self._integer_options} ({len(self._integer_options)} options)."
        )

        self._options: dict[str, object] = {}
        # options specified multiple times: option -> (key as last written, last value)
        self._duplicated_options: dict[str, tuple[str, str]] = {}

    def parse(self) -> None:
        """
        Extract and parse `qq` options from the script.

        The method processes the script line by line, skipping the first line (shebang).
        It continues reading until it encounters a line that is not a `qq` directive,
        is non-empty, and is not a comment. Empty or commented lines are ignored.

        Each valid `qq` line is parsed into key-value pairs, normalized to `snake_case`,
        and stored in `self._options`. If an option is specified multiple times,
        the last value is used. Such options can be obtained using `get_duplicated_options`.

        Raises:
            QQError: If the script cannot be read, or if an option line is malformed or
                    contains an unknown option.
        """
        if not self._script.is_file():
            raise QQError(f"Could not open '{self._script}' as a file")

        with self._script.open() as f:
            # skip the first line (shebang)
            next(f, None)

            for line in f:
                stripped = line.strip()
                if stripped == "":
                    logger.debug("Parser: skipping empty line.")
                    continue  # skip empty lines

                # check whether this is a qq command
                if not re.match(r"#\s*qq", stripped, re.IGNORECASE):
                    if stripped.startswith("#"):
                        logger.debug(f"Parser: skipping commented line '{line}'.")
                        continue  # skip commented lines
                    logger.debug(f"Parser: ending parsing at line '{line}'.")
                    break  # stop parsing at other lines

                # remove the leading '# qq' and split by whitespace or '='
                parts = Parser._strip_and_split(line)
                if len(parts) < 2:
                    raise QQError(
                        f"Invalid qq submit option line in '{self._script!s}': {line}"
                    )

                key, value = parts[-2], parts[-1]
                snake_case_key = to_snake_case(key)

                # handle workdir and worksize where two forms of the keyword are allowed
                snake_case_key = snake_case_key.replace("workdir", "work_dir").replace(
                    "worksize", "work_size"
                )

                # is this a known option?
                if snake_case_key in self._known_options:
                    if snake_case_key in self._options:
                        self._duplicated_options[snake_case_key] = (key, value)
                    try:
                        # only attempt integer conversion for options that are actually integer options
                        self._options[snake_case_key] = (
                            int(value)
                            if snake_case_key in self._integer_options
                            else value
                        )
                    except ValueError:
                        raise QQError(
                            f"Value '{value}' of option '{key}' in '{self._script!s}' is not an integer"
                        ) from None
                else:
                    raise QQError(
                        f"Unknown qq submit option '{key}' in '{self._script!s}': {line.strip()}.\nKnown options are '{' '.join(self._known_options)}'"
                    )

        logger.debug(f"Parsed options from '{self._script}': {self._options}.")

    def get_duplicated_options(self) -> dict[str, tuple[str, str]]:
        """
        Return the options specified multiple times in the script.

        Returns:
            Dictionary mapping the name of each such option to the key
            as written in its last occurrence and its last value, which is the value used.
        """
        return dict(self._duplicated_options)

    def get_batch_system(self) -> type[BatchInterface] | None:
        """
        Return the batch system class specified in the script.

        Returns:
            The batch system class if specified, otherwise None.
        """
        if (batch_system := self._options.get("batch_system")) is not None:
            return BatchInterface.from_str(str(batch_system))

        return None

    def get_queue(self) -> str | None:
        """
        Return the queue specified for the job.

        Returns:
            Queue name, or None if not set.
        """
        if (queue := self._options.get("queue")) is not None:
            return str(queue)
        return None

    def get_name(self) -> str | None:
        """
        Return the job name specified in the script.

        Returns:
            Job name, or None if not set.
        """
        if (name := self._options.get("name")) is not None:
            return str(name)
        return None

    def get_job_type(self) -> JobType | None:
        """
        Return the job type specified in the script.

        Returns:
            Enum value representing the job type, or None if not set.
        """
        if (job_type := self._options.get("job_type")) is not None:
            return JobType.from_str(str(job_type))

        return None

    def get_resources(self) -> Resources:
        """
        Return the job resource specifications parsed from the script.

        Returns:
            Resource requirements for the job.
        """
        field_names = {f.name for f in fields(Resources)}
        # only select fields that are part of Resources
        return Resources(**{k: v for k, v in self._options.items() if k in field_names})  # ty: ignore[invalid-argument-type]

    def get_exclude(self) -> list[str]:
        """
        Determine the files to exclude from being copied to the job's working directory.

        Returns:
            List of excluded files or glob patterns.
                Returns an empty list if none specified.
        """
        if (exclude := self._options.get("exclude")) is not None:
            return split_string_list(str(exclude))

        return []

    def get_include(self) -> list[str]:
        """
        Determine the files to explicitly copy to the job's working directory.

        Returns:
            List of included files or glob patterns. Returns an empty list if none specified.
        """
        if (include := self._options.get("include")) is not None:
            return split_string_list(str(include))

        return []

    def get_ignore(self) -> list[str]:
        """
        Determine the files to completely ignore during transfer operations.

        Returns:
            List of ignored files or glob patterns. Returns an empty list if none specified.
        """
        if (ignore := self._options.get("ignore")) is not None:
            return split_string_list(str(ignore))

        return []

    def get_loop_start(self) -> int | None:
        """
        Return the starting cycle number for loop jobs.

        Returns:
            Start cycle, or None if not specified.
        """
        if isinstance(loop_start := self._options.get("loop_start"), int):
            return loop_start
        return None

    def get_loop_end(self) -> int | None:
        """
        Return the ending cycle number for loop jobs.

        Returns:
            End cycle, or None if not specified.
        """
        if isinstance(loop_end := self._options.get("loop_end"), int):
            return loop_end
        return None

    def get_archive(self) -> Path | None:
        """
        Return the archive directory path specified in the script.

        Returns:
            Archive directory path, or None if not set.
        """
        if (archive := self._options.get("archive")) is not None:
            return Path(str(archive))

        return None

    def get_archive_format(self) -> str | None:
        """
        Return the file naming format used for archived files.

        Returns:
            Archive filename format string, or None if not set.
        """
        if (archive_format := self._options.get("archive_format")) is not None:
            return str(archive_format)
        return None

    def get_archive_mode(self) -> list[TransferMode]:
        """
        Get the mode specifying when the files should be archived.

        Returns:
            List of transfer modes.
        """
        if (raw := self._options.get("archive_mode")) is not None:
            return TransferMode.multi_from_str(str(raw))

        return []

    def get_depend(self) -> list[Depend]:
        """
        Return the list of job dependencies.

        Returns:
            List of job dependencies.
        """
        if (raw := self._options.get("depend")) is not None:
            return Depend.multi_from_str(str(raw))

        return []

    def get_account(self) -> str | None:
        """
        Get the account name to use for the job.

        Returns:
            The account name or None if not defined.
        """
        if (account := self._options.get("account")) is not None:
            return str(account)

        return None

    def get_transfer_mode(self) -> list[TransferMode]:
        """
        Get the mode specifying when the files should be transferred
        from the working directory to the input directory.

        Returns:
            List of transfer modes.
        """
        if (raw := self._options.get("transfer_mode")) is not None:
            return TransferMode.multi_from_str(str(raw))

        return []

    def get_server(self) -> str | None:
        """
        Get the batch server to which the job should be submitted.

        Note that this function returns the raw name of the server
        as provided by the user. It should be then translated using
        the `translate_server` function.

        Returns:
            The name or shortcut of the batch server or `None` if not specified.
        """
        if (server := self._options.get("server")) is not None:
            return str(server)

        return None

    def get_interpreter(self) -> Interpreter | None:
        """
        Get the interpreter that should be used to run the script.

        Returns:
            The interpreter or `None` if not specified.
        """
        if (raw := self._options.get("interpreter")) is not None:
            return Interpreter.from_str(str(raw))

        return None

    def get_resubmit_from(self) -> list[ResubmitHost]:
        """
        Return the list of resubmission hosts.

        Returns:
            List of job dependencies.
        """
        if (raw := self._options.get("resubmit_from")) is not None:
            return ResubmitHost.multi_from_str(str(raw))

        return []

    @staticmethod
    def _strip_and_split(string: str) -> list[str]:
        """
        Remove the leading `# qq` directive from a line, extract content before the next `#`
        (if any), and split the remaining content.

        Args:
            string: Input line to process.

        Returns:
            A list with one or two elements depending on whether a split occurred.
        """
        match = re.search(
            r"^#\s*qq\s*(.*?)\s*(?:#|$)", string.strip(), flags=re.IGNORECASE
        )
        content = match.group(1).strip() if match else string.strip()

        # split by whitespace or '='
        return re.split(r"[=\s]+", content, maxsplit=1)
