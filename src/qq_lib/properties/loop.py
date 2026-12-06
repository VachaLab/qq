# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Loop-job metadata and cycle-tracking utilities.

This module defines `LoopInfo`, a dataclass describing the iteration
parameters of a qq loop job: its cycle range, archive location, archive
naming format, and the current cycle as inferred from existing archived
files.
"""

from dataclasses import dataclass
from typing import Self
lazy import re
lazy from pathlib import Path

from qq_lib.core.logger import get_logger
lazy from qq_lib.archive.archiver import Archiver
lazy from qq_lib.core.common import is_printf_pattern, printf_to_regex
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.properties.transfer_mode import TransferMode

logger = get_logger(__name__)


@dataclass(init=False)
class LoopInfo:
    """
    Dataclass containing information about a qq loop job.
    """

    start: int
    end: int
    archive: Path
    archive_format: str
    current: int
    archive_mode: list[TransferMode]

    def __init__(
        self,
        start: int,
        end: int | None,
        archive: Path,
        archive_format: str,
        current: int | None = None,
        input_dir: Path | None = None,
        archive_mode: list[TransferMode] | None = None,
    ):
        """
        Initialize loop job information with validation checks.

        Args:
            start: The starting cycle number. Must be at least 1.
            end: The ending cycle number. Must be provided and >= `start`.
            archive: Path to the archive directory.
            input_dir: The job submission directory. Used to validate archive.
                If `None`, no validation is performed.
            archive_format: File naming pattern used for archived files.
            current: The current cycle number. Defaults to `start`
                if not provided.
            archive_mode: When should the files be archived?
                Defaults to [Success()], meaning that archival should only be performed for
                successfully completed jobs.

        Raises:
            QQError: If `end` is not provided, if `start < 1`, if `start > end`,
                if `current > end`, or if the archive path is invalid.
        """
        if not end:
            raise QQError("Attribute 'loop-end' is undefined")

        self.archive = logical_resolve(archive)
        if input_dir and self.archive == logical_resolve(input_dir):
            raise QQError("Input directory cannot be used as the loop job's archive")

        self.archive_format = archive_format
        self.archive_mode = archive_mode or TransferMode.multi_from_str(
            CFG.transfer_files_options.default_archive_mode
        )

        self.start = start
        self.end = end
        self.current = current or self.determine_cycle_from_archive()

        if self.start < 1:
            raise QQError(f"Attribute 'loop-start' ({self.start}) must be at least 1")

        if self.start > self.end:
            raise QQError(
                f"Attribute 'loop-start' ({self.start}) cannot be higher than 'loop-end' ({self.end})"
            )

        if self.current > self.end:
            raise QQError(
                f"Current cycle number ({self.current}) cannot be higher than 'loop-end' ({self.end})"
            )

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> Self:
        """
        Reconstruct a LoopInfo instance from a dictionary produced by to_dict.

        Args:
            data: A dictionary as returned by `to_dict()`.

        Returns:
            A new instance with fields populated from the dictionary.
        """
        start = data.get("start")
        end = data.get("end")
        archive = data.get("archive")
        archive_format = data.get("archive_format")
        current = data.get("current")
        archive_mode = data.get("archive_mode", ["success"])

        if not isinstance(start, int):
            raise QQError(f"Field 'start' must be an int, got {type(start).__name__}")
        if not isinstance(end, int):
            raise QQError(f"Field 'end' must be an int, got {type(end).__name__}")
        if not isinstance(archive, str):
            raise QQError(
                f"Field 'archive' must be a str, got {type(archive).__name__}"
            )
        if not isinstance(archive_format, str):
            raise QQError(
                f"Field 'archive_format' must be a str, got {type(archive_format).__name__}"
            )
        if not isinstance(current, int):
            raise QQError(
                f"Field 'current' must be an int, got {type(current).__name__}"
            )
        if not isinstance(archive_mode, list) or not all(
            isinstance(m, str) for m in archive_mode
        ):
            raise QQError("Field 'archive_mode' must be a list of strings")

        return cls(
            start=start,
            end=end,
            archive=Path(archive),
            archive_format=archive_format,
            current=current,
            archive_mode=[TransferMode.from_str(mode) for mode in archive_mode],
        )

    def to_dict(self) -> dict[str, object]:
        """Return all fields as a dict."""
        return {
            "start": self.start,
            "end": self.end,
            "archive": str(self.archive),
            "archive_format": self.archive_format,
            "current": self.current,
            "archive_mode": [mode.to_str() for mode in self.archive_mode],
        }

    def determine_cycle_from_archive(self) -> int:
        """
        Determine the current cycle number based on files in the archive directory.

        Returns:
            The detected maximum cycle number, or `self.start` if no valid cycle
                can be inferred.

        Notes:
            - For printf-style archive formats, the number at the position of the
                first placeholder is considered. For other formats, the first sequence
                of digits found in the stem is considered.
        """

        # if the directory does not exist, use the starting cycle number
        if not self.archive.is_dir():
            logger.debug(
                f"Archive '{self.archive}' does not exist. Setting cycle number to start ({self.start})."
            )
            return self.start

        stem_pattern = Archiver._prepare_regex_pattern(self.archive_format)
        logger.debug(f"Stem pattern: {stem_pattern}.")

        # use start as default
        max_number = self.start
        for f in self.archive.iterdir():
            if not stem_pattern.search(f.stem):
                continue

            if (number := _extract_cycle(self.archive_format, f.stem)) is not None:
                max_number = max(max_number, number)

        return max_number


def _extract_cycle(archive_format: str, stem: str) -> int | None:
    """
    Extract the cycle number from the stem of an archived file.

    For printf-style archive formats, the number at the position of the first
    placeholder is used. For other formats, the first sequence of digits is used.

    Args:
        archive_format: The archive format of the loop job.
        stem: Stem of the archived file.

    Returns:
        The cycle number or `None` if no number could be extracted.
    """
    if is_printf_pattern(archive_format):
        # capture the digits matched by the first placeholder
        regex = re.sub(
            r"\\d(?:\{\d+\}|\+)",
            lambda m: f"({m.group(0)})",
            printf_to_regex(archive_format),
            count=1,
        )
    else:
        regex = r"(\d+)"

    if match := re.search(regex, stem):
        return int(match.group(1))

    return None
