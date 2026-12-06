# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import os
import shlex
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Self

from qq_lib.core.error import QQError

# characters that make a pattern a glob pattern
_GLOB_CHARACTERS = ("*", "?", "[")

# printed by the expansion script before the expanded paths,
# so that anything printed by the shell's startup files can be skipped
_EXPANSION_MARKER = "qq-pattern-expansion"

# bash script that expands path patterns and prints the resulting paths separated by NUL;
# the same script is used whether it runs locally or on a remote host,
# so that patterns are always expanded the same way
_EXPANSION_SCRIPT = """\
# unsetting GLOBIGNORE also unsets dotglob, so it has to come first
unset GLOBIGNORE
shopt -s globstar dotglob nullglob
shopt -u failglob nocaseglob extglob
# with an empty IFS, an unquoted variable undergoes pathname expansion but no word splitting
IFS=
patterns=({patterns})
printf '%s\\0' {marker}
for pattern in "${{patterns[@]}}"; do
    for path in $pattern; do
        printf '%s\\0' "$path"
    done
done
"""


@dataclass(frozen=True)
class PathPattern:
    """
    Absolute path to a file or directory, or an absolute glob pattern matching files and directories.

    Patterns are stored unexpanded and are only expanded when they are used
    (see `BatchInterface.expand_patterns`), so that they match the files
    existing at that moment.

    A path without glob characters (`*`, `?`, `[`) always expands to itself,
    even if no such file exists.
    """

    pattern: str

    def __post_init__(self) -> None:
        if not self.pattern:
            raise QQError("Path or pattern must not be empty")

        if "\0" in self.pattern:
            raise QQError(
                f"Path or pattern '{self.pattern}' must not contain a NUL character"
            )

        if not self.pattern.startswith("/"):
            raise QQError(f"Path or pattern '{self.pattern}' is not absolute")

    @classmethod
    def from_str(cls, pattern: str, directory: Path) -> Self:
        """
        Create a pattern from a path or glob pattern provided by the user.

        Relative patterns are anchored to `directory`. `.` and `..` components
        are collapsed lexically.

        Args:
            pattern: Path or glob pattern, relative or absolute.
            directory: Directory to anchor a relative pattern to.

        Returns:
            An absolute path pattern.

        Raises:
            QQError: If the pattern is empty or contains a NUL character.
        """
        if not pattern:
            raise QQError("Path or pattern must not be empty")

        # we use os.path.join instead of Path.joinpath because
        # it keeps the pattern as provided, including a trailing slash
        joined = os.path.join(directory, pattern)  # noqa: PTH118
        # a trailing slash makes a glob pattern match only directories, so it must be kept
        normalized = os.path.normpath(joined)
        if joined.endswith("/") and normalized != "/":
            normalized += "/"

        return cls(normalized)

    def __str__(self) -> str:
        return self.pattern

    def is_glob(self) -> bool:
        """
        Return whether the pattern contains glob characters.

        Returns:
            True if the pattern is a glob pattern, False if it is a plain path.
        """
        return any(char in self.pattern for char in _GLOB_CHARACTERS)

    def base_dir(self) -> Path:
        """
        Return the deepest directory that contains all paths the pattern can match.

        This is the part of the pattern preceding the first component with glob characters.
        For a plain path, this is its parent directory.

        Returns:
            Absolute path to the base directory.
        """
        parts = PurePosixPath(self.pattern).parts
        for i, part in enumerate(parts):
            if any(char in part for char in _GLOB_CHARACTERS):
                return Path(*parts[:i])

        return Path(*parts[:-1]) if len(parts) > 1 else Path(parts[0])

    def relocate(self, source: Path, destination: Path) -> PathPattern:
        """
        Create a pattern matching the counterparts of the matched files in another directory.

        Patterns inside `source` keep their location relative to `source`.
        Other patterns are matched by their last component, i.e., by file name.

        Args:
            source: Directory the pattern is relative to.
            destination: Directory the files were placed in.

        Returns:
            The relocated pattern.
        """
        parts = PurePosixPath(self.pattern).parts
        source_parts = PurePosixPath(source).parts
        trailing_slash = "/" if self.pattern.endswith("/") and len(parts) > 1 else ""

        if (
            len(parts) > len(source_parts)
            and parts[: len(source_parts)] == source_parts
        ):
            relative = parts[len(source_parts) :]
        else:
            relative = parts[-1:]

        # unlike Path, os.path.join keeps the components of the pattern as they are
        return PathPattern(
            f"{os.path.join(destination, *relative)}{trailing_slash}"  # noqa: PTH118
        )


def build_expansion_script(patterns: list[PathPattern]) -> str:
    """
    Build a bash script that expands the provided patterns.

    Args:
        patterns: Patterns to expand.

    Returns:
        A bash script printing the marker and the expanded paths, each followed by a NUL character.
    """
    return _EXPANSION_SCRIPT.format(
        patterns=" ".join(shlex.quote(p.pattern) for p in patterns),
        marker=_EXPANSION_MARKER,
    )


def parse_expansion_output(output: bytes) -> list[Path]:
    """
    Parse the output of the expansion script.

    Anything printed before the marker (e.g., by the shell's startup files) is skipped.

    Args:
        output: Standard output of the expansion script.

    Returns:
        Expanded paths in the order in which they were printed.

    Raises:
        QQError: If the output does not contain the marker.
    """
    items = output.split(b"\0")
    marker = _EXPANSION_MARKER.encode()

    # the output may start with anything printed by the shell
    # so the marker is not necessarily the first item
    for i, item in enumerate(items):
        if item.endswith(marker):
            # the output ends with a NUL character, so the last item is always empty
            return [Path(os.fsdecode(path)) for path in items[i + 1 : -1]]

    raise QQError("Could not expand paths: the output of the shell is not valid")
