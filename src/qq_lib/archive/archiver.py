# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING
lazy import re
lazy import shutil
lazy import socket
lazy from pathlib import Path

from qq_lib.core.logger import get_logger
lazy from qq_lib.core.common import is_printf_pattern, printf_to_regex, relocate_by_name
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.core.retryer import Retryer
lazy from qq_lib.properties.path_pattern import expand_relocated

if TYPE_CHECKING:
    from collections.abc import Iterable

    from qq_lib.batch.interface import AnyBatchClass
    from qq_lib.properties.path_pattern import PathPattern

logger = get_logger(__name__, show_time=True)


class Archiver:
    """
    Manages archiving and retrieval of job-related files.
    """

    def __init__(
        self,
        archive: Path,
        archive_format: str,
        input_machine: str,
        input_dir: Path,
        batch_system: AnyBatchClass,
        excluded_files: list[PathPattern],
        ignored_files: list[PathPattern],
        runtime_files: list[str] | None = None,
    ):
        """
        Initialize the Archiver.

        Args:
            archive: Absolute path to the job's archive directory.
            archive_format: Printf-style or regex pattern describing archived filenames.
            input_machine: The hostname from which the job was submitted.
            input_dir: The directory from which the job was submitted.
            batch_system: The batch system which manages the job.
            excluded_files: Patterns matching files that were explicitly excluded
                from the working directory and should not be fetched from archive.
            ignored_files: Patterns matching files that are ignored and should be neither
                archived nor fetched from archive.
            runtime_files: Names of the job's standard output and standard error files.
                These are qq runtime files and are never archived from the working directory.
        """
        self._batch_system = batch_system
        self._archive = archive
        self._archive_format = archive_format
        self._input_machine = input_machine
        self._input_dir = input_dir
        self._excluded_files = excluded_files
        self._ignored_files = ignored_files
        self._runtime_files = set(runtime_files or [])

    @property
    def archive(self) -> Path:
        """
        Returns the absolute path to the archive.
        """
        return self._archive

    def make_archive_dir(self) -> None:
        """
        Create the archive directory in the job's input directory if it does not already exist.
        """
        logger.debug(
            f"Attempting to create an archive '{self._archive}' on '{self._input_machine}'."
        )
        self._batch_system.make_remote_dir(self._input_machine, self._archive)

    def from_archive(self, dir: Path, cycle: int | None = None) -> None:
        """
        Fetch files from the archive to job's working directory.

        This method retrieves files from the archive that match the
        configured archive pattern. If a cycle number is provided, only
        files corresponding to that cycle (for printf-style patterns) are
        fetched. If no cycle is provided, all files matching the pattern
        in the archive are fetched.

        Files that were explicitly excluded via the `exclude` submission option are not fetched.

        Args:
            dir: The directory where files will be copied to.
            cycle: The cycle number to filter files for.
                Only relevant for printf-style patterns. If `None`, all
                matching files are fetched. Defaults to `None`.

        Raises:
            QQError: If file transfer fails.
        """
        if not (
            files := self.get_files_matching_pattern(
                self._archive, self._input_machine, self._archive_format, cycle, False
            )
        ):
            logger.debug("Nothing to fetch from archive.")
            return

        # files that were explicitly excluded via the `exclude` submission option are not fetched
        # as are not fetched files that are explicitly ignored via the `ignore` submission option
        exclude = self._get_excluded_from_copying_from_archive()
        logger.debug(
            f"Files that are excluded or ignored from being copied from the archive: {exclude}."
        )

        files = [file for file in files if file not in exclude]
        logger.debug(f"Files to fetch from archive: {files}.")

        Retryer(
            self._batch_system.sync_selected,
            self._archive,
            dir,
            self._input_machine,
            socket.getfqdn(),
            files,
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

    def to_archive(self, dir: Path, included_files: list[Path]) -> None:
        """
        Archive all files matching the archive format in the specified directory.

        Copies all files matching the archive pattern from directory
        `dir` to the archive directory. After successfully transferring
        the files, they are removed from the working directory.

        Files that were explicitly included via the `include` submission option are not archived.

        Args:
            dir: The directory containing files to archive.
            included_files: Original paths of the files that were copied to the root of `dir`
                because they were explicitly included via the `include` submission option.

        Raises:
            QQError: If file transfer or removal fails.
        """
        if not (
            files := self.copy_to_archive(
                dir, None, self._input_machine, included_files
            )
        ):
            return

        # remove the archived files
        Retryer(
            self._remove_files,
            files,
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

    def copy_to_archive(
        self,
        dir: Path,
        host: str | None,
        archive_host: str | None,
        included_files: list[Path],
        selected: list[Path] | None = None,
    ) -> list[Path]:
        """
        Copy all files matching the archive format from the specified directory to the archive.

        The files are not removed from `dir`. Files that were explicitly included
        via the `include` submission option or ignored via the `ignore` submission option
        are not archived.

        Args:
            dir: The directory containing files to archive.
            host: Hostname of the machine on which `dir` is located,
                or None if it is available from the current machine.
            archive_host: Hostname of the machine on which the archive is located,
                or None if it is available from the current machine.
            included_files: Original paths of the files that were copied to the root of `dir`
                because they were explicitly included via the `include` submission option.
            selected: If provided, only files from this list (absolute paths in `dir`)
                are archived.

        Returns:
            Absolute paths of the archived files in `dir`.

        Raises:
            QQError: If the file transfer fails.
        """
        if not (
            files := self.get_files_matching_pattern(
                dir, host, self._archive_format, None, False
            )
        ):
            logger.debug("Nothing to archive.")
            return []

        # files that were explicitly included via the `include` submission option are not archived
        # as well as files that are explicitly ignored via the `ignore` submission option
        exclude = self._get_excluded_from_copying_to_archive(dir, host, included_files)
        logger.debug(
            f"Files that are excluded or ignored from being copied to the archive: {exclude}."
        )
        files = [file for file in files if file not in exclude]

        if selected is not None:
            chosen = {logical_resolve(file) for file in selected}
            files = [file for file in files if file in chosen]

        if not files:
            logger.debug("Nothing to archive.")
            return []

        logger.debug(f"Files to archive: {files}.")

        Retryer(
            self._batch_system.sync_selected,
            dir,
            self._archive,
            host or socket.getfqdn(),
            archive_host,
            files,
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

        return files

    def archive_runtime_files(self, job_name: str, cycle: int) -> None:
        """
        Archive qq runtime files from a specific job located in the input directory.

        The archived files are moved from the input directory to the archive directory.

        Ensure that `job_name` does not contain special regex characters, or that any such
        characters are properly escaped.

        This function will archive all files whose names match `job_name`, regardless
        of whether they have any qq-specific suffixes.

        Args:
            job_name: The name of the job.
            cycle: Cycle number for which the files should be archived.

        Raises:
            QQError: If moving the runtime files fails.
        """
        if not (
            files := self.get_files_matching_pattern(
                self._input_dir,
                self._input_machine,
                # only use the stem of the job name, the extension will not be matched
                job_name.split(".", maxsplit=1)[0],
                # we do not need to use the cycle number here since the job_name should already be expanded
                cycle=None,
                include_qq_files=True,
            )
        ):
            logger.debug("No qq runtime files to archive.")
            return

        # the files are renamed to conform the the archive format
        moved_files = [
            self._archive / f"{self._archive_format % cycle}{f.suffix}" for f in files
        ]

        logger.debug(f"qq runtime files to archive: {files}.")
        logger.debug(f"qq runtime files after moving: {moved_files}.")

        Retryer(
            self._batch_system.move_remote_files,
            self._input_machine,
            files,
            moved_files,
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

    def get_files_matching_pattern(
        self,
        directory: Path,
        host: str | None,
        pattern: str,
        cycle: int | None = None,
        include_qq_files: bool = False,
    ) -> list[Path]:
        """
        Determine which files in a directory match a given pattern.

        Args:
            directory: Directory to search for files.
            host: Hostname if the directory is remote,
                or None if it is available from the current machine.
            pattern: A printf-style or regex pattern to match file stems.
            cycle: Optional cycle number for printf-style patterns.
                If provided, only files corresponding to that loop are returned.
                If `None`, all matching files are returned. Defaults to `None`.
            include_qq_files: Whether to include qq runtime files. Defaults to False.

        Returns:
            A list of absolute (logical) paths to matching files.

        Notes:
            qq info files and qq output files are always qq runtime files. Files with
            the suffixes of the job's standard output and standard error are only qq runtime
            files if they are the job's own standard output and standard error files,
            since other programs use these suffixes too.
        """
        if cycle and is_printf_pattern(pattern):
            try:
                # try inserting the loop number into the printf pattern
                regex = re.compile(f"{pattern % cycle}")
            except Exception:
                logger.debug(
                    f"Ignoring loop number since the provided pattern ('{pattern}') does not support it."
                )
                regex = Archiver._prepare_regex_pattern(pattern)
        else:
            logger.debug(
                f"Loop number not specified or the provided pattern ('{pattern}') does not support it."
            )
            regex = Archiver._prepare_regex_pattern(pattern)

        logger.debug(f"Regex for matching: {regex}.")

        # the directory must exist
        if host and host != socket.getfqdn():
            # remote directory
            available_files: list[Path] = Retryer(
                self._batch_system.list_remote_dir,
                host,
                directory,
                max_tries=CFG.archiver.retry_tries,
                wait_seconds=CFG.archiver.retry_wait,
            ).run()
        else:
            # local directory
            available_files = list(directory.iterdir())

        logger.debug(f"All available files: {available_files}.")
        if include_qq_files:
            # the stem of the file must contain the regex pattern
            return [logical_resolve(f) for f in available_files if regex.search(f.stem)]
        return [
            logical_resolve(f)
            for f in available_files
            if regex.search(f.stem) and not self._is_runtime_file(f)
        ]

    def _is_runtime_file(self, file: Path) -> bool:
        """
        Check whether a file is a qq runtime file.

        Args:
            file: The file to check.

        Returns:
            True if the file is a qq info file, a qq output file, or the job's own
            standard output or standard error file. False otherwise.
        """
        if file.suffix in {CFG.suffixes.qq_info, CFG.suffixes.qq_out}:
            return True

        return file.name in self._runtime_files

    def _get_excluded_from_copying_to_archive(
        self, dir: Path, host: str | None, included_files: list[Path]
    ) -> list[Path]:
        """
        Return paths that must not be copied to the archive.

        Collects the files ignored and explicitly included by the user,
        and the archive directory itself. Duplicates are removed,
        preserving the order of first occurrence.

        The patterns of ignored files are expanded in `dir` at the moment of the call,
        so they also match files created by the job.

        Args:
            dir: The directory from which we are archiving the files.
            host: Hostname of the machine on which `dir` is located,
                or None if it is available from the current machine.
            included_files: Original paths of the files that were copied to the root of `dir`
                because they were explicitly included via the `include` submission option.

        Returns:
            Paths that should not be copied to the archive.
        """
        # archiving moves files from `dir` to the archive, so a pattern pointing into the archive
        # matches the files in `dir` with the same location relative to the archive,
        # other patterns inside the input directory match the files in `dir` with the same location
        # relative to the input directory (`dir` mirrors the input directory)
        ignored = Retryer(
            expand_relocated,
            self._ignored_files,
            [self._archive, self._input_dir],
            dir,
            host,
            self._input_machine,
            self._batch_system.expand_patterns,
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

        return list(
            dict.fromkeys(
                [
                    *ignored,
                    *relocate_by_name([*included_files, self._archive], dir),
                ]
            )
        )

    def _get_excluded_from_copying_from_archive(self) -> list[Path]:
        """
        Return paths that must not be copied from the archive.

        Collects files ignored and explicitly excluded by the user.
        The patterns are expanded at the moment of the call.

        Returns:
            Paths that should not be copied from the archive.
        """
        return Retryer(
            self._batch_system.expand_patterns,
            self._input_machine,
            [*self._ignored_files, *self._excluded_files],
            max_tries=CFG.archiver.retry_tries,
            wait_seconds=CFG.archiver.retry_wait,
        ).run()

    def create_init_file(self, cycle: int) -> None:
        """
        Create an empty init file for the given cycle.
        Used as a fallback when no valid archive file is produced, ensuring
        the next iteration of the loop job can proceed normally.
        Args:
            cycle: The index of the next cycle of the loop job.
        """
        Path(f"{self._archive_format % cycle}.init").touch()

    @staticmethod
    def _prepare_regex_pattern(pattern: str) -> re.Pattern[str]:
        """
        Convert a printf-style pattern or regex string into a compiled regex.

        Args:
            pattern: The pattern to convert.

        Returns:
            Compiled regex pattern that can be used for matching.
        """
        if is_printf_pattern(pattern):
            pattern = printf_to_regex(pattern)

        return re.compile(pattern)

    @staticmethod
    def _remove_files(files: Iterable[Path]) -> None:
        """
        Remove a list of files or directories from the filesystem.

        Args:
            files: Files or directories to delete.

        Raises:
            OSError: If file or directory removal fails for any file.
        """
        for file in files:
            if file.is_symlink() or not file.is_dir():
                file.unlink()
            else:
                shutil.rmtree(file)
