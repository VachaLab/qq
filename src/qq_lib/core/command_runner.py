# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


from typing import TYPE_CHECKING, Any, NoReturn, Self
lazy import getpass
lazy import os
lazy import sys
lazy import threading
lazy from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
lazy from pathlib import Path

lazy from qq_lib.batch.interface import BatchInterface, BatchJobInterface
lazy from qq_lib.core.common import delayed_spinner, get_info_files, translate_server
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.info import Informer

if TYPE_CHECKING:
    import logging
    from collections.abc import Callable


class CommandRunner:
    """
    Runs a job operation against one or more qq jobs.

    Resolves and prepares informers in parallel using a thread pool, then
    executes the callback serially on the main thread in the original order,
    starting as soon as the next-in-order preparation completes.

    All exceptions are caught internally and converted to `sys.exit` calls.
    Specific exception types can be handled gracefully via `on_exception`.

    Attributes:
        n_jobs: The total number of jobs to run.
        encountered_errors: A dictionary mapping
            job indices to exceptions encountered during preparation or execution.
    """

    def __init__(
        self,
        job_ids: tuple[str, ...],
        directories: tuple[Path, ...],
        all: bool,
        server: str | None,
        callback: Callable,
        logger: logging.Logger,
        *args: Any,
        recursive: bool = False,
        n_threads: int = 1,
        **kwargs: Any,
    ):
        """
        Initialize a CommandRunner.

        Args:
            job_ids: List of batch job IDs to operate on.
            directories: List of directories to search for qq jobs in.
                If `job_ids` and `directories` are both empty and `all` is `False`, the current directory is searched for jobs.
            all: Collect all qq jobs for the given user on the given server.
            server: The batch server to collect qq jobs from. If `None`, the local batch server is used.
                The server can be specified as a shortcut.
            callback: The operation to perform on each resolved Informer.
                The informer is passed as the first argument, followed by `*args` and `**kwargs`.
            logger: Logger instance used for error and critical messages.
                Should be the module-level logger of the calling CLI module.
            *args: Additional positional arguments forwarded to `callback`.
            recursive: Search the directories recursively. Only relevant if `directories` are provided.
            n_threads: Number of threads for parallel informer resolution. Defaults to 1 (serial).
            **kwargs: Additional keyword arguments forwarded to `callback`.
        """
        self._job_ids = job_ids
        self._directories = directories
        self._all = all
        self._user = getpass.getuser()
        self._server = translate_server(server) if server else None
        if not self._job_ids and not self._directories and not all:
            self._directories = [Path.cwd()]
        self._recursive = recursive

        self._callback = callback
        self._args = args
        self._kwargs = kwargs

        self._batch_system = BatchInterface.from_env_var_or_guess()
        self._logger = logger
        self._exception_handlers: dict[type[Exception], Callable] = {}
        self._n_threads = n_threads

        self.n_jobs = 0
        self.current_iteration = 0
        self.encountered_errors: dict[int, Exception] = {}

    def on_exception(self, exc_type: type[Exception], handler: Callable) -> Self:
        """
        Register an exception handler for a specific exception type.

        Registered handlers are invoked when the callback or the preparation
        step raises the given exception type. Unregistered exception types
        propagate up and cause the process to exit.

        Args:
            exc_type: The exception type to handle.
            handler: Function to call when `exc_type` is raised.
                Must accept two arguments: the exception instance and
                a reference to this `CommandRunner`.

        Returns:
            Self for chaining.
        """
        self._exception_handlers[exc_type] = handler
        return self

    def run(self) -> NoReturn:
        """
        Resolve all jobs, execute the callback for each, and exit the process.

        Resolves informers from job IDs or info files in the target directory,
        prepares them in parallel, and executes the registered callback for each
        job in the original order. Registered exception handlers are invoked for
        known error types; all other exceptions cause the process to exit.

        This method never returns. It always terminates with `sys.exit`:
            - Exit code 0 on success.
            - Exit code `CFG.exit_codes.default` on `QQError`.
            - Exit code `CFG.exit_codes.unexpected_error` on any other exception.
        """
        try:
            with delayed_spinner("Collecting jobs..."):
                targets = self._build_targets()

            self._run_pipeline(targets)
            sys.exit(0)
        except QQError as e:
            self._logger.error(e.terminated)
            sys.exit(CFG.exit_codes.default)
        except Exception as e:
            self._logger.critical(e, exc_info=True, stack_info=True)
            sys.exit(CFG.exit_codes.unexpected_error)

    def _build_targets(self) -> list[Callable[[], Informer]]:
        """
        Build a list of callables that each resolve and prepare one Informer.

        If job IDs were provided, each target resolves via `Informer.from_job_id`.
        Otherwise, the specified (or current) directory is searched for qq info files
        and each target resolves via `Informer.from_file`.

        Each target then also reloads the informer's batch info.

        Returns:
            One callable per job.

        Raises:
            QQError: If no job IDs were given and no info files were found in the current directory.
        """
        if self._server and not self._all:
            self._logger.warning(
                "Server is only used with --all. Ignoring server option."
            )
            self._server = None

        targets: list[Callable[[], Informer]] = []

        batch_jobs = []
        if self._job_ids:
            batch_jobs.extend(
                self._batch_system.get_batch_jobs_from_ids(list(self._job_ids))
            )
        if self._all:
            batch_jobs.extend(
                self._batch_system.get_unfinished_batch_jobs(self._user, self._server)
            )

        if batch_jobs:
            targets.extend(self._build_targets_from_batch_jobs(batch_jobs))

        if self._directories:
            targets.extend(self._build_targets_from_files(list(self._directories)))

        if not targets:
            if not self._job_ids and not self._all:
                raise QQError("No qq job info file found")
            raise QQError("No jobs found")

        return targets

    def _build_targets_from_batch_jobs(
        self,
        jobs: list[BatchJobInterface],
    ) -> list[Callable[[], Informer]]:
        """
        Build preparation targets from a list of batch jobs.

        Args:
            jobs: The batch jobs to resolve.

        Returns:
            Per-job preparation callables.
        """
        return [lambda bj=batch_job: Informer.from_batch_job(bj) for batch_job in jobs]

    def _build_targets_from_files(
        self,
        directories: list[Path],
    ) -> list[Callable[[], Informer]]:
        """
        Build preparation targets from qq info files across multiple directories.

        Directories are searched in order. Each target loads an `Informer`
        from a file and queries the batch system for its info individually.

        Args:
            directories: Directories to search for info files.

        Returns:
            Per-job preparation callables.
        """

        def _resolve_and_prepare(path: Path) -> Informer:
            informer = Informer.from_file(path)
            informer.load_batch_info()
            return informer

        info_files = self._collect_info_files(directories)

        return [lambda f=info_file: _resolve_and_prepare(f) for info_file in info_files]

    def _collect_info_files(self, directories: list[Path]) -> list[Path]:
        """
        Collect qq info files from the given directories.

        Without `recursive`, only the given directories are searched.
        With `recursive`, their subdirectories are searched too, in parallel,
        but the search does not descend into the directory of a qq job
        (a directory containing at least one info file). Each directory is
        searched at most once, even if the given directories overlap.
        Symlinked directories are not followed.

        The result is in the same order as a sorted top-down walk would give,
        regardless of the order in which the directories were searched.

        Args:
            directories: The directories to search.

        Returns:
            Paths to the info files found, in a deterministic order.
        """
        seen: set[Path] = set()
        found: list[tuple[int, tuple[str, ...], list[Path]]] = []

        def visit(directory: Path) -> tuple[list[Path], list[Path]]:
            """Return the info files in a directory and, if it is not a job directory, its subdirectories."""
            try:
                info_files = get_info_files(directory)
                if info_files or not self._recursive:
                    return info_files, []

                with os.scandir(directory) as entries:
                    subdirs = [
                        directory / entry.name
                        for entry in entries
                        # do not follow links to avoid getting stuck in an infinite loop
                        if entry.is_dir(follow_symlinks=False)
                    ]
            except OSError as e:
                self._logger.warning(f"Could not search '{directory}': {e.strerror}")
                return [], []
            return [], subdirs

        with ThreadPoolExecutor(
            max_workers=CFG.parallelization_options.search_max_threads
        ) as executor:
            # roots are processed one after another so that overlapping roots
            # are deduplicated in favour of the earlier one
            for root_index, root in enumerate(directories):
                root_key = root.resolve()
                if root_key in seen:
                    continue
                seen.add(root_key)

                pending: dict[Future, tuple[Path, Path]] = {
                    executor.submit(visit, root): (root, root_key)
                }

                while pending:
                    done, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in done:
                        directory, key = pending.pop(future)
                        info_files, subdirs = future.result()
                        if info_files:
                            found.append(
                                (
                                    root_index,
                                    directory.relative_to(root).parts,
                                    info_files,
                                )
                            )
                        for subdir in subdirs:
                            # symlinks are not followed, so no resolve() is needed
                            subdir_key = key / subdir.name
                            if subdir_key not in seen:
                                seen.add(subdir_key)
                                pending[executor.submit(visit, subdir)] = (
                                    subdir,
                                    subdir_key,
                                )

        found.sort(key=lambda item: (item[0], item[1]))
        return [file for _, _, files in found for file in files]

    def _run_pipeline(self, targets: list[Callable[[], Informer]]) -> None:
        """
        Run the prepare-then-execute pipeline.

        Submits all targets to a thread pool for parallel preparation.
        The main thread waits on a condition variable and executes each
        job's callback as soon as it is the next in order, ensuring output
        and side effects follow the original job order.

        Failed preparations and executions are passed to `_handle_error`.

        Args:
            targets: List of callables that each resolve and prepare one Informer.
        """
        self.n_jobs = len(targets)
        results: list[Informer | Exception | None] = [None] * self.n_jobs
        lock = threading.Lock()
        ready = threading.Condition(lock)

        def prepare(index: int, target: Callable[[], Informer]) -> None:
            """
            Execute a single target and store its result or exception.

            Notifies the main thread upon completion so it can check whether
            the next-in-order result is available.

            Args:
                index: The position of this target in the original order.
                target: The callable to execute.
            """
            try:
                result: Informer | Exception = target()
            except Exception as e:
                result = e

            with ready:
                results[index] = result
                ready.notify()

        with ThreadPoolExecutor(max_workers=self._n_threads) as executor:
            # submit all preparation tasks to the thread pool
            for i, target in enumerate(targets):
                executor.submit(prepare, i, target)

            # process results in order on the main thread
            next_index = 0
            try:
                with ready:
                    while next_index < self.n_jobs:
                        # block the main thread until the next result is available
                        # later jobs may finish first, but we wait for the one we need
                        while results[next_index] is None:
                            ready.wait()

                        self.current_iteration += 1
                        result = results[next_index]
                        next_index += 1

                        # handle error or execute the callback
                        if isinstance(result, Exception):
                            self._handle_error(result)
                        elif isinstance(result, Informer):
                            self._execute(result)
                        else:
                            raise TypeError(
                                f"Unexpected result type: {type(result)}. This is a bug, please report it"
                            )
            except BaseException:
                # on Ctrl+C, sys.exit or an unhandled error, do not wait
                # for the preparation of the remaining jobs
                executor.shutdown(wait=False, cancel_futures=True)
                raise

    def _execute(self, informer: Informer) -> None:
        """
        Run the callback on a prepared informer.

        Args:
            informer: A resolved and prepared Informer.
        """
        try:
            self._callback(informer, *self._args, **self._kwargs)
        except tuple(self._exception_handlers.keys()) as e:
            self._handle_error(e)

    def _handle_error(self, error: Exception) -> None:
        """
        Handle an exception using registered handlers, or re-raise.

        Args:
            error: The exception to handle.

        Raises:
            Exception: If no handler is registered for the exception type.
        """
        self.encountered_errors[self.current_iteration] = error
        # use the handler registered for the most specific type of the exception,
        # including its parent classes (e.g., QQError for QQJobMismatchError)
        for exception_type in type(error).__mro__:
            if handler := self._exception_handlers.get(exception_type):
                handler(error, self)
                return

        raise error
