# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import Any, NoReturn
lazy import sys
lazy from concurrent.futures import ThreadPoolExecutor
lazy from pathlib import Path

import click
from click_option_group import optgroup
lazy from click.shell_completion import CompletionItem

from qq_lib.core.click_format import GNUHelpColorsCommand
from qq_lib.core.common import (
    available_job_types,
    available_work_dirs,
    default_resubmit_from_hosts,
    get_runtime_files,
)
from qq_lib.core.config import CFG
from qq_lib.core.logger import get_logger
lazy from qq_lib.core.error import QQError
lazy from qq_lib.core.logical_paths import logical_resolve
lazy from qq_lib.submit.factory import SubmitterFactory

logger = get_logger(__name__)


def complete_script(
    _ctx: click.Context, _param: click.Parameter, incomplete: str
) -> list[CompletionItem]:
    """
    Return completion items for script files and directories matching the incomplete string.

    If incomplete is a directory or resolves to one, lists files and subdirectories
    inside it. Otherwise, lists files and directories in the parent directory
    matching the prefix, expanding any glob patterns in the parent path.
    """
    incomplete_path = Path(incomplete)

    if incomplete_path.is_dir():
        search_dir = incomplete_path
        prefix = ""
    else:
        search_dir = incomplete_path.parent
        prefix = incomplete_path.name

    try:
        items = search_dir.iterdir()
    except FileNotFoundError:
        # parent contains a glob pattern - expand it and collect from all matches
        items = (
            child
            for expanded in Path(search_dir.parent).glob(search_dir.name)
            if expanded.is_dir()
            for child in expanded.iterdir()
        )

    return [
        CompletionItem(str(path), type="file")
        for path in items
        if path.name.startswith(prefix)
    ]


# Note that all options must be part of an optgroup otherwise Parser breaks.
@click.command(
    short_help="Submit a job to the batch system.",
    help=f"""
Submit one or more qq jobs to the batch system from the command line.

{click.style("SCRIPT...", fg="green")}   One or more paths to the scripts to submit.

All the options can also be specified inside the submitted script itself
using qq directives of this format: `# qq <option> <value>`.

Command-line options apply to all submitted scripts, but each script's own qq directives are respected individually.
When submitting multiple scripts, each script must be in its own directory and the directories must not be nested.
""",
    cls=GNUHelpColorsCommand,
    help_options_color="bright_blue",
)
@click.argument(
    "scripts",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, readable=True, path_type=str
    ),
    metavar=click.style("SCRIPT...", fg="green"),
    nargs=-1,
    required=True,
    shell_complete=complete_script,
)
@optgroup.group(f"{click.style('General settings', fg='yellow')}")
@optgroup.option(
    "--queue",
    "-q",
    type=str,
    default=None,
    help="Name of the queue to submit the job to.",
)
@optgroup.option(
    "-s",
    "--server",
    type=str,
    default=None,
    help="Name of the batch server to submit the job to. If not specified, the job is submitted to the default batch server.\n"
    "Only supported on Metacentrum-family clusters.",
)
@optgroup.option(
    "--account",
    type=str,
    default=None,
    help="Account to use for the job. Only needed in environments with accounting (e.g., IT4Innovations).",
)
@optgroup.option(
    "-n",
    "--name",
    type=str,
    default=None,
    help="Name of the job. Defaults to the script name. Letters, digits, underscores, and dashes only. "
    "For loop jobs, the cycle number is appended.",
)
@optgroup.option(
    "--job-type",
    type=str,
    default=None,
    help=f"Type of the job. Defaults to {click.style('standard', bold=True)}. Available types: {available_job_types()}.",
)
@optgroup.option(
    "--exclude",
    type=str,
    default=None,
    help=(
        f"Colon-, comma-, or space-separated list of files or directories that should {click.style('not', bold=True)} be copied to the working directory.\n"
        "Paths to files and directories to exclude must be absolute or relative to the input directory.\n"
        "You can use glob patterns to match multiple files or directories.\n"
        f"Excluded files and directories that the job creates in the working directory {click.style('will', bold=True)} be copied back to the input directory.\n"
    ),
)
@optgroup.option(
    "--include",
    type=str,
    default=None,
    help=(
        f"Colon-, comma-, or space-separated list of files or directories to copy into the working directory "
        f"in addition to the input directory contents.\n"
        f"These files are {click.style('not', bold=True)} copied back after job completion. "
        f"Paths must be absolute or relative to the input directory.\n"
        "You can use glob patterns to match multiple files or directories.\n"
    ),
)
@optgroup.option(
    "--ignore",
    type=str,
    default=None,
    help=(
        "Colon-, comma-, or space-separated list of files or directories to ignore in all transfer operations.\n"
        "These files are neither copied to the working directory nor copied back after job completion.\n"
        "Paths to files and directories to ignore must be absolute or relative to the input directory.\n"
        "You can use glob patterns to match multiple files or directories.\n"
    ),
)
@optgroup.option(
    "--depend",
    type=str,
    default=None,
    help=(
        f"Comma- or space-separated list of job dependencies in the format '<type>=<job_id>[:<job_id>...]'.\n"
        f"Available types: {click.style('after', bold=True)} (after start), {click.style('afterok', bold=True)} (after success), "
        f"{click.style('afternotok', bold=True)} (after failure/kill), {click.style('afterany', bold=True)} (after completion regardless of outcome).\n"
        f"Multiple job IDs in one expression (colon-separated) require {click.style('all', bold=True)} listed jobs to satisfy the condition. "
        f"Multiple expressions must {click.style('all', bold=True)} be satisfied before the job starts.\n"
        f"Examples: 'afterok=1234', 'after=456:789', 'afterok=123,afternotok=678'."
    ),
)
@optgroup.option(
    "--transfer-mode",
    type=str,
    default=None,
    help=(
        f"Colon-, comma-, or space-separated list of transfer modes controlling when working directory files are transferred to the input directory.\n"
        f"Modes: {click.style('success', bold=True)} (exit code 0), {click.style('failure', bold=True)} (non-zero exit code), "
        f"{click.style('always', bold=True)}, {click.style('never', bold=True)}, "
        f"or a specific {click.style('exit code', bold=True)} number (e.g., 42). Combine modes; files transfer if {click.style('any', bold=True)} apply.\n"
        f"Defaults to {click.style(CFG.transfer_files_options.default_transfer_mode, bold=True)}. On transfer, the working directory is deleted; otherwise it is preserved.\n"
        f"Killed jobs are {click.style('never', bold=True)} transferred automatically. Ignored if the input directory is used as the working directory.\n"
        f"Examples: 'success', 'always', 'success:42', '1 2 3'.\n"
    ),
)
@optgroup.option(
    "--interpreter",
    type=str,
    default=None,
    help=f"Executable name or absolute path of the interpreter used to run the submitted script, including options for the interpreter.\n"
    f"The interpreter must be available on the computing node. Defaults to {click.style(CFG.runner.default_interpreter, bold=True)}.",
)
@optgroup.option(
    "--batch-system",
    type=str,
    default=None,
    help=f"Name of the batch system used to submit the job. If not specified, the value of the environment variable '{CFG.env_vars.batch_system}' is used or the system is auto-detected.",
)
@optgroup.group(
    f"{click.style('Requested resources', fg='yellow')}",
    help="Memory and storage sizes are specified as 'N<unit>' where unit is one of b, kb, mb, gb, tb, pb (e.g., 500mb, 32gb).",
)
@optgroup.option(
    "--nnodes",
    type=int,
    default=None,
    help="Number of nodes to allocate for the job.",
)
@optgroup.option(
    "--ncpus-per-node",
    type=int,
    default=None,
    help="Number of CPU cores to allocate per node.",
)
@optgroup.option(
    "--ncpus",
    type=int,
    default=None,
    help=f"Total number of CPU cores to allocate for the job. Overrides {click.style('--ncpus-per-node', bold=True)}.",
)
@optgroup.option(
    "--mem-per-cpu",
    type=str,
    default=None,
    help="Memory to allocate per CPU core.",
)
@optgroup.option(
    "--mem-per-node",
    type=str,
    default=None,
    help=f"Memory to allocate per node. Overrides {click.style('--mem-per-cpu', bold=True)}.",
)
@optgroup.option(
    "--mem",
    type=str,
    default=None,
    help=f"Total memory to allocate for the job. Overrides {click.style('--mem-per-cpu', bold=True)} and {click.style('--mem-per-node', bold=True)}.",
)
@optgroup.option(
    "--ngpus-per-node",
    type=int,
    default=None,
    help="Number of GPUs to allocate per node.",
)
@optgroup.option(
    "--ngpus",
    type=int,
    default=None,
    help=f"Total number of GPUs to allocate for the job. Overrides {click.style('--ngpus-per-node', bold=True)}.",
)
@optgroup.option(
    "--walltime",
    type=str,
    default=None,
    help="Maximum runtime for the job. Examples: '1d', '12h', '10m', '24:00:00'.",
)
@optgroup.option(
    "--work-dir",
    "--workdir",
    type=str,
    default=None,
    help=f"Type of working directory to use for the job. Available types: {available_work_dirs()}.",
)
@optgroup.option(
    "--work-size-per-cpu",
    "--worksize-per-cpu",
    type=str,
    default=None,
    help="Storage to allocate per CPU core.",
)
@optgroup.option(
    "--work-size-per-node",
    "--worksize-per-node",
    type=str,
    default=None,
    help=f"Storage to allocate per node. Overrides {click.style('--work-size-per-cpu', bold=True)}.",
)
@optgroup.option(
    "--work-size",
    "--worksize",
    type=str,
    default=None,
    help=f"Total storage to allocate for the job. Overrides {click.style('--work-size-per-cpu', bold=True)} and {click.style('--work-size-per-node', bold=True)}.",
)
@optgroup.option(
    "--props",
    type=str,
    default=None,
    help="Colon-, comma-, or space-separated list of node properties required (e.g., cl_two) or prohibited (e.g., ^cl_two) to run the job.",
)
@optgroup.group(
    f"{click.style('Settings for loop and continuous jobs', fg='yellow')}",
    help=f"Only used when job-type is {click.style('loop', bold=True)} or {click.style('continuous', bold=True)}.",
)
@optgroup.option(
    "--resubmit-from",
    type=str,
    default=None,
    help=(
        f"Colon-, comma-, or space-separated ordered list of hosts to try resubmitting from. "
        f"The job is resubmitted from the first reachable host.\n"
        f"Allowed values: {click.style('input', bold=True)} (the submission machine), "
        f"{click.style('working', bold=True)} (the execution node), "
        f"or a specific hostname (e.g., perian.metacentrum.cz).\n"
        f"Defaults to {click.style(default_resubmit_from_hosts(), bold=True)}.\n"
        f"Examples: 'input', 'input,working', 'input:st1:st2', 'working perian.metacentrum.cz'."
    ),
)
@optgroup.group(
    f"{click.style('Settings for loop jobs', fg='yellow')}",
    help=f"Only used when job-type is {click.style('loop', bold=True)}.",
)
@optgroup.option(
    "--loop-start",
    type=int,
    default=None,
    help=f"Starting cycle for a loop job. Defaults to {click.style('1', bold=True)}.",
)
@optgroup.option(
    "--loop-end", type=int, default=None, help="Ending cycle for a loop job."
)
@optgroup.option(
    "--archive",
    type=str,
    default=None,
    help=f"Directory name for archiving files from a loop job. Defaults to {click.style(f'{CFG.loop_jobs.archive_dir}', bold=True)}.",
)
@optgroup.option(
    "--archive-format",
    type=str,
    default=None,
    help=f"Filename format for archived files. Defaults to {click.style(f'{CFG.loop_jobs.archive_format}', bold=True)}.",
)
@optgroup.option(
    "--archive-mode",
    type=str,
    default=None,
    help=(
        f"Colon-, comma-, or space-separated list of archive modes controlling when working directory files are archived upon job completion.\n"
        f"Supports the same modes as {click.style('--transfer-mode', bold=True)}. Defaults to {click.style(CFG.transfer_files_options.default_archive_mode, bold=True)}."
    ),
)
def submit(scripts: list[str], **kwargs) -> NoReturn:
    """
    Submit a qq job to a batch system from the command line.
    """
    if len(scripts) > 1 and (problems := _check_script_directories(scripts)):
        for problem in problems:
            logger.error(problem)
        logger.error("Submission aborted. No jobs were submitted.")
        sys.exit(CFG.exit_codes.default)

    with ThreadPoolExecutor(
        max_workers=CFG.parallelization_options.submission_max_threads
    ) as executor:
        futures = [executor.submit(_submit_job, script, kwargs) for script in scripts]
        results = [f.result() for f in futures]

        successful = [r for r in results if r is not None]
        failed = len(results) - len(successful)

        if len(scripts) > 1:
            logger.info(
                f"{len(successful)}/{len(scripts)} jobs submitted successfully"
                + (f", {failed} failed." if failed else ".")
            )

        if not successful:
            sys.exit(CFG.exit_codes.default)

        sys.exit(0)


def _check_script_directories(scripts: list[str]) -> list[str]:
    """
    Check that the scripts submitted together are each in their own directory
    and that none of the directories is inside another one.

    Symlinks are resolved, so that the same directory is recognized
    even when it is reached through different paths.

    Args:
        scripts: Paths to the scripts as provided by the user.

    Returns:
        Descriptions of all problems found. Empty if there are none.
    """
    # the script itself may be a symlink, but its input directory is the directory
    # containing the symlink, so only the directory is resolved
    resolved = [Path(script).parent.resolve() / Path(script).name for script in scripts]

    def describe(i: int) -> str:
        return f"'{scripts[i]}' ({resolved[i]})"

    problems = []
    # resolved script path -> index of the script
    seen_scripts: dict[Path, int] = {}
    # resolved input directory -> index of the first script in it
    directories: dict[Path, int] = {}

    for i, script in enumerate(resolved):
        if (other := seen_scripts.get(script)) is not None:
            problems.append(
                f"Script {describe(i)} is the same as script {describe(other)}. "
                "Each script can only be submitted once."
            )
            continue

        seen_scripts[script] = i
        if (other := directories.get(script.parent)) is not None:
            problems.append(
                f"Script {describe(i)} is in the same directory as script {describe(other)}. "
                "Each job must have its own directory."
            )
        else:
            directories[script.parent] = i

    for directory, i in directories.items():
        # report the closest enclosing job directory
        for parent in directory.parents:
            if (other := directories.get(parent)) is not None:
                problems.append(
                    f"Script {describe(i)} is in a subdirectory of the directory of script {describe(other)}. "
                    "Jobs cannot be nested."
                )
                break

    return problems


def _submit_job(script: str, kwargs: dict[str, Any]) -> str | None:
    """
    Submit a single qq job and return the job ID on success, or None on failure.

    Args:
        script: Path to the script to submit.
        kwargs: Parsed Click options forwarded to SubmitterFactory.

    Returns:
        The job ID if submission succeeded, None otherwise.
    """
    try:
        if not (script_path := Path(script)).is_file():
            raise QQError(f"Script '{script}' does not exist or is not a file")

        factory = SubmitterFactory(logical_resolve(script_path), **kwargs)
        submitter = factory.make_submitter()

        if (
            get_runtime_files(submitter.get_input_dir())
            and not submitter.continues_loop()
        ):
            raise QQError(
                "Detected qq runtime files in the submission directory. Submission aborted"
            )

        job_id = submitter.submit()
        logger.info(f"Job '{job_id}' submitted successfully.")
        return job_id
    except QQError as e:
        logger.error(e.terminated)
        return None
    except Exception as e:
        logger.critical(e, exc_info=True, stack_info=True)
        return None
