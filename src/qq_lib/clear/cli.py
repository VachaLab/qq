# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from pathlib import Path
from typing import NoReturn
lazy import sys

import click

from qq_lib.core.click_format import QQOperatorCommand
from qq_lib.core.config import CFG
from qq_lib.core.logger import get_logger
lazy from qq_lib.core.error import QQError

lazy from .clearer import Clearer

logger = get_logger(__name__)


@click.command(
    short_help="Delete qq runtime files from a directory.",
    help=f"""Delete qq runtime files from the current directory or specified directories.

By default, `{CFG.binary_name} clear` clears runtime files from the current directory. Use `--dir` to specify a different directory or directories.

By default, `{CFG.binary_name} clear` removes only those files that do not correspond to an active or successfully completed job.
To force deletion of all qq files regardless of job status, use the `--force` flag.""",
    cls=QQOperatorCommand,
    help_options_color="bright_blue",
)
@click.option(
    "-d",
    "--dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    multiple=True,
    help="One or more directories from which to clear qq runtime files. Supports globs.",
)
@click.option(
    "-r",
    "--recursive",
    is_flag=True,
    help="Also search subdirectories, except those inside a qq job's directory.",
)
@click.option(
    "--force",
    is_flag=True,
    help="Force deletion of all qq runtime files, even if jobs are active or successfully completed.",
    default=False,
)
def clear(dir: tuple[Path, ...], recursive: bool, force: bool) -> NoReturn:
    """
    Delete qq runtime files in specified directories or the current directory.

    Only runtime files that do **not** correspond to
    an active or successfully completed job are deleted,
    unless the `force` option is used.
    """
    try:
        clearer = Clearer(list(dir) if dir else [Path()], recursive=recursive)
        # files that could not be removed are logged by the clearer
        sys.exit(0 if clearer.clear(force) else CFG.exit_codes.default)
    except QQError as e:
        logger.error(e.terminated)
        sys.exit(CFG.exit_codes.default)
    except Exception as e:
        logger.critical(e, exc_info=True, stack_info=True)
        sys.exit(CFG.exit_codes.unexpected_error)
