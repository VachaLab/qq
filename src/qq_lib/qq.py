# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import importlib
from dataclasses import dataclass
lazy import sys

import click
from click_help_colors import HelpColorsGroup

lazy from ._version import __version__


@dataclass(frozen=True)
class _LazyCommand:
    """A qq command that is imported only when it is used."""

    # module defining the command (as an attribute with the name of the command)
    module: str
    # short help shown by `qq --help`
    short_help: str
    hidden: bool = False


# Commands are imported only when they are invoked, so that a qq command does not have to
# load the code of all other commands. The short help is kept here so that `qq --help`
# does not have to import all commands either. A test checks that it matches the commands.
_COMMANDS = {
    "cd": _LazyCommand("qq_lib.cd.cli", "Change to a job's input directory."),
    "clear": _LazyCommand(
        "qq_lib.clear.cli", "Delete qq runtime files from a directory."
    ),
    "go": _LazyCommand("qq_lib.go.cli", "Open a shell in a job's working directory."),
    "info": _LazyCommand("qq_lib.info.cli", "Display information about a job."),
    "jobs": _LazyCommand("qq_lib.jobs.cli", "Display a summary of a user's jobs."),
    "kill": _LazyCommand("qq_lib.kill.cli", "Terminate a job."),
    "nodes": _LazyCommand("qq_lib.nodes.cli", "Display the nodes of the batch system."),
    "queues": _LazyCommand("qq_lib.queues.cli", "Display the queues available to you."),
    "respawn": _LazyCommand("qq_lib.respawn.cli", "Respawn a failed/killed job."),
    "run": _LazyCommand(
        "qq_lib.run.cli", "Execute a script inside the qq environment.", hidden=True
    ),
    "shebang": _LazyCommand(
        "qq_lib.shebang.cli", "Display or add the qq run shebang to a script."
    ),
    "stat": _LazyCommand("qq_lib.stat.cli", "Display a summary of all users' jobs."),
    "submit": _LazyCommand("qq_lib.submit.cli", "Submit a job to the batch system."),
    "sync": _LazyCommand(
        "qq_lib.sync.cli", "Fetch files from a job's working directory."
    ),
    "wipe": _LazyCommand("qq_lib.wipe.cli", "Delete the working directory of a job."),
}


class _LazyGroup(HelpColorsGroup):
    """A group of commands that imports a command only when it is invoked."""

    def list_commands(self, ctx: click.Context) -> list[str]:
        _ = ctx
        return sorted(_COMMANDS)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        _ = ctx
        if (command := _COMMANDS.get(cmd_name)) is None:
            return None
        return getattr(importlib.import_module(command.module), cmd_name)

    def format_commands(
        self, ctx: click.Context, formatter: click.HelpFormatter
    ) -> None:
        # same as `click.Group.format_commands`, but without importing the commands
        _ = ctx
        commands = [(n, c) for n, c in sorted(_COMMANDS.items()) if not c.hidden]
        limit = formatter.width - 6 - max(len(name) for name, _ in commands)
        rows = [
            (
                name,
                click.Command(name, short_help=command.short_help).get_short_help_str(
                    limit
                ),
            )
            for name, command in commands
        ]
        with formatter.section("Commands"):
            formatter.write_dl(rows)


_CONTEXT_SETTINGS = {
    "help_option_names": ["-h", "--help"],  # support both --help and -h
}


@click.group(
    cls=_LazyGroup,
    help_options_color="bright_blue",
    invoke_without_command=True,
    context_settings=_CONTEXT_SETTINGS,
)
@click.option(
    "--version",
    is_flag=True,
    help="Print the current version of qq and exit.",
)
@click.pass_context
def cli(ctx: click.Context, version: bool):
    """
    Run any qq command.

    qq is a wrapper around batch scheduling systems, simplifying job submission and management.

    For detailed information, visit: https://vachalab.github.io/qq-manual.

    To report issues and suggest improvements, visit: https://github.com/VachaLab/qq/issues.
    """
    if version:
        print(__version__)
        sys.exit(0)

    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())
        sys.exit(0)
