# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


from typing import TYPE_CHECKING, NoReturn
lazy import getpass
lazy import sys

import click
lazy from rich.console import Console

lazy from qq_lib.batch.interface import BatchInterface
lazy from qq_lib.core.common import delayed_spinner, translate_server

if TYPE_CHECKING:
    from qq_lib.batch.interface.node import BatchNodeInterface
from qq_lib.core.click_format import GNUHelpColorsCommand
from qq_lib.core.logger import get_logger
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.nodes.presenter import NodesPresenter

logger = get_logger(__name__)


@click.command(
    short_help="Display the nodes of the batch system.",
    help="""Display information about the the nodes of the batch system.

By default, only nodes that are available to you are shown.
If the `--all` flag is specified, display all nodes, including those not available.

Nodes are grouped heuristically into node groups based on their names.""",
    cls=GNUHelpColorsCommand,
    help_options_color="bright_blue",
)
@click.option(
    "-a",
    "--all",
    is_flag=True,
    help="Display all nodes, including those that are down or inaccessible.",
)
@click.option(
    "-s",
    "--server",
    default=None,
    help="Collect nodes from the specified batch server. If not specified, the current server is used.",
)
@click.option("--yaml", is_flag=True, help="Output node metadata in YAML format.")
def nodes(all: bool, server: str | None, yaml: bool) -> NoReturn:
    try:
        BatchSystem = BatchInterface.from_env_var_or_guess()
        if server:
            server = translate_server(server)

        user = getpass.getuser()

        with delayed_spinner("Collecting nodes..."):
            nodes: list[BatchNodeInterface] = BatchSystem.get_nodes(server)
            if not all:
                nodes = [n for n in nodes if n.is_available_to_user(user)]

        if not nodes:
            logger.info("No nodes found.")
            sys.exit(0)

        presenter = NodesPresenter(nodes, user, all, server)
        if yaml:
            presenter.dump_yaml()
        else:
            console = Console(record=False, markup=False)
            # the availability of the nodes is only queried here if `all` is set
            with delayed_spinner("Building the output table..."):
                panel = presenter.create_nodes_info_panel(console)
            console.print(panel)
        sys.exit(0)
    except QQError as e:
        logger.error(e.terminated)
        print()
        sys.exit(CFG.exit_codes.default)
    except Exception as e:
        logger.critical(e, exc_info=True, stack_info=True)
        print()
        sys.exit(CFG.exit_codes.unexpected_error)
