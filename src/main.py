# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import importlib
import sys
from pathlib import Path

from qq_scripts import SCRIPTS

if __name__ == "__main__":
    # the qq scripts are run by the qq executable called under their names
    if (script := SCRIPTS.get(Path(sys.argv[0]).name)) is not None:
        importlib.import_module(script).main()
    else:
        from qq_lib import cli

        cli()
