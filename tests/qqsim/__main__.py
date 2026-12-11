# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""Run the simulator's command line: `python tests/qqsim ...` or `python -m qqsim ...`."""

import sys
from pathlib import Path

if __package__ in (None, ""):
    # started as `python tests/qqsim`: import the package from its parent directory
    # instead of importing its modules as top-level modules
    sys.path[0] = str(Path(__file__).resolve().parent.parent)

from qqsim.cli import main

sys.exit(main())
