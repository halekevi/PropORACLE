"""Compat entry point for the Goblin-100 ticket builder."""
from __future__ import annotations

import runpy
from pathlib import Path

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).with_name("build_goblin100_tickets.py")), run_name="__main__")
else:
    from build_goblin100_tickets import *  # noqa: F403
