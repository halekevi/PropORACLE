"""Shared Chrome CDP launch flags for PrizePicks (port 9222).

Kept in Python so pytest can assert the flag set without starting Chrome.
The PowerShell launcher (`scripts/launch_prizepicks_chrome_cdp.ps1`) must stay
in sync with ``chrome_cdp_launch_args``.

Reliability focus (not stealth):
  - localhost-only remote debugging
  - dedicated persistent profile (cookies survive; never wiped here)
  - disable Windows background-tab timer throttling so minimized in-page
    fetch()/setTimeout loops keep running
"""
from __future__ import annotations

import os
from pathlib import Path


DEFAULT_PORT = 9222
DEFAULT_PROFILE = Path(os.path.expanduser("~")) / ".pp_browser_profile"


def default_pp_profile_dir() -> Path:
    raw = str(os.environ.get("PROPORACLE_PP_USER_DATA_DIR", "") or "").strip()
    if raw:
        return Path(raw)
    return DEFAULT_PROFILE


def chrome_cdp_launch_args(
    *,
    port: int = DEFAULT_PORT,
    user_data_dir: str | Path | None = None,
    start_url: str | None = None,
) -> list[str]:
    """Argument list for Chrome with remote debugging on localhost only."""
    profile = Path(user_data_dir) if user_data_dir else default_pp_profile_dir()
    args = [
        f"--remote-debugging-port={int(port)}",
        "--remote-debugging-address=127.0.0.1",
        f"--user-data-dir={profile}",
        "--no-first-run",
        "--no-default-browser-check",
        # Keep timers / fetch alive when the PP window is minimized or occluded.
        "--disable-background-timer-throttling",
        "--disable-backgrounding-occluded-windows",
        "--disable-renderer-backgrounding",
    ]
    if start_url:
        args.append(str(start_url))
    return args


def required_reliability_flags() -> frozenset[str]:
    """Flag names (without values) that unit tests require to be present."""
    return frozenset(
        {
            "--remote-debugging-address=127.0.0.1",
            "--disable-background-timer-throttling",
            "--disable-backgrounding-occluded-windows",
            "--disable-renderer-backgrounding",
        }
    )
