#!/usr/bin/env python3
"""One paced line-tracker tick.

/leagues every 12–15 minutes, plus 30–90 seconds of jitter, from 3 PM to 2 AM.
A failed /leagues tick does not fetch any board. One league board per later tick.

  py -3.14 scripts/line_tracker_pace.py --dry-run
  py -3.14 scripts/line_tracker_pace.py --once
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from proporacle.data.prop_line_tracker import record_board  # noqa: E402
from scripts.watch_tomorrow_props import _record_lines, _records  # noqa: E402
from utils.line_tracker_pace import (  # noqa: E402
    DROP_CLOCK_PATH,
    LIVE_ROOT,
    STATE_PATH,
    apply_board,
    apply_leagues,
    chrome_busy_reason,
    load_state,
    plan_tick,
    refresh_lock_reason,
    save_state,
    tracker_pulls,
)
from utils.prizepicks_cdp import (  # noqa: E402
    cdp_board_ready,
    connect_over_cdp,
    datadome_cooldown_active,
    fetch_league_projection_counts_inpage,
    fetch_projections_inpage,
    pick_cdp_warmed_page,
)

ET = ZoneInfo("America/New_York")
CDP = "http://127.0.0.1:9222"


def _command_lines() -> list[str]:
    import os

    try:
        raw = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process | ForEach-Object { \"$($_.ProcessId)`t$($_.CommandLine)\" }",
            ],
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    mine = {str(os.getpid()), str(os.getppid())}
    lines = []
    for line in raw.splitlines():
        pid, _, cmd = line.partition("\t")
        if pid.strip() in mine:
            continue
        if cmd.strip():
            lines.append(cmd.strip())
    return lines


def _busy() -> str:
    lock_text = ""
    for path in (ROOT / "data" / "cache" / "refresh.lock", LIVE_ROOT / "data" / "cache" / "refresh.lock"):
        lock_text = refresh_lock_reason(path)
        if lock_text:
            break
    return chrome_busy_reason(lock_text=lock_text, command_lines=_command_lines())


def _with_page(fn):
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = connect_over_cdp(p, CDP, timeout_ms=8_000)
        if not browser.contexts:
            raise RuntimeError("CDP browser has no context")
        page = pick_cdp_warmed_page(browser.contexts[0])
        if page is None or not cdp_board_ready(page):
            raise RuntimeError("No warmed PrizePicks tab on CDP")
        return fn(page)


def _do_leagues() -> tuple[bool, dict[str, int], str]:
    def read(page):
        counts = fetch_league_projection_counts_inpage(page)
        cooling, left = datadome_cooldown_active()
        if cooling:
            return False, {}, f"leagues_403 cooldown {left}s"
        if not counts or not any(int(n or 0) > 0 for n in counts.values()):
            return False, {}, "leagues_failed"
        return True, {str(k): int(v) for k, v in counts.items()}, ""

    try:
        return _with_page(read)
    except Exception as exc:
        return False, {}, f"leagues_failed: {exc}"


def _do_board(unit: dict, mode: str, checked_at: str) -> tuple[int, str]:
    def read(page):
        data, included, status, _url = fetch_projections_inpage(page, unit["league_id"], max_pages=12)
        if status in (401, 403, 429):
            return 0, f"HTTP {status}"
        if status and status != 200 and not data:
            return 0, f"HTTP {status}"
        rows = _records(unit["family"], data, included)
        slate_rows = rows
        _record_lines(checked_at, {unit["family"]: slate_rows}, {})
        if slate_rows:
            record_board(slate_rows, unit["family"], fetched_at=checked_at)
        return len(slate_rows), ""

    try:
        return _with_page(read)
    except Exception as exc:
        return 0, str(exc)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    now = datetime.now(ET)
    cooling, left = datadome_cooldown_active()
    busy = _busy()
    state = load_state(STATE_PATH)
    units = tracker_pulls()
    plan = plan_tick(
        now=now,
        state=state,
        units=units,
        cooldown_active=cooling,
        chrome_busy=bool(busy),
    )
    plan["cooldown_seconds_left"] = left
    plan["busy"] = busy
    plan["pull_units"] = [u["key"] for u in units]
    if args.dry_run or not args.once:
        plan["live_http"] = False
        print(json.dumps(plan, indent=2))
        return 0

    plan["live_http"] = True
    if plan["action"] == "leagues":
        ok, counts, err = _do_leagues()
        apply_leagues(state, now=now, counts=counts, ok=ok, drop_clock=DROP_CLOCK_PATH, units=units)
        save_state(STATE_PATH, state)
        plan["leagues_ok"] = ok
        plan["league_count_n"] = len(counts)
        if err:
            plan["error"] = err
        print(json.dumps(plan, indent=2))
        return 0 if ok or "403" not in err else 1
    if plan["action"] == "board":
        unit = next(u for u in units if u["key"] == plan["unit"])
        rows, err = _do_board(unit, plan["mode"], now.strftime("%Y-%m-%d %H:%M"))
        apply_board(state, now=now, unit_key=unit["key"], mode=plan["mode"], row_count=rows)
        save_state(STATE_PATH, state)
        plan["rows"] = rows
        if err:
            plan["error"] = err
        print(json.dumps(plan, indent=2))
        return 1 if err.startswith("HTTP 403") or err.startswith("HTTP 401") else 0
    print(json.dumps(plan, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
