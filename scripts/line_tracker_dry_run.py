#!/usr/bin/env python3
"""Dry-run the line-tracker pacer. No HTTP and no scheduled task."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.line_tracker_pace import apply_board, apply_leagues, empty_state, plan_tick, tracker_pulls  # noqa: E402

ET = ZoneInfo("America/New_York")


def main() -> int:
    units = tracker_pulls()
    keys = [u["key"] for u in units]
    now = datetime(2026, 12, 14, 19, 3, tzinfo=ET)
    state = empty_state()
    checks = {
        "cfb1h_inactive": "CFB1H" not in keys,
        "mlb_inactive": "MLB" not in keys,
        "quiet_hours_skip": plan_tick(now=datetime(2026, 12, 14, 14, 0, tzinfo=ET), state=state, units=units)["reason"] == "quiet_hours",
        "cooldown_blocks": plan_tick(now=now, state=state, units=units, cooldown_active=True)["reason"] == "datadome_cooldown",
        "opening_starts_with_leagues": plan_tick(now=now, state=state, units=units)["action"] == "leagues",
    }
    apply_leagues(state, now=now, counts={"7": 9501}, ok=True)
    state["last_request_at"] = now.timestamp() - 180
    board = plan_tick(now=datetime(2026, 12, 14, 19, 9, tzinfo=ET), state=state, units=units)
    checks["first_posted_board"] = board.get("action") == "board"
    apply_board(state, now=datetime(2026, 12, 14, 19, 9, tzinfo=ET), unit_key=board.get("unit") or "NBA", mode="opening", row_count=9585, today_rows=9495, tomorrow_rows=90)
    checks["wave_one_not_done"] = "NBA" not in (state.get("opening_done") or {})
    state["last_leagues_at"] = datetime(2026, 12, 14, 19, 20, tzinfo=ET).timestamp()
    state["last_request_at"] = datetime(2026, 12, 14, 19, 9, tzinfo=ET).timestamp()
    later = plan_tick(now=datetime(2026, 12, 14, 19, 20, tzinfo=ET), state=state, units=[{"key": "NBA", "league_id": "7", "family": "NBA"}])
    checks["wave_waits_an_hour"] = later.get("reason") in {"nothing_due", "board_gap"}
    checks["ok"] = all(checks.values())
    print(json.dumps(checks, indent=2))
    return 0 if checks["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
