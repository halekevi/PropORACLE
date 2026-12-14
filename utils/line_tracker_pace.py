"""Pacing for the opening-line watch and the one morning pass.

Replaces the hourly all-sport board sweep.
/leagues is the presence check. A failed /leagues tick does nothing else.
Each soccer league is its own board pull.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any, Callable

from utils.active_sports import active_entries

ET_NAME = "America/New_York"
MIN_GAP_SECONDS = 180
MAX_REQUESTS_PER_HOUR = 20
LEAGUES_INTERVAL_SECONDS = 12 * 60
LEAGUES_INTERVAL_MAX_SECONDS = 15 * 60
LEAGUES_JITTER_SECONDS = (30, 90)
OPEN_START = time(15, 0)
OPEN_END = time(2, 0)
# Day-ahead owns tomorrow after 5 PM. The 3 PM start still watches today's board.
TOMORROW_SLATE_START = time(17, 0)
# One morning pass, before the day board is used.
MORNING_START = time(5, 0)
MORNING_END = time(5, 45)

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = ROOT / "data" / "ledger" / "prop_tracker" / "pace_state.json"
DROP_CLOCK_PATH = ROOT / "data" / "ledger" / "drop_clock.jsonl"
LIVE_ROOT = Path(r"H:\PropORACLE_main_cp")


def tracker_pulls() -> list[dict[str, str]]:
    """One pull unit per PrizePicks league id. Soccer children stay separate."""
    units: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in active_entries(cards_only=False):
        key = str(row.get("key") or "").strip().upper()
        league_id = str(row.get("league_id") or "").strip()
        if not key or not league_id or league_id in seen:
            continue
        parent = str(row.get("parent") or "").strip().upper()
        if not row.get("card", True) and parent != "SOCCER":
            continue
        family = parent or key
        seen.add(league_id)
        units.append({"key": key, "league_id": league_id, "family": family})
    return units


def _local(now: datetime) -> datetime:
    from zoneinfo import ZoneInfo

    return now.astimezone(ZoneInfo(ET_NAME))


def in_opening_window(now: datetime) -> bool:
    local = _local(now).timetz().replace(tzinfo=None)
    return local >= OPEN_START or local < OPEN_END


def in_morning_window(now: datetime) -> bool:
    local = _local(now).timetz().replace(tzinfo=None)
    return MORNING_START <= local < MORNING_END


def tracker_window(now: datetime) -> str:
    if in_opening_window(now):
        return "opening"
    if in_morning_window(now):
        return "morning"
    return "quiet"


def opening_slate(now: datetime) -> str:
    local = _local(now)
    if local.timetz().replace(tzinfo=None) >= TOMORROW_SLATE_START:
        return (local.date() + timedelta(days=1)).isoformat()
    return local.date().isoformat()


def morning_slate(now: datetime) -> str:
    return _local(now).date().isoformat()


def empty_state() -> dict[str, Any]:
    return {
        "opening_done": {},
        "morning_done": {},
        "last_request_at": 0,
        "hour_log": [],
        "last_leagues_at": 0,
        "last_leagues_ok": False,
        "league_counts": {},
        "morning_leagues_date": "",
        "leagues_gap_s": LEAGUES_INTERVAL_SECONDS,
    }


def load_state(path: Path) -> dict[str, Any]:
    state = empty_state()
    if not path.is_file():
        return state
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return state
    if isinstance(raw, dict):
        state.update(raw)
    return state


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def requests_this_hour(state: dict[str, Any], now: datetime) -> int:
    cutoff = now.timestamp() - 3600
    return sum(1 for ts in state.get("hour_log") or [] if float(ts) > cutoff)


def _count(state: dict[str, Any], league_id: str) -> int:
    counts = state.get("league_counts") or {}
    try:
        return int(counts.get(str(league_id), 0) or 0)
    except (TypeError, ValueError):
        return 0


def due_board(
    units: list[dict[str, str]],
    state: dict[str, Any],
    now: datetime,
) -> dict[str, str] | None:
    window = tracker_window(now)
    if window == "opening":
        done = state.get("opening_done") or {}
        slate = opening_slate(now)
    elif window == "morning":
        done = state.get("morning_done") or {}
        slate = morning_slate(now)
    else:
        return None
    for unit in units:
        if _count(state, unit["league_id"]) <= 0:
            continue
        if done.get(unit["key"]) == slate:
            continue
        return unit
    return None


def plan_tick(
    *,
    now: datetime,
    state: dict[str, Any],
    units: list[dict[str, str]] | None = None,
    cooldown_active: bool = False,
    chrome_busy: bool = False,
) -> dict[str, Any]:
    units = list(units if units is not None else tracker_pulls())
    cap = MAX_REQUESTS_PER_HOUR
    used = requests_this_hour(state, now)
    window = tracker_window(now)
    base = {"sport": None, "league_id": None, "cap": cap, "used": used, "window": window}
    if window == "quiet":
        return {"action": "skip", "reason": "quiet_hours", **base}
    if chrome_busy:
        return {"action": "skip", "reason": "chrome_busy", **base}
    if cooldown_active:
        return {"action": "skip", "reason": "datadome_cooldown", **base}
    if used >= cap:
        return {"action": "skip", "reason": "hourly_cap", **base}
    last = float(state.get("last_request_at") or 0)
    if last and now.timestamp() - last < MIN_GAP_SECONDS:
        return {"action": "skip", "reason": "min_gap", **base}

    last_leagues = float(state.get("last_leagues_at") or 0)
    gap = int(state.get("leagues_gap_s") or LEAGUES_INTERVAL_SECONDS)
    leagues_due = False
    if window == "opening":
        leagues_due = (not last_leagues) or (now.timestamp() - last_leagues >= gap)
    elif window == "morning":
        leagues_due = str(state.get("morning_leagues_date") or "") != morning_slate(now)

    if leagues_due:
        return {"action": "leagues", "reason": "", **base}
    if not state.get("last_leagues_ok"):
        return {"action": "skip", "reason": "leagues_failed", **base}

    unit = due_board(units, state, now)
    if unit is None:
        return {"action": "skip", "reason": "nothing_due", **base}
    mode = "opening" if window == "opening" else "morning"
    return {
        "action": "board",
        "reason": "",
        "sport": unit["family"],
        "unit": unit["key"],
        "league_id": unit["league_id"],
        "mode": mode,
        "cap": cap,
        "used": used,
        "window": window,
    }


def note_request(state: dict[str, Any], now: datetime) -> None:
    state["last_request_at"] = now.timestamp()
    log = [float(ts) for ts in state.get("hour_log") or []]
    log.append(now.timestamp())
    state["hour_log"] = [ts for ts in log if ts > now.timestamp() - 3600]


def next_leagues_gap(rng: random.Random | None = None) -> int:
    """12–15 minutes, then ±30–90 seconds. Never under the 3-minute request gap."""
    rng = rng or random.Random()
    base = rng.randint(LEAGUES_INTERVAL_SECONDS, LEAGUES_INTERVAL_MAX_SECONDS)
    jitter = rng.randint(LEAGUES_JITTER_SECONDS[0], LEAGUES_JITTER_SECONDS[1])
    if rng.random() < 0.5:
        jitter = -jitter
    return max(MIN_GAP_SECONDS, base + jitter)


def refresh_lock_reason(path: Path, *, pid_alive: Callable[[int], bool] | None = None) -> str:
    """A lock whose PID is gone is stale. A live PID still means busy."""
    if not path.is_file():
        return ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return "refresh.lock present"
    pid = None
    for tok in text.replace(",", " ").split():
        digits = "".join(ch for ch in tok if ch.isdigit())
        if digits and tok.upper().startswith("PID"):
            pid = int(digits)
            break
        if tok.isdigit():
            pid = int(tok)
            break
    if pid is None:
        return text or "refresh.lock present"
    alive = pid_alive(pid) if pid_alive else _pid_alive(pid)
    if not alive:
        return ""
    return text or "refresh.lock present"


def _pid_alive(pid: int) -> bool:
    import os

    if os.name == "nt":
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, int(pid))
        if handle:
            ctypes.windll.kernel32.CloseHandle(handle)
            return True
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def log_drop_clock(
    *,
    now: datetime,
    previous: dict[str, int],
    counts: dict[str, int],
    units: list[dict[str, str]] | None = None,
    path: Path | None = None,
) -> int:
    """Append one row per league whose projections_count changed."""
    path = path or DROP_CLOCK_PATH
    by_id = {u["league_id"]: u for u in (units or tracker_pulls())}
    stamp = _local(now).isoformat(timespec="seconds")
    rows = []
    keys = set(previous) | set(counts)
    for league_id in sorted(keys, key=lambda k: (len(str(k)), str(k))):
        old = previous.get(str(league_id))
        new = counts.get(str(league_id))
        if old is None and new is None:
            continue
        old_n = None if old is None else int(old)
        new_n = None if new is None else int(new)
        if old_n == new_n:
            continue
        unit = by_id.get(str(league_id)) or {}
        rows.append({
            "timestamp_et": stamp,
            "sport": unit.get("family") or unit.get("key") or "",
            "league_id": str(league_id),
            "old_count": old_n,
            "new_count": new_n,
            "action_taken": "leagues",
        })
    if not rows:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return len(rows)


def apply_leagues(
    state: dict[str, Any],
    *,
    now: datetime,
    counts: dict[str, int] | None,
    ok: bool,
    drop_clock: Path | None = None,
    units: list[dict[str, str]] | None = None,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    note_request(state, now)
    state["last_leagues_at"] = now.timestamp()
    state["last_leagues_ok"] = bool(ok and counts)
    state["leagues_gap_s"] = next_leagues_gap(rng)
    if ok and counts:
        previous = {str(k): int(v) for k, v in (state.get("league_counts") or {}).items()}
        fresh = {str(k): int(v) for k, v in counts.items()}
        if drop_clock is not None:
            log_drop_clock(now=now, previous=previous, counts=fresh, units=units, path=drop_clock)
        state["league_counts"] = fresh
        if tracker_window(now) == "morning":
            state["morning_leagues_date"] = morning_slate(now)
    else:
        state["league_counts"] = {}
    return state


def apply_board(
    state: dict[str, Any],
    *,
    now: datetime,
    unit_key: str,
    mode: str,
    row_count: int,
) -> dict[str, Any]:
    note_request(state, now)
    if row_count <= 0:
        return state
    if mode == "opening":
        state.setdefault("opening_done", {})
        state["opening_done"][unit_key] = opening_slate(now)
    elif mode == "morning":
        state.setdefault("morning_done", {})
        state["morning_done"][unit_key] = morning_slate(now)
    return state


PROMO_QUIET_START = time(16, 30)
PROMO_QUIET_END = time(17, 15)


def promo_quiet_reason(now: datetime) -> str:
    """Keep the 4:30 refresh and the 5:00 PM opening watch off the promo scan."""
    local = _local(now).timetz().replace(tzinfo=None)
    if PROMO_QUIET_START <= local < PROMO_QUIET_END:
        return "promo_quiet_before_opening"
    return ""


def shared_budget_reason(state: dict[str, Any], now: datetime) -> str:
    if requests_this_hour(state, now) >= MAX_REQUESTS_PER_HOUR:
        return "hourly_cap"
    last = float(state.get("last_request_at") or 0)
    if last and now.timestamp() - last < MIN_GAP_SECONDS:
        return "min_gap"
    return ""


def chrome_busy_reason(
    *,
    lock_text: str = "",
    command_lines: list[str] | None = None,
) -> str:
    if lock_text:
        return "refresh.lock"
    needles = (
        "collect_payout_data.py",
        "run_live_payout",
        "ladder_fill_capture.py",
        "step1_fetch_prizepicks",
        "prizepicks_step1",
        "watch_pp_promos.py",
        "watch_tomorrow_props.py",
        "line_tracker_pace.py",
        "run_daily",
        "run_refresh",
    )
    for line in command_lines or []:
        text = str(line or "")
        if any(needle in text for needle in needles):
            return text[:160]
    return ""
