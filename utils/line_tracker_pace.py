"""Pacing for the opening-line watch and the one morning pass.

/leagues is an aggregate presence check. It has no per-date counts.
A failed /leagues tick does nothing else. Each soccer league is its own board pull.
Tomorrow row counts come only from a saved sport board.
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
MAX_REQUESTS_PER_HOUR = 60
LEAGUES_RESERVE_PER_HOUR = 4
BOARD_PAGE_CAP_PER_HOUR = MAX_REQUESTS_PER_HOUR - LEAGUES_RESERVE_PER_HOUR
BOARD_PER_PAGE = 250
MAX_BOARDS_PER_HOUR = 2
BOARD_GAP_SECONDS = 30 * 60
BOARD_GAP_MIN_SECONDS = 25 * 60
PAGE_GAP_MS = (2000, 4000)
BOARD_EVAL_TIMEOUT_MS = 10 * 60 * 1000
LEAGUES_INTERVAL_SECONDS = 15 * 60
LEAGUES_JITTER_SECONDS = (60, 120)
WAVE_GAP_SECONDS = 60 * 60
MAX_TOMORROW_PULLS = 4
OPEN_START = time(15, 0)
OPEN_END = time(2, 0)
TOMORROW_SLATE_START = time(17, 0)
MORNING_START = time(5, 0)
MORNING_END = time(5, 45)
BLOCK_STATUSES = frozenset({401, 403, 429})

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = ROOT / "data" / "ledger" / "prop_tracker" / "pace_state.json"
DROP_CLOCK_PATH = ROOT / "data" / "ledger" / "drop_clock.jsonl"
TICK_LOG_PATH = ROOT / "data" / "ledger" / "prop_tracker" / "pace_ticks.jsonl"
LIVE_ROOT = Path(r"H:\PropORACLE_main_cp")
LIVE_STAMP = LIVE_ROOT / "data" / "cache" / "pp_datadome_cooldown.stamp"

# Today/tomorrow card sports before multi-day NFL (and other lower-urgency boards).
# due_board walks this order for the first unpaid unit that fits the page budget.
PULL_PRIORITY_KEYS: tuple[str, ...] = (
    "NBA",
    "CBB",
    "NBA1Q",
    "NBA1H",
    "NHL",
    "SOCCER",
    "TENNIS",
    "NHL1P",
    "WCBB",
    "CFB",
    "GOLF",
    "NFL",
    "NFL1Q",
    "NFL1H",
)
_PULL_PRIORITY_INDEX = {k: i for i, k in enumerate(PULL_PRIORITY_KEYS)}


def _pull_sort_key(unit: dict[str, str]) -> tuple[int, int, str, str]:
    key = str(unit.get("key") or "").upper()
    family = str(unit.get("family") or key).upper()
    if family == "SOCCER":
        # SOCCER card first, then named league ids (still ahead of NFL).
        return (
            _PULL_PRIORITY_INDEX.get("SOCCER", 50),
            0 if key == "SOCCER" else 1,
            key,
            str(unit.get("league_id") or ""),
        )
    return (
        _PULL_PRIORITY_INDEX.get(key, 80),
        0,
        key,
        str(unit.get("league_id") or ""),
    )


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
    units.sort(key=_pull_sort_key)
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


def tomorrow_slate(now: datetime) -> str:
    return (_local(now).date() + timedelta(days=1)).isoformat()


def today_slate(now: datetime) -> str:
    return _local(now).date().isoformat()


def morning_slate(now: datetime) -> str:
    return _local(now).date().isoformat()


def empty_state() -> dict[str, Any]:
    return {
        "opening_done": {},
        "opening_waves": {},
        "morning_done": {},
        "last_request_at": 0,
        "last_board_at": 0,
        "hour_log": [],
        "board_hour_log": [],
        "board_page_hour_log": [],
        "leagues_hour_log": [],
        "last_leagues_at": 0,
        "last_leagues_ok": False,
        "league_counts": {},
        "morning_leagues_date": "",
        "leagues_gap_s": LEAGUES_INTERVAL_SECONDS,
    }


def migrate_opening_waves(state: dict[str, Any]) -> dict[str, Any]:
    """A first-wave opening_done mark is not the end of tomorrow's posting."""
    waves = state.setdefault("opening_waves", {})
    done = state.setdefault("opening_done", {})
    for key, slate in list(done.items()):
        wave = waves.get(key) if isinstance(waves.get(key), dict) else None
        if wave and wave.get("done") and str(wave.get("slate") or "") == str(slate):
            continue
        if wave is None:
            waves[key] = {
                "slate": str(slate),
                "pulls": 1,
                "wave_pulls": 1,
                "wave_started": True,
                "tomorrow_rows": None,
                "last_pull_at": 0,
                "done": False,
                "done_reason": "",
            }
        if not (waves.get(key) or {}).get("done"):
            done.pop(key, None)
    return state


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
    return migrate_opening_waves(state)


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def requests_this_hour(state: dict[str, Any], now: datetime) -> int:
    cutoff = now.timestamp() - 3600
    return sum(1 for ts in state.get("hour_log") or [] if float(ts) > cutoff)


def boards_this_hour(state: dict[str, Any], now: datetime) -> int:
    cutoff = now.timestamp() - 3600
    return sum(1 for ts in state.get("board_hour_log") or [] if float(ts) > cutoff)


def board_pages_this_hour(state: dict[str, Any], now: datetime) -> int:
    cutoff = now.timestamp() - 3600
    return sum(1 for ts in state.get("board_page_hour_log") or [] if float(ts) > cutoff)


def leagues_this_hour(state: dict[str, Any], now: datetime) -> int:
    cutoff = now.timestamp() - 3600
    return sum(1 for ts in state.get("leagues_hour_log") or [] if float(ts) > cutoff)


def estimate_board_pages(projections_count: int, per_page: int = BOARD_PER_PAGE) -> int:
    count = max(0, int(projections_count or 0))
    size = max(1, int(per_page or BOARD_PER_PAGE))
    if count <= 0:
        return 0
    return (count + size - 1) // size


def board_page_budget_left(state: dict[str, Any], now: datetime) -> int:
    return max(0, BOARD_PAGE_CAP_PER_HOUR - board_pages_this_hour(state, now))


def _count(state: dict[str, Any], league_id: str) -> int:
    counts = state.get("league_counts") or {}
    try:
        return int(counts.get(str(league_id), 0) or 0)
    except (TypeError, ValueError):
        return 0


def _wave(state: dict[str, Any], key: str) -> dict[str, Any]:
    waves = state.get("opening_waves") or {}
    wave = waves.get(key)
    return wave if isinstance(wave, dict) else {}


def due_board(
    units: list[dict[str, str]],
    state: dict[str, Any],
    now: datetime,
) -> dict[str, str] | None:
    window = tracker_window(now)
    if window == "morning":
        done = state.get("morning_done") or {}
        slate = morning_slate(now)
        for unit in units:
            if _count(state, unit["league_id"]) <= 0:
                continue
            if done.get(unit["key"]) == slate:
                continue
            return unit
        return None
    if window != "opening":
        return None

    slate = opening_slate(now)
    fresh: list[dict[str, str]] = []
    rechecks: list[tuple[float, dict[str, str]]] = []
    for unit in units:
        if _count(state, unit["league_id"]) <= 0:
            continue
        wave = _wave(state, unit["key"])
        if wave.get("done") and str(wave.get("slate") or "") == slate:
            continue
        if not wave or str(wave.get("slate") or "") != slate:
            fresh.append(unit)
            continue
        last = float(wave.get("last_pull_at") or 0)
        if last and now.timestamp() - last < WAVE_GAP_SECONDS:
            continue
        if int(wave.get("wave_pulls") or 0) >= MAX_TOMORROW_PULLS:
            continue
        rechecks.append((last, unit))
    if fresh:
        return fresh[0]
    if rechecks:
        rechecks.sort(key=lambda item: item[0])
        return rechecks[0][1]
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
    if cooldown_active:
        return {"action": "skip", "reason": "datadome_cooldown", **base}
    if window == "quiet":
        return {"action": "skip", "reason": "quiet_hours", **base}
    if chrome_busy:
        return {"action": "skip", "reason": "chrome_busy", **base}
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

    if leagues_due and leagues_this_hour(state, now) < LEAGUES_RESERVE_PER_HOUR:
        return {"action": "leagues", "reason": "", **base}
    if leagues_due and not state.get("last_leagues_ok"):
        return {"action": "skip", "reason": "leagues_reserve", **base}
    if not state.get("last_leagues_ok"):
        return {"action": "skip", "reason": "leagues_failed", **base}

    if boards_this_hour(state, now) >= MAX_BOARDS_PER_HOUR:
        return {"action": "skip", "reason": "board_hour_cap", **base}
    last_board = float(state.get("last_board_at") or 0)
    if last_board and now.timestamp() - last_board < BOARD_GAP_SECONDS:
        return {"action": "skip", "reason": "board_gap", **base}

    unit = due_board_within_budget(units, state, now)
    if unit is None:
        if due_board(units, state, now) is not None:
            return {"action": "skip", "reason": "page_budget", **base}
        return {"action": "skip", "reason": "nothing_due", **base}
    mode = "opening" if window == "opening" else "morning"
    pages = estimate_board_pages(_count(state, unit["league_id"]))
    return {
        "action": "board",
        "reason": "",
        "sport": unit["family"],
        "unit": unit["key"],
        "league_id": unit["league_id"],
        "mode": mode,
        "estimated_pages": pages,
        "board_page_budget_left": board_page_budget_left(state, now),
        "cap": cap,
        "used": used,
        "window": window,
    }


def due_board_within_budget(
    units: list[dict[str, str]],
    state: dict[str, Any],
    now: datetime,
) -> dict[str, str] | None:
    """Prefer the normal due sport. If it would not fit, take a smaller ready sport."""
    left = board_page_budget_left(state, now)
    first = due_board(units, state, now)
    if first is None:
        return None
    if estimate_board_pages(_count(state, first["league_id"])) <= left:
        return first
    # Walk the same due order and keep the first board that fits the remaining page budget.
    window = tracker_window(now)
    if window == "morning":
        done = state.get("morning_done") or {}
        slate = morning_slate(now)
        candidates = [
            unit for unit in units
            if _count(state, unit["league_id"]) > 0 and done.get(unit["key"]) != slate
        ]
    else:
        slate = opening_slate(now)
        fresh: list[dict[str, str]] = []
        rechecks: list[tuple[float, dict[str, str]]] = []
        for unit in units:
            if _count(state, unit["league_id"]) <= 0:
                continue
            wave = _wave(state, unit["key"])
            if wave.get("done") and str(wave.get("slate") or "") == slate:
                continue
            if not wave or str(wave.get("slate") or "") != slate:
                fresh.append(unit)
                continue
            last = float(wave.get("last_pull_at") or 0)
            if last and now.timestamp() - last < WAVE_GAP_SECONDS:
                continue
            if int(wave.get("wave_pulls") or 0) >= MAX_TOMORROW_PULLS:
                continue
            rechecks.append((last, unit))
        rechecks.sort(key=lambda item: item[0])
        candidates = fresh + [unit for _last, unit in rechecks]
    for unit in candidates:
        if estimate_board_pages(_count(state, unit["league_id"])) <= left:
            return unit
    return None


def note_request(state: dict[str, Any], now: datetime, count: int = 1) -> None:
    n = max(1, int(count or 1))
    state["last_request_at"] = now.timestamp()
    log = [float(ts) for ts in state.get("hour_log") or []]
    log.extend([now.timestamp()] * n)
    state["hour_log"] = [ts for ts in log if ts > now.timestamp() - 3600]


def note_board(state: dict[str, Any], now: datetime, page_count: int = 1) -> None:
    state["last_board_at"] = now.timestamp()
    log = [float(ts) for ts in state.get("board_hour_log") or []]
    log.append(now.timestamp())
    state["board_hour_log"] = [ts for ts in log if ts > now.timestamp() - 3600]
    pages = [float(ts) for ts in state.get("board_page_hour_log") or []]
    pages.extend([now.timestamp()] * max(1, int(page_count or 1)))
    state["board_page_hour_log"] = [ts for ts in pages if ts > now.timestamp() - 3600]


def note_leagues(state: dict[str, Any], now: datetime) -> None:
    log = [float(ts) for ts in state.get("leagues_hour_log") or []]
    log.append(now.timestamp())
    state["leagues_hour_log"] = [ts for ts in log if ts > now.timestamp() - 3600]


def page_gap_ms(rng: random.Random | None = None) -> int:
    """Delay between consecutive /projections pages. Inclusive 2.0–4.0 seconds."""
    rng = rng or random.Random()
    return rng.randint(PAGE_GAP_MS[0], PAGE_GAP_MS[1])


def next_leagues_gap(rng: random.Random | None = None) -> int:
    """15 minutes, shifted by a random 1–2 minutes so checks miss exact clock times."""
    rng = rng or random.Random()
    jitter = rng.randint(LEAGUES_JITTER_SECONDS[0], LEAGUES_JITTER_SECONDS[1])
    if rng.random() < 0.5:
        jitter = -jitter
    return max(MIN_GAP_SECONDS, LEAGUES_INTERVAL_SECONDS + jitter)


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


def _append_rows(path: Path, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return len(rows)


def log_drop_clock(
    *,
    now: datetime,
    previous: dict[str, int],
    counts: dict[str, int],
    units: list[dict[str, str]] | None = None,
    path: Path | None = None,
) -> int:
    """Log /leagues aggregate deltas only. These are not tomorrow drops."""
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
        delta = None if old_n is None or new_n is None else new_n - old_n
        rows.append({
            "timestamp_et": stamp,
            "sport": unit.get("key") or unit.get("family") or "",
            "league_id": str(league_id),
            "count_scope": "aggregate",
            "leagues_total": new_n,
            "old_leagues_total": old_n,
            "new_leagues_total": new_n,
            "leagues_total_delta": delta,
            "old_count": old_n,
            "new_count": new_n,
            "today_rows": None,
            "tomorrow_rows": None,
            "action_taken": "leagues",
            "note": "aggregate projections_count only; /leagues has no per-date breakdown",
        })
    return _append_rows(path, rows)


def tomorrow_matchups(rows: list[dict[str, Any]], *, tomorrow: str) -> dict[str, int]:
    """Count tomorrow-dated rows by away@home. Empty teams fall back to game_id."""
    counts: dict[str, int] = {}
    for row in rows or []:
        if str(row.get("game_date") or "")[:10] != tomorrow:
            continue
        home = str(row.get("home_team") or "").strip().upper()
        away = str(row.get("away_team") or "").strip().upper()
        key = f"{away}@{home}" if home or away else str(row.get("game_id") or "unknown")
        counts[key] = counts.get(key, 0) + 1
    return dict(sorted(counts.items()))


def board_date_counts(rows: list[dict[str, Any]], *, today: str, tomorrow: str) -> tuple[int, int]:
    today_n = 0
    tomorrow_n = 0
    for row in rows or []:
        day = str(row.get("game_date") or "")[:10]
        if day == today:
            today_n += 1
        elif day == tomorrow:
            tomorrow_n += 1
    return today_n, tomorrow_n


def log_board_drop_clock(
    *,
    now: datetime,
    unit: dict[str, str],
    today_rows: int,
    tomorrow_rows: int,
    old_tomorrow_rows: int | None,
    tomorrow_matchups: dict[str, int] | None = None,
    path: Path | None = None,
) -> int:
    path = path or DROP_CLOCK_PATH
    stamp = _local(now).isoformat(timespec="seconds")
    row = {
        "timestamp_et": stamp,
        "sport": unit.get("key") or unit.get("family") or "",
        "league_id": str(unit.get("league_id") or ""),
        "count_scope": "board_dates",
        "slate_date": tomorrow_slate(now),
        "today_rows": int(today_rows),
        "tomorrow_rows": int(tomorrow_rows),
        "old_tomorrow_rows": old_tomorrow_rows,
        "new_tomorrow_rows": int(tomorrow_rows),
        "action_taken": "board",
        "tomorrow_matchups": dict(tomorrow_matchups or {}),
        "note": "today_rows and tomorrow_rows counted from the saved sport board",
    }
    return _append_rows(path, [row])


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
    note_request(state, now, 1)
    note_leagues(state, now)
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
    today_rows: int = 0,
    tomorrow_rows: int = 0,
    unit: dict[str, str] | None = None,
    drop_clock: Path | None = None,
    request_count: int = 1,
    tomorrow_matchups: dict[str, int] | None = None,
) -> dict[str, Any]:
    note_request(state, now, request_count)
    note_board(state, now, request_count)
    if mode == "morning":
        if row_count <= 0:
            return state
        state.setdefault("morning_done", {})
        state["morning_done"][unit_key] = morning_slate(now)
        return state
    if mode != "opening":
        return state

    slate = opening_slate(now)
    waves = state.setdefault("opening_waves", {})
    wave = waves.get(unit_key) if isinstance(waves.get(unit_key), dict) else {}
    if str(wave.get("slate") or "") != slate:
        wave = {
            "slate": slate,
            "pulls": 0,
            "wave_pulls": 0,
            "wave_started": False,
            "tomorrow_rows": None,
            "last_pull_at": 0,
            "done": False,
            "done_reason": "",
        }
    old_tomorrow = wave.get("tomorrow_rows")
    old_n = None if old_tomorrow is None else int(old_tomorrow)
    wave["pulls"] = int(wave.get("pulls") or 0) + 1
    wave["last_pull_at"] = now.timestamp()
    wave["today_rows"] = int(today_rows)
    if tomorrow_rows > 0 and not wave.get("wave_started"):
        wave["wave_started"] = True
        wave["wave_pulls"] = 1
        wave["tomorrow_rows"] = int(tomorrow_rows)
    elif wave.get("wave_started"):
        wave["wave_pulls"] = int(wave.get("wave_pulls") or 0) + 1
        if old_n is not None and int(tomorrow_rows) <= old_n:
            wave["done"] = True
            wave["done_reason"] = "tomorrow_not_growing"
        elif int(wave["wave_pulls"]) >= MAX_TOMORROW_PULLS:
            wave["done"] = True
            wave["done_reason"] = "pull_cap"
        wave["tomorrow_rows"] = int(tomorrow_rows)
    else:
        wave["tomorrow_rows"] = int(tomorrow_rows)
    waves[unit_key] = wave
    if wave.get("done"):
        state.setdefault("opening_done", {})
        state["opening_done"][unit_key] = slate
    if drop_clock is not None and unit is not None:
        log_board_drop_clock(
            now=now,
            unit=unit,
            today_rows=today_rows,
            tomorrow_rows=tomorrow_rows,
            old_tomorrow_rows=old_n,
            tomorrow_matchups=tomorrow_matchups,
            path=drop_clock,
        )
    return state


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


def block_reason(*, status: int = 0, error: str = "", page_blocked: bool = False) -> str:
    if page_blocked:
        return "datadome_page"
    if int(status or 0) in BLOCK_STATUSES:
        return f"HTTP {int(status)}"
    text = str(error or "")
    low = text.lower()
    if any(token in low for token in ("datadome", "captcha", "access is temporarily restricted", "http 401", "http 403", "http 429")):
        return text or "block"
    return ""
