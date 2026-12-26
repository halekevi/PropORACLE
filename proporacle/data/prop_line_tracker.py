"""Change-only PrizePicks line ledger.

One current-state row per rung lives in ``data/ledger/prop_tracker``.
Only changes are appended to ``data/ledger/line_moves``. Compressed raw
boards stay for 7 days so a bad diff can be rebuilt.

A rung is matched by projection id first. When PrizePicks reissues that id,
the leftover rung is matched by line on the same player, prop, pick, and game.
The game key is teams plus date. Start time is stored, not keyed.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from proporacle.data.table_io import write_props_parquet

ET = ZoneInfo("America/New_York")
LEDGER_ROOT = Path(__file__).resolve().parents[2] / "data" / "ledger"
RAW_KEEP_DAYS = 7
PARTIAL_FLOOR = 0.50
LAST_LINE_LABEL = "last line seen before start"
_MOVE_GAP = 0.25

TRACKER_COLS = (
    "tracker_id",
    "sport",
    "player",
    "prop",
    "pick_type",
    "projection_id",
    "game_key",
    "game_date",
    "game_id",
    "home_team",
    "away_team",
    "start_time",
    "original_line",
    "current_line",
    "last_line_before_start",
    "last_line_before_start_label",
    "pp_original_line",
    "status",
    "first_seen",
    "last_seen",
    "frozen_at",
)
MOVE_COLS = (
    "tracker_id",
    "sport",
    "player",
    "prop",
    "pick_type",
    "projection_id",
    "game_key",
    "game_date",
    "event",
    "prev_line",
    "new_line",
    "original_line",
    "seen_at",
    "start_time",
)


def ledger_root(root: Path | None = None) -> Path:
    return Path(root) if root else LEDGER_ROOT


def _fold(raw: object) -> str:
    return " ".join(str(raw or "").strip().lower().split())


def _line(raw: object) -> float | None:
    try:
        if raw is None or str(raw).strip() == "":
            return None
        return float(raw)
    except (TypeError, ValueError):
        return None


def _parse_time(raw: object) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ET)
    return dt


def _et_date(raw: object) -> str:
    dt = _parse_time(raw)
    if dt is None:
        text = str(raw or "").strip()
        return text[:10] if len(text) >= 10 else ""
    return dt.astimezone(ET).date().isoformat()


def game_key(rec: dict) -> str:
    """Game identity. Start time stays out so a postponement is the same game."""
    sport = str(rec.get("sport") or "").strip().upper()
    day = str(rec.get("game_date") or "").strip()[:10]
    home = _fold(rec.get("home_team"))
    away = _fold(rec.get("away_team"))
    if home and away:
        teams = "|".join(sorted((home, away)))
        return f"{sport}|{day}|{teams}"
    gid = str(rec.get("game_id") or rec.get("pp_game_id") or "").strip()
    if gid:
        return f"{sport}|{day}|id:{gid}"
    return f"{sport}|{day}|unknown"


def _tracker_id(rec: dict) -> str:
    raw = "|".join(
        [
            str(rec.get("sport") or ""),
            str(rec.get("projection_id") or ""),
            _fold(rec.get("player")),
            _fold(rec.get("prop")),
            str(rec.get("pick_type") or ""),
            game_key(rec),
            "" if rec.get("line") is None else f"{float(rec['line']):.4f}",
        ]
    )
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def normalize_row(row: dict, sport: str = "") -> dict | None:
    player = str(row.get("player") or row.get("player_name") or "").strip()
    prop = str(row.get("prop") or row.get("prop_type") or row.get("stat_type") or "").strip()
    line = _line(row.get("line") if row.get("line") not in (None, "") else row.get("line_score"))
    start = str(row.get("start_time") or row.get("game_start") or row.get("tip_utc") or "").strip()
    day = str(row.get("game_date") or "").strip()[:10] or _et_date(start)
    if not player or not prop or line is None:
        return None
    out = {
        "sport": str(sport or row.get("sport") or "").strip().upper(),
        "player": player,
        "prop": prop,
        "pick_type": str(row.get("pick_type") or row.get("odds_type") or "").strip(),
        "line": line,
        "projection_id": str(row.get("projection_id") or row.get("proj_id") or "").strip(),
        "game_date": day,
        "game_id": str(row.get("game_id") or row.get("pp_game_id") or "").strip(),
        "home_team": str(row.get("home_team") or "").strip(),
        "away_team": str(row.get("away_team") or "").strip(),
        "start_time": start,
        "pp_original_line": _line(row.get("pp_original_line")),
    }
    if not out["home_team"] and row.get("team") and row.get("opp_team"):
        out["home_team"] = str(row.get("team") or "").strip()
        out["away_team"] = str(row.get("opp_team") or "").strip()
    out["game_key"] = game_key(out)
    return out


def _ladder_key(rec: dict) -> str:
    return "|".join(
        [
            str(rec.get("sport") or ""),
            _fold(rec.get("player")),
            _fold(rec.get("prop")),
            str(rec.get("pick_type") or ""),
            str(rec.get("game_key") or game_key(rec)),
        ]
    )


def _tracker_path(sport: str, root: Path) -> Path:
    return root / "prop_tracker" / f"sport={sport}" / "current.parquet"


def _load_tracker(sport: str, root: Path) -> list[dict]:
    path = _tracker_path(sport, root)
    if not path.is_file():
        return []
    frame = pd.read_parquet(path)
    return frame.to_dict(orient="records")


def _lock(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(path, "a+b")
    deadline = time.time() + 120
    while True:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return handle
        except OSError:
            if time.time() > deadline:
                handle.close()
                raise
            time.sleep(0.2)


def _unlock(handle) -> None:
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def _started(rec: dict, seen_at: datetime) -> bool:
    start = _parse_time(rec.get("start_time"))
    return bool(start and seen_at >= start)


def _event(row: dict, event: str, seen_at: str, prev_line: object, new_line: object) -> dict:
    return {
        "tracker_id": row.get("tracker_id"),
        "sport": row.get("sport"),
        "player": row.get("player"),
        "prop": row.get("prop"),
        "pick_type": row.get("pick_type"),
        "projection_id": row.get("projection_id"),
        "game_key": row.get("game_key"),
        "game_date": row.get("game_date"),
        "event": event,
        "prev_line": prev_line,
        "new_line": new_line,
        "original_line": row.get("original_line"),
        "seen_at": seen_at,
        "start_time": row.get("start_time"),
    }


def _new_row(rec: dict, seen_at: str) -> dict:
    return {
        "tracker_id": _tracker_id(rec),
        "sport": rec["sport"],
        "player": rec["player"],
        "prop": rec["prop"],
        "pick_type": rec["pick_type"],
        "projection_id": rec["projection_id"],
        "game_key": rec["game_key"],
        "game_date": rec["game_date"],
        "game_id": rec["game_id"],
        "home_team": rec["home_team"],
        "away_team": rec["away_team"],
        "start_time": rec["start_time"],
        "original_line": rec["line"],
        "current_line": rec["line"],
        "last_line_before_start": None,
        "last_line_before_start_label": LAST_LINE_LABEL,
        "pp_original_line": rec.get("pp_original_line"),
        "status": "active",
        "first_seen": seen_at,
        "last_seen": seen_at,
        "frozen_at": "",
    }


def _apply_seen(row: dict, rec: dict, seen_at: str, seen_dt: datetime) -> list[dict]:
    events: list[dict] = []
    if row.get("status") == "frozen":
        row["last_seen"] = seen_at
        return events
    was_gone = row.get("status") == "disappeared"
    prev_line = _line(row.get("current_line"))
    row["projection_id"] = rec["projection_id"] or row.get("projection_id")
    row["start_time"] = rec.get("start_time") or row.get("start_time")
    row["home_team"] = rec.get("home_team") or row.get("home_team")
    row["away_team"] = rec.get("away_team") or row.get("away_team")
    row["game_id"] = rec.get("game_id") or row.get("game_id")
    row["game_key"] = game_key({**row, **rec})
    row["last_seen"] = seen_at
    if rec.get("pp_original_line") is not None:
        row["pp_original_line"] = rec.get("pp_original_line")
    if _started(row, seen_dt):
        if row.get("last_line_before_start") in (None, ""):
            row["last_line_before_start"] = prev_line
        row["status"] = "frozen"
        row["frozen_at"] = seen_at
        events.append(_event(row, "frozen", seen_at, prev_line, prev_line))
        return events
    row["current_line"] = rec["line"]
    row["status"] = "active"
    if was_gone:
        events.append(_event(row, "reappeared", seen_at, prev_line, rec["line"]))
    if prev_line is not None and prev_line != rec["line"]:
        events.append(_event(row, "moved", seen_at, prev_line, rec["line"]))
    return events


def _close_enough(prev_line: float, new_line: float) -> bool:
    return abs(prev_line - new_line) <= max(2.0, abs(prev_line) * _MOVE_GAP)


def diff_sport(previous: list[dict], current: list[dict], seen_at: str) -> tuple[list[dict], list[dict], dict[str, int]]:
    """Return updated current-state rows, change events, and counts."""
    seen_dt = _parse_time(seen_at) or datetime.now(ET)
    by_id = {
        str(row.get("projection_id") or ""): row
        for row in previous
        if str(row.get("projection_id") or "")
    }
    used: set[str] = set()
    unmatched: list[dict] = []
    events: list[dict] = []
    updated: dict[str, dict] = {str(row["tracker_id"]): dict(row) for row in previous}

    for rec in current:
        pid = str(rec.get("projection_id") or "")
        row = by_id.get(pid) if pid else None
        if row is None:
            unmatched.append(rec)
            continue
        used.add(str(row["tracker_id"]))
        events.extend(_apply_seen(updated[str(row["tracker_id"])], rec, seen_at, seen_dt))

    open_rows = [
        row
        for row in updated.values()
        if str(row["tracker_id"]) not in used and row.get("status") != "frozen"
    ]
    # Same line after an id change is the same rung.
    still: list[dict] = []
    for rec in unmatched:
        match = None
        for row in open_rows:
            if str(row["tracker_id"]) in used:
                continue
            if _ladder_key(row) != _ladder_key(rec):
                continue
            if _line(row.get("current_line")) == rec["line"]:
                match = row
                break
        if match is None:
            still.append(rec)
            continue
        used.add(str(match["tracker_id"]))
        events.extend(_apply_seen(updated[str(match["tracker_id"])], rec, seen_at, seen_dt))

    # One leftover rung on each side, and the line moved a little: same rung, new id.
    leftovers_prev: dict[str, list[dict]] = {}
    leftovers_curr: dict[str, list[dict]] = {}
    for row in open_rows:
        if str(row["tracker_id"]) not in used:
            leftovers_prev.setdefault(_ladder_key(row), []).append(row)
    for rec in still:
        leftovers_curr.setdefault(_ladder_key(rec), []).append(rec)
    remain: list[dict] = []
    for rec in still:
        olds = leftovers_prev.get(_ladder_key(rec)) or []
        news = leftovers_curr.get(_ladder_key(rec)) or []
        prev_line = _line(olds[0].get("current_line")) if len(olds) == 1 else None
        if len(olds) != 1 or len(news) != 1 or prev_line is None or not _close_enough(prev_line, rec["line"]):
            remain.append(rec)
            continue
        row = olds[0]
        used.add(str(row["tracker_id"]))
        events.extend(_apply_seen(updated[str(row["tracker_id"])], rec, seen_at, seen_dt))

    for rec in remain:
        row = _new_row(rec, seen_at)
        if _started(row, seen_dt):
            row["status"] = "frozen"
            row["frozen_at"] = seen_at
            row["last_line_before_start"] = None
        updated[row["tracker_id"]] = row
        events.append(_event(row, "appeared", seen_at, None, rec["line"]))

    if previous:
        for row in updated.values():
            if str(row["tracker_id"]) in used or row.get("status") in {"disappeared", "frozen"}:
                continue
            if _started(row, seen_dt):
                prev_line = _line(row.get("current_line"))
                if row.get("last_line_before_start") in (None, ""):
                    row["last_line_before_start"] = prev_line
                row["status"] = "frozen"
                row["frozen_at"] = seen_at
                events.append(_event(row, "frozen", seen_at, prev_line, prev_line))
                continue
            prev_line = _line(row.get("current_line"))
            row["status"] = "disappeared"
            row["last_seen"] = seen_at
            events.append(_event(row, "disappeared", seen_at, prev_line, None))

    counts: dict[str, int] = {}
    for event in events:
        counts[event["event"]] = counts.get(event["event"], 0) + 1
    return list(updated.values()), events, counts


def _write_raw(rows: list[dict], sport: str, seen_at: str, root: Path) -> Path:
    stamp = "".join(ch if ch.isalnum() else "" for ch in seen_at)[:20] or "unknown"
    path = root / "raw_boards" / f"sport={sport}" / f"fetched={stamp}" / "board.parquet"
    write_props_parquet(pd.DataFrame(rows), path)
    return path


def purge_raw_boards(root: Path | None = None, *, keep_days: int = RAW_KEEP_DAYS, now: datetime | None = None) -> int:
    base = ledger_root(root) / "raw_boards"
    if not base.is_dir():
        return 0
    cutoff = (now or datetime.now(timezone.utc)) - timedelta(days=keep_days)
    removed = 0
    for path in base.rglob("board.parquet"):
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
        if mtime < cutoff:
            path.unlink(missing_ok=True)
            removed += 1
            parent = path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
    return removed


def record_board(
    rows: list[dict] | pd.DataFrame,
    sport: str,
    *,
    fetched_at: str,
    root: Path | None = None,
    partial_floor: float = PARTIAL_FLOOR,
) -> dict[str, Any]:
    """Store the raw board, update one current row per rung, and append changes."""
    base = ledger_root(root)
    sport_u = str(sport or "").strip().upper()
    if isinstance(rows, pd.DataFrame):
        raw_rows = rows.to_dict(orient="records")
    else:
        raw_rows = list(rows or [])
    current = []
    for raw in raw_rows:
        rec = normalize_row(raw, sport_u)
        if rec:
            current.append(rec)
    lock_path = base / "prop_tracker" / f"sport={sport_u}" / ".lock"
    handle = _lock(lock_path)
    try:
        _write_raw(current, sport_u, fetched_at, base)
        purge_raw_boards(base)
        previous = _load_tracker(sport_u, base)
        active_prev = [row for row in previous if row.get("status") == "active"]
        if active_prev and len(current) < partial_floor * len(active_prev):
            return {
                "sport": sport_u,
                "skipped": "partial",
                "rows": len(current),
                "prev_active": len(active_prev),
                "events": {},
            }
        updated, events, counts = diff_sport(previous, current, fetched_at)
        write_props_parquet(pd.DataFrame(updated, columns=list(TRACKER_COLS)), _tracker_path(sport_u, base))
        if events:
            day = (_parse_time(fetched_at) or datetime.now(ET)).astimezone(ET).date().isoformat()
            stamp = "".join(ch if ch.isalnum() else "" for ch in fetched_at)[:20]
            move_path = base / "line_moves" / f"seen_date={day}" / f"{sport_u}_{stamp}.parquet"
            write_props_parquet(pd.DataFrame(events, columns=list(MOVE_COLS)), move_path)
        return {"sport": sport_u, "skipped": "", "rows": len(current), "events": counts}
    finally:
        _unlock(handle)


def record_frame(df: pd.DataFrame, sport: str, *, fetched_at: str, root: Path | None = None) -> dict[str, Any]:
    if df is None or df.empty:
        return {"sport": str(sport).upper(), "skipped": "empty", "rows": 0, "events": {}}
    return record_board(df, sport, fetched_at=fetched_at, root=root)


def seed_watch_snapshot(snapshot_path: Path, *, root: Path | None = None) -> dict[str, int]:
    """Load the hourly watch snapshot as the first current-state baseline."""
    payload = json.loads(Path(snapshot_path).read_text(encoding="utf-8"))
    seen_at = str(payload.get("checked_at_et") or "")
    sports = payload.get("sports") if isinstance(payload.get("sports"), dict) else {}
    seeded: dict[str, int] = {}
    base = ledger_root(root)
    for sport, rows in sports.items():
        if not isinstance(rows, dict) or not rows:
            continue
        if _tracker_path(str(sport).upper(), base).is_file():
            continue
        board = []
        for rec in rows.values():
            if isinstance(rec, dict):
                board.append(rec)
        result = record_board(board, str(sport), fetched_at=seen_at, root=base)
        seeded[str(sport).upper()] = int(result.get("rows") or 0)
    return seeded
