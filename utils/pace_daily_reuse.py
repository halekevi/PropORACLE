"""Cross-window Pace → Daily board reuse (no PrizePicks calls).

DayAhead 9PM / Daily 5AM can skip a sport's step1 scrape when Line Tracker Pace
already saved a fresh board for the same slate_date.

Freshness TTL (minutes):
  - default: 120 (2 hours) for normal sports
  - at window=5AM for priority sports NBA/CBB: 60 (1 hour)

Boards are read from the Pace ledger:
  <ledger>/raw_boards/sport=<SPORT>/fetched=<YYYYMMDDHHMM>/board.parquet
  <ledger>/prop_tracker/sport=<SPORT>/current.parquet  (mtime fallback)

Override ledger root with PROPORACLE_PACE_LEDGER_ROOT
(default: sibling PropORACLE_line_tracker/data/ledger when present).
"""
from __future__ import annotations

import csv
import os
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

DEFAULT_TTL_MIN = 120
PRIORITY_TTL_MIN = 60
PRIORITY_SPORTS = frozenset({"NBA", "CBB"})
REQUIRED_COLS = frozenset({"player", "prop", "line", "pick_type", "game_date"})

_FETCHED_RE = re.compile(r"fetched=(\d{12})")


@dataclass(frozen=True)
class ReuseDecision:
    action: str  # "reuse" | "fetch"
    sport: str
    slate_date: str
    window: str
    ttl_minutes: int
    reason: str
    board_path: str = ""
    fetched_at: str = ""
    age_minutes: float | None = None
    row_count: int = 0
    slate_match_rows: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _now_et(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(ET)
    if now.tzinfo is None:
        return now.replace(tzinfo=ET)
    return now.astimezone(ET)


def ledger_root(explicit: Path | None = None) -> Path:
    if explicit is not None:
        return Path(explicit)
    env = (os.environ.get("PROPORACLE_PACE_LEDGER_ROOT") or "").strip()
    if env:
        return Path(env)
    # Prefer sibling line_tracker ledger when this checkout is a PropORACLE_* tree.
    here = Path(__file__).resolve().parents[1]
    sibling = here.parent / "PropORACLE_line_tracker" / "data" / "ledger"
    if sibling.is_dir():
        return sibling
    return here / "data" / "ledger"


def ttl_minutes_for(
    sport: str,
    *,
    window: str = "",
    default_ttl: int = DEFAULT_TTL_MIN,
    priority_ttl: int = PRIORITY_TTL_MIN,
    priority_sports: frozenset[str] = PRIORITY_SPORTS,
) -> int:
    sport_u = str(sport or "").strip().upper()
    win = str(window or os.environ.get("PROPORACLE_BET_WINDOW") or "").strip().upper()
    if sport_u in priority_sports and win in {"5AM", "05AM", "AM5", "DAILY5", "DAILY_5AM"}:
        return int(priority_ttl)
    return int(default_ttl)


def _parse_fetched_stamp(stamp: str) -> datetime | None:
    raw = str(stamp or "").strip()
    if len(raw) != 12 or not raw.isdigit():
        return None
    try:
        return datetime(
            int(raw[0:4]),
            int(raw[4:6]),
            int(raw[6:8]),
            int(raw[8:10]),
            int(raw[10:12]),
            tzinfo=ET,
        )
    except ValueError:
        return None


def _board_fetched_at(path: Path) -> datetime | None:
    text = str(path)
    m = _FETCHED_RE.search(text.replace("\\", "/"))
    if m:
        parsed = _parse_fetched_stamp(m.group(1))
        if parsed is not None:
            return parsed
    try:
        return datetime.fromtimestamp(path.stat().st_mtime, tz=ET)
    except OSError:
        return None


def find_latest_pace_board(sport: str, *, root: Path | None = None) -> Path | None:
    """Newest raw_boards parquet for sport, else prop_tracker current.parquet."""
    sport_u = str(sport or "").strip().upper()
    base = ledger_root(root)
    raw_dir = base / "raw_boards" / f"sport={sport_u}"
    candidates: list[tuple[datetime, Path]] = []
    if raw_dir.is_dir():
        for path in raw_dir.glob("fetched=*/board.parquet"):
            fetched = _board_fetched_at(path)
            if fetched is not None:
                candidates.append((fetched, path))
    if candidates:
        candidates.sort(key=lambda x: x[0], reverse=True)
        return candidates[0][1]
    current = base / "prop_tracker" / f"sport={sport_u}" / "current.parquet"
    if current.is_file():
        return current
    return None


def _read_board_rows(path: Path) -> list[dict[str, Any]]:
    import pandas as pd

    frame = pd.read_parquet(path)
    if frame is None or frame.empty:
        return []
    return frame.to_dict(orient="records")


def validate_board_schema(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "empty_board"
    cols = {str(k) for k in rows[0].keys()}
    # current.parquet uses current_line instead of line
    if "line" not in cols and "current_line" in cols:
        cols.add("line")
    missing = sorted(REQUIRED_COLS - cols)
    if missing:
        return f"missing_columns:{','.join(missing)}"
    return ""


def _row_line(row: dict[str, Any]) -> Any:
    if row.get("line") not in (None, ""):
        return row.get("line")
    return row.get("current_line")


def _row_game_date(row: dict[str, Any]) -> str:
    raw = str(row.get("game_date") or "").strip()
    if len(raw) >= 10:
        return raw[:10]
    start = str(row.get("start_time") or "").strip()
    if len(start) >= 10:
        return start[:10]
    return ""


def slate_date_parity(rows: list[dict[str, Any]], slate_date: str) -> tuple[bool, int]:
    """True when a majority of dated rows match slate_date (and at least one match)."""
    target = str(slate_date or "").strip()[:10]
    if not target:
        return False, 0
    dated = 0
    matched = 0
    for row in rows:
        gd = _row_game_date(row)
        if not gd:
            continue
        dated += 1
        if gd == target:
            matched += 1
    if matched <= 0 or dated <= 0:
        return False, matched
    return matched >= max(1, (dated + 1) // 2), matched


def decide_reuse(
    sport: str,
    slate_date: str,
    *,
    window: str = "",
    now: datetime | None = None,
    root: Path | None = None,
    default_ttl: int = DEFAULT_TTL_MIN,
    priority_ttl: int = PRIORITY_TTL_MIN,
) -> ReuseDecision:
    sport_u = str(sport or "").strip().upper()
    slate = str(slate_date or "").strip()[:10]
    win = str(window or "").strip()
    ttl = ttl_minutes_for(
        sport_u,
        window=win,
        default_ttl=default_ttl,
        priority_ttl=priority_ttl,
    )
    path = find_latest_pace_board(sport_u, root=root)
    if path is None:
        return ReuseDecision("fetch", sport_u, slate, win, ttl, "missing_board")
    fetched = _board_fetched_at(path)
    if fetched is None:
        return ReuseDecision(
            "fetch",
            sport_u,
            slate,
            win,
            ttl,
            "unparseable_fetched_at",
            board_path=str(path),
        )
    now_et = _now_et(now)
    age = (now_et - fetched.astimezone(ET)).total_seconds() / 60.0
    if age > ttl:
        return ReuseDecision(
            "fetch",
            sport_u,
            slate,
            win,
            ttl,
            "stale_ttl",
            board_path=str(path),
            fetched_at=fetched.isoformat(timespec="seconds"),
            age_minutes=round(age, 1),
        )
    try:
        rows = _read_board_rows(path)
    except Exception as exc:  # noqa: BLE001 — dry-run safe
        return ReuseDecision(
            "fetch",
            sport_u,
            slate,
            win,
            ttl,
            f"read_error:{exc}",
            board_path=str(path),
            fetched_at=fetched.isoformat(timespec="seconds"),
            age_minutes=round(age, 1),
        )
    schema_err = validate_board_schema(rows)
    if schema_err:
        return ReuseDecision(
            "fetch",
            sport_u,
            slate,
            win,
            ttl,
            schema_err,
            board_path=str(path),
            fetched_at=fetched.isoformat(timespec="seconds"),
            age_minutes=round(age, 1),
            row_count=len(rows),
        )
    ok, matched = slate_date_parity(rows, slate)
    if not ok:
        return ReuseDecision(
            "fetch",
            sport_u,
            slate,
            win,
            ttl,
            "slate_date_mismatch",
            board_path=str(path),
            fetched_at=fetched.isoformat(timespec="seconds"),
            age_minutes=round(age, 1),
            row_count=len(rows),
            slate_match_rows=matched,
        )
    return ReuseDecision(
        "reuse",
        sport_u,
        slate,
        win,
        ttl,
        "fresh_pace_board",
        board_path=str(path),
        fetched_at=fetched.isoformat(timespec="seconds"),
        age_minutes=round(age, 1),
        row_count=len(rows),
        slate_match_rows=matched,
    )


def materialize_step1_csv(
    board_path: Path,
    dest: Path,
    *,
    sport: str,
    slate_date: str,
    fetched_at: str = "",
) -> int:
    """Write a minimal step1-compatible CSV from a Pace parquet board."""
    rows = _read_board_rows(Path(board_path))
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    stamp = fetched_at or _now_et().isoformat(timespec="seconds")
    fieldnames = [
        "projection_id",
        "pp_projection_id",
        "player",
        "prop_type",
        "line",
        "pick_type",
        "start_time",
        "pp_home_team",
        "pp_away_team",
        "league",
        "fetched_at",
        "game_date",
        "board_date",
        "pace_reuse",
    ]
    out_rows = []
    for row in rows:
        gd = _row_game_date(row)
        if gd and gd != str(slate_date)[:10]:
            # Keep only the target slate when mixed.
            continue
        pid = str(row.get("projection_id") or "").strip()
        out_rows.append(
            {
                "projection_id": pid,
                "pp_projection_id": pid,
                "player": row.get("player") or "",
                "prop_type": row.get("prop") or row.get("prop_type") or "",
                "line": _row_line(row),
                "pick_type": row.get("pick_type") or "",
                "start_time": row.get("start_time") or "",
                "pp_home_team": row.get("home_team") or "",
                "pp_away_team": row.get("away_team") or "",
                "league": sport.upper(),
                "fetched_at": stamp,
                "game_date": gd or str(slate_date)[:10],
                "board_date": str(slate_date)[:10],
                "pace_reuse": "1",
            }
        )
    with dest.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out_rows)
    return len(out_rows)


def plan_or_materialize(
    sport: str,
    slate_date: str,
    *,
    window: str = "",
    dest: Path | None = None,
    dry_run: bool = True,
    now: datetime | None = None,
    root: Path | None = None,
) -> dict[str, Any]:
    decision = decide_reuse(sport, slate_date, window=window, now=now, root=root)
    payload = decision.to_dict()
    payload["dry_run"] = dry_run
    if decision.action != "reuse" or dry_run or dest is None:
        return payload
    n = materialize_step1_csv(
        Path(decision.board_path),
        Path(dest),
        sport=decision.sport,
        slate_date=decision.slate_date,
        fetched_at=decision.fetched_at,
    )
    payload["wrote_rows"] = n
    payload["dest"] = str(dest)
    return payload
