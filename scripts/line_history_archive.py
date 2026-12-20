#!/usr/bin/env python3
"""Append PrizePicks slate rows to data/line_history.db (cross-sport).

Keeps per-row fetched_at / pp_updated_at. After each pull, diffs the prior
snapshot and writes line_events: appeared, moved, cut, disappeared.

  py -3.14 scripts/line_history_archive.py --backfill-events --since 2026-08-17
"""
from __future__ import annotations

import argparse
import sqlite3
import time
import sys
from collections import defaultdict
from pathlib import Path

import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from utils.pp_fetch_stamp import stamp_fetched_at  # noqa: E402

ARCHIVE_DB = _REPO_ROOT / "data" / "line_history.db"

_ALIASES: dict[str, tuple[str, ...]] = {
    "projection_id": ("projection_id", "pp_projection_id", "proj_id"),
    "pp_projection_id": ("pp_projection_id", "projection_id", "proj_id"),
    "player": ("player", "player_name"),
    "prop_type": ("prop_type", "stat_type"),
    "pick_type": ("pick_type", "odds_type"),
    "line": ("line", "line_score"),
    "start_time": ("start_time", "game_start"),
    "opp_team": ("opp_team", "pp_opp_team"),
    "team": ("team", "pp_team"),
    "pp_game_id": ("pp_game_id", "game_id"),
}

_EXTRA_COLS = ("pp_updated_at", "pp_game_id", "game_id")

_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS line_events (
  sport TEXT NOT NULL,
  game_date TEXT,
  player TEXT,
  prop_type TEXT,
  projection_id TEXT,
  event TEXT NOT NULL,
  prev_pick TEXT,
  new_pick TEXT,
  prev_line REAL,
  new_line REAL,
  prev_fetched_at TEXT,
  fetched_at TEXT NOT NULL,
  start_time TEXT,
  team TEXT,
  opp_team TEXT,
  still_on_slate INTEGER
)
"""


def _first_col(df: pd.DataFrame, names: tuple[str, ...]) -> str | None:
    for name in names:
        if name in df.columns:
            return name
    return None


def _apply_aliases(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for dest, sources in _ALIASES.items():
        if dest in out.columns and not out[dest].isna().all():
            continue
        src = _first_col(out, sources)
        if src is None:
            continue
        if dest not in out.columns:
            out[dest] = out[src]
        else:
            blank = out[dest].isna() | (out[dest].astype(str).str.strip() == "")
            out.loc[blank, dest] = out.loc[blank, src]
    return out


def _ensure_columns(conn: sqlite3.Connection, cols: tuple[str, ...]) -> None:
    existing = {r[1] for r in conn.execute("PRAGMA table_info(line_history)").fetchall()}
    if not existing:
        return
    for col in cols:
        if col in existing:
            continue
        conn.execute(f"ALTER TABLE line_history ADD COLUMN {col} TEXT")


def _ensure_events(conn: sqlite3.Connection) -> None:
    conn.execute(_EVENTS_DDL)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_line_events_fetch "
        "ON line_events (sport, fetched_at, event)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_line_events_player "
        "ON line_events (sport, player, game_date)"
    )


def _fold(raw: object) -> str:
    return " ".join(str(raw or "").strip().lower().split())


def _pick(raw: object) -> str:
    t = str(raw or "").strip().lower()
    if "dem" in t:
        return "Demon"
    if "gob" in t:
        return "Goblin"
    if "std" in t or t == "standard":
        return "Standard"
    return str(raw or "").strip()


def board_archive_key(league_id: object = "", fallback: str = "") -> str:
    """Archive key is the PrizePicks board, never the parent sport family."""
    from utils.pp_boards import board_by_id, board_by_league_id

    board = board_by_league_id(league_id)
    if board is not None:
        return board.board
    named = board_by_id(fallback)
    if named is not None:
        return named.board
    return str(fallback or "").strip().upper()


def _num(raw: object) -> float | None:
    try:
        if raw is None or str(raw).strip() == "":
            return None
        return float(raw)
    except (TypeError, ValueError):
        return None


def _gd(raw: object) -> str:
    return str(raw or "").strip()[:10]


def _rec_from_mapping(row: dict, sport: str) -> dict | None:
    player = str(row.get("player") or row.get("player_name") or "").strip()
    prop = str(row.get("prop_type") or row.get("stat_type") or "").strip()
    if not player or not prop:
        return None
    return {
        "sport": sport,
        "player": player,
        "prop_type": prop,
        "pick_type": _pick(row.get("pick_type") or row.get("odds_type")),
        "line": _num(row.get("line") if row.get("line") not in (None, "") else row.get("line_score")),
        "game_date": _gd(row.get("game_date")),
        "pp_game_id": str(row.get("pp_game_id") or "").strip(),
        "game_id": str(row.get("game_id") or "").strip(),
        "projection_id": str(row.get("projection_id") or row.get("proj_id") or "").strip(),
        "fetched_at": str(row.get("fetched_at") or "").strip(),
        "start_time": str(row.get("start_time") or row.get("game_start") or "").strip(),
        "team": str(row.get("team") or "").strip(),
        "opp_team": str(row.get("opp_team") or "").strip(),
    }


def records_from_df(df: pd.DataFrame, sport: str) -> list[dict]:
    out: list[dict] = []
    for row in df.to_dict("records"):
        rec = _rec_from_mapping(row, sport)
        if rec:
            out.append(rec)
    return out


def _has_game_id(r: dict) -> bool:
    for key in ("pp_game_id", "game_id"):
        gid = str(r.get(key) or "").strip()
        if gid and gid.lower() not in ("nan", "none"):
            return True
    return False


def _game_token(r: dict, *, prefer_game_id: bool) -> str:
    """Stable game identity. Projection id is not part of it — PrizePicks reissues those."""
    if prefer_game_id:
        for key in ("pp_game_id", "game_id"):
            gid = str(r.get(key) or "").strip()
            if gid and gid.lower() not in ("nan", "none"):
                return gid
    return str(r.get("game_date") or "").strip()


def _line_token(r: dict) -> str:
    raw = r.get("line")
    if raw is None or str(raw).strip() == "":
        return ""
    try:
        return f"{float(raw):.4f}"
    except (TypeError, ValueError):
        return str(raw).strip()


def _pick_key(r: dict, *, prefer_game_id: bool) -> tuple[str, str, str, str]:
    # Line stays off the key so a number change is "moved" (CLV), not appear+disappear.
    # Projection id stays off too — PrizePicks reissues it.
    return (
        _fold(r["player"]),
        _fold(r["prop_type"]),
        r["pick_type"],
        _game_token(r, prefer_game_id=prefer_game_id),
    )


def _mkt_key(r: dict, *, prefer_game_id: bool) -> tuple[str, str, str]:
    return (
        _fold(r["player"]),
        _fold(r["prop_type"]),
        _game_token(r, prefer_game_id=prefer_game_id),
    )


def diff_snapshots(prev: list[dict], curr: list[dict]) -> list[dict]:
    """appeared / moved / cut / disappeared between two pulls of the same sport."""
    if not prev:
        return []
    prev_ts = prev[0].get("fetched_at") or ""
    curr_ts = curr[0].get("fetched_at") or "" if curr else ""
    sport = (curr or prev)[0]["sport"]
    curr_dates = {r["game_date"] for r in curr if r.get("game_date")}

    prefer_game_id = bool(prev) and bool(curr) and all(_has_game_id(r) for r in prev) and all(
        _has_game_id(r) for r in curr
    )
    prev_pick = {_pick_key(r, prefer_game_id=prefer_game_id): r for r in prev}
    curr_pick = {_pick_key(r, prefer_game_id=prefer_game_id): r for r in curr}
    curr_mkt: dict[tuple, list[dict]] = defaultdict(list)
    for r in curr:
        curr_mkt[_mkt_key(r, prefer_game_id=prefer_game_id)].append(r)

    events: list[dict] = []
    seen_curr: set[tuple] = set()
    seen_prev: set[tuple] = set()

    def emit(kind: str, before: dict | None, after: dict | None) -> None:
        src = after or before or {}
        gd = src.get("game_date") or ""
        events.append(
            {
                "sport": sport,
                "game_date": gd,
                "player": src.get("player") or "",
                "prop_type": src.get("prop_type") or "",
                "projection_id": (after or {}).get("projection_id")
                or (before or {}).get("projection_id")
                or "",
                "event": kind,
                "prev_pick": (before or {}).get("pick_type") or "",
                "new_pick": (after or {}).get("pick_type") or "",
                "prev_line": None if before is None else before.get("line"),
                "new_line": None if after is None else after.get("line"),
                "prev_fetched_at": (before or {}).get("fetched_at") or prev_ts,
                "fetched_at": curr_ts,
                "start_time": src.get("start_time") or "",
                "team": src.get("team") or "",
                "opp_team": src.get("opp_team") or "",
                "still_on_slate": 1 if gd and gd in curr_dates else 0,
            }
        )

    for key, now in curr_pick.items():
        then = prev_pick.get(key)
        if then is None:
            continue
        seen_curr.add(key)
        seen_prev.add(key)
        if _line_token(then) != _line_token(now):
            emit("moved", then, now)

    for key, then in prev_pick.items():
        if key in seen_prev:
            continue
        alts = [
            r
            for r in curr_mkt.get(_mkt_key(then, prefer_game_id=prefer_game_id), [])
            if r.get("pick_type") != then.get("pick_type")
            and _pick_key(r, prefer_game_id=prefer_game_id) not in prev_pick
        ]
        if alts:
            # Prefer the replacement that kept the same number, then one whose
            # line also moved. A Standard→Goblin cut still carries both lines.
            alts.sort(
                key=lambda r: (
                    0 if _line_token(r) == _line_token(then) else 1,
                    _line_token(r),
                )
            )
            now = alts[0]
            emit("cut", then, now)
            seen_curr.add(_pick_key(now, prefer_game_id=prefer_game_id))
            seen_prev.add(key)
        else:
            emit("disappeared", then, None)
            seen_prev.add(key)

    for key, now in curr_pick.items():
        if key in seen_curr:
            continue
        emit("appeared", None, now)

    return events


_PARTIAL_FLOOR = 0.50


def _snapshot_count(conn: sqlite3.Connection, sport: str, fetched_at: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM line_history WHERE sport = ? AND fetched_at = ?",
        (sport, fetched_at),
    ).fetchone()
    return int((row[0] if row else 0) or 0)


def _ensure_partial(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS line_partial_snapshots (
          sport TEXT NOT NULL,
          fetched_at TEXT NOT NULL,
          rows INTEGER,
          prev_rows INTEGER,
          PRIMARY KEY (sport, fetched_at)
        )
        """
    )


def _prev_clock(conn: sqlite3.Connection, sport: str, current_ts: str) -> str | None:
    """Latest earlier full pull; partial pulls are stored but never a disappeared baseline."""
    _ensure_partial(conn)
    row = conn.execute(
        """
        SELECT MAX(fetched_at) FROM line_history
        WHERE sport = ? AND fetched_at < ?
          AND fetched_at NOT IN (SELECT fetched_at FROM line_partial_snapshots WHERE sport = ?)
        """,
        (sport, current_ts, sport),
    ).fetchone()
    ts = (row[0] if row else None) or ""
    return ts or None


def _latest_clock(conn: sqlite3.Connection, sport: str, current_ts: str) -> str | None:
    """Immediately previous pull of this board, including a partial one."""
    row = conn.execute(
        """
        SELECT MAX(fetched_at) FROM line_history
        WHERE sport = ? AND fetched_at < ? AND fetched_at IS NOT NULL AND fetched_at != ''
        """,
        (sport, current_ts),
    ).fetchone()
    ts = (row[0] if row else None) or ""
    return ts or None


def _scope_dates(rows: list[dict], dates: set[str]) -> list[dict]:
    """Keep rows for the slate dates in this pull. Other dates are a different board window."""
    if not dates:
        return rows
    return [r for r in rows if not r.get("game_date") or r.get("game_date") in dates]


def _clock_for_dates(
    conn: sqlite3.Connection,
    sport: str,
    current_ts: str,
    dates: set[str],
    *,
    full_only: bool,
) -> str | None:
    """Newest earlier clock that still has rows for these game dates."""
    tables = {
        str(r[0])
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    if "line_history" not in tables:
        return None
    _ensure_partial(conn)
    partials = {
        str(r[0])
        for r in conn.execute(
            "SELECT fetched_at FROM line_partial_snapshots WHERE sport = ?",
            (sport,),
        )
    }
    clocks = [
        str(r[0])
        for r in conn.execute(
            """
            SELECT DISTINCT fetched_at FROM line_history
            WHERE sport = ? AND fetched_at < ? AND fetched_at IS NOT NULL AND fetched_at != ''
            ORDER BY fetched_at DESC
            """,
            (sport, current_ts),
        )
        if r[0]
    ]
    for ts in clocks:
        if full_only and ts in partials:
            continue
        snap = _scope_dates(load_snapshot(conn, sport, ts), dates)
        if snap:
            return ts
    return None


def load_snapshot(conn: sqlite3.Connection, sport: str, fetched_at: str) -> list[dict]:
    cur = conn.execute(
        """
        SELECT projection_id, player, prop_type, pick_type, line, game_date,
               pp_game_id, game_id, start_time, team, opp_team, fetched_at
        FROM line_history
        WHERE sport = ? AND fetched_at = ?
        """,
        (sport, fetched_at),
    )
    cols = (
        "projection_id",
        "player",
        "prop_type",
        "pick_type",
        "line",
        "game_date",
        "pp_game_id",
        "game_id",
        "start_time",
        "team",
        "opp_team",
        "fetched_at",
    )
    out: list[dict] = []
    for tup in cur:
        rec = _rec_from_mapping(dict(zip(cols, tup)), sport)
        if rec:
            out.append(rec)
    return out


def write_events(
    conn: sqlite3.Connection,
    sport: str,
    fetched_at: str,
    events: list[dict],
) -> dict[str, int]:
    _ensure_events(conn)
    conn.execute(
        "DELETE FROM line_events WHERE sport = ? AND fetched_at = ?",
        (sport, fetched_at),
    )
    if events:
        conn.executemany(
            """
            INSERT INTO line_events (
              sport, game_date, player, prop_type, projection_id, event,
              prev_pick, new_pick, prev_line, new_line, prev_fetched_at,
              fetched_at, start_time, team, opp_team, still_on_slate
            ) VALUES (
              :sport, :game_date, :player, :prop_type, :projection_id, :event,
              :prev_pick, :new_pick, :prev_line, :new_line, :prev_fetched_at,
              :fetched_at, :start_time, :team, :opp_team, :still_on_slate
            )
            """,
            events,
        )
    counts: dict[str, int] = defaultdict(int)
    for ev in events:
        counts[ev["event"]] += 1
    return dict(counts)


def _write_pull_events(
    conn: sqlite3.Connection,
    sport: str,
    current: list[dict],
    pull_ts: str,
    *,
    prev_any_rows: list[dict],
    prev_full_rows: list[dict],
    prev_any_ts: str,
    prev_full_ts: str,
    partial: bool,
) -> dict[str, int]:
    """Moves and pick cuts vs the previous fetch; disappeared vs the last full fetch."""
    if not current or not prev_any_rows:
        return {}
    events = diff_snapshots(prev_any_rows, current)
    if partial:
        events = [ev for ev in events if ev.get("event") != "disappeared"]
    elif prev_full_ts and prev_full_ts != prev_any_ts and prev_full_rows:
        full_events = diff_snapshots(prev_full_rows, current)
        events = [ev for ev in events if ev.get("event") != "disappeared"]
        events.extend(ev for ev in full_events if ev.get("event") == "disappeared")
    return write_events(conn, sport, pull_ts, events)


def record_events_for_pull(
    conn: sqlite3.Connection,
    sport: str,
    current: list[dict],
    pull_ts: str,
    *,
    include_disappeared: bool = True,
) -> dict[str, int]:
    prev_ts = _prev_clock(conn, sport, pull_ts)
    if not prev_ts or not current:
        return {}
    prev = load_snapshot(conn, sport, prev_ts)
    if not prev:
        return {}
    events = diff_snapshots(prev, current)
    if not include_disappeared:
        events = [ev for ev in events if ev.get("event") != "disappeared"]
    return write_events(conn, sport, pull_ts, events)


def archive_lines(
    df: pd.DataFrame,
    sport: str,
    *,
    fetched_at: str | None = None,
    only_fetched_at: str | None = None,
) -> dict[str, int]:
    """Append one fetch snapshot and diff vs the previous pull. Returns event counts."""
    if df is None or df.empty:
        return {}
    out = _apply_aliases(df)
    if fetched_at:
        out = stamp_fetched_at(out, when=fetched_at, overwrite=True)
    else:
        out = stamp_fetched_at(out, overwrite=False)
    clock = (only_fetched_at or "").strip()
    if clock:
        out = out[out["fetched_at"].astype(str) == clock].copy()
        if out.empty:
            return {}
    if "pp_updated_at" not in out.columns:
        out["pp_updated_at"] = ""
    sport_u = str(sport).strip().upper()
    out["sport"] = sport_u
    pull_ts = str(out["fetched_at"].iloc[0])
    current = records_from_df(out, sport_u)
    ARCHIVE_DB.parent.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    # Sport fetches run in parallel and all append here; wait for the writer lock
    # instead of failing after sqlite's 5s default (11-24 1AM kept only SOCCER).
    with sqlite3.connect(ARCHIVE_DB, timeout=_LOCK_WAIT_SEC) as conn:
        _ensure_columns(conn, _EXTRA_COLS)
        current_dates = {r["game_date"] for r in current if r.get("game_date")}
        prev_full_ts = _clock_for_dates(
            conn, sport_u, pull_ts, current_dates, full_only=True
        )
        prev_any_ts = _clock_for_dates(
            conn, sport_u, pull_ts, current_dates, full_only=False
        )
        prev_full_rows = (
            _scope_dates(load_snapshot(conn, sport_u, prev_full_ts), current_dates)
            if prev_full_ts
            else []
        )
        prev_any_rows = (
            _scope_dates(load_snapshot(conn, sport_u, prev_any_ts), current_dates)
            if prev_any_ts
            else []
        )
        prev_n = len(prev_full_rows)
        partial = bool(prev_n and len(current) < _PARTIAL_FLOOR * prev_n)
        table_cols = {
            r[1] for r in conn.execute("PRAGMA table_info(line_history)").fetchall()
        }
        if table_cols:
            keep = [c for c in out.columns if c in table_cols]
            insert_df = out[keep].copy() if keep else out.copy()
        else:
            insert_df = out.copy()
        insert_df.to_sql("line_history", conn, if_exists="append", index=False)
        for ddl in (
            "CREATE INDEX IF NOT EXISTS idx_line_history_player_sport "
            "ON line_history (player, sport, fetched_at)",
            "CREATE INDEX IF NOT EXISTS idx_line_history_proj_fetch "
            "ON line_history (sport, projection_id, fetched_at)",
            "CREATE INDEX IF NOT EXISTS idx_line_history_sport_fetch "
            "ON line_history (sport, fetched_at)",
        ):
            try:
                conn.execute(ddl)
            except sqlite3.OperationalError:
                pass
        if partial:
            # Keep the snapshot out of the disappeared baseline, but still record
            # line moves and Standard/Goblin/Demon cuts for props on both pulls.
            conn.execute(
                "INSERT OR REPLACE INTO line_partial_snapshots (sport, fetched_at, rows, prev_rows) "
                "VALUES (?, ?, ?, ?)",
                (sport_u, pull_ts, len(current), prev_n),
            )
            print(
                f"  [line_events] {sport_u} fresh rows={len(current)} "
                f"below {int(_PARTIAL_FLOOR * 100)}% of previous {prev_n} — "
                "moves and pick cuts kept, disappeared skipped"
            )
        counts = _write_pull_events(
            conn,
            sport_u,
            current,
            pull_ts,
            prev_any_rows=prev_any_rows,
            prev_full_rows=prev_full_rows,
            prev_any_ts=prev_any_ts or "",
            prev_full_ts=prev_full_ts or "",
            partial=partial,
        )
        conn.commit()
    return counts


def try_archive_by_board(
    df: pd.DataFrame,
    *,
    fallback: str,
    league_id: object = "",
    only_fetched_at: str | None = None,
) -> None:
    """Archive under the PrizePicks board. Split a mixed frame by league_id when present."""
    if df is None or df.empty:
        return
    if "league_id" in df.columns and df["league_id"].astype(str).str.strip().ne("").any():
        for lid, part in df.groupby(df["league_id"].astype(str).str.strip()):
            try_archive_lines(
                part,
                sport=board_archive_key(lid, fallback=fallback),
                only_fetched_at=only_fetched_at,
            )
        return
    try_archive_lines(
        df,
        sport=board_archive_key(league_id, fallback=fallback),
        only_fetched_at=only_fetched_at,
    )


def archive_fresh_board(df: pd.DataFrame, sport: str, *, pull_ts: str | None = None) -> None:
    """Diff this window's fetch against the previous window's fetch.

    Do not pass the appended CSV. Rows that only live in the cumulative file
    never leave, so disappeared stays near zero and appeared does not match
    the dedup delta.
    An empty fresh board is not archived: that would mark the previous window
    as disappeared (the NBA future-slate case).
    """
    if df is None or df.empty:
        print(
            f"  [line_events] {str(sport).upper()} fresh fetch empty — "
            "skipped, previous window kept"
        )
        return
    stamped = stamp_fetched_at(df, when=pull_ts, overwrite=bool(pull_ts))
    print(
        f"  [line_events] {str(sport).upper()} archiving fresh fetch "
        f"rows={len(stamped)} key=player|prop|pick|game (line change = moved)"
    )
    try_archive_lines(stamped, sport=sport)


_LOCK_WAIT_SEC = 600.0


def _alert_archive_skip(sport: str, exc: Exception) -> None:
    print(f"  [WARN] line_history archive skipped: {exc}")
    try:
        from utils.pipeline_alerts import emit_pipeline_alert

        emit_pipeline_alert("line-history", f"{str(sport).upper()} snapshot not archived: {exc}")
    except Exception:
        pass


def snapshot_archived(sport: str, fetched_at: str) -> bool:
    """True when line_history already holds rows for this sport + fetch clock."""
    if not ARCHIVE_DB.is_file():
        return False
    try:
        with sqlite3.connect(f"file:{ARCHIVE_DB}?mode=ro", uri=True, timeout=_LOCK_WAIT_SEC) as conn:
            return _snapshot_count(conn, str(sport).strip().upper(), str(fetched_at)) > 0
    except sqlite3.Error:
        return False


def try_archive_lines(
    df: pd.DataFrame,
    sport: str,
    *,
    fetched_at: str | None = None,
    only_fetched_at: str | None = None,
) -> None:
    counts: dict[str, int] = {}
    for attempt in range(1, 4):
        try:
            counts = archive_lines(
                df,
                sport=sport,
                fetched_at=fetched_at,
                only_fetched_at=only_fetched_at,
            )
            break
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < 3:
                print(f"  [line_events] {str(sport).upper()} archive locked; retry {attempt}/2 in 30s")
                time.sleep(30)
                continue
            _alert_archive_skip(sport, exc)
            return
        except Exception as exc:
            _alert_archive_skip(sport, exc)
            return
    if counts:
        bits = " ".join(f"{k}={v}" for k, v in sorted(counts.items()))
        print(f"  [line_events] {str(sport).upper()} {bits}")
    try:
        from utils.bet_windows import rebuild_bet_windows

        rebuild_bet_windows()
    except Exception as exc:
        print(f"  [WARN] bet-windows rebuild skipped: {exc}")


def backfill_events(*, since: str = "", sports: list[str] | None = None) -> None:
    """Rebuild line_events from consecutive line_history pulls."""
    if not ARCHIVE_DB.is_file():
        raise SystemExit(f"missing {ARCHIVE_DB}")
    with sqlite3.connect(ARCHIVE_DB) as conn:
        _ensure_events(conn)
        sport_rows = conn.execute(
            "SELECT DISTINCT sport FROM line_history WHERE sport IS NOT NULL ORDER BY 1"
        ).fetchall()
        want = {s.strip().upper() for s in (sports or []) if s}
        n_pairs = 0
        n_events = 0
        for (sport,) in sport_rows:
            if want and str(sport).upper() not in want:
                continue
            clocks = [
                r[0]
                for r in conn.execute(
                    """
                    SELECT DISTINCT fetched_at FROM line_history
                    WHERE sport = ? AND fetched_at IS NOT NULL AND fetched_at != ''
                    ORDER BY fetched_at
                    """,
                    (sport,),
                )
                if r[0] and (not since or str(r[0]) >= since)
            ]
            _ensure_partial(conn)
            partials = {
                str(r[0])
                for r in conn.execute(
                    "SELECT fetched_at FROM line_partial_snapshots WHERE sport = ?",
                    (sport,),
                )
            }
            for prev_ts, curr_ts in zip(clocks, clocks[1:]):
                prev = load_snapshot(conn, sport, prev_ts)
                curr = load_snapshot(conn, sport, curr_ts)
                dates = {r["game_date"] for r in curr if r.get("game_date")}
                prev_scoped = _scope_dates(prev, dates)
                curr_scoped = _scope_dates(curr, dates) if dates else curr
                if not prev_scoped or not curr_scoped:
                    write_events(conn, sport, curr_ts, [])
                    continue
                events = diff_snapshots(prev_scoped, curr_scoped)
                if curr_ts in partials or (
                    len(prev_scoped) and len(curr_scoped) < _PARTIAL_FLOOR * len(prev_scoped)
                ):
                    events = [ev for ev in events if ev.get("event") != "disappeared"]
                write_events(conn, sport, curr_ts, events)
                n_pairs += 1
                n_events += len(events)
            print(f"  {sport}: {max(0, len(clocks) - 1)} pull pairs")
        conn.commit()
    print(f"backfill pairs={n_pairs} events={n_events}")


def main() -> None:
    ap = argparse.ArgumentParser(description="PrizePicks line_history / line_events")
    ap.add_argument("--backfill-events", action="store_true")
    ap.add_argument("--since", default="", help="ISO timestamp or YYYY-MM-DD lower bound")
    ap.add_argument("--sport", action="append", default=[], help="Repeatable. Default: all.")
    args = ap.parse_args()
    if args.backfill_events:
        backfill_events(since=str(args.since or "").strip(), sports=args.sport)
        return
    ap.print_help()


if __name__ == "__main__":
    main()
