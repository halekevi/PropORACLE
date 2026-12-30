"""Standard-line moves since a prop was first posted, for the Props Board.

``build_line_moves`` reads data/line_history.db (no PrizePicks request) and lists every
Standard line that differs from the first one we fetched for that game date. The site
joins that list to board rows when it serves them, so a rebuilt slate cannot lose it.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from utils.slate_line_patch import fold, hits, num, tape

FILE_NAME = "line_moves_latest.json"


def move_key(sport: Any, game_date: Any, player: Any, prop: Any) -> str:
    board = "".join(str(sport or "").upper().split())
    return "|".join((board, str(game_date or "")[:10], fold(player), fold(prop)))


def build_line_moves(db: Path, since: str) -> dict[str, dict[str, Any]]:
    """key -> {from, to, from_at, at} for game dates on or after ``since``."""
    with sqlite3.connect(f"file:{Path(db).as_posix()}?mode=ro", uri=True, timeout=20) as conn:
        rows = conn.execute(
            """
            SELECT sport, substr(game_date, 1, 10), player, prop_type, line, fetched_at
            FROM line_history
            WHERE pick_type = 'Standard' AND substr(game_date, 1, 10) >= ?
            ORDER BY fetched_at
            """,
            (since,),
        ).fetchall()

    latest: dict[tuple[str, str], str] = {}
    paths: dict[str, dict[str, set[float]]] = {}
    where: dict[str, tuple[str, str]] = {}
    for sport, game_date, player, prop, raw_line, fetched_at in rows:
        line = num(raw_line)
        if line is None or not fetched_at:
            continue
        key = move_key(sport, game_date, player, prop)
        latest[(sport, game_date)] = fetched_at
        where[key] = (sport, game_date)
        paths.setdefault(key, {}).setdefault(fetched_at, set()).add(line)

    moves: dict[str, dict[str, Any]] = {}
    for key, by_clock in paths.items():
        # Two Standard lines at one clock is a doubleheader or a bad pull: no single move.
        if any(len(lines) != 1 for lines in by_clock.values()):
            continue
        clocks = sorted(by_clock)
        if clocks[-1] != latest[where[key]]:
            continue  # pulled from the board
        values = [next(iter(by_clock[c])) for c in clocks]
        if values[0] == values[-1]:
            continue
        i = len(values) - 1
        while i > 0 and values[i - 1] == values[-1]:
            i -= 1
        moves[key] = {
            "from": values[0], "to": values[-1], "from_at": clocks[0], "at": clocks[i],
        }
    return moves


def broken_streak(row: dict, start: float, now: float) -> dict[str, Any] | None:
    """The side that was 5 of 5 at the first line and is not at the current one."""
    last5 = tape(row)[:5]
    if len(last5) < 5:
        return None
    for side in ("UNDER", "OVER"):
        after = hits(last5, now, side)
        if hits(last5, start, side) == 5 and after < 5:
            return {"side": side, "hits": after}
    return None


def stamp_line_moves(rows: list[Any], moves: dict[str, dict[str, Any]]) -> int:
    """Set row['line_move'] on every row whose Standard line moved. Returns the count."""
    if not moves:
        return 0
    n = 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        move = moves.get(
            move_key(row.get("sport"), row.get("game_date"), row.get("player"), row.get("prop"))
        )
        if not move:
            continue
        info = {"from": move["from"], "to": move["to"], "at": move["at"]}
        if str(row.get("pick_type") or "").lower() == "standard":
            broke = broken_streak(row, move["from"], move["to"])
            if broke:
                info["broke"] = broke
            if num(row.get("line")) != move["to"]:
                info["behind"] = True  # this row still shows an older line
        else:
            info["standard"] = True  # the move is the Standard line's, not this rung's
        row["line_move"] = info
        n += 1
    return n
