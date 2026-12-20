#!/usr/bin/env python3
"""First-seen PrizePicks line and Standard/Goblin/Demon path from each fetch.

Reads data/line_history.db. Does not call PrizePicks.

  py -3.14 scripts/report_line_movement.py --date 2026-12-21
  py -3.14 scripts/report_line_movement.py --date 2026-12-21 --sport NFL
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts.line_history_archive import ARCHIVE_DB, _fold, _pick  # noqa: E402
from utils.pp_fetch_stamp import now_et_iso  # noqa: E402

ET = ZoneInfo("America/New_York")
OUT = _REPO / "data" / "reports" / "line_movement_latest.json"


def _today() -> str:
    return datetime.now(ET).date().isoformat()


def _cell(row: sqlite3.Row, *names: str) -> str:
    keys = set(row.keys())
    for name in names:
        if name in keys and row[name] is not None and str(row[name]).strip():
            return str(row[name]).strip()
    return ""


def _line(raw: object) -> float | None:
    try:
        if raw is None or str(raw).strip() == "":
            return None
        return float(raw)
    except (TypeError, ValueError):
        return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="", help="game_date YYYY-MM-DD (default: today ET)")
    ap.add_argument("--sport", default="", help="Board key, e.g. NFL or NFL1Q")
    ap.add_argument("--limit", type=int, default=40)
    ap.add_argument("--json-out", default=str(OUT))
    args = ap.parse_args()
    if not ARCHIVE_DB.is_file():
        raise SystemExit(f"missing {ARCHIVE_DB}")

    game_date = str(args.date or "").strip()[:10] or _today()
    sport = str(args.sport or "").strip().upper()

    with sqlite3.connect(f"file:{ARCHIVE_DB}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        cols = {r[1] for r in conn.execute("PRAGMA table_info(line_history)").fetchall()}
        if not cols:
            raise SystemExit("line_history missing")
        sql = "SELECT * FROM line_history WHERE substr(CAST(game_date AS TEXT),1,10) = ?"
        params: list[object] = [game_date]
        if sport:
            sql += " AND sport = ?"
            params.append(sport)
        sql += " ORDER BY sport, fetched_at"
        rows = list(conn.execute(sql, params))
        # Older period pulls were filed under the parent sport. A clock far smaller
        # than that board's largest pull for this date is not the same board.
        # A real slate pull that was only marked partial because yesterday's board
        # was larger is kept.
        clock_n: dict[tuple[str, str], int] = defaultdict(int)
        for row in rows:
            clock_n[(str(row["sport"]).upper(), str(row["fetched_at"]))] += 1
        peak: dict[str, int] = defaultdict(int)
        for (board, _clock), n in clock_n.items():
            peak[board] = max(peak[board], n)
        rows = [
            row
            for row in rows
            if clock_n[(str(row["sport"]).upper(), str(row["fetched_at"]))]
            >= 0.25 * peak[str(row["sport"]).upper()]
        ]

        events = []
        try:
            ev_sql = """
                SELECT sport, player, prop_type, event, prev_pick, new_pick,
                       prev_line, new_line, prev_fetched_at, fetched_at
                FROM line_events
                WHERE game_date = ? AND event IN ('moved', 'cut')
            """
            ev_params: list[object] = [game_date]
            if sport:
                ev_sql += " AND sport = ?"
                ev_params.append(sport)
            ev_sql += " ORDER BY fetched_at, sport, player"
            events = list(conn.execute(ev_sql, ev_params))
        except sqlite3.OperationalError:
            events = []

    markets: dict[tuple[str, str, str, str], list[dict]] = defaultdict(list)
    for row in rows:
        player = _cell(row, "player", "player_name")
        prop = _cell(row, "prop_type", "stat_type")
        board = _cell(row, "sport").upper()
        if not player or not prop or not board:
            continue
        game = _cell(row, "pp_game_id", "game_id") or game_date
        line_raw = row["line"] if "line" in row.keys() else None
        if line_raw is None or str(line_raw).strip() == "":
            line_raw = row["line_score"] if "line_score" in row.keys() else None
        markets[(board, _fold(player), _fold(prop), game)].append(
            {
                "player": player,
                "prop_type": prop,
                "pick_type": _pick(_cell(row, "pick_type", "odds_type")),
                "line": _line(line_raw),
                "fetched_at": _cell(row, "fetched_at"),
                "game_id": game,
            }
        )

    moved_props = []
    pick_moves = defaultdict(int)
    line_moves = 0
    both = 0
    for (board, _player_key, _prop_key, game), prints in markets.items():
        by_clock: dict[str, list[dict]] = defaultdict(list)
        for item in prints:
            by_clock[item["fetched_at"]].append(item)
        clocks = sorted(by_clock)
        if not clocks:
            continue
        first_rows = by_clock[clocks[0]]
        first = first_rows[0]
        path = [
            {
                "fetched_at": clocks[0],
                "offers": [
                    {"pick_type": r["pick_type"], "line": r["line"]}
                    for r in sorted(first_rows, key=lambda r: (r["pick_type"], r["line"] or 0))
                ],
            }
        ]
        saw_line = False
        saw_pick = False
        prev_offers = {(r["pick_type"], r["line"]) for r in first_rows}
        for clock in clocks[1:]:
            now_rows = by_clock[clock]
            now_offers = {(r["pick_type"], r["line"]) for r in now_rows}
            if now_offers == prev_offers:
                continue
            prev_picks = {p for p, _ in prev_offers}
            now_picks = {p for p, _ in now_offers}
            prev_lines = {ln for _, ln in prev_offers}
            now_lines = {ln for _, ln in now_offers}
            line_changed = prev_lines != now_lines
            pick_changed = prev_picks != now_picks
            path.append(
                {
                    "fetched_at": clock,
                    "offers": [
                        {"pick_type": r["pick_type"], "line": r["line"]}
                        for r in sorted(now_rows, key=lambda r: (r["pick_type"], r["line"] or 0))
                    ],
                }
            )
            if line_changed:
                saw_line = True
                line_moves += 1
            if pick_changed:
                saw_pick = True
                for gone in sorted(prev_picks - now_picks):
                    for came in sorted(now_picks - prev_picks):
                        pick_moves[f"{gone}->{came}"] += 1
            if line_changed and pick_changed:
                both += 1
            prev_offers = now_offers
        if len(path) == 1:
            continue
        last_rows = by_clock[clocks[-1]]
        last = last_rows[0]
        moved_props.append(
            {
                "sport": board,
                "player": first["player"],
                "prop_type": first["prop_type"],
                "game_id": game,
                "first_fetched_at": clocks[0],
                "first_offers": path[0]["offers"],
                "latest_fetched_at": clocks[-1],
                "latest_offers": [
                    {"pick_type": r["pick_type"], "line": r["line"]}
                    for r in sorted(last_rows, key=lambda r: (r["pick_type"], r["line"] or 0))
                ],
                "first_pick": first["pick_type"],
                "first_line": first["line"],
                "latest_pick": last["pick_type"],
                "latest_line": last["line"],
                "line_moved": saw_line,
                "pick_moved": saw_pick,
                "adjusted_and_moved": saw_line and saw_pick,
                "path": path,
            }
        )

    cut_with_line = [
        {
            "sport": r[0],
            "player": r[1],
            "prop_type": r[2],
            "event": r[3],
            "prev_pick": r[4],
            "new_pick": r[5],
            "prev_line": r[6],
            "new_line": r[7],
            "prev_fetched_at": r[8],
            "fetched_at": r[9],
            "adjusted_and_moved": r[3] == "cut" and r[6] != r[7],
        }
        for r in events
    ]

    print(f"line movement game_date={game_date} props_changed={len(moved_props)}")
    print("  first offer is the first kept fetch; clocks under 25% of that board's peak are left out")
    print(f"  line moves={line_moves} pick moves={sum(pick_moves.values())} adjusted_and_moved={both}")
    if pick_moves:
        print("  pick path", dict(pick_moves))
    for rec in moved_props[: max(0, int(args.limit))]:
        print(
            f"  {rec['sport']:8} {rec['player'][:22]:22} {rec['prop_type'][:18]:18} "
            f"{rec['first_offers']} -> {rec['latest_offers']}"
        )

    payload = {
        "generated_at": now_et_iso(),
        "game_date": game_date,
        "sport": sport or None,
        "props_changed": len(moved_props),
        "line_moves": line_moves,
        "pick_moves": dict(pick_moves),
        "adjusted_and_moved": both,
        "rows": moved_props,
        "events": cut_with_line,
    }
    path = Path(args.json_out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nwrote {path}")


if __name__ == "__main__":
    main()
