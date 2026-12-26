#!/usr/bin/env python3
"""Paper-only forward log of ranked NBA Goblin 100% legs on the last full fetch.

No bets are placed. This does not write live /tickets and does not change
scheduled tasks. The unranked 100% rule is not logged.

  py -3.14 scripts/log_paper_ranked_goblin_legs.py --date 2026-12-26

Payouts come from stored captures only. This script never opens PrizePicks.
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from build_paper_season_goblin_tickets import (  # noqa: E402
    _minutes_flags,
    _nba_boxes,
    _num,
    _role_blocked,
    _team_ranks,
)
from utils.injury_gate import normalize_inj_status  # noqa: E402
from utils.pp_board_prop_map import box_cols_for  # noqa: E402
from utils.season_prop_leaders import (  # noqa: E402
    _canon_for_family,
    _fold,
    clamp_hit_counts,
    clear_caches,
    stamp_board_sea,
)

ET = ZoneInfo("America/New_York")
BASELINE = {
    "source": "last-full-fetch restamp regrade, Oct 20 through Dec 25 2026",
    "ranked_graded": 27,
    "ranked_hit": 24,
    "ranked_rate": 88.89,
    "note": (
        "Forward legs start 2026-12-26. At an 88.89% rate the Wilson lower bound "
        "does not clear 85.50% near 60 legs. Revisit when the ranked sample, "
        "baseline plus graded forward legs, is large enough for that bound."
    ),
}
LEG_FIELDS = [
    "date",
    "player",
    "team",
    "opp",
    "prop",
    "goblin_line",
    "standard_line",
    "delta",
    "season_hits",
    "season_n",
    "team_off_rank",
    "opp_stat_def_rank",
    "fetched_at",
    "last_full_props",
    "power_2_quote",
    "power_3_quote",
    "payout_source",
    "payout_blocker",
    "actual",
    "grade",
    "paper_only",
]


def last_full_stamp(sizes: dict[str, int]) -> str:
    """Latest fetch whose Goblin player-prop count clears the full-board floor."""
    if not sizes:
        return ""
    ordered = sorted(sizes)
    floor = max(400, int(0.5 * max(sizes.values())))
    full = [stamp for stamp in ordered if sizes[stamp] >= floor]
    return full[-1] if full else ""


def rank_pass(team_off_rank: object, opp_stat_def_rank: object) -> bool:
    off = _num(team_off_rank)
    defense = _num(opp_stat_def_rank)
    return off is not None and defense is not None and off >= 15 and defense >= 15


def _slate_matchups(data_root: Path, date: str) -> dict[str, tuple[str, str]]:
    path = data_root / "ui_runner" / "runtime" / "slate_sport_nba.json"
    if not path.is_file():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    out: dict[str, tuple[str, str]] = {}
    for row in payload.get("rows") or []:
        if not isinstance(row, dict):
            continue
        game_date = str(row.get("game_date") or row.get("Game Date") or "")[:10]
        if game_date and game_date != date:
            continue
        fold = _fold(row.get("player"))
        team = str(row.get("team") or "").upper()
        opp = str(row.get("opp") or "").upper()
        if fold and team and opp:
            out[fold] = (team, opp)
    return out


def _injury_map(data_root: Path, date: str) -> dict[str, str]:
    folder = data_root / "data" / "injuries" / date
    files = sorted(folder.glob("nba_*.json")) if folder.is_dir() else []
    if not files:
        return {}
    payload = json.loads(files[-1].read_text(encoding="utf-8"))
    out: dict[str, str] = {}
    for rec in payload.get("rows") or []:
        status = normalize_inj_status(rec)
        if status:
            out[_fold(rec.get("player"))] = status
    return out


def load_last_full_board(data_root: Path, date: str) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[str, Any]]:
    db = data_root / "data" / "line_history.db"
    if not db.is_file():
        return {}, {"reason": "missing_line_history"}
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    try:
        rows = con.execute(
            """
            SELECT player, prop_type, line, standard_line, team, fetched_at, pick_type
            FROM line_history
            WHERE sport='NBA' AND game_date=? AND pick_type IN ('Goblin', 'Standard')
              AND line IS NOT NULL
            """,
            (date,),
        ).fetchall()
    finally:
        con.close()
    by_fetch: dict[str, list[tuple]] = defaultdict(list)
    standards: dict[tuple[str, str, str], float] = {}
    for player, prop, line, std, team, fetched, kind in rows:
        fetched_s = str(fetched)
        canon = _canon_for_family("NBA", prop)
        if str(kind) == "Standard":
            standards[(fetched_s, _fold(player), canon)] = float(line)
            continue
        by_fetch[fetched_s].append((player, prop, float(line), std, team, fetched_s))
    sizes = {
        fetched: len({(_fold(rec[0]), _canon_for_family("NBA", rec[1])) for rec in items})
        for fetched, items in by_fetch.items()
    }
    stamp = last_full_stamp(sizes)
    info = {
        "fetches": len(sizes),
        "last_full": stamp,
        "last_full_props": sizes.get(stamp, 0),
        "max_props": max(sizes.values()) if sizes else 0,
        "last_clock": max(sizes) if sizes else "",
        "floor": max(400, int(0.5 * max(sizes.values()))) if sizes else 0,
    }
    if not stamp:
        info["reason"] = "no_full_fetch"
        return {}, info
    matchups = _slate_matchups(data_root, date)
    board: dict[tuple[str, str], dict[str, Any]] = {}
    for player, prop, line, std, team, fetched in by_fetch[stamp]:
        canon = _canon_for_family("NBA", prop)
        key = (_fold(player), canon)
        prev = board.get(key)
        if prev is not None and line >= prev["line"]:
            continue
        team_u = str(team or "").upper()
        opp = ""
        hit = matchups.get(_fold(player))
        if hit:
            team_u = team_u or hit[0]
            opp = hit[1]
        std_line = _num(std)
        if std_line is None:
            std_line = standards.get((fetched, _fold(player), canon))
        board[key] = {
            "player": player,
            "prop": prop,
            "prop_canon": canon,
            "line": line,
            "standard_line": std_line,
            "team": team_u,
            "opp": opp,
            "game_date": date,
            "fetched_at": fetched,
            "dir": "OVER",
            "pick_type": "Goblin",
            "sport": "NBA",
        }
    info["matchups"] = len(matchups)
    info["board_props"] = len(board)
    return board, info


def qualify_ranked(board: dict, date: str, data_root: Path) -> tuple[list[dict[str, Any]], dict[str, int]]:
    skipped = {
        "not_100": 0,
        "under_10": 0,
        "out_or_doubtful": 0,
        "role_flag": 0,
        "no_matchup": 0,
        "rank_fail": 0,
        "quarters": 0,
    }
    rows = [dict(row) for row in board.values()]
    if not rows:
        return [], skipped
    clear_caches()
    stamp_board_sea(rows, as_of=date)
    clamp_hit_counts(rows)
    boxes = _nba_boxes("2026-10-01", date)
    injuries = _injury_map(data_root, date)
    rank_cache: dict[str, tuple[dict[str, int], dict[str, int]]] = {}
    qualified: list[dict[str, Any]] = []
    for row in rows:
        prop = row["prop_canon"]
        if str(prop).startswith("quarters_"):
            skipped["quarters"] += 1
            continue
        n = _num(row.get("season_n"))
        hits = _num(row.get("season_over_hits"))
        if n is None or hits is None or hits > n or n < 10:
            skipped["under_10"] += 1
            continue
        if int(hits) != int(n):
            skipped["not_100"] += 1
            continue
        status = injuries.get(_fold(row.get("player"))) or ""
        if status in {"OUT", "Doubtful"}:
            skipped["out_or_doubtful"] += 1
            continue
        team = str(row.get("team") or "").upper()
        opp = str(row.get("opp") or "").upper()
        if not team or not opp:
            skipped["no_matchup"] += 1
            continue
        if prop not in rank_cache:
            rank_cache[prop] = _team_ranks(boxes, prop)
        off_ranks, def_ranks = rank_cache[prop]
        std = _num(row.get("standard_line"))
        delta = None if std is None else round(std - float(row["line"]), 2)
        qualified.append(
            {
                "player": row.get("player"),
                "player_fold": _fold(row.get("player")),
                "team": team,
                "opp": opp,
                "prop": row.get("prop"),
                "prop_canon": prop,
                "goblin_line": float(row["line"]),
                "standard_line": std,
                "delta": delta,
                "season_hits": int(hits),
                "season_n": int(n),
                "team_off_rank": off_ranks.get(team),
                "opp_stat_def_rank": def_ranks.get(opp),
                "game_date": date,
                "fetched_at": row.get("fetched_at"),
                "injury_status": status,
            }
        )
    flags = _minutes_flags(qualified, date)
    flags.pop("__error__", None)
    kept = []
    for leg in qualified:
        flag = flags.get(leg["player_fold"], "")
        if _role_blocked(flag):
            skipped["role_flag"] += 1
            continue
        kept.append(leg)
    by_player: dict[str, dict[str, Any]] = {}
    for leg in kept:
        prev = by_player.get(leg["player_fold"])
        if prev is None or (leg["season_n"], leg["delta"] or -1) > (prev["season_n"], prev["delta"] or -1):
            by_player[leg["player_fold"]] = leg
    ranked = []
    for leg in by_player.values():
        if rank_pass(leg.get("team_off_rank"), leg.get("opp_stat_def_rank")):
            ranked.append(leg)
        else:
            skipped["rank_fail"] += 1
    ranked.sort(key=lambda leg: (str(leg["player"]), str(leg["prop"])))
    return ranked, skipped


def _read_legs(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    rows = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def _write_legs(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=True) + "\n")
    csv_path = path.with_suffix(".csv")
    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=LEG_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, "") for key in LEG_FIELDS})


def _leg_key(leg: dict[str, Any]) -> tuple[str, str, str]:
    prop = leg.get("prop") or leg.get("prop_type") or ""
    line = _num(leg.get("goblin_line") if leg.get("goblin_line") is not None else leg.get("line"))
    line_s = "" if line is None else f"{line:.3f}"
    return (_fold(leg.get("player")), _canon_for_family("NBA", prop), line_s)


def _slip_key(legs: list[dict[str, Any]]) -> tuple[tuple[str, str, str], ...]:
    return tuple(sorted(_leg_key(leg) for leg in legs))


def stored_power_quotes(data_root: Path, date: str) -> dict[tuple[tuple[str, str, str], ...], dict[str, Any]]:
    """Exact-slip Power quotes already saved on disk. Does not call PrizePicks."""
    found: dict[tuple[tuple[str, str, str], ...], dict[str, Any]] = {}
    capture = data_root / "data" / "reports" / f"payout_capture_{date}.json"
    if capture.is_file():
        payload = json.loads(capture.read_text(encoding="utf-8"))
        for slip in payload.get("slips") or []:
            if not isinstance(slip, dict):
                continue
            power = _num(slip.get("power_min_x"))
            legs = [leg for leg in (slip.get("legs") or []) if isinstance(leg, dict)]
            if power is None or len(legs) < 2:
                continue
            found[_slip_key(legs)] = {
                "power": power,
                "source": "stored_payout_capture",
                "n_legs": len(legs),
            }
    ladder = data_root / "ui_runner" / "data" / "payout_ladder_live_cdp.json"
    if ladder.is_file():
        payload = json.loads(ladder.read_text(encoding="utf-8"))
        for row in payload.get("rows") or []:
            if not isinstance(row, dict):
                continue
            if str(row.get("date") or "")[:10] != date:
                continue
            if str(row.get("source") or "") != "live_cdp":
                continue
            power = _num(row.get("power_payout_x"))
            legs = [leg for leg in (row.get("legs") or []) if isinstance(leg, dict)]
            if power is None or len(legs) < 2:
                continue
            found[_slip_key(legs)] = {
                "power": power,
                "source": "stored_live_cdp",
                "n_legs": len(legs),
            }
    return found


def _quote_slips(legs: list[dict[str, Any]], date: str, data_root: Path) -> dict[str, Any]:
    quote = {
        "power_2_quote": None,
        "power_3_quote": None,
        "payout_source": "",
        "payout_blocker": "",
    }
    if len(legs) < 2:
        quote["payout_blocker"] = "need at least 2 ranked legs for a quoted Power slip"
        return quote
    stored = stored_power_quotes(data_root, date)
    for size in (2, 3):
        if len(legs) < size:
            continue
        hit = stored.get(_slip_key(legs[:size]))
        if not hit or int(hit.get("n_legs") or 0) != size:
            continue
        if size == 2:
            quote["power_2_quote"] = hit["power"]
        else:
            quote["power_3_quote"] = hit["power"]
        quote["payout_source"] = hit["source"]
    if quote["power_2_quote"] is None and quote["power_3_quote"] is None:
        quote["payout_blocker"] = "no stored Power quote for these exact legs"
    return quote


def grade_open_legs(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row.get("grade") in {"HIT", "MISS", "VOID"}:
            continue
        by_date[str(row.get("date") or "")[:10]].append(row)
    for date, legs in by_date.items():
        if len(date) != 10:
            continue
        boxes = _nba_boxes(date, "9999-12-31")
        if boxes.empty:
            continue
        boxes = boxes[boxes["game_date"].astype(str).str[:10] == date]
        if boxes.empty:
            continue
        folds = boxes["player"].map(_fold)
        for leg in legs:
            match = boxes[folds == _fold(leg.get("player"))]
            if match.empty:
                continue
            minutes = match["minutes"] if "minutes" in match.columns else None
            if minutes is not None and float(minutes.fillna(0).max()) <= 0:
                leg["grade"] = "VOID"
                continue
            prop = _canon_for_family("NBA", leg.get("prop"))
            cols = box_cols_for("NBA", prop) or ()
            if not cols or any(col not in match.columns for col in cols):
                leg["grade"] = "VOID"
                continue
            actual = float(sum(match[col].fillna(0).iloc[0] for col in cols))
            line = _num(leg.get("goblin_line"))
            leg["actual"] = actual
            leg["grade"] = "HIT" if line is not None and actual > line else "MISS"
    return rows


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    graded = [row for row in rows if row.get("grade") in {"HIT", "MISS"}]
    hits = sum(1 for row in graded if row.get("grade") == "HIT")
    n = len(graded)
    combined_n = BASELINE["ranked_graded"] + n
    combined_hit = BASELINE["ranked_hit"] + hits
    return {
        "paper_only": True,
        "rule": "ranked NBA Goblin OVER, last full fetch, current-season 100%, season_n>=10, one prop per player",
        "unranked_logged": False,
        "baseline": BASELINE,
        "forward_logged": len(rows),
        "forward_graded": n,
        "forward_hit": hits,
        "forward_rate": round(100.0 * hits / n, 2) if n else None,
        "combined_graded": combined_n,
        "combined_hit": combined_hit,
        "combined_rate": round(100.0 * combined_hit / combined_n, 2) if combined_n else None,
        "quoted_legs": sum(1 for row in rows if row.get("power_2_quote") or row.get("power_3_quote")),
    }


def run(date: str, *, data_root: Path, out_dir: Path) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    log_path = out_dir / "ranked_last_fetch_legs.jsonl"
    existing = _read_legs(log_path)
    board, info = load_last_full_board(data_root, date)
    ranked, skipped = qualify_ranked(board, date, data_root) if board else ([], {})
    quote = _quote_slips(ranked, date, data_root) if ranked else {
        "power_2_quote": None,
        "power_3_quote": None,
        "payout_source": "",
        "payout_blocker": "no ranked legs",
    }
    already_graded = any(
        row.get("date") == date and row.get("grade") in {"HIT", "MISS", "VOID"} for row in existing
    )
    if not already_graded:
        existing = [row for row in existing if row.get("date") != date]
        built_at = datetime.now(timezone.utc).isoformat()
        for leg in ranked:
            existing.append(
                {
                    "date": date,
                    "player": leg["player"],
                    "team": leg["team"],
                    "opp": leg["opp"],
                    "prop": leg["prop"],
                    "goblin_line": leg["goblin_line"],
                    "standard_line": leg["standard_line"],
                    "delta": leg["delta"],
                    "season_hits": leg["season_hits"],
                    "season_n": leg["season_n"],
                    "team_off_rank": leg["team_off_rank"],
                    "opp_stat_def_rank": leg["opp_stat_def_rank"],
                    "fetched_at": info.get("last_full") or "",
                    "last_full_props": info.get("last_full_props") or 0,
                    "power_2_quote": quote.get("power_2_quote"),
                    "power_3_quote": quote.get("power_3_quote"),
                    "payout_source": quote.get("payout_source") or "",
                    "payout_blocker": quote.get("payout_blocker") or "",
                    "actual": "",
                    "grade": "",
                    "paper_only": True,
                    "built_at": built_at,
                }
            )
    existing = grade_open_legs(existing)
    existing.sort(key=lambda row: (str(row.get("date")), str(row.get("player")), str(row.get("prop"))))
    _write_legs(log_path, existing)
    summary = summarize(existing)
    summary.update(
        {
            "date": date,
            "last_full": info,
            "ranked_legs_today": len(ranked),
            "skipped": skipped,
            "payout": quote,
            "log": str(log_path),
        }
    )
    (out_dir / "ranked_last_fetch_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return summary


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="")
    parser.add_argument("--data-root", default=str(ROOT))
    parser.add_argument("--out-dir", default="")
    parser.add_argument(
        "--scrape",
        action="store_true",
        help="Read stored payout captures only. Does not call PrizePicks.",
    )
    parser.add_argument("--no-scrape", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    date = str(args.date or datetime.now(ET).strftime("%Y-%m-%d"))[:10]
    data_root = Path(args.data_root)
    out_dir = Path(args.out_dir) if args.out_dir else data_root / "data" / "reports" / "paper_tickets"
    run(date, data_root=data_root, out_dir=out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
