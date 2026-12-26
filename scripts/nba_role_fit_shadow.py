#!/usr/bin/env python3
"""Aligned Standard UNDER shadow. Observe only. Local files only.

  py -3.14 scripts/nba_role_fit_shadow.py --backfill
  py -3.14 scripts/nba_role_fit_shadow.py --forward --date 2026-12-14
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
from datetime import date, datetime, timedelta
from itertools import combinations
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LIVE = Path(r"H:\PropORACLE_main_cp")
DATA = LIVE if (LIVE / "outputs").is_dir() else ROOT
if (DATA / "data" / "cache" / "proporacle_ref.db").is_file():
    os.environ.setdefault("PROPORACLE_REF_DB", str(DATA / "data" / "cache" / "proporacle_ref.db"))

from utils.comparison_tracks import wilson_band  # noqa: E402
from utils.nba_early_l5 import CARD_WINDOWS, _game_rows, l5_card_window  # noqa: E402
from utils.nba_minutes_role import load_nba_box_frame  # noqa: E402
from utils.nba_role_fit import role_fit_under, warm_ranks  # noqa: E402
from utils.prop_norm import canon_prop  # noqa: E402

ET = ZoneInfo("America/New_York")
START = "2026-10-29"
END = "2026-12-12"
PROPS = {"points", "rebounds", "assists"}
RULE4 = {0.5, 2.5, 4.5}
POWER = {2: 3.0, 3: 6.0, 4: 10.0}
STAKE = 20.0
BE_3LEG = 0.5503
BE_2LEG = 0.5774
OUT = ROOT / "data" / "reports" / "nba_role_fit_shadow"


def _f(v: object) -> float | None:
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _parse_ts(raw: object) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ET)
    return dt


def _pre_tip(row: dict[str, Any]) -> bool:
    fetched = _parse_ts(row.get("fetched_at"))
    start = _parse_ts(row.get("start_time"))
    if fetched is None or start is None:
        return False
    return fetched < start


def _dates() -> list[str]:
    out = []
    cur = date.fromisoformat(START)
    end = date.fromisoformat(END)
    while cur <= end:
        out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _board_path(slate: str) -> Path:
    return DATA / "outputs" / slate / "nba" / "step1_pp_props_today.csv"


def _load_board(slate: str) -> tuple[list[dict[str, Any]], str]:
    path = _board_path(slate)
    if not path.is_file():
        return [], "no saved step1 board"
    rows = []
    with path.open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames or "pick_type" not in reader.fieldnames:
            return [], "step1 missing pick_type"
        for rec in reader:
            rows.append(rec)
    if not rows:
        return [], "step1 empty"
    faces = {str(r.get("pick_type") or "").strip().lower() for r in rows}
    if not (faces - {"", "standard"}):
        return [], "step1 has no Goblin or Demon face"
    if not any(_pre_tip(r) for r in rows):
        return [], "no pre-tip fetched_at before start_time"
    return rows, ""


def pd_dates(frame) -> list[str]:
    return [str(v)[:10] for v in frame["game_date"].tolist()]


def _under_hits(games: list[dict[str, Any]], line: float) -> int:
    return sum(1 for g in games if float(g["val"]) < line)


def _grade(boxes, player: str, prop: str, line: float, game_date: str) -> tuple[str, float | None]:
    from utils.nba_minutes_role import _norm_name

    col = {"points": "pts", "rebounds": "reb", "assists": "ast"}[prop]
    pn_rows = boxes[boxes["_pn"] == _norm_name(player)]
    if pn_rows.empty:
        return "VOID", None
    day = pn_rows[pn_rows["game_date"].map(lambda v: str(v)[:10]) == game_date]
    if day.empty:
        return "DNP", None
    mins = _f(day["minutes"].iloc[0]) or 0.0
    if mins <= 0:
        return "DNP", None
    actual = _f(day[col].iloc[0])
    if actual is None:
        return "VOID", None
    if actual < line:
        return "HIT", actual
    if actual == line:
        return "PUSH", actual
    return "MISS", actual


def settle(results: list[str], payout: float) -> dict[str, Any]:
    """Void-refund accounting. A slip with fewer than 2 playable legs refunds."""
    if any(r in {None, "", "UNGRADED"} for r in results):
        return {"result": "UNGRADED", "net": None, "is_refund": False}
    playable = [r for r in results if r in {"HIT", "MISS"}]
    if len(playable) < 2:
        return {"result": "VOID_LOSS", "net": 0.0, "is_refund": True}
    if any(r == "MISS" for r in playable):
        return {"result": "LOSS", "net": -STAKE, "is_refund": False}
    return {"result": "WIN", "net": round(STAKE * payout - STAKE, 2), "is_refund": False}


def _slips(legs: list[dict[str, Any]], size: int, arm: str, slate: str) -> list[dict[str, Any]]:
    pool = list(legs)
    if arm == "rule4_applied":
        pool = [l for l in pool if not l["rule4_blocked"]]
    pool.sort(key=lambda l: (l["player"], l["prop"], l["line"]))
    used: set[str] = set()
    out = []
    for combo in combinations(pool, size):
        players = [l["player_fold"] for l in combo]
        if len(set(players)) != size or any(p in used for p in players):
            continue
        teams = {l["team"] for l in combo if l.get("team")}
        if len(teams) < 2:
            continue
        used.update(players)
        results = [l.get("result") for l in combo]
        settled = settle(results, POWER[size]) if all(l.get("result") for l in combo) else {
            "result": "UNGRADED",
            "net": None,
            "is_refund": False,
        }
        out.append(
            {
                "sample": legs[0]["sample"] if legs else "backfill",
                "date": slate,
                "arm": arm,
                "n_legs": size,
                "quote_x": POWER[size],
                "stake": STAKE,
                "placed": False,
                "players": [l["player"] for l in combo],
                "teams": sorted(teams),
                "result": settled["result"],
                "net": settled["net"],
                "is_refund": settled["is_refund"],
            }
        )
    return out


def _leg_stats(legs: list[dict[str, Any]]) -> dict[str, Any]:
    decided = [l for l in legs if l.get("result") in {"HIT", "MISS"}]
    hits = sum(1 for l in decided if l["result"] == "HIT")
    band = wilson_band(hits, len(decided))
    return {
        "n_logged": len(legs),
        "decided": len(decided),
        "hits": hits,
        "hit_rate": None if not decided else round(hits / len(decided), 4),
        "wilson_low": None if not band else round(band[0], 4),
        "wilson_high": None if not band else round(band[1], 4),
        "void": sum(1 for l in legs if l.get("result") == "VOID"),
        "push": sum(1 for l in legs if l.get("result") == "PUSH"),
        "dnp": sum(1 for l in legs if l.get("result") == "DNP"),
        "clears_55_03": bool(band and band[0] >= BE_3LEG),
        "clears_57_74": bool(band and band[0] >= BE_2LEG),
    }


def _slip_stats(slips: list[dict[str, Any]]) -> dict[str, Any]:
    decided = [s for s in slips if s.get("result") in {"WIN", "LOSS"}]
    wins = sum(1 for s in decided if s["result"] == "WIN")
    net = round(sum(float(s["net"]) for s in decided), 2) if decided else None
    return {
        "slips": len(slips),
        "decided": len(decided),
        "wins": wins,
        "win_rate": None if not decided else round(wins / len(decided), 4),
        "net": net,
        "roi": None if not decided else round(100.0 * net / (STAKE * len(decided)), 2),
        "void_loss_ct": sum(1 for s in slips if s.get("result") == "VOID_LOSS"),
        "ungraded": sum(1 for s in slips if s.get("result") == "UNGRADED"),
    }


def score_date(slate: str, boxes, *, sample: str, grade: bool) -> tuple[list[dict[str, Any]], str]:
    rows, why = _load_board(slate)
    if why:
        return [], why
    legs = []
    seen: set[tuple] = set()
    teams = [str(r.get("team") or "") for r in rows]
    for gd in sorted({str(r.get("game_date") or slate)[:10] for r in rows if _pre_tip(r)}):
        warm_ranks(teams, gd)
    for row in rows:
        if not _pre_tip(row):
            continue
        if sample == "forward":
            start = _parse_ts(row.get("start_time"))
            if start is None or start <= datetime.now(ET):
                continue
        if str(row.get("pick_type") or "").strip() != "Standard":
            continue
        prop = canon_prop("NBA", row.get("prop_type") or row.get("prop"))
        if prop not in PROPS:
            continue
        line = _f(row.get("line"))
        if line is None:
            continue
        game_date = str(row.get("game_date") or slate)[:10]
        if game_date < START:
            continue
        games = l5_card_window(boxes, str(row.get("player") or ""), prop, n=5, as_of=game_date)
        if not games:
            continue
        under = _under_hits(games, line)
        if under != 5:
            continue
        role = role_fit_under(row, game_date=game_date)
        if not role["aligned"]:
            continue
        # Frozen spec: one row per player-prop-line. Drop only a repeat snapshot.
        key = (
            game_date,
            "NBA",
            str(row.get("player") or ""),
            prop,
            "Standard",
            "UNDER",
            line,
        )
        if key in seen:
            continue
        seen.add(key)
        recent = _game_rows(
            boxes,
            str(row.get("player") or ""),
            prop,
            windows=CARD_WINDOWS,
            n=None,
            as_of=game_date,
        ) or []
        l10_under = _under_hits(recent[:10], line) if recent else None
        result, actual = (None, None)
        if grade:
            result, actual = _grade(boxes, str(row.get("player") or ""), prop, line, game_date)
        legs.append(
            {
                "sample": sample,
                "date": slate,
                "game_date": game_date,
                "sport": "NBA",
                "player": row.get("player"),
                "player_fold": str(row.get("player") or "").strip().lower(),
                "team": row.get("team"),
                "prop": row.get("prop_type"),
                "prop_canon": prop,
                "pick_type": "Standard",
                "direction": "UNDER",
                "line": line,
                "rule4_blocked": any(abs(line - x) < 1e-9 for x in RULE4),
                "l5_under": under,
                "l5_values": [g["val"] for g in games],
                "l5_dates": [g["date"] for g in games],
                "l10_under": l10_under,
                "defense": row.get("def_tier") or row.get("opp_def_tier") or row.get("defense") or "",
                "role_rank": role["role_rank"],
                "role_team_n": role["role_team_n"],
                "role_as_of": role["role_as_of"],
                "role_games_before": role["role_games_before"],
                "fetched_at": row.get("fetched_at"),
                "start_time": row.get("start_time"),
                "result": result,
                "actual": actual,
                "placed": False,
            }
        )
    return legs, ""


def run_backfill() -> dict[str, Any]:
    boxes = load_nba_box_frame(require_fresh=False)
    if "_pn" not in boxes.columns:
        from utils.nba_minutes_role import _norm_name

        boxes = boxes.copy()
        boxes["_pn"] = boxes["player"].map(_norm_name)
    legs: list[dict[str, Any]] = []
    skipped: dict[str, str] = {}
    covered: list[str] = []
    for slate in _dates():
        day_legs, why = score_date(slate, boxes, sample="backfill", grade=True)
        if why:
            skipped[slate] = why
            continue
        covered.append(slate)
        legs.extend(day_legs)
    slips = []
    for slate in covered:
        day = [l for l in legs if l["date"] == slate]
        for arm in ("rule4_applied", "rule4_waived"):
            for size in (2, 3, 4):
                slips.extend(_slips(day, size, arm, slate))
    applied = [l for l in legs if not l["rule4_blocked"]]
    waived = list(legs)
    report = {
        "sample": "backfill",
        "placed": False,
        "window": {"start": START, "end": END, "covered_dates": covered, "skipped_dates": skipped},
        "dedupe": "one row per (date, player, prop, line, Standard, UNDER); repeat snapshots dropped",
        "rank_rule": "full_rotation_stat_ranks on boxes strictly before game_date; listed PG out on Assists",
        "promotion_arm": "rule4_applied",
        "thresholds_tuned_on_replay": False,
        "legs_first": {
            "rule4_applied": _leg_stats(applied),
            "rule4_waived": _leg_stats(waived),
            "cells_rule4_applied": {
                prop: _leg_stats([l for l in applied if l["prop_canon"] == prop])
                for prop in ("assists", "rebounds", "points")
            },
        },
        "slips_second": {},
        "five_leg": "blocked",
        "bars": {"three_leg_6x": BE_3LEG, "two_leg_3x": BE_2LEG},
    }
    for arm in ("rule4_applied", "rule4_waived"):
        report["slips_second"][arm] = {
            str(size): _slip_stats([s for s in slips if s["arm"] == arm and s["n_legs"] == size])
            for size in (2, 3, 4)
        }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "backfill_legs.jsonl").write_text(
        "".join(json.dumps(l) + "\n" for l in legs), encoding="utf-8"
    )
    (OUT / "backfill_slips.jsonl").write_text(
        "".join(json.dumps(s) + "\n" for s in slips), encoding="utf-8"
    )
    (OUT / "backfill_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def run_forward(slate: str) -> dict[str, Any]:
    boxes = load_nba_box_frame(require_fresh=False)
    if "_pn" not in boxes.columns:
        from utils.nba_minutes_role import _norm_name

        boxes = boxes.copy()
        boxes["_pn"] = boxes["player"].map(_norm_name)
    legs, why = score_date(slate, boxes, sample="forward", grade=False)
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / "forward_legs.jsonl"
    prior = []
    if path.is_file():
        prior = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    prior = [r for r in prior if r.get("date") != slate]
    path.write_text("".join(json.dumps(r) + "\n" for r in prior + legs), encoding="utf-8")
    note = {
        "sample": "forward",
        "date": slate,
        "observe_only": True,
        "placed": False,
        "legs": len(legs),
        "blocker": why,
        "rule4_applied": sum(1 for l in legs if not l["rule4_blocked"]),
    }
    (OUT / "forward_latest.json").write_text(json.dumps(note, indent=2), encoding="utf-8")
    return note


def _forward_date() -> str:
    now = datetime.now(ET)
    for offset in (0, 1, 2):
        slate = (now.date() + timedelta(days=offset)).isoformat()
        rows, why = _load_board(slate)
        if why:
            continue
        if any((_parse_ts(r.get("start_time")) or now) > now for r in rows):
            return slate
    return now.date().isoformat()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backfill", action="store_true")
    ap.add_argument("--forward", action="store_true")
    ap.add_argument("--date", default="")
    args = ap.parse_args()
    if args.backfill:
        print(json.dumps(run_backfill(), indent=2))
    if args.forward:
        slate = args.date or _forward_date()
        print(json.dumps(run_forward(slate), indent=2))
    if not args.backfill and not args.forward:
        ap.error("pass --backfill and/or --forward")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
