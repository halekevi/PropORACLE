#!/usr/bin/env python3
"""Log a manual CFB Goblin card as its own observe track (not the forward arms).

Track: cfb_manual_card
- placed=False, never on /tickets
- exact faces (player, prop, line) — not lowest-line dedupe
- graded by utils.cfb_goblin_forward_shadow.grade_pending (shared team-scoped grader)

  py -3.14 scripts/log_cfb_manual_card_observe.py
  py -3.14 scripts/log_cfb_manual_card_observe.py --grade
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.cfb_goblin_forward_shadow import (  # noqa: E402
    _fold,
    _read_log,
    _write_log,
    grade_pending,
)
from utils.prop_norm import canon_prop  # noqa: E402

TRACK = "cfb_manual_card"
SLATE = "2026-10-31"
LOG = ROOT / "data" / "reports" / "track_comparison.jsonl"
BOARD = ROOT / "outputs" / SLATE / "cfb" / "step5b_cfb.csv"

# Priorities: pass → receptions → rush. D is observe-only (never a selection reason).
# No 0.40 band as a hit-rate cut. Exact faces — not forward-logger lowest-line.
# Does NOT count toward forward-track n100 / cell rates.
CARD: list[tuple[str, str, float]] = [
    ("Brad Jackson", "Pass Yards", 149.5),
    ("Noah Fifita", "Pass Yards", 249.5),
    ("Arch Manning", "Pass Yards", 149.5),
    ("LaNorris Sellers", "Pass Yards", 149.5),  # Elite D kept — gate skips D on pass
    ("Devon Dampier", "Pass Yards", 199.5),
    ("Anthony Evans III", "Receptions", 4.5),
    ("Andrew Marsh", "Receptions", 2.5),
    ("Caleb Hawkins", "Rush Yards", 49.5),
]


def _vals(r: pd.Series) -> list[float]:
    out: list[float] = []
    for i in range(1, 6):
        v = pd.to_numeric(r.get(f"stat_g{i}"), errors="coerce")
        if pd.isna(v):
            break
        out.append(float(v))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--grade", action="store_true")
    ap.add_argument("--slate", default=SLATE)
    args = ap.parse_args()

    if args.grade:
        n = grade_pending(log_path=LOG)
        print(f"grade_pending changed={n}")
        return 0

    df = pd.read_csv(BOARD, low_memory=False)
    df = df[df["start_time"].astype(str).str.startswith(args.slate)].copy()
    df = df[df["pick_type"].astype(str).str.lower().eq("goblin")].copy()

    rows = _read_log(LOG)
    existing = {
        (
            str(r.get("track")),
            _fold(r.get("player")),
            str(r.get("prop_canon") or ""),
            round(float(r.get("line") or -1), 2),
            str(r.get("game_date") or r.get("date") or "")[:10],
        )
        for r in rows
        if r.get("track") == TRACK and r.get("kind") == "leg"
    }

    new_legs: list[dict] = []
    now = datetime.now(timezone.utc).isoformat()
    idx = sum(1 for r in rows if r.get("track") == TRACK and r.get("kind") == "leg") + 1

    for player, prop, line in CARD:
        sub = df[
            (df["player"] == player)
            & (df["prop_type"] == prop)
            & (pd.to_numeric(df["line"], errors="coerce") == float(line))
        ]
        if sub.empty:
            print(f"MISSING on board: {player} {prop} {line}", file=sys.stderr)
            continue
        r = sub.iloc[0]
        fam = canon_prop("CFB", prop) or prop.lower().replace(" ", "_")
        tip = str(r.get("start_time") or "")
        game_date = tip[:10] if len(tip) >= 10 else args.slate
        key = (TRACK, _fold(player), fam, round(float(line), 2), game_date)
        if key in existing:
            print(f"already logged: {player} {prop} {line}")
            continue
        vs = _vals(r)
        avg = sum(vs) / len(vs) if len(vs) >= 5 else None
        ratio = (float(line) / avg) if avg and avg > 0 else None
        leg = {
            "date": args.slate,
            "game_date": game_date,
            "id": f"CFBMC-{args.slate}-{idx}",
            "track": TRACK,
            "arm": "manual_card",
            "kind": "leg",
            "placed": False,
            "ticket_track": "",
            "card_name": "sat_cfb_play_card_v2",
            "selection_rule": (
                "manual_card_v2: Goblin OVER L5=5; order pass>receptions>rush; "
                "exact face; no line/avg band; no D in selection (D observe-only)"
            ),
            "d_in_selection": False,
            "counts_toward_forward_n100": False,
            "unbiased": False,
            "representative_sample": False,
            "proof_eligible_means": (
                "Recorded before tip with freeze sha/timestamp only. "
                "Hand-picked faces are not a representative sample and must not be read as unbiased. "
                "counts_toward_forward_n100 stays false for that reason."
            ),
            "player": player,
            "team": str(r.get("team_abbr") or r.get("team") or ""),
            "opponent": str(r.get("opp_team_abbr") or r.get("opp_team") or ""),
            "sport": "CFB",
            "prop": prop,
            "prop_canon": fam,
            "pick_type": "Goblin",
            "direction": "OVER",
            "line": float(line),
            "l5": float(pd.to_numeric(r.get("l5_over"), errors="coerce") or 0),
            "l5_values": vs,
            "l5_avg": avg,
            "line_over_avg": ratio,
            "def_tier": str(
                r.get("opp_def_tier")
                or r.get("OPP_OVERALL_DEF_TIER")
                or r.get("def_tier")
                or ""
            ),
            "season_l5_flag": str(r.get("season_l5_flag") or ""),
            "tip": tip[:19],
            "result": "PENDING",
            "logged_at": now,
            "prereg": "2026-10-30",
            "amendment": "manual_card_v2",
        }
        new_legs.append(leg)
        existing.add(key)
        idx += 1

    if new_legs:
        rows.extend(new_legs)
        _write_log(rows, LOG)

    summary = {
        "track": TRACK,
        "slate": args.slate,
        "n_logged": len(new_legs),
        "legs": [
            {
                "player": l["player"],
                "prop": l["prop"],
                "line": l["line"],
                "team": l["team"],
                "line_over_avg": None
                if l["line_over_avg"] is None
                else round(l["line_over_avg"], 3),
                "D": l["def_tier"] or "-",
            }
            for l in new_legs
        ],
        "log": str(LOG),
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
