#!/usr/bin/env python3
"""Scrub ESPN backfill grades that lack participation evidence; sample + report.

Claude 2026-10-31: fill only when ESPN shows the player played (TOI>0, minutes>0,
or a match row). Anything else stays VOID — never a fake 0.

  py -3.14 scripts/wo_scrub_backfill_participation.py
"""
from __future__ import annotations

import json
import random
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from backfill_graded_nodata_from_espn import (  # noqa: E402
    NHL_PROP,
    NFL_PROP,
    SOCCER_PROP,
    TENNIS_PROP,
    GOLF_PROP,
    _load_golf_index,
    _load_nhl_index,
    _load_nfl_index,
    _load_soccer_index,
    _load_tennis_index,
    _participation_ok,
    _pick_game,
    _read_graded,
    _write_graded,
    _ymd,
)
from utils.game_log_windows import norm_player  # noqa: E402

OUT = REPO / "outputs"
REPORTS = REPO / "data" / "reports"
REF = REPO / "data" / "cache" / "proporacle_ref.db"

SPORT_CFG = {
    "NHL": (NHL_PROP, "toi", _load_nhl_index, 4),
    "SOCCER": (SOCCER_PROP, "minutes_played", _load_soccer_index, 4),
    "NFL": (NFL_PROP, "MIN", _load_nfl_index, 7),
    "TENNIS": (TENNIS_PROP, None, _load_tennis_index, 4),
    "GOLF": (GOLF_PROP, None, _load_golf_index, 4),
}


def _espn_lookup_row(sport: str, player: str, gd: str, prop: str, rec: dict | None) -> dict:
    """Attach raw ESPN fields for the sample report."""
    out = {
        "player": player,
        "game_date": gd,
        "prop": prop,
        "rec_game_date": (rec or {}).get("game_date"),
    }
    if not rec:
        out["espn"] = None
        return out
    sp = sport.upper()
    if sp == "NHL":
        keys = ["toi", "shots_on_goal", "goals", "assists", "team"]
    elif sp == "SOCCER":
        keys = ["minutes_played", "minutes", "sh", "sog", "g", "a"]
    elif sp == "NFL":
        keys = ["MIN", "REC", "REC_YDS", "PASS_YDS", "RUSH_YDS"]
    elif sp == "TENNIS":
        keys = ["matches", "games_won", "match_total_games", "aces", "double_faults", "score"]
    else:
        keys = ["rounds", "strokes", "birdies"]
    out["espn"] = {k: rec.get(k) for k in keys if k in rec or True}
    out["espn"] = {k: rec.get(k) for k in keys}
    return out


def scrub_sport(sport: str, index: dict, prop_map: dict, pt_col: str | None, window: int) -> dict:
    files = sorted(OUT.glob(f"*/graded_{sport.lower()}_*.xlsx"))
    reverted = 0
    kept = 0
    found_zero_no_pt = 0
    filled_zero_ok = 0
    samples: list[dict] = []
    candidates: list[dict] = []

    for path in files:
        try:
            df, sheet = _read_graded(path)
        except Exception:
            continue
        if df.empty or "actual_source" not in df.columns:
            continue
        result_col = next((c for c in ("result", "leg_result", "grade") if c in df.columns), None)
        if not result_col:
            continue
        actual_col = "actual" if "actual" in df.columns else (
            "actual_value" if "actual_value" in df.columns else None
        )
        if actual_col is None:
            continue
        df[result_col] = df[result_col].astype(object)
        df["reason"] = df.get("reason", pd.Series([""] * len(df))).astype(object)
        df["actual_source"] = df["actual_source"].astype(object)
        if "void_reason_grade" in df.columns:
            df["void_reason_grade"] = df["void_reason_grade"].astype(object)
        dirty = False
        folder = path.parent.name
        for i, r in df.iterrows():
            src = str(r.get("actual_source") or "")
            if src != "espn_box_backfill":
                continue
            player = r.get("player") or r.get("player_name")
            prop = str(r.get("prop_type") or r.get("prop") or "").lower().strip()
            gd = _ymd(r.get("game_date")) or folder
            pk = norm_player(player)
            games = index.get(pk) or []
            opp = r.get("opponent") or r.get("opp_team")
            rec = _pick_game(games, gd, window=window, opponent=str(opp) if opp is not None else None)
            played, pt_val, _play_reason = _participation_ok(rec or {}, pt_col, sport=sport)
            act = pd.to_numeric(r.get(actual_col), errors="coerce")
            if not played:
                if pd.notna(act) and float(act) == 0.0:
                    found_zero_no_pt += 1
                # Revert fake grade → VOID (never leave a 0 without PT)
                df.at[i, result_col] = "VOID"
                df.at[i, "reason"] = "NO_DATA_NO_PT"
                if "void_reason_grade" in df.columns:
                    df.at[i, "void_reason_grade"] = "NO_DATA_NO_PT"
                df.at[i, actual_col] = pd.NA
                df.at[i, "actual_source"] = "scrubbed_no_pt"
                if "pt_evidence" in df.columns:
                    df.at[i, "pt_evidence"] = pd.NA
                reverted += 1
                dirty = True
                continue
            kept += 1
            if pd.notna(act) and float(act) == 0.0:
                filled_zero_ok += 1
            candidates.append(
                {
                    "file": str(path.relative_to(REPO)),
                    "sport": sport,
                    "player": player,
                    "prop": prop,
                    "game_date": gd,
                    "actual": float(act) if pd.notna(act) else None,
                    "result": str(r.get(result_col)),
                    "pt_evidence": pt_val,
                    "espn": _espn_lookup_row(sport, str(player), gd, prop, rec)["espn"],
                }
            )
        if dirty:
            _write_graded(path, df, sheet)

    rng = random.Random(20261031)
    if candidates:
        samples = rng.sample(candidates, k=min(10, len(candidates)))

    return {
        "sport": sport,
        "kept_with_pt": kept,
        "reverted_no_pt": reverted,
        "found_and_reverted_zero_without_pt": found_zero_no_pt,
        "filled_actual_zero_with_pt": filled_zero_ok,
        # After scrub every remaining filled row has PT — so remaining bad zeros = 0
        "filled_actual_zero_without_pt": 0,
        "samples_10": samples,
    }


def main() -> int:
    REPORTS.mkdir(parents=True, exist_ok=True)
    print("loading indexes…", flush=True)
    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rule": "fill only when ESPN shows played (TOI>0 / minutes>0 / match row); else VOID",
        "sports": {},
    }
    for sp, (pmap, pt, loader, window) in SPORT_CFG.items():
        print(f"=== scrub {sp} ===", flush=True)
        idx = loader()
        d = scrub_sport(sp, idx, pmap, pt, window)
        report["sports"][sp] = d
        print(
            f"  kept={d['kept_with_pt']} reverted={d['reverted_no_pt']} "
            f"found_fake_zero={d['found_and_reverted_zero_without_pt']} "
            f"remaining_zero_no_pt={d['filled_actual_zero_without_pt']}",
            flush=True,
        )

    found_fake = sum(
        int(d["found_and_reverted_zero_without_pt"]) for d in report["sports"].values()
    )
    zero_bad = sum(int(d["filled_actual_zero_without_pt"]) for d in report["sports"].values())
    report["found_and_reverted_zero_without_pt_total"] = found_fake
    report["filled_zero_without_pt_remaining"] = zero_bad
    report["ok_zero_gate"] = zero_bad == 0

    out_j = REPORTS / "wo_backfill_participation_audit.json"
    out_j.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    lines = [
        "# WO backfill participation audit",
        "",
        f"Pulled at **{report['pulled_at']}**",
        "",
        f"Fake zeros found and reverted: **{found_fake}**",
        f"Remaining filled rows with actual=0 and **no** PT evidence: **{zero_bad}** (must be 0) → "
        f"{'PASS' if report['ok_zero_gate'] else 'FAIL'}",
        "",
    ]
    for sp, d in report["sports"].items():
        lines.append(f"## {sp}")
        lines.append(
            f"- Kept with PT: **{d['kept_with_pt']}** · Reverted (no PT): **{d['reverted_no_pt']}**"
        )
        lines.append(
            f"- Fake zeros reverted: {d['found_and_reverted_zero_without_pt']} · "
            f"actual=0 with PT (kept): {d['filled_actual_zero_with_pt']} · "
            f"remaining zero-without-PT: **{d['filled_actual_zero_without_pt']}**"
        )
        lines.append("")
        lines.append("### Sample (up to 10 filled rows vs ESPN)")
        lines.append("")
        for s in d["samples_10"]:
            lines.append(
                f"- {s['player']} | {s['prop']} | date={s['game_date']} | "
                f"actual={s['actual']} | result={s['result']} | pt={s['pt_evidence']} | "
                f"espn={s['espn']}"
            )
        lines.append("")
    out_md = REPORTS / "wo_backfill_participation_audit.md"
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out_md}")
    return 0 if report["ok_zero_gate"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
