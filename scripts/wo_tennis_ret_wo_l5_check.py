#!/usr/bin/env python3
"""Check whether retirements/walkovers pollute Total Games Won L5.

  py -3.14 scripts/wo_tennis_ret_wo_l5_check.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from utils.game_log_windows import norm_player  # noqa: E402
from wo_rebuild_ranked_lists import _load_log, _log_dir_hits  # noqa: E402

REPORTS = REPO / "data" / "reports"
OUT = REPO / "outputs"
VOID_RE = re.compile(r"\bRET\b|\bW/O\b|\bWO\b|\bWALKOVER\b|\bDEF\b", re.I)

FOCUS = [
    ("Adam Walton", "Total Games Won", "UNDER", 20.5),
    ("Adrian Mannarino", "Total Games Won", "UNDER", 18.5),
    ("Camila Osorio", "Total Games Won", "UNDER", 6.5),
]


def window_for(player: str, slate: str, log: pd.DataFrame) -> dict:
    pk = norm_player(player)
    g = log[log["player_key"] == pk].copy()
    g = g[g["game_date"].astype(str).str[:10] < slate].sort_values("game_date")
    played = g[pd.to_numeric(g["matches"], errors="coerce").fillna(0) > 0]
    void_flag = pd.to_numeric(g.get("void_match"), errors="coerce").fillna(0).eq(1)
    score_void = g["score"].astype(str).str.upper().str.contains(VOID_RE.pattern, regex=True, na=False)
    void_rows = g[void_flag | score_void]
    clean = played[
        pd.to_numeric(played.get("void_match"), errors="coerce").fillna(0).eq(0)
        & ~played["score"].astype(str).str.upper().str.contains(VOID_RE.pattern, regex=True, na=False)
    ]
    last5_raw = played.tail(5)
    last5_clean = clean.tail(5)

    def hits(window: pd.DataFrame, line: float, side: str) -> int | None:
        if len(window) < 5 or "games_won" not in window.columns:
            return None
        vals = pd.to_numeric(window["games_won"], errors="coerce")
        if side.upper().startswith("U"):
            return int((vals < line).sum())
        return int((vals > line).sum())

    return {
        "player": player,
        "n_played_matches": int(len(played)),
        "n_void_flagged": int(len(void_rows)),
        "void_in_last10_raw": [
            {
                "game_date": str(r.game_date)[:10],
                "score": r.score,
                "games_won": float(r.games_won) if pd.notna(r.games_won) else None,
                "matches": float(r.matches) if pd.notna(r.matches) else None,
                "void_match": int(r.void_match) if pd.notna(r.void_match) else None,
            }
            for r in void_rows.tail(10).itertuples(index=False)
        ],
        "last5_raw": [
            {
                "game_date": str(r.game_date)[:10],
                "score": r.score,
                "games_won": float(r.games_won) if pd.notna(r.games_won) else None,
                "void_match": int(getattr(r, "void_match", 0) or 0),
            }
            for r in last5_raw.itertuples(index=False)
        ],
        "last5_clean_no_ret_wo": [
            {
                "game_date": str(r.game_date)[:10],
                "score": r.score,
                "games_won": float(r.games_won) if pd.notna(r.games_won) else None,
            }
            for r in last5_clean.itertuples(index=False)
        ],
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    args = ap.parse_args()
    slate = args.date
    log = _load_log("TENNIS")
    if log is None:
        raise SystemExit("missing tennis game log")
    log = log.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    if "player_key" not in log.columns:
        log["player_key"] = log["player"].map(norm_player)

    # Global: how often void rows have games_won filled (pollution risk)
    voidish = log[
        (pd.to_numeric(log.get("void_match"), errors="coerce").fillna(0) == 1)
        | log["score"].astype(str).str.upper().str.contains(VOID_RE.pattern, regex=True, na=False)
    ]
    with_gw = voidish["games_won"].notna().sum() if "games_won" in voidish.columns else 0
    matches_pos = (pd.to_numeric(voidish.get("matches"), errors="coerce").fillna(0) > 0).sum()

    log_by = {k: g for k, g in log.groupby("player_key", sort=False)}
    focus = []
    for player, prop, side, line in FOCUS:
        w = window_for(player, slate, log)
        h_raw, _, _, _ = _log_dir_hits(
            log_by, player=player, prop=prop, side=side, line=line, asof=slate, sport="TENNIS"
        )
        # Force raw (including voids) for comparison
        pk = norm_player(player)
        g = log_by.get(pk)
        raw_h = None
        if g is not None:
            played = g[
                (g["game_date"] < slate)
                & (pd.to_numeric(g["matches"], errors="coerce").fillna(0) > 0)
            ].sort_values("game_date")
            if "games_won" in played.columns and len(played) >= 5:
                vals = pd.to_numeric(played.tail(5)["games_won"], errors="coerce")
                raw_h = int((vals < line).sum()) if side.startswith("U") else int((vals > line).sum())
        w["line"] = line
        w["side"] = side
        w["prop"] = prop
        w["l5_hits_clean_path"] = h_raw
        w["l5_hits_if_raw_includes_completed_only"] = raw_h
        # Also: what if void rows with matches=0 were incorrectly kept via games_won only?
        focus.append(w)

    # Ranked 5/5 under TGW pattern
    ranked = OUT / slate / "ranked" / "tennis_ranked_5of5.csv"
    under_pattern = {}
    if ranked.exists():
        t = pd.read_csv(ranked)
        tgw = t[t["prop"].astype(str).str.lower().eq("total games won")]
        under_pattern = {
            "n_5of5": int(len(t)),
            "n_tgw": int(len(tgw)),
            "n_tgw_under": int((tgw["side"].astype(str).str.upper() == "UNDER").sum()),
            "n_tgw_under_5of5": int(
                (
                    (tgw["side"].astype(str).str.upper() == "UNDER")
                    & (tgw["l5"].astype(str).str.startswith("5/"))
                ).sum()
            ),
        }

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "slate": slate,
        "builder_rule": (
            "build_tennis sets matches=0 on RET/W/O/DEF scores; L5 uses matches>0 so "
            "void rows should already be excluded. Ranked-list path now also drops "
            "void_match==1 and RET/W/O scores. games_won is only parsed when not voidish."
        ),
        "void_rows_in_log": int(len(voidish)),
        "void_rows_with_games_won_filled": int(with_gw),
        "void_rows_with_matches_gt0": int(matches_pos),
        "pollution_risk": (
            "LOW — void rows have matches=0 and games_won left null at build time"
            if with_gw == 0 and matches_pos == 0
            else "ELEVATED — some void rows still carry games_won or matches>0"
        ),
        "ranked_5of5_tgw_unders": under_pattern,
        "focus_players": focus,
    }
    REPORTS.mkdir(parents=True, exist_ok=True)
    out_j = REPORTS / f"wo_tennis_ret_wo_l5_check_{slate}.json"
    out_j.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    lines = [
        f"# Tennis RET/W/O vs Total Games Won L5 — {slate}",
        "",
        report["builder_rule"],
        "",
        f"- Void rows in log: **{report['void_rows_in_log']}**",
        f"- Void rows with games_won filled: **{report['void_rows_with_games_won_filled']}**",
        f"- Void rows with matches>0: **{report['void_rows_with_matches_gt0']}**",
        f"- Pollution risk: **{report['pollution_risk']}**",
        f"- Ranked 5/5 TGW Unders: `{under_pattern}`",
        "",
        "## Focus players (requested screenshots)",
        "",
    ]
    for w in focus:
        lines.append(f"### {w['player']} {w['side']} {w['prop']} {w['line']}")
        lines.append(
            f"- clean-path L5 hits: **{w['l5_hits_clean_path']}** · "
            f"raw completed-match L5: {w['l5_hits_if_raw_includes_completed_only']}"
        )
        lines.append(f"- void flagged near history: {len(w['void_in_last10_raw'])}")
        lines.append(f"- last5 raw: {w['last5_raw']}")
        lines.append(f"- last5 clean: {w['last5_clean_no_ret_wo']}")
        lines.append("")
    out_md = REPORTS / f"wo_tennis_ret_wo_l5_check_{slate}.md"
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out_md}")
    print(json.dumps({k: report[k] for k in (
        "void_rows_in_log", "void_rows_with_games_won_filled",
        "void_rows_with_matches_gt0", "pollution_risk", "ranked_5of5_tgw_unders",
    )}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
