#!/usr/bin/env python3
"""Re-enrich CFB step5b with player ranks + matchup_both + ypg, then re-freeze."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from utils.board_rank_display import enrich_cfb_board  # noqa: E402


def isempty(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().str.lower().isin(["", "nan", "none", "nat"])


def main() -> int:
    src = REPO / "outputs/2026-10-31/cfb/step5b_cfb.csv"
    print(f"enrich {src}")
    df = pd.read_csv(src, encoding="utf-8-sig", low_memory=False)
    en = enrich_cfb_board(df, repo=REPO)
    en.to_csv(src, index=False, encoding="utf-8-sig")
    print(
        f"  own={int((~isempty(en['own_off_rank_nat'])).sum())} "
        f"opp={int((~isempty(en['opp_def_rank_nat'])).sum())} "
        f"player_team={int((~isempty(en['player_team_rank'])).sum())} "
        f"player_conf={int((~isempty(en['player_conf_rank'])).sum())} "
        f"player_nat={int((~isempty(en['player_nat_rank'])).sum())} "
        f"matchup_both={int((~isempty(en['matchup_both'])).sum())} "
        f"opp_ypg_vs_nat={int((~isempty(en['opp_def_ypg_vs_nat'].astype(str))).sum() if False else (~en['opp_def_ypg_vs_nat'].isna()).sum())}"
    )
    # Wisner spot-check
    w = en[en["player"].astype(str).str.contains("Wisner", case=False, na=False)]
    if len(w):
        cols = [
            c
            for c in (
                "player",
                "team",
                "prop_type",
                "own_off_rank_nat",
                "opp_def_rank_nat",
                "matchup_support",
                "matchup_both",
                "own_off_ypg",
                "opp_def_ypg_allowed",
                "nat_avg_def_ypg_allowed",
                "opp_def_ypg_vs_nat",
                "player_team_rank",
                "player_conf_rank",
                "player_nat_rank",
            )
            if c in w.columns
        ]
        print(w[cols].head(4).to_string())

    # Also refresh L5 file
    l5p = REPO / "data/reports/l5eq5_all_picks_2026-10-31.csv"
    if l5p.is_file():
        raw = pd.read_csv(l5p, encoding="utf-8-sig")
        parts = []
        for sp, sub in raw.groupby(raw["sport"].astype(str).str.upper()):
            s = sub.copy()
            if "opp" in s.columns and "opp_team" not in s.columns:
                s["opp_team"] = s["opp"]
            if "side" in s.columns:
                s["direction"] = s["side"]
            if sp == "CFB":
                parts.append(enrich_cfb_board(s, repo=REPO))
            else:
                parts.append(s)
        pd.concat(parts, ignore_index=True).to_csv(l5p, index=False, encoding="utf-8-sig")

    subprocess.check_call(
        [
            sys.executable,
            str(REPO / "scripts/freeze_pre_tip_board.py"),
            "--sport",
            "CFB",
            "--date",
            "2026-10-31",
            "--source",
            str(src),
            "--allow-missing-tip",
        ],
        cwd=str(REPO),
    )

    cur = json.loads(
        (REPO / "data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/current.json").read_text(
            encoding="utf-8"
        )
    )
    sha = cur["sha256"][:16]
    fr = pd.read_parquet(
        REPO / f"data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/sha={sha}.parquet"
    )
    report = {
        "canonical_freeze": {
            "sha256": cur["sha256"],
            "sha16": sha,
            "path": f"sha={sha}.parquet",
            "frozen_at": str(fr["frozen_at"].iloc[0]),
            "note": (
                "current.json is the pointer. The manifest 'supersedes' line at 13:28 UTC "
                "is the event that *installed* 03022e51 as current (superseding 4800f2c9), "
                "not a missing newer file. After this re-freeze, current.json moves again."
            ),
        },
        "filled": {
            "rows": len(fr),
            "own_off_rank_nat": int((~isempty(fr["own_off_rank_nat"])).sum()),
            "opp_def_rank_nat": int((~isempty(fr["opp_def_rank_nat"])).sum()),
            "player_team_rank": int((~isempty(fr["player_team_rank"])).sum()),
            "player_conf_rank": int((~isempty(fr["player_conf_rank"])).sum()),
            "player_nat_rank": int((~isempty(fr["player_nat_rank"])).sum()),
            "matchup_support": int((~isempty(fr["matchup_support"])).sum()),
            "matchup_both": int((~isempty(fr["matchup_both"])).sum())
            if "matchup_both" in fr.columns
            else 0,
            "opp_def_ypg_vs_nat": int(fr["opp_def_ypg_vs_nat"].notna().sum())
            if "opp_def_ypg_vs_nat" in fr.columns
            else 0,
        },
    }
    outp = REPO / "data/reports/board_ranks_cfb_refreeze_player.json"
    outp.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"wrote {outp}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
