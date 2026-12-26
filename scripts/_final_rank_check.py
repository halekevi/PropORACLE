#!/usr/bin/env python3
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from utils.board_rank_display import enrich_nfl_board  # noqa: E402


def isempty(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().str.lower().isin(["", "nan", "none", "nat"])


def main() -> None:
    l5p = REPO / "data/reports/l5eq5_all_picks_2026-11-01.csv"
    l5 = pd.read_csv(l5p, encoding="utf-8-sig")
    if "opp" in l5.columns and "opp_team" not in l5.columns:
        l5["opp_team"] = l5["opp"]
    if "side" in l5.columns:
        l5["direction"] = l5["side"]
    if "avg" in l5.columns:
        l5["season_avg"] = l5["avg"]
    e = enrich_nfl_board(l5)
    print("NFL L5 player_team", int((~isempty(e["player_team_rank"])).sum()), "/", len(e))
    print("NFL L5 player_conf", int((~isempty(e["player_conf_rank"])).sum()))
    print("NFL L5 player_nat", int((~isempty(e["player_nat_rank"])).sum()))
    print("matchup", e["matchup_support"].value_counts().to_dict())
    blank = e[isempty(e["player_team_rank"])]
    print("blank player props", blank["prop"].value_counts().to_dict())
    e.to_csv(l5p, index=False, encoding="utf-8-sig")
    out_dir = REPO / "outputs/2026-11-01/nfl"
    out_dir.mkdir(parents=True, exist_ok=True)
    e.to_csv(out_dir / "l5eq5_all_picks_2026-11-01.csv", index=False, encoding="utf-8-sig")

    cfb = pd.read_csv(REPO / "data/reports/l5eq5_all_picks_2026-10-31.csv", encoding="utf-8-sig")
    cfb_only = cfb[cfb["sport"].astype(str).str.upper() == "CFB"]
    empty = cfb_only.loc[
        isempty(cfb_only["own_off_rank_nat"]) | isempty(cfb_only["opp_def_rank_nat"]),
        ["player", "team", "opp", "prop", "side", "own_off_rank_nat", "opp_def_rank_nat"],
    ]
    print("CFB empty rows", len(empty))
    print(empty.drop_duplicates().to_string())

    cur = json.loads(
        (REPO / "data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/current.json").read_text(
            encoding="utf-8"
        )
    )
    sha = cur["sha256"][:16]
    fr = pd.read_parquet(
        REPO / f"data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/sha={sha}.parquet"
    )
    print("FROZEN", sha, "at", fr["frozen_at"].iloc[0])
    print("  own", int((~isempty(fr["own_off_rank_nat"])).sum()), "/", len(fr))
    print("  opp", int((~isempty(fr["opp_def_rank_nat"])).sum()), "/", len(fr))
    print("  matchup nonempty", int((~isempty(fr["matchup_support"])).sum()))


if __name__ == "__main__":
    main()
