#!/usr/bin/env python3
"""One-shot audit for ranks follow-up."""
from __future__ import annotations

import json
import subprocess
from io import StringIO
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]


def is_empty(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().str.lower().isin(["", "nan", "none", "nat"])


def main() -> None:
    df = pd.read_csv(
        REPO / "data/reports/l5eq5_all_picks_2026-10-31.csv", encoding="utf-8-sig"
    )
    ranks = pd.read_csv(
        REPO / "Sports/CFB/data/reference/cfb_team_unit_rankings.csv", encoding="utf-8-sig"
    )
    print(
        "rank abbrs",
        ranks[ranks.team_abbr.isin(["IND", "IU", "BSU", "BOIS", "MINN", "TXST", "IW", "UIW"])][
            ["team_abbr", "team_name"]
        ].to_string(),
    )
    own_e = is_empty(df["own_off_rank_nat"])
    opp_e = is_empty(df["opp_def_rank_nat"])
    print(f"empty own {int(own_e.sum())} ({100 * own_e.mean():.1f}%)")
    print(f"empty opp {int(opp_e.sum())} ({100 * opp_e.mean():.1f}%)")
    empty = df.loc[
        own_e | opp_e,
        ["sport", "player", "team", "opp", "prop", "side", "own_off_rank_nat", "opp_def_rank_nat"],
    ].copy()
    print("--- ALL EMPTY ---")
    print(empty.to_string())
    print("CFB empty", len(empty[empty.sport.str.upper() == "CFB"]))
    print("Soccer empty", len(empty[empty.sport.str.upper() == "SOCCER"]))

    # before/after
    old_txt = subprocess.check_output(
        ["git", "show", "HEAD:Sports/CFB/data/reference/cfb_team_unit_rankings.csv"],
        cwd=str(REPO),
    )
    old = pd.read_csv(StringIO(old_txt.decode("utf-8-sig")))
    new = ranks
    print(
        f"\nold updated={old['updated_at'].iloc[0]} games={old['games'].min()}-{old['games'].max()} n={len(old)}"
    )
    print(
        f"new updated={new['updated_at'].iloc[0]} games={new['games'].min()}-{new['games'].max()} n={len(new)}"
    )

    checks = [
        ("Quintrevion Wisner", "FSU", "CLEM", "Rush Yards", "rush", "off_rush_rank", "def_rush_rank"),
        ("Holden Geriner", "PITT", "GT", "Pass TDs", "pass", "off_pass_rank", "def_pass_rank"),
        ("Holden Geriner", "PITT", "GT", "Pass TDs (pass_td axis)", "pass_td", "off_pass_td_rank", "def_pass_td_rank"),
        ("Malachi Henry", "CIN", "UTAH", "Receptions", "rec", "off_rec_rank", "def_pass_rank"),
    ]
    for name, team, opp, prop, axis, off_c, def_c in checks:
        print(f"\n=== {name} | {prop} | {team} vs {opp} | axis={axis} ===")
        for label, d in (("BEFORE", old), ("AFTER", new)):
            t = d[d.team_abbr == team].iloc[0]
            o = d[d.team_abbr == opp].iloc[0]
            print(
                f"  {label}: own_games={t.games} opp_games={o.games} | "
                f"own_{off_c}={int(t[off_c])}/137 conf={t.get(off_c + '_conf')} | "
                f"opp_{def_c}={int(o[def_c])}/137 conf={o.get(def_c + '_conf')}"
            )
            if axis == "rush":
                print(
                    f"         own_rush_ypg={t.off_rush_ypg} opp_rush_allowed_ypg={o.def_rush_ypg_allowed}"
                )
            if axis in {"pass", "pass_td"}:
                print(
                    f"         own_pass_ypg={t.off_pass_ypg} opp_pass_allowed={o.def_pass_ypg_allowed} "
                    f"own_pass_td_pg={t.off_pass_td_pg} opp_pass_td_allowed={o.def_pass_td_pg_allowed}"
                )
            if axis == "rec":
                print(
                    f"         own_rec_ypg={t.off_rec_ypg} opp_pass_allowed={o.def_pass_ypg_allowed}"
                )

    m = old[["team_abbr", "def_rush_rank", "def_rush_ypg_allowed", "games"]].merge(
        new[["team_abbr", "def_rush_rank", "def_rush_ypg_allowed", "games"]],
        on="team_abbr",
        suffixes=("_old", "_new"),
    )
    m["delta"] = m["def_rush_rank_new"] - m["def_rush_rank_old"]
    print("\nCLEM/FSU/PITT/GT/CIN/UTAH def_rush / related:")
    for ab in ("CLEM", "FSU", "PITT", "GT", "CIN", "UTAH"):
        row = m[m.team_abbr == ab]
        if len(row):
            r = row.iloc[0]
            print(
                f"  {ab}: def_rush {int(r.def_rush_rank_old)}->{int(r.def_rush_rank_new)} "
                f"(ypg {r.def_rush_ypg_allowed_old}->{r.def_rush_ypg_allowed_new}) "
                f"games {r.games_old}->{r.games_new}"
            )

    out = {
        "empty_own": int(own_e.sum()),
        "empty_opp": int(opp_e.sum()),
        "empty_rows": empty.to_dict(orient="records"),
    }
    path = REPO / "data/reports/board_ranks_empty_rows_2026-10-31.json"
    path.write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    print(f"\nwrote {path}")


if __name__ == "__main__":
    main()
