#!/usr/bin/env python3
"""Re-enrich boards, re-freeze CFB, write follow-up report."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from utils.board_rank_display import (  # noqa: E402
    empty_rank_count,
    enrich_board,
    enrich_cfb_board,
    enrich_nfl_board,
    MATCHUP_BAND_FRAC,
    _matchup_band,
)


def _is_empty(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().str.lower().isin(["", "nan", "none", "nat"])


def main() -> int:
    # CBB unit file
    subprocess.check_call(
        [sys.executable, str(REPO / "scripts/build_cbb_team_unit_ranks.py"), "--as-of", "2026-11-01"],
        cwd=str(REPO),
    )

    # CFB L5=5
    cfb_path = REPO / "data/reports/l5eq5_all_picks_2026-10-31.csv"
    raw = pd.read_csv(cfb_path, encoding="utf-8-sig")
    parts = []
    unmatched = {}
    for sp, sub in raw.groupby(raw["sport"].astype(str).str.upper()):
        s = sub.copy()
        if "opp" in s.columns and "opp_team" not in s.columns:
            s["opp_team"] = s["opp"]
        if "side" in s.columns and "direction" not in s.columns:
            s["direction"] = s["side"]
        if "avg" in s.columns and "season_avg" not in s.columns:
            s["season_avg"] = s["avg"]
        before_own = int(_is_empty(s["own_off_rank_nat"]).sum()) if "own_off_rank_nat" in s.columns else len(s)
        before_opp = int(_is_empty(s["opp_def_rank_nat"]).sum()) if "opp_def_rank_nat" in s.columns else len(s)
        en = enrich_board(s, sp, repo=REPO)
        unmatched[sp] = list(en.attrs.get("unmatched_abbrevs") or [])
        print(
            f"[CFB file] {sp}: own empty {before_own}->{int(_is_empty(en['own_off_rank_nat']).sum())} "
            f"opp empty {before_opp}->{int(_is_empty(en['opp_def_rank_nat']).sum())} "
            f"unmatched={unmatched[sp]}"
        )
        parts.append(en)
    out = pd.concat(parts, ignore_index=True)
    out.to_csv(cfb_path, index=False, encoding="utf-8-sig")

    # NFL step8 + L5
    nfl_l5 = REPO / "data/reports/l5eq5_all_picks_2026-11-01.csv"
    l5 = pd.read_csv(nfl_l5, encoding="utf-8-sig")
    if "opp" in l5.columns and "opp_team" not in l5.columns:
        l5["opp_team"] = l5["opp"]
    if "side" in l5.columns and "direction" not in l5.columns:
        l5["direction"] = l5["side"]
    if "avg" in l5.columns and "season_avg" not in l5.columns:
        l5["season_avg"] = l5["avg"]
    l5e = enrich_nfl_board(l5, repo=REPO)
    print(
        f"[NFL L5] rows={len(l5e)} empty_own={int(_is_empty(l5e['own_off_rank_nat']).sum())} "
        f"player_team filled={(l5e['player_team_rank'].astype(str).str.strip()!='').sum()} "
        f"player_nat filled={(l5e['player_nat_rank'].astype(str).str.strip()!='').sum()} "
        f"matchup={l5e['matchup_support'].value_counts().to_dict()}"
    )
    l5e.to_csv(nfl_l5, index=False, encoding="utf-8-sig")
    (REPO / "outputs/2026-11-01/nfl").mkdir(parents=True, exist_ok=True)
    l5e.to_csv(REPO / "outputs/2026-11-01/nfl/l5eq5_all_picks_2026-11-01.csv", index=False, encoding="utf-8-sig")

    s8p = REPO / "Sports/NFL/outputs/step8_nfl_direction_clean.xlsx"
    s8 = enrich_nfl_board(pd.read_excel(s8p), repo=REPO)
    print(
        f"[NFL step8] player_team filled="
        f"{(s8['player_team_rank'].astype(str).str.strip()!='').sum()}/{len(s8)} "
        f"player_conf={(s8['player_conf_rank'].astype(str).str.strip()!='').sum()} "
        f"player_nat={(s8['player_nat_rank'].astype(str).str.strip()!='').sum()}"
    )
    s8.to_excel(s8p, index=False)
    s8.to_excel(REPO / "outputs/2026-11-01/nfl/step8_nfl_direction_clean_2026-11-01.xlsx", index=False)

    # Enrich CFB step5b / step8 for freeze
    cfb_sources = [
        REPO / "outputs/2026-10-31/cfb/step5b_cfb.csv",
        REPO / "outputs/2026-10-31/cfb/step8_cfb_direction_clean.xlsx",
        REPO / "outputs/2026-10-31/cfb/step8_cfb_direction_clean_2026-10-31.xlsx",
    ]
    freeze_src = None
    for p in cfb_sources:
        if not p.is_file():
            continue
        print(f"[CFB enrich] {p.name}")
        if p.suffix == ".xlsx":
            df = pd.read_excel(p)
        else:
            df = pd.read_csv(p, encoding="utf-8-sig", low_memory=False)
        en = enrich_cfb_board(df, repo=REPO)
        if p.suffix == ".xlsx":
            en.to_excel(p, index=False)
        else:
            en.to_csv(p, index=False, encoding="utf-8-sig")
        freeze_src = p
        print(
            f"  own filled={(~_is_empty(en['own_off_rank_nat'])).sum()}/{len(en)} "
            f"opp filled={(~_is_empty(en['opp_def_rank_nat'])).sum()}/{len(en)} "
            f"unmatched={en.attrs.get('unmatched_abbrevs')}"
        )

    if freeze_src is None:
        # Build a freeze source from step5b if present at Sports tree
        alt = REPO / "Sports/CFB/outputs/step5b_cfb.csv"
        if alt.is_file():
            freeze_src = alt

    if freeze_src is not None:
        cmd = [
            sys.executable,
            str(REPO / "scripts/freeze_pre_tip_board.py"),
            "--sport",
            "CFB",
            "--date",
            "2026-10-31",
            "--source",
            str(freeze_src),
            "--allow-missing-tip",
        ]
        print("[freeze]", " ".join(cmd))
        subprocess.check_call(cmd, cwd=str(REPO))

    # Frozen filled counts
    cur = json.loads(
        (REPO / "data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/current.json").read_text(
            encoding="utf-8"
        )
    )
    sha = cur["sha256"][:16]
    frozen = pd.read_parquet(
        REPO / f"data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/sha={sha}.parquet"
    )
    frozen_report = {
        "sha": sha,
        "frozen_at": str(frozen["frozen_at"].iloc[0]) if "frozen_at" in frozen.columns else "",
        "rows": len(frozen),
        "own_off_rank_nat_filled": int(
            (~_is_empty(frozen["own_off_rank_nat"])).sum()
            if "own_off_rank_nat" in frozen.columns
            else 0
        ),
        "opp_def_rank_nat_filled": int(
            (~_is_empty(frozen["opp_def_rank_nat"])).sum()
            if "opp_def_rank_nat" in frozen.columns
            else 0
        ),
        "matchup_support_filled": int(
            (~_is_empty(frozen["matchup_support"])).sum()
            if "matchup_support" in frozen.columns
            else 0
        ),
        "has_rank_cols": [c for c in frozen.columns if "rank" in c.lower() or c == "matchup_support"],
    }
    print("[frozen CFB]", json.dumps(frozen_report, indent=2))

    # NFL as_of check
    from utils.nfl_team_unit_ranks import load_or_fetch_games

    games = load_or_fetch_games(REPO, seasons=[2026], refresh=False)
    g = games[games["season"] == 2026].copy()
    g["date"] = pd.to_datetime(g["date"], errors="coerce")
    asof = pd.Timestamp("2026-11-01")
    nfl_asof = {
        "rank_as_of": "2026-11-01",
        "games_total_2026": int(len(g)),
        "games_before_as_of": int((g["date"] < asof).sum()),
        "games_on_or_after_as_of": int((g["date"] >= asof).sum()),
        "max_game_date_used": str(g.loc[g["date"] < asof, "date"].max())[:10],
        "band_nfl_32": _matchup_band(32),
        "band_cfb_137": _matchup_band(137),
        "matchup_band_frac": MATCHUP_BAND_FRAC,
    }
    print("[NFL as_of]", nfl_asof)

    # Empty CFB list after re-enrich
    cfb_now = out[out["sport"].astype(str).str.upper() == "CFB"]
    empty_cfb = cfb_now.loc[
        _is_empty(cfb_now["own_off_rank_nat"]) | _is_empty(cfb_now["opp_def_rank_nat"]),
        ["player", "team", "opp", "prop", "side", "own_off_rank_nat", "opp_def_rank_nat"],
    ]
    report = {
        "empty_cfb_after_fix": empty_cfb.to_dict(orient="records"),
        "empty_cfb_count": len(empty_cfb),
        "soccer_rows": int((out["sport"].astype(str).str.upper() == "SOCCER").sum()),
        "unmatched_by_sport": unmatched,
        "frozen_cfb": frozen_report,
        "nfl_as_of": nfl_asof,
        "nfl_l5_matchup": l5e["matchup_support"].value_counts().to_dict(),
        "rules_path": "data/reports/board_ranks_rules.md",
    }
    path = REPO / "data/reports/board_ranks_followup_2026-10-31.json"
    path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"wrote {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
