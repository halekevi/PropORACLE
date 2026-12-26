"""Fail if a pick row has empty ranks when that sport has a rank file."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from utils.board_rank_display import empty_rank_count, enrich_board

RANK_FILES = {
    "NFL": REPO / "Sports" / "NFL" / "data" / "nfl_team_unit_ranks.csv",
    "CFB": REPO / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv",
}


@pytest.mark.parametrize("sport", sorted(RANK_FILES))
def test_enrich_fills_ranks_when_file_exists(sport: str) -> None:
    path = RANK_FILES[sport]
    if not path.is_file():
        pytest.skip(f"no rank file for {sport}")
    if sport == "NFL":
        sample = pd.DataFrame(
            [
                {
                    "player": "Test Player",
                    "team": "KC",
                    "opp_team": "LV",
                    "prop_type": "passing_yards",
                    "direction": "OVER",
                    "line": 249.5,
                    "season_avg": 260.0,
                    "l5_avg": 255.0,
                    "l10_avg": 258.0,
                }
            ]
        )
    else:
        sample = pd.DataFrame(
            [
                {
                    "player": "Test Player",
                    "team": "ALA",
                    "opp_team": "AUB",
                    "prop_type": "passing_yards",
                    "direction": "OVER",
                    "line": 249.5,
                    "season_avg": 260.0,
                }
            ]
        )
    before = len(sample)
    out = enrich_board(sample, sport, repo=REPO)
    assert empty_rank_count(out) < before or out["own_off_rank_nat"].iloc[0] != ""
    assert str(out["rank_note"].iloc[0]).startswith("1=best")
    assert "matchup_support" in out.columns
    assert out["matchup_support"].iloc[0] in {"FOR", "AGAINST", "MIXED", ""}


def test_matchup_band_40pct() -> None:
    from utils.board_rank_display import _matchup_band, _matchup_both, _matchup_support

    assert _matchup_band(32) == 12  # floor(0.4*32)
    assert _matchup_band(137) == 54
    # NFL OVER into elite D (rank 1) → AGAINST; into weak D (rank 32) → FOR
    assert _matchup_support("OVER", 1, 32) == "AGAINST"
    assert _matchup_support("OVER", 32, 32) == "FOR"
    assert _matchup_support("OVER", 16, 32) == "MIXED"
    assert _matchup_support("UNDER", 1, 32) == "FOR"
    assert _matchup_support("UNDER", 32, 32) == "AGAINST"
    # Under 40% band, ranks 1–54 are elite. 51 is elite D (not mid).
    # Elite O + elite D cancel → MIXED. True mid opp (e.g. 70) + elite O → FOR on OVER.
    assert _matchup_both("OVER", 46, 51, 137) == "MIXED"
    assert _matchup_both("OVER", 46, 70, 137) == "FOR"
    assert _matchup_both("UNDER", 46, 70, 137) == "AGAINST"


def test_combo_ranks_blank() -> None:
    sample = pd.DataFrame(
        [
            {
                "player": "A + B",
                "team": "CAR/GB",
                "opp_team": "",
                "prop_type": "pass_yards_combo",
                "direction": "OVER",
                "line": 249.5,
            }
        ]
    )
    out = enrich_board(sample, "NFL", repo=REPO)
    assert out["own_off_rank_nat"].iloc[0] == ""
    assert out["opp_def_rank_nat"].iloc[0] == ""
    assert out["matchup_support"].iloc[0] == ""


def test_pick_file_empty_ranks_fail() -> None:
    """Pick rows for sports with a rank file must not leave blank own_off ranks."""
    reports = list((REPO / "data" / "reports").glob("l5eq5_all_picks_*.csv"))
    boards = list((REPO / "Sports" / "NFL" / "outputs").glob("step8_nfl_direction_clean.xlsx"))
    checked = 0
    for path in reports + boards:
        if path.suffix.lower() == ".xlsx":
            df = pd.read_excel(path, sheet_name=0)
            sports = ["NFL"]
        else:
            df = pd.read_csv(path, encoding="utf-8-sig")
            if "sport" in df.columns and len(df):
                sports = sorted({str(s).upper() for s in df["sport"].dropna().unique()})
            else:
                sports = ["NFL"]
        for sport in sports:
            if sport not in RANK_FILES or not RANK_FILES[sport].is_file():
                continue
            sub = (
                df[df["sport"].astype(str).str.upper() == sport].copy()
                if "sport" in df.columns
                else df.copy()
            )
            if sub.empty:
                continue
            if "opp" in sub.columns and "opp_team" not in sub.columns:
                sub["opp_team"] = sub["opp"]
            if "side" in sub.columns and "direction" not in sub.columns:
                sub["direction"] = sub["side"]
            if "avg" in sub.columns and "season_avg" not in sub.columns:
                sub["season_avg"] = sub["avg"]
            sub = enrich_board(sub, sport, repo=REPO)
            # FCS / non-rank-file teams stay empty (reported unmatched); only
            # fail when a team that exists in the rank file still has blank ranks.
            unmatched = set(sub.attrs.get("unmatched_abbrevs") or [])
            team_col = next((c for c in ("team", "Team") if c in sub.columns), None)
            if team_col and unmatched:
                known = ~sub[team_col].astype(str).isin(unmatched)
                n_empty = empty_rank_count(sub.loc[known])
            else:
                n_empty = empty_rank_count(sub)
            checked += 1
            assert n_empty == 0, (
                f"{path.name} {sport}: {n_empty}/{len(sub)} empty own_off_rank_nat "
                f"unmatched={sorted(unmatched)[:15]}"
            )
    if checked == 0:
        pytest.skip("no enriched pick files present")
