"""CFB opponents ignore combo labels, and the final file keeps the last 10 games."""

import importlib.util
import sys
from pathlib import Path

import pandas as pd

from utils.cfb_opponent import single_opponent

ROOT = Path(__file__).resolve().parents[1]
PIPE = ROOT / "Sports" / "CFB" / "scripts" / "pipeline"


def _load(name):
    spec = importlib.util.spec_from_file_location(f"cfb_{name}", PIPE / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_combo_label_is_never_the_opponent():
    game = {"MIA", "UTAH", "MIA/UTAH", "UTAH/MIA"}
    assert single_opponent("MIA", game) == "UTAH"
    assert single_opponent("UTAH", game) == "MIA"
    assert single_opponent("MIA/MIA", game) == "UTAH"
    assert single_opponent("MIA/UTAH", game) == ""
    assert single_opponent("MIA", {"MIA", "MIA/UTAH"}) == "UTAH"
    assert single_opponent("MIA", {"MIA"}) == ""


def test_step1_payload_with_a_combo_prop():
    teams = {"1": "MIA", "2": "UTAH", "3": "MIA/UTAH"}
    included = [
        {"type": "new_player", "id": pid, "attributes": {"display_name": f"P{pid}", "team": t}}
        for pid, t in teams.items()
    ]
    data = [
        {
            "id": f"9{pid}",
            "attributes": {"stat_type": "Rush Yards", "line_score": 28.5, "odds_type": "standard"},
            "relationships": {
                "new_player": {"data": {"id": pid}},
                "game": {"data": {"id": "77"}},
            },
        }
        for pid in teams
    ]
    rows = _load("step1_pp_cfb_scraper").rows_from_api_payload(data, included, 15)
    assert {r["pp_team"]: r["pp_opp_team"] for r in rows} == {"MIA": "UTAH", "UTAH": "MIA", "MIA/UTAH": ""}


def test_final_file_keeps_last_ten_games(tmp_path, monkeypatch):
    row = {
        "player": "Javian Mallory", "team": "MIA", "opp_team_abbr": "UTAH", "prop_type": "Rush Yards",
        "pick_type": "Standard", "line": 28.5, "projection": 40.0, "tier": "A", "def_tier": "Elite",
    }
    games = [15, 29, 7, 44, 71, 14, 51, 47, 108, 63]
    row.update({f"stat_g{i}": g for i, g in enumerate(games, 1)})
    src, out = tmp_path / "step6.xlsx", tmp_path / "step8.xlsx"
    step8 = _load("step8_add_direction_context_cfb")
    pd.DataFrame([row]).to_excel(src, sheet_name="ALL", index=False)
    monkeypatch.setattr(sys, "argv", ["step8", "--input", str(src), "--output", str(out), "--sheet", "ALL"])
    step8.main()
    got = pd.read_excel(out).iloc[0]
    assert [got[f"G{i}"] for i in range(1, 11)] == games
    assert got["Opp"] == "UTAH"


def test_cfb_scores_do_not_use_the_basketball_model():
    from utils.group_rank_tier import assign_tier_column

    step6 = _load("step6_rank_props_cfb")
    n = 40
    out = pd.DataFrame({
        "pick_type": ["Standard"] * n, "bet_direction": ["OVER", "UNDER"] * (n // 2),
        "line": [20.5] * n, "standard_line": [20.5] * n, "prop_type": ["Rush Yards"] * n,
        "rank_score": [i / n for i in range(n)],
    })
    out["ml_prob"], out["ml_edge"], out["final_score"] = step6._no_football_model(out, out["rank_score"])
    assert out["ml_prob"].isna().all() and out["final_score"].equals(out["rank_score"])
    tiers = assign_tier_column(out, sport="cfb")
    assert set(tiers) == {"A", "B", "C", "D"} and tiers.iloc[-1] == "A" and tiers.iloc[0] == "D"
