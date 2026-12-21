"""Leaked prop models stay off: AUC guard, pregame feature join, leg-prob fallback, step8 alert."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "scripts"))

from utils.ml_model_guard import LEAK_AUC, leak_reason_for_auc, model_leak_reason  # noqa: E402
from utils.pregame_training_join import attach_pregame, step8_path  # noqa: E402
from utils.step8_contracts import default_contracts  # noqa: E402


def test_leak_reason_threshold():
    assert leak_reason_for_auc(0.62) == ""
    assert leak_reason_for_auc(None) == ""
    assert leak_reason_for_auc(float("nan")) == ""
    assert leak_reason_for_auc(LEAK_AUC)
    assert "1.000" in leak_reason_for_auc(1.0)


def test_refuse_reason_needs_honest_auc_and_enough_holdout():
    from utils.ml_model_guard import refuse_reason

    assert refuse_reason(0.73, 2021) == ""
    assert "holdout" in refuse_reason(0.84, 613)
    assert "AUC" in refuse_reason(1.0, 5000)


def test_model_leak_reason_reads_saved_metrics(tmp_path):
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "prop_model_nhl_metrics.json").write_text(json.dumps({"auc": 1.0}), encoding="utf-8")
    (tmp_path / "models" / "prop_model_nba_metrics.json").write_text(json.dumps({"auc_test": 0.62}), encoding="utf-8")
    assert model_leak_reason(tmp_path, "nhl")
    assert model_leak_reason(tmp_path, "NBA") == ""
    assert model_leak_reason(tmp_path, "soccer") == ""


def test_attach_pregame_replaces_outcome_edge(tmp_path):
    graded = pd.DataFrame(
        [
            {"player": "Jack Eichel", "prop_type": "shots_on_goal", "line": 2.5, "pick_type": "Standard",
             "direction": "OVER", "result": "HIT", "edge": 2.5, "margin": 2.5, "actual": 5, "_source_date": "2026-12-20"},
            {"player": "Nobody", "prop_type": "shots_on_goal", "line": 2.5, "pick_type": "Standard",
             "direction": "OVER", "result": "MISS", "edge": -1.5, "margin": -1.5, "actual": 1, "_source_date": "2026-12-20"},
        ]
    )
    step8 = pd.DataFrame(
        [{"player": "Jack Eichel", "prop_type": "shots_on_goal", "line": 2.5, "pick_type": "standard",
          "edge": 0.4, "projection": 2.9, "toi_per_game_api": 19.5, "direction": "OVER"}]
    )
    out = attach_pregame(graded, step8, sport="NHL")
    assert len(out) == 1
    r = out.iloc[0]
    assert r["edge"] == 0.4 and r["projection"] == 2.9
    assert r["result"] == "HIT" and r["_source_date"] == "2026-12-20"
    assert "margin" not in out.columns and "actual" not in out.columns


def test_step8_path_prefers_folder_csv(tmp_path):
    d = tmp_path / "2026-12-20" / "nhl"
    d.mkdir(parents=True)
    (d / "step8_nhl_direction_clean.csv").write_text("player\n", encoding="utf-8")
    assert step8_path(tmp_path, "nhl", "2026-12-20").name == "step8_nhl_direction_clean.csv"
    assert step8_path(tmp_path, "nhl", "2026-12-21") is None


def test_leg_prob_ignores_unusable_ml_prob():
    import combined_slate_tickets as cst

    base = {"pick_type": "Standard", "direction": "OVER", "ml_prob": 0.999, "line": 2.5}
    _, src_nhl = cst._resolve_leg_prob_raw(pd.Series({**base, "sport": "NHL"}))
    _, src_nba = cst._resolve_leg_prob_raw(pd.Series({**base, "sport": "NBA"}))
    assert src_nhl != "ml_prob"
    assert src_nba == "ml_prob"

    demon = pd.Series({"sport": "NHL", "pick_type": "Demon", "direction": "OVER", "ml_prob": 0.999,
                       "line": 0.5, "hit_rate": 0.4})
    p, src = cst._resolve_leg_prob_raw(demon)
    assert src == "hit_rate_demon" and p <= 0.72


def test_nhl_soccer_saturation_alert_is_tight():
    c = default_contracts()
    assert c["nhl"].max_ml_saturated_share <= 0.20
    assert c["soccer"].max_ml_saturated_share <= 0.20
