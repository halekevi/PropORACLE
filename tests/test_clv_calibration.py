"""Closing-odds CLV, Power de-vig, weekly calibration, minutes archive fill, shadow EV rank."""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "scripts"))

from utils.book_line_ladder import american_to_prob, power_devig, two_sided_pairs  # noqa: E402
from utils.graded_archive_cols import ARCHIVE_COLS, add_archive_columns, minutes_window_stats  # noqa: E402


def test_power_devig_symmetric_and_sums_to_one():
    p = american_to_prob(-110)
    assert power_devig(p, p) == pytest.approx(0.5, abs=1e-9)
    po, pu = american_to_prob(-200), american_to_prob(160)
    fair = power_devig(po, pu)
    k_sum = fair + (1 - fair)
    assert k_sum == pytest.approx(1.0)
    assert 0.5 < fair < po
    # Power puts more of the margin on the longshot than proportional does.
    assert fair > po / (po + pu)


def test_power_devig_rejects_bad_inputs():
    assert pd.isna(power_devig(0, 0.5))
    assert pd.isna(power_devig("x", 0.5))


def test_two_sided_pairs_keeps_both_devig_columns():
    ladder = pd.DataFrame(
        [
            {"book": "fanduel", "sport": "NBA", "player": "A", "prop": "Points", "line": 20.5, "kind": "main",
             "side": "OVER", "american_odds": "-130", "fetched_at": "t", "slate_date": "d", "event_start": "s"},
            {"book": "fanduel", "sport": "NBA", "player": "A", "prop": "Points", "line": 20.5, "kind": "main",
             "side": "UNDER", "american_odds": "+100", "fetched_at": "t", "slate_date": "d", "event_start": "s"},
        ]
    )
    out = two_sided_pairs(ladder)
    assert len(out) == 1
    r = out.iloc[0]
    assert r["fair_over_p"] + r["fair_under_p"] == pytest.approx(1.0)
    assert r["fair_over_p_power"] + r["fair_under_p_power"] == pytest.approx(1.0)
    assert r["fair_over_p_power"] != pytest.approx(r["fair_over_p"], abs=1e-6)
    assert r["event_start"] == "s"


def _rung(hour: str, side: str, odds: str, start: str = "2026-12-20T23:00:00Z") -> dict:
    return {
        "fetched_at": hour, "slate_date": "2026-12-20", "book": "fanduel", "sport": "NBA",
        "player": "Jalen Brunson", "prop": "Points", "line": 25.5, "side": side,
        "american_odds": odds, "kind": "main", "event_start": start,
    }


def test_clv_scores_picked_side_from_entry_to_close(tmp_path):
    import report_clv_closing as clv

    rungs = pd.DataFrame(
        [
            _rung("2026-12-20T15:00:00Z", "OVER", "-110"),
            _rung("2026-12-20T15:00:00Z", "UNDER", "-110"),
            _rung("2026-12-20T22:00:00Z", "OVER", "-140"),
            _rung("2026-12-20T22:00:00Z", "UNDER", "+115"),
            _rung("2026-12-21T00:00:00Z", "OVER", "-300"),  # after tip: ignored
            _rung("2026-12-21T00:00:00Z", "UNDER", "+220"),
        ]
    )
    tpl = tmp_path / "ui_runner" / "templates"
    tpl.mkdir(parents=True)
    props = [
        {"sport": "NBA", "player": "Jalen Brunson", "prop": "Points", "line": 25.5,
         "pick_type": "Standard", "direction": "OVER", "result": "HIT", "on_ticket": True},
        {"sport": "NBA", "player": "Jalen Brunson", "prop": "Points", "line": 25.5,
         "pick_type": "Standard", "direction": "UNDER", "result": "MISS"},
    ]
    (tpl / "graded_props_2026-12-20.json").write_text(json.dumps({"props": props}), encoding="utf-8")

    legs = clv._graded_legs(tmp_path, ["2026-12-20"])
    out = clv.score_clv(legs, clv.snapshot_probs(rungs))
    assert set(out["group"]) == {"Std OVER", "Std UNDER"}
    over = out[out["group"] == "Std OVER"].iloc[0]
    under = out[out["group"] == "Std UNDER"].iloc[0]
    assert over["method"] == "two_sided_power"
    assert over["p_entry"] == pytest.approx(0.5, abs=1e-6)
    assert over["clv"] > 0 and under["clv"] < 0
    assert over["clv"] == pytest.approx(-under["clv"], abs=1e-9)
    assert over["close_hour"].startswith("2026-12-20 22")

    rows = {r["group"]: r for r in clv.summarize(out, ["group"])}
    assert rows["Std OVER"]["pct_beat_close"] == 100.0
    assert rows["Std UNDER"]["pct_beat_close"] == 0.0


def test_clv_needs_two_pre_tip_snapshots():
    import report_clv_closing as clv

    rungs = pd.DataFrame([_rung("2026-12-20T15:00:00Z", "OVER", "-110")])
    legs = clv._keys(
        pd.DataFrame([{"slate_date": "2026-12-20", "sport": "NBA", "player": "Jalen Brunson", "prop": "Points",
                       "line": 25.5, "group": "Std OVER", "direction": "OVER", "on_ticket": False, "result": "HIT"}]),
        "sport", "player", "prop",
    )
    assert clv.score_clv(legs, clv.snapshot_probs(rungs)).empty


def test_archive_ingest_keeps_original_fetch_time(tmp_path):
    import archive_book_line_history as arch

    p = tmp_path / "fd.csv"
    pd.DataFrame([{"fetched_at": "2026-12-20T15:04:00Z", "player": "A"}]).to_csv(p, index=False)
    assert arch._file_fetched_at(pd.read_csv(p), p) == "2026-12-20T15:04:00Z"
    q = tmp_path / "dk.csv"
    pd.DataFrame([{"player": "A"}]).to_csv(q, index=False)
    assert arch._file_fetched_at(pd.read_csv(q), q).endswith("Z")


def test_calibration_bands_and_scores():
    import report_weekly_calibration as cal

    assert cal.band_of(0.49) == "<50"
    assert cal.band_of(0.50) == "50-55"
    assert cal.band_of(0.799) == "75-80"
    assert cal.band_of(0.999) == "80+"
    assert cal.pick_group("Standard", "UNDER") == "Std UNDER"
    assert cal.pick_group("Standard", "NO_EDGE") == ""
    assert cal.pick_group("Goblin", "OVER") == "Goblin"

    df = pd.DataFrame({"group": ["Goblin"] * 4, "p": [0.7, 0.7, 0.7, 0.7], "hit": [1, 1, 1, 0]})
    df["band"] = df["p"].map(cal.band_of)
    out = cal.calibration(df)
    g = out["Goblin"]["overall"]
    assert g["n"] == 4
    assert g["brier"] == pytest.approx((3 * 0.3**2 + 0.7**2) / 4, abs=1e-4)
    assert g["actual_hr"] == 75.0 and g["gap_pp"] == 5.0
    assert out["Goblin"]["bands"][0]["band"] == "70-75"
    assert out["Demon"]["overall"] == {"n": 0}


def test_calibration_drops_faceoff_and_ungraded(tmp_path):
    import report_weekly_calibration as cal

    tpl = tmp_path / "ui_runner" / "templates"
    tpl.mkdir(parents=True)
    props = [
        {"sport": "NHL", "prop": "Faceoffs Won", "pick_type": "Goblin", "direction": "OVER", "result": "HIT", "ml_prob": 0.7},
        {"sport": "NBA", "prop": "Points", "pick_type": "Goblin", "direction": "OVER", "result": "HIT", "ml_prob": 0.7},
        {"sport": "NBA", "prop": "Points", "pick_type": "Goblin", "direction": "OVER", "result": "VOID", "ml_prob": 0.7},
    ]
    (tpl / "graded_props_2026-12-20.json").write_text(json.dumps({"props": props}), encoding="utf-8")
    df, dropped = cal.load_legs(tmp_path, ["2026-12-20"])
    assert len(df) == 1 and df.iloc[0]["sport"] == "NBA"
    assert dropped["excluded"] == 1 and dropped["not_graded"] == 1


def test_minutes_window_stats():
    l3, l10, cv = minutes_window_stats([30, 32, 34, 28, 26, 0, 30, 30, 30, 30, 99])
    assert l3 == pytest.approx(32.0)
    assert l10 == pytest.approx(sum([30, 32, 34, 28, 26, 30, 30, 30, 30]) / 9)
    assert cv > 0
    assert all(pd.isna(x) for x in minutes_window_stats([30, 31]))


def test_archive_fills_minutes_from_ref_db(tmp_path):
    db = tmp_path / "data" / "cache" / "proporacle_ref.db"
    db.parent.mkdir(parents=True)
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE nba (game_date TEXT, player TEXT, espn_athlete_id TEXT, minutes REAL)")
    con.execute("CREATE TABLE nhl (game_date TEXT, player TEXT, toi REAL)")
    for i, m in enumerate([36, 34, 32, 30, 30, 30]):
        con.execute("INSERT INTO nba VALUES (?,?,?,?)", (f"2026-12-{19 - i:02d}", "Jalen Brunson", "3934672", m))
    con.execute("INSERT INTO nba VALUES ('2026-12-20','Jalen Brunson','3934672',10)")  # slate day: excluded
    for i in range(5):
        con.execute("INSERT INTO nhl VALUES (?,?,?)", (f"2026-12-{19 - i:02d}", "Jack Eichel", 20.0 + i))
    con.commit()
    con.close()

    nba = pd.DataFrame([{"player": "J. Brunson", "ESPN_ATHLETE_ID": 3934672.0, "pick_type": "Goblin"}])
    out = add_archive_columns(nba, sport="NBA", date_str="2026-12-20", repo_root=tmp_path)
    assert out.loc[0, "min_l3"] == pytest.approx(34.0)
    assert out.loc[0, "min_l10"] == pytest.approx(32.0)
    assert out.loc[0, "min_trend"] == pytest.approx(2.0)
    assert out.loc[0, "min_cv"] > 0

    nhl = pd.DataFrame([{"player": "Jack Eichel", "pick_type": "Goblin"}])
    out = add_archive_columns(nhl, sport="NHL", date_str="2026-12-20", repo_root=tmp_path)
    assert out.loc[0, "min_l3"] == pytest.approx(21.0)
    assert out.loc[0, "min_l10"] == pytest.approx(22.0)
    assert {"min_trend", "min_cv"} <= set(ARCHIVE_COLS)


def test_ev_rank_sinks_steep_goblin_trap():
    import shadow_feature_watchlist as sfw

    cells = {
        "CFB_TRAP": {"graded_n": 40, "hr": 95.0, "mean_leg_break_even": 99.2,
                     "ev_edge_pp": sfw.ev_edge(0.95, 0.992), "ev_edge_at_lb_pp": sfw.ev_edge(0.84, 0.992)},
        "NBA_REAL": {"graded_n": 200, "hr": 72.0, "mean_leg_break_even": 60.0,
                     "ev_edge_pp": sfw.ev_edge(0.72, 0.60), "ev_edge_at_lb_pp": sfw.ev_edge(0.65, 0.60)},
        "EMPTY": {"graded_n": 0, "hr": None, "mean_leg_break_even": None, "ev_edge_pp": None, "ev_edge_at_lb_pp": None},
    }
    ranked = sfw.ev_rank(cells)
    assert [r["cell"] for r in ranked] == ["NBA_REAL", "CFB_TRAP", "EMPTY"]
    assert ranked[0]["rank"] == 1 and ranked[1]["ev_edge_pp"] < 0
