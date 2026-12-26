"""Paper ranked Goblin leg log: last full fetch and rank filter."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from log_paper_ranked_goblin_legs import (  # noqa: E402
    _quote_slips,
    last_full_stamp,
    rank_pass,
    stored_power_quotes,
)


def test_last_full_stamp_ignores_trailing_partial():
    sizes = {
        "2026-12-26T09:12:26-05:00": 1847,
        "2026-12-26T09:14:00-05:00": 200,
    }
    assert last_full_stamp(sizes) == "2026-12-26T09:12:26-05:00"


def test_last_full_stamp_requires_full_board_floor():
    sizes = {
        "2026-12-25T21:20:43-05:00": 200,
        "2026-12-26T01:06:36-05:00": 586,
    }
    assert last_full_stamp(sizes) == "2026-12-26T01:06:36-05:00"


def test_rank_pass_requires_both_sides_at_least_15():
    assert rank_pass(15, 15) is True
    assert rank_pass(14, 20) is False
    assert rank_pass(20, 14) is False
    assert rank_pass(None, 20) is False


def test_logger_source_never_calls_prizepicks():
    source = (ROOT / "scripts" / "log_paper_ranked_goblin_legs.py").read_text(encoding="utf-8")
    assert "collect_payout_data" not in source
    assert "_scrape(" not in source
    assert "9222" not in source


def test_stored_quote_matches_exact_legs_only(tmp_path: Path):
    reports = tmp_path / "data" / "reports"
    reports.mkdir(parents=True)
    (reports / "payout_capture_2026-12-26.json").write_text(
        """
        {
          "slips": [
            {
              "power_min_x": 1.6,
              "legs": [
                {"player": "Cameron Boozer", "prop_type": "Pts+Rebs+Asts", "line": 14.5},
                {"player": "Other Player", "prop_type": "Points", "line": 10.5}
              ]
            }
          ]
        }
        """,
        encoding="utf-8",
    )
    legs = [
        {"player": "Other Player", "prop": "Points", "goblin_line": 10.5},
        {"player": "Cameron Boozer", "prop": "Pts+Rebs+Asts", "goblin_line": 14.5},
    ]
    quote = _quote_slips(legs, "2026-12-26", tmp_path)
    assert quote["power_2_quote"] == 1.6
    assert quote["payout_source"] == "stored_payout_capture"
    miss = _quote_slips(
        [
            {"player": "Cameron Boozer", "prop": "Pts+Rebs+Asts", "goblin_line": 15.5},
            {"player": "Other Player", "prop": "Points", "goblin_line": 10.5},
        ],
        "2026-12-26",
        tmp_path,
    )
    assert miss["power_2_quote"] is None
    assert "no stored Power quote" in miss["payout_blocker"]
    assert stored_power_quotes(tmp_path, "2026-12-26")

