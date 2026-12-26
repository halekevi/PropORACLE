"""CHECK-FIRST: do not ship in_game=false-only filter when protected props drop."""
from __future__ import annotations

import json
from pathlib import Path

from scripts.analyze_in_game_filter_offline import analyze_capture

ROOT = Path(__file__).resolve().parents[1]
STEP1 = (ROOT / "Sports" / "NBA" / "scripts" / "step1_fetch_prizepicks_api.py").read_text(
    encoding="utf-8"
)


def test_step1_still_merges_live_markets():
    # Safety: production fetch must keep in_game=true supplement until check says otherwise.
    assert 'live_params["in_game"] = "true"' in STEP1
    assert "Supplementing in_game=true" in STEP1
    assert "include_in_game" in STEP1
    assert "SKIPPED (future slate)" in STEP1


def test_mixed_capture_requires_leaving_in_game_intact():
    raw = ROOT / "data" / "cache" / "pp_raw"
    files = sorted(raw.rglob("NBA__*.json*"), key=lambda p: p.stat().st_mtime, reverse=True)
    mixed = None
    for p in files:
        if p.stat().st_size < 1000:
            continue
        rep = analyze_capture(p)
        if rep["n_pregame_flag"] and rep["n_live_flag"]:
            mixed = rep
            break
    if mixed is None:
        # No mixed capture on disk — skip soft.
        return
    assert mixed["dropped_if_pregame_only"] > 0
    assert mixed["protected_dropped_count"] > 0
    assert mixed["recommendation"] == "LEAVE_IN_GAME_INTACT"
    assert mixed["safe_to_skip_in_game"] is False


def test_report_artifact_matches_leave_intact_when_present():
    report = ROOT / "data" / "reports" / "in_game_filter_check_nba.json"
    if not report.is_file():
        return
    data = json.loads(report.read_text(encoding="utf-8"))
    assert data.get("recommendation") == "LEAVE_IN_GAME_INTACT"
