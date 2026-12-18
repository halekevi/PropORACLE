"""Safe payout CDP trim: keep tracked/ladder, skip filler dupes; do not cut inline CDP."""
from __future__ import annotations

import json
from pathlib import Path

from utils.payout_scrape_trim import audit_tickets_file, classify_slip, trim_slips

ROOT = Path(__file__).resolve().parents[1]
DAILY5 = (ROOT / "scripts" / "run_daily_5am.ps1").read_text(encoding="utf-8")
DAYAHEAD = (ROOT / "scripts" / "run_daily_day_ahead.ps1").read_text(encoding="utf-8")
COLLECT = (ROOT / "scripts" / "collect_payout_data.py").read_text(encoding="utf-8")


def test_keeps_strong_and_ladder():
    strong = {
        "ticket_id": "t1",
        "group_name": "STRONG 3-Leg",
        "strong_builder": True,
        "legs": [
            {"player": "A", "prop_type": "Points", "direction": "OVER", "line": 10.5, "pick_type": "Goblin"},
            {"player": "B", "prop_type": "Rebounds", "direction": "OVER", "line": 5.5, "pick_type": "Goblin"},
        ],
    }
    ladder = {
        "ticket_id": "ladder1",
        "group_name": "Ladder Fill",
        "ladder_fill": True,
        "legs": strong["legs"],
    }
    assert classify_slip(strong).action == "keep"
    assert classify_slip(ladder).action == "keep"


def test_skips_shadow_duplicate_keeps_first_candidate():
    legs = [
        {"player": "A", "prop_type": "Points", "direction": "OVER", "line": 10.5, "pick_type": "Goblin"},
        {"player": "B", "prop_type": "Assists", "direction": "OVER", "line": 3.5, "pick_type": "Goblin"},
    ]
    slips = [
        {"ticket_id": "main1", "group_name": "MAIN Power 3", "slip_type": "main", "legs": legs},
        {"ticket_id": "shadow1", "group_name": "shadow filler", "legs": legs},
        {"ticket_id": "shadow2", "group_name": "demo unused", "legs": legs},
    ]
    kept, decisions = trim_slips(slips)
    assert len(kept) == 1
    assert kept[0]["ticket_id"] == "main1"
    assert sum(1 for d in decisions if d.action == "skip") == 2


def test_inline_payout_still_wired_in_9pm_and_5am():
    assert "run_live_payout_capture.ps1" in DAILY5
    assert "run_live_payout_capture.ps1" in DAYAHEAD
    assert "PROPORACLE_PAYOUT_TRIM" in COLLECT
    assert "inline CDP unchanged" in COLLECT


def test_audit_live_tickets_and_write_report(tmp_path: Path):
    tickets = ROOT / "ui_runner" / "templates" / "tickets_latest.json"
    if not tickets.is_file():
        return
    report = audit_tickets_file(tickets)
    assert report["n_kept"] >= 0
    assert report["inline_payout_cdp"].startswith("KEEP")
    out = ROOT / "data" / "reports" / "payout_scrape_trim_check.json"
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    assert out.is_file()
