"""Live CDP ladder rows must store non-empty legs[] with standard_line + norm_gap."""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import collect_payout_data as cpd  # noqa: E402
from utils.ladder_live_legs import snapshot_ticket_legs, tag_and_backfill_missing_legs  # noqa: E402
from utils.observe_leg_snapshot import leg_snapshot  # noqa: E402


def _leg(player, prop, pick, line, std, *, sport="NBA", direction="OVER"):
    return {
        "player": player,
        "prop_type": prop,
        "prop": prop,
        "pick_type": pick,
        "line": line,
        "standard_line": std,
        "direction": direction,
        "sport": sport,
        "event_start_time": "2099-01-01T00:00:00+00:00",
        "start_time": "2099-01-01T00:00:00+00:00",
    }


def test_leg_snapshot_norm_gap():
    snap = leg_snapshot(_leg("A", "Points", "Goblin", 10.5, 12.5))
    assert snap["standard_line"] == 12.5
    assert snap["abs_gap"] == 2.0
    assert snap["gap"] == 2.0
    assert snap["norm_gap"] == round(2.0 / 12.5, 6)


def test_capture_row_0s2g_keeps_legs(tmp_path, monkeypatch):
    monkeypatch.setattr(cpd, "PAYOUT_LADDER_LIVE_CDP_PATH", tmp_path / "live.json")
    import utils.bet_windows as bw

    monkeypatch.setattr(bw, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(bw, "LINE_DB", tmp_path / "missing.db")
    captured = [
        {
            "status": "ok",
            "ticket_id": "LF-TEST-0S2G",
            "power_min_x": 1.6,
            "captured_at": "2026-12-15T12:00:00-05:00",
            "legs": [
                _leg("A", "Points", "Goblin", 11.5, 12.5),
                _leg("B", "Rebounds", "Goblin", 5.5, 7.0),
            ],
        }
    ]
    out = cpd.sync_captures_to_payout_ladder_live(captured, date_str="2026-12-15")
    row = out["rows"][0]
    assert row["leg_composition"] == "0S+2G+0D"
    assert row["legs_status"] == "ok"
    assert len(row["legs"]) == 2
    assert all(leg.get("standard_line") for leg in row["legs"])
    assert all(leg.get("norm_gap") is not None for leg in row["legs"])
    assert all(leg.get("abs_gap") is not None for leg in row["legs"])


def test_capture_row_1s1g_and_2s1g(tmp_path, monkeypatch):
    monkeypatch.setattr(cpd, "PAYOUT_LADDER_LIVE_CDP_PATH", tmp_path / "live.json")
    import utils.bet_windows as bw

    monkeypatch.setattr(bw, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(bw, "LINE_DB", tmp_path / "missing.db")
    mixes = [
        (
            "1S+1G+0D",
            [
                _leg("S1", "Points", "Standard", 20.5, 20.5),
                _leg("G1", "Assists", "Goblin", 3.5, 5.5),
            ],
        ),
        (
            "2S+1G+0D",
            [
                _leg("S1", "Points", "Standard", 18.5, 18.5),
                _leg("S2", "Rebounds", "Standard", 7.5, 7.5),
                _leg("G1", "Assists", "Goblin", 2.5, 4.0),
            ],
        ),
    ]
    captured = []
    for i, (comp, legs) in enumerate(mixes):
        captured.append(
            {
                "status": "ok",
                "ticket_id": f"LF-TEST-{comp}",
                "power_min_x": 2.5 + i,
                "captured_at": "2026-12-15T12:00:00-05:00",
                "legs": legs,
            }
        )
    out = cpd.sync_captures_to_payout_ladder_live(captured, date_str="2026-12-15")
    by_comp = {r["leg_composition"]: r for r in out["rows"]}
    assert by_comp["1S+1G+0D"]["legs_status"] == "ok"
    assert len(by_comp["1S+1G+0D"]["legs"]) == 2
    assert by_comp["2S+1G+0D"]["legs_status"] == "ok"
    assert len(by_comp["2S+1G+0D"]["legs"]) == 3
    gob = [leg for leg in by_comp["2S+1G+0D"]["legs"] if leg["pick_type"] == "Goblin"][0]
    assert gob["norm_gap"] == round(1.5 / 4.0, 6)


def test_capture_row_demon_mix(tmp_path, monkeypatch):
    monkeypatch.setattr(cpd, "PAYOUT_LADDER_LIVE_CDP_PATH", tmp_path / "live.json")
    import utils.bet_windows as bw

    monkeypatch.setattr(bw, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(bw, "LINE_DB", tmp_path / "missing.db")
    captured = [
        {
            "status": "ok",
            "ticket_id": "LF-TEST-DEMON",
            "power_min_x": 3.0,
            "captured_at": "2026-12-15T12:00:00-05:00",
            "legs": [
                _leg("G1", "Points", "Goblin", 10.5, 12.5),
                _leg("D1", "Points", "Demon", 14.5, 12.5),
            ],
        }
    ]
    out = cpd.sync_captures_to_payout_ladder_live(captured, date_str="2026-12-15")
    row = out["rows"][0]
    assert row["leg_composition"] == "0S+1G+1D"
    assert len(row["legs"]) == 2
    demon = [leg for leg in row["legs"] if leg["pick_type"] == "Demon"][0]
    assert demon["abs_gap"] == 2.0
    assert demon["norm_gap"] == round(2.0 / 12.5, 6)


def test_historical_omit_and_exact_backfill(tmp_path):
    live = tmp_path / "live.json"
    live.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "date": "2026-08-08",
                "rows": [
                    {
                        "ticket_id": "KNOWN|STRONG|1",
                        "leg_composition": "0S+2G+0D",
                        "n_legs": "2",
                        "power_payout_x": "2.6",
                        "source": "live_cdp",
                        # historical omit — no legs key
                    },
                    {
                        "ticket_id": "UNKNOWN|OLD|9",
                        "leg_composition": "0S+2G+0D",
                        "n_legs": "2",
                        "power_payout_x": "1.8",
                        "source": "live_cdp",
                        "legs": [],
                    },
                ],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    archive = tmp_path / "probe_tickets_2026-08-08.json"
    archive.write_text(
        json.dumps(
            {
                "date": "2026-08-08",
                "groups": [
                    {
                        "tickets": [
                            {
                                "ticket_id": "KNOWN|STRONG|1",
                                "legs": [
                                    _leg("A", "Points", "Goblin", 11.5, 12.5),
                                    _leg("B", "Rebounds", "Goblin", 4.5, 6.5),
                                ],
                            }
                        ]
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    stats = tag_and_backfill_missing_legs(live, search_roots=[tmp_path], write=True)
    assert stats["missing"] == 2
    assert stats["backfilled"] == 1
    assert stats["tagged_omit"] == 1
    data = json.loads(live.read_text(encoding="utf-8"))
    by_id = {r["ticket_id"]: r for r in data["rows"]}
    assert by_id["KNOWN|STRONG|1"]["legs_status"] == "backfilled_exact_ticket"
    assert len(by_id["KNOWN|STRONG|1"]["legs"]) == 2
    assert by_id["KNOWN|STRONG|1"]["legs"][0]["norm_gap"] is not None
    assert by_id["UNKNOWN|OLD|9"]["legs_status"] == "historical_omit"
    assert by_id["UNKNOWN|OLD|9"]["legs"] == []


def test_snapshot_ticket_legs_helper():
    snaps = snapshot_ticket_legs(
        {
            "legs": [
                _leg("A", "Points", "Goblin", 9.5, 11.5),
                _leg("B", "Assists", "Standard", 5.5, 5.5),
            ]
        }
    )
    assert len(snaps) == 2
    assert snaps[0]["abs_gap"] == 2.0
