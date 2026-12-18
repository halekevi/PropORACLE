"""Run report embeds ESPN radar (no PrizePicks) and writes failed-only refill."""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _load(name: str, rel: str):
    path = _ROOT / rel
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_wrr = _load("write_run_report_under_test", "scripts/write_run_report.py")
_spf = _load("soft_pull_fetch_plan_under_test", "scripts/soft_pull_fetch_plan.py")
build_report = _wrr.build_report
build_plan = _spf.build_plan


def _fake_radar_rows():
    return [
        {
            "sport": "NBA",
            "espn_games_expected": 3,
            "pp_board_games_found": 3,
            "pp_board_rows": 100,
            "status": "complete",
            "mismatch_flag": "espn=3 vs board=3",
        },
        {
            "sport": "NHL",
            "espn_games_expected": 8,
            "pp_board_games_found": 0,
            "pp_board_rows": 0,
            "status": "failed",
            "mismatch_flag": "espn=8 vs board=absent",
        },
        {
            "sport": "CBB",
            "espn_games_expected": 3,
            "pp_board_games_found": 2,
            "pp_board_rows": 50,
            "status": "partial",
            "mismatch_flag": "espn=3 vs board=2 -> near_match",
        },
        {
            "sport": "CFB",
            "espn_games_expected": 0,
            "pp_board_games_found": 0,
            "pp_board_rows": 0,
            "status": "off_slate",
            "mismatch_flag": "espn=0 board=absent",
        },
    ]


def test_run_report_attention_and_refill(tmp_path: Path, monkeypatch):
    # Minimal outputs tree so the sport scan does not crash.
    (tmp_path / "outputs" / "2026-12-18" / "nba").mkdir(parents=True)

    fake_payload = {
        "espn_http_calls_total": 7,
        "prizepicks_calls": 0,
        "sports": _fake_radar_rows(),
    }

    def fake_run_radar(**kwargs):
        assert kwargs.get("slate") == "2026-12-18"
        assert kwargs.get("root") == tmp_path
        return fake_payload

    def fake_write_radar_report(payload, *, root=None):
        return tmp_path / "data" / "reports" / "espn_slate_radar_2026-12-18.json"

    monkeypatch.setattr(
        "utils.espn_slate_radar.run_radar", fake_run_radar, raising=False
    )
    # Patch via the write_run_report import path used inside _run_espn_radar.
    import utils.espn_slate_radar as radar_mod

    monkeypatch.setattr(radar_mod, "run_radar", fake_run_radar)
    monkeypatch.setattr(radar_mod, "write_radar_report", fake_write_radar_report)

    text = build_report(
        root=tmp_path,
        slate="2026-12-18",
        window="9PM",
        note="cooldown_skip_test",
        exit_code=0,
    )
    assert "prizepicks_calls=0" in text or "espn_slate_radar" in text
    assert "radar_refill_next: [NHL]" in text
    assert "NHL: radar_failed (refill next window)" in text
    assert "CBB: radar_partial (look only — no auto-refetch)" in text
    assert "status=failed" in text or "NHL" in text
    # Table lines
    assert "NHL" in text and "failed" in text
    assert "partial" in text

    refill_path = tmp_path / "data" / "cache" / "espn_radar_refill_latest.json"
    assert refill_path.is_file()
    body = json.loads(refill_path.read_text(encoding="utf-8"))
    assert body["refill"] == ["NHL"]
    assert body["partial"] == ["CBB"]
    assert "CBB" not in body["refill"]
    assert body["from_window"] == "9PM"
    assert body["prizepicks_calls"] == 0


def test_soft_pull_5am_consumes_radar_failed_only(tmp_path: Path):
    cache = tmp_path / "data" / "cache"
    cache.mkdir(parents=True)
    (cache / "espn_radar_refill_latest.json").write_text(
        json.dumps(
            {
                "slate": "2026-12-18",
                "from_window": "9PM",
                "refill": ["NHL", "NFL", "SOCCER"],
                "failed": ["NHL", "NFL", "SOCCER"],
                "partial": ["CBB"],
            }
        ),
        encoding="utf-8",
    )
    # Fresh NBA board so 5AM would normally skip_fresh NBA — not in radar refill.
    nba = tmp_path / "outputs" / "2026-12-18" / "nba"
    nba.mkdir(parents=True)
    (nba / "step1_pp_props_today.csv").write_text(
        "pp_game_id,team\n" + "\n".join(f"{i},T" for i in range(60)),
        encoding="utf-8",
    )
    (nba / "step1_fetch_status.json").write_text(
        json.dumps({"status": "ok", "blocked": False, "at": "2026-12-17T21:30:00"}),
        encoding="utf-8",
    )

    plan = build_plan(
        window="5AM",
        slate="2026-12-18",
        root=tmp_path,
        skip_espn=True,
    )
    assert "NHL" in plan["fetch"]
    assert "NFL" in plan["fetch"]
    assert "SOCCER" in plan["fetch"]
    assert "CBB" not in plan.get("radar_refill") or "CBB" not in plan["radar_refill"]
    # Partial must not force CBB refetch by itself.
    assert plan["radar_refill"] == ["NHL", "NFL", "SOCCER"]
    assert "NHL" not in plan["skip_window"]
    assert any("radar_refill" in n for n in plan["notes"])
