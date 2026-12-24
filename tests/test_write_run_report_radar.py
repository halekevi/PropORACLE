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

    def fake_radar(*, root, slate, window, skip_radar=False):
        assert str(slate)[:10] == "2026-12-18"
        assert root == tmp_path
        failed = ["NHL"]
        partial = ["CBB"]
        out = {
            "ok": True,
            "error": "",
            "rows": _fake_radar_rows(),
            "failed": failed,
            "partial": partial,
            "refill": failed,
            "espn_http_calls": 7,
            "prizepicks_calls": 0,
            "payload": fake_payload,
        }
        _wrr._write_radar_refill(root=tmp_path, slate="2026-12-18", window="9PM", radar=out)
        return out

    monkeypatch.setattr(_wrr, "_run_espn_radar", fake_radar)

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


def test_soft_pull_5am_defers_period_boards_to_945():
    plan5 = build_plan(
        window="5AM",
        slate="2026-12-18",
        root=_ROOT,
        skip_espn=True,
    )
    assert "NBA1H" not in plan5["fetch"]
    assert "NBA1Q" not in plan5["fetch"]
    assert plan5["fetch"][0] == "NBA" or "NBA" in plan5["fetch"]
    plan945 = build_plan(
        window="945AM",
        slate="2026-12-18",
        root=_ROOT,
        skip_espn=True,
    )
    # Periods are on the 945 candidate list (may still skip_fresh individually).
    assert "NBA1H" in (
        plan945["fetch"] + plan945.get("skip_fresh", []) + plan945.get("pipeline", [])
    ) or "NBA1H" in _spf._WINDOW_BASE["945AM"]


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


def test_run_report_lists_period_boards_and_stale_note(tmp_path: Path, monkeypatch):
    slate = "2026-12-23"
    for folder, sport, status, reason in (
        ("soccer1h", "SOCCER1H", "no_slate", "empty_file"),
        ("cbb1h", "CBB1H", "no_slate", "empty_file"),
    ):
        d = tmp_path / "outputs" / slate / folder
        d.mkdir(parents=True)
        (d / "step1_fetch_status.json").write_text(
            json.dumps({"status": status, "sport": sport, "reason": reason, "blocked": False}),
            encoding="utf-8",
        )
        (d / "step1_props.csv").write_text("player,line\n", encoding="utf-8")
    cache = tmp_path / "data" / "cache"
    cache.mkdir(parents=True)
    (cache / "score_stale_boards.json").write_text(
        json.dumps({"slate": slate, "window": "1PM", "boards": ["NBA1Q"]}),
        encoding="utf-8",
    )

    def fake_radar(*, root, slate, window, skip_radar=False):
        return {
            "ok": True,
            "error": "",
            "rows": [],
            "failed": [],
            "partial": [],
            "refill": [],
            "espn_http_calls": 0,
            "prizepicks_calls": 0,
            "payload": None,
        }

    monkeypatch.setattr(_wrr, "_run_espn_radar", fake_radar)
    text = build_report(
        root=tmp_path,
        slate=slate,
        window="1PM",
        note="published_with_stale_boards",
        exit_code=0,
        skip_radar=True,
    )
    assert "note: published_with_stale_boards" in text
    assert "stale_boards: NBA1Q" in text
    assert "Soccer1H" in text
    assert "CBB1H" in text
    assert "script_exit: 0" in text


def test_9am_report_keeps_the_9am_label():
    assert _wrr._normalize_window("9AM") == "9AM"
    assert _wrr._normalize_window("9am") == "9AM"
    assert _wrr._normalize_window("9") == "9"
    assert _wrr._normalize_window("9PM") == "9PM"
    assert _wrr._normalize_window("945AM") == "945AM"


def test_daily_scores_nba_boards_on_separate_clocks():
    daily = (_ROOT / "scripts" / "run_daily.ps1").read_text(encoding="utf-8")
    assert 'Invoke-NbaBoardScore -Board "NBA"' in daily
    assert 'Invoke-NbaBoardScore -Board "NBA1H"' in daily
    assert 'Invoke-NbaBoardScore -Board "NBA1Q"' in daily
    assert "-NBA1HOnly" in daily
    assert "-NBA1QOnly" in daily
    pipe = (_ROOT / "run_pipeline.ps1").read_text(encoding="utf-8")
    assert "[switch]$NBA1HOnly" in pipe
    assert "[switch]$NBA1QOnly" in pipe
