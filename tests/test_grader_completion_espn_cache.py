"""Step 4: grader_ok stamp skip + ESPN HTTP/parent-share cache."""
from __future__ import annotations

from pathlib import Path

from utils.espn_http_cache import get_json, get_parent_share, put_json, put_parent_share
from utils.grader_completion import decide_skip_grader, grade_slate_date

ROOT = Path(__file__).resolve().parents[1]
DAILY5 = (ROOT / "scripts" / "run_daily_5am.ps1").read_text(encoding="utf-8")
FOOTBALL = (ROOT / "scripts" / "check_football_grade_holes.py").read_text(encoding="utf-8")
PIPELINE = (ROOT / "run_pipeline.ps1").read_text(encoding="utf-8")


def test_grader_ok_stamp_skips_even_with_football_holes(tmp_path: Path):
    slate = "2026-12-16"
    flag = tmp_path / "data" / "cache" / f"grader_ok_{slate}.flag"
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text("ok\n", encoding="utf-8")
    d = decide_skip_grader(
        tmp_path,
        slate_date=slate,
        active_sports=["SOCCER"],
        football_holes=True,
        force_football_holes=False,
    )
    assert d.skip_grader is True
    assert d.reason == "grader_ok_stamp"


def test_force_football_holes_overrides_stamp(tmp_path: Path):
    slate = "2026-12-16"
    flag = tmp_path / "data" / "cache" / f"grader_ok_{slate}.flag"
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text("ok\n", encoding="utf-8")
    d = decide_skip_grader(
        tmp_path,
        slate_date=slate,
        football_holes=True,
        force_football_holes=True,
    )
    assert d.skip_grader is False
    assert d.reason == "football_holes_force_regrade"


def test_missing_stamp_and_workbooks_rebuild(tmp_path: Path):
    d = decide_skip_grader(tmp_path, slate_date="2026-12-16", active_sports=["SOCCER"])
    assert d.skip_grader is False
    assert d.reason == "missing_grader_ok_and_workbooks"


def test_live_repo_grader_ok_yesterday_would_skip():
    # Offline check against real tree: if overnight stamp exists, decision skips.
    from datetime import datetime
    from zoneinfo import ZoneInfo

    et = datetime.now(ZoneInfo("America/New_York"))
    slate = grade_slate_date(et)
    d = decide_skip_grader(ROOT, slate_date=slate, active_sports=["SOCCER"], football_holes=True)
    ok = (ROOT / "data" / "cache" / f"grader_ok_{slate}.flag").is_file()
    if ok:
        assert d.skip_grader is True
        assert d.reason == "grader_ok_stamp"


def test_espn_http_cache_roundtrip(tmp_path: Path):
    put_json("http://example/test", {"ok": 1}, repo=tmp_path)
    assert get_json("http://example/test", repo=tmp_path) == {"ok": 1}
    put_parent_share("NBA", "injury", "2026-12-17", {"path": "step4.csv"}, repo=tmp_path)
    assert get_parent_share("NBA", "injury", "2026-12-17", repo=tmp_path)["path"] == "step4.csv"


def test_wiring_present():
    assert "grader_completion.py" in DAILY5
    assert "Grader 3AM completion recognized" in DAILY5
    assert "grader_ok present — not a hole" in FOOTBALL
    assert "parent ESPN/injury share" in PIPELINE
    assert "put_parent_share" in PIPELINE
