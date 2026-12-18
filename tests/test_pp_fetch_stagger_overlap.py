"""Prove sport N rebuild overlaps the wait before sport N+1 without double-fetch."""
from __future__ import annotations

import json
from pathlib import Path

import utils.pp_fetch_stagger as stagger

ROOT = Path(__file__).resolve().parents[1]
PIPELINE = (ROOT / "run_pipeline.ps1").read_text(encoding="utf-8")
CASCADE = (ROOT / "scripts" / "prizepicks_step1_cascade.ps1").read_text(encoding="utf-8")
DAILY = (ROOT / "scripts" / "run_daily.ps1").read_text(encoding="utf-8")
REFRESH = (ROOT / "scripts" / "run_refresh_with_log.ps1").read_text(encoding="utf-8")
STAGGER_PS1 = ROOT / "scripts" / "pp_fetch_stagger.ps1"


def test_helpers_exist_on_disk():
    assert STAGGER_PS1.is_file()
    assert (ROOT / "utils" / "pp_fetch_stagger.py").is_file()


def test_pipeline_waits_for_prior_slot_and_overlaps_rebuild():
    assert "Get-PropOraclePpFetchStaggerWaitSec" in PIPELINE
    assert "prior rebuild overlaps this wait" in PIPELINE
    assert "waited" in PIPELINE and "for prior sport step1" in PIPELINE
    # Must not release refresh.lock inside Wait-FetchStagger.
    wait_fn = PIPELINE.split("function Wait-FetchStagger", 1)[1].split("function Get-SoftPullSportSet", 1)[0]
    assert "Release-DailyRefreshLock" not in wait_fn
    assert "refresh.lock" not in wait_fn.lower() or "never released here" in wait_fn


def test_cascade_acquires_and_releases_slot_around_step1_only():
    assert "Enter-PropOraclePpFetchSlot" in CASCADE
    assert "Exit-PropOraclePpFetchSlot" in CASCADE
    assert "PP fetch slot released (rebuild may overlap next wait)" in CASCADE
    # Early abort paths stay before Enter.
    abort_at = CASCADE.find("skipped_after_403_cooldown")
    enter_at = CASCADE.find("Enter-PropOraclePpFetchSlot -Sport $SportLabel")
    assert abort_at > 0 and enter_at > abort_at


def test_parents_keep_refresh_lock_through_rebuild():
    assert "Acquire-DailyRefreshLock" in DAILY
    assert "Release-DailyRefreshLock" in DAILY
    # Refresh holds lock through payout (existing contract).
    assert "Hold the lock through payout CDP" in REFRESH


def test_slot_stamp_roundtrip(tmp_path: Path):
    stagger.mark_fetch_start(tmp_path, "NBA", now=1_000.0)
    slot = stagger.read_slot(tmp_path)
    assert slot["state"] == "fetching"
    assert slot["sport"] == "NBA"
    assert stagger.fetch_busy(tmp_path, now=1_010.0) is True
    stagger.mark_fetch_end(tmp_path, "NBA", now=1_020.0)
    slot = stagger.read_slot(tmp_path)
    assert slot["state"] == "idle"
    assert slot["ended_unix"] == 1_020.0
    assert stagger.fetch_busy(tmp_path, now=1_030.0) is False
    # 180s stagger with 50s elapsed -> 130s remain
    remain = stagger.seconds_until_stagger(tmp_path, stagger_sec=180, now=1_070.0)
    assert abs(remain - 130.0) < 1e-6


def test_simulate_rebuild_overlaps_wait_without_double_fetch():
    sports = [
        stagger.SportTiming("NBA", step1_sec=60.0, rebuild_sec=240.0),
        stagger.SportTiming("CBB", step1_sec=45.0, rebuild_sec=200.0),
        stagger.SportTiming("NHL", step1_sec=30.0, rebuild_sec=180.0),
    ]
    events = stagger.simulate_overlap(sports, stagger_sec=180.0)
    stagger.assert_no_overlapping_fetches(events)
    stagger.assert_rebuild_overlaps_next_wait(events)
    last_rebuild = max(e.t for e in events if e.kind == "rebuild_end")
    assert stagger.refresh_lock_held_during_rebuild(events, lock_release_t=last_rebuild) is True
    assert stagger.refresh_lock_held_during_rebuild(events, lock_release_t=last_rebuild - 1) is False


def test_slow_step1_still_serialized():
    # Sport A step1 longer than stagger — B must still wait for A's fetch_end.
    sports = [
        stagger.SportTiming("NBA", step1_sec=400.0, rebuild_sec=100.0),
        stagger.SportTiming("CBB", step1_sec=20.0, rebuild_sec=100.0),
    ]
    events = stagger.simulate_overlap(sports, stagger_sec=180.0)
    stagger.assert_no_overlapping_fetches(events)
    nba_end = next(e.t for e in events if e.sport == "NBA" and e.kind == "fetch_end")
    cbb_start = next(e.t for e in events if e.sport == "CBB" and e.kind == "fetch_start")
    assert cbb_start >= nba_end
