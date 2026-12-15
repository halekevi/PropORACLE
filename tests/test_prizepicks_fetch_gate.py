"""Central PrizePicks fetch gate: cooldown stamp, refresh.lock, captcha abort."""
from __future__ import annotations

import os
from pathlib import Path
from unittest import mock

import pytest

from utils import prizepicks_cdp as pp


@pytest.fixture()
def gate_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    stamp = tmp_path / "pp_datadome_cooldown.stamp"
    lock = tmp_path / "refresh.lock"
    monkeypatch.setattr(pp, "_datadome_cooldown_path", lambda: stamp)
    monkeypatch.setattr(pp, "refresh_lock_path", lambda: lock)
    return stamp, lock


def test_active_cooldown_blocks_assert(gate_paths):
    stamp, _lock = gate_paths
    stamp.write_text(str(__import__("time").time() + 3600), encoding="utf-8")
    with pytest.raises(pp.PrizePicksFetchBlocked, match="cooldown"):
        pp.assert_prizepicks_fetch_allowed()
    status = pp.prizepicks_fetch_gate_status()
    assert status["ok"] is False
    assert status["cooldown_active"] is True


def test_refresh_lock_blocks_other_live_pid(gate_paths, monkeypatch):
    _stamp, lock = gate_paths
    lock.write_text("Daily 5AM | PID 999001 | 2026-12-15 05:00:00", encoding="utf-8")
    monkeypatch.setattr(pp, "_pid_alive", lambda pid: pid == 999001)
    monkeypatch.setattr(pp, "_ancestor_pids", lambda pid: {int(pid)})
    with pytest.raises(pp.PrizePicksFetchBlocked, match="refresh.lock"):
        pp.assert_prizepicks_fetch_allowed(caller_pid=os.getpid())


def test_refresh_lock_allows_own_pid(gate_paths, monkeypatch):
    _stamp, lock = gate_paths
    me = os.getpid()
    lock.write_text(f"staggered-refill | PID {me} | 2026-12-15 10:50:00", encoding="utf-8")
    monkeypatch.setattr(pp, "_pid_alive", lambda pid: pid == me)
    pp.assert_prizepicks_fetch_allowed(caller_pid=me)
    assert pp.prizepicks_fetch_gate_status(caller_pid=me)["ok"] is True


def test_refresh_lock_allows_ancestor_pid(gate_paths, monkeypatch):
    _stamp, lock = gate_paths
    parent = 424242
    child = os.getpid()
    lock.write_text(f"Daily 1AM | PID {parent} | 2026-12-15 01:00:00", encoding="utf-8")
    monkeypatch.setattr(pp, "_pid_alive", lambda pid: pid == parent)
    monkeypatch.setattr(pp, "_ancestor_pids", lambda pid: {child, parent} if pid == child else {parent})
    pp.assert_prizepicks_fetch_allowed(caller_pid=child)


def test_stale_lock_pid_allows_fetch(gate_paths, monkeypatch):
    _stamp, lock = gate_paths
    lock.write_text("Daily 5AM | PID 888888 | 2026-12-15 05:00:00", encoding="utf-8")
    monkeypatch.setattr(pp, "_pid_alive", lambda pid: False)
    pp.assert_prizepicks_fetch_allowed()


def test_captcha_iframe_stamps_and_aborts(gate_paths, monkeypatch):
    stamp, _lock = gate_paths

    class _Frame:
        url = "https://geo.captcha-delivery.com/captcha/?cid=abc"

    class _Page:
        url = "https://app.prizepicks.com/board"
        frames = [_Frame()]
        timeout = 30000

        def title(self):
            return "PrizePicks"

        def set_default_timeout(self, _ms):
            return None

        def evaluate(self, _script):
            return ""

    assert pp.page_looks_datadome_blocked(_Page()) is True
    with pytest.raises(pp.PrizePicksFetchBlocked, match="captcha|restricted"):
        pp.raise_if_datadome_blocked(_Page())
    assert stamp.is_file()
    until = float(stamp.read_text(encoding="utf-8").strip())
    assert until > __import__("time").time()


def test_soccer_style_gate_import_blocks_on_cooldown(gate_paths):
    """Soccer/Tennis/NHL HTTP callers import assert_prizepicks_fetch_allowed."""
    stamp, _lock = gate_paths
    stamp.write_text(str(__import__("time").time() + 999), encoding="utf-8")
    with pytest.raises(pp.PrizePicksFetchBlocked):
        pp.assert_prizepicks_fetch_allowed()
