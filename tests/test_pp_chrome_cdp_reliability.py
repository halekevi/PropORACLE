"""Offline tests for Chrome CDP launch flags + CDP attach cleanup (0 PrizePicks calls)."""
from __future__ import annotations

from unittest import mock

import pytest

from utils import pp_chrome_launch as launch
from utils import prizepicks_cdp as pp


def test_chrome_launch_args_include_reliability_flags():
    args = launch.chrome_cdp_launch_args(port=9222, user_data_dir=r"C:\tmp\pp_profile")
    joined = " ".join(args)
    assert "--remote-debugging-port=9222" in args
    assert "--remote-debugging-address=127.0.0.1" in args
    assert "--user-data-dir=C:\\tmp\\pp_profile" in args or any(
        a.startswith("--user-data-dir=") and "pp_profile" in a for a in args
    )
    for flag in launch.required_reliability_flags():
        assert flag in args, f"missing reliability flag: {flag}"
    # Must not wipe / reset profile via flags.
    assert "--disable-sync" not in joined  # optional; just ensure no profile wipe flags
    assert not any("wipe" in a.lower() for a in args)


def test_chrome_launch_args_optional_start_url():
    args = launch.chrome_cdp_launch_args(
        port=9222,
        user_data_dir="/tmp/pp",
        start_url="https://app.prizepicks.com/board?league_id=7",
    )
    assert args[-1].startswith("https://app.prizepicks.com/")


def test_pick_cdp_warmed_page_prefers_board_over_error():
    class FakePage:
        def __init__(self, url: str):
            self.url = url

    class FakeCtx:
        def __init__(self, pages):
            self.pages = pages

    err = FakePage("https://app.prizepicks.com/error")
    board = FakePage("https://app.prizepicks.com/board")
    other = FakePage("https://example.com/")
    ctx = FakeCtx([err, other, board])
    picked = pp.pick_cdp_warmed_page(ctx)
    assert picked is board


def test_pick_cdp_warmed_page_returns_none_when_only_error():
    class FakePage:
        def __init__(self, url: str):
            self.url = url

    class FakeCtx:
        pages = [FakePage("https://app.prizepicks.com/error")]

    assert pp.pick_cdp_warmed_page(FakeCtx()) is None


def test_preflight_error_url_stamps_cooldown(tmp_path, monkeypatch):
    stamp = tmp_path / "pp_datadome_cooldown.stamp"
    monkeypatch.setattr(pp, "_datadome_cooldown_path", lambda: stamp)
    monkeypatch.setattr(pp, "log_pp_403", lambda **kwargs: None)

    class FakePage:
        url = "https://app.prizepicks.com/error"

        def title(self):
            return "error"

        @property
        def frames(self):
            return []

        def set_default_timeout(self, *_a, **_k):
            return None

        def evaluate(self, *_a, **_k):
            return ""

    with pytest.raises(pp.PrizePicksFetchBlocked, match="/error"):
        pp.preflight_pp_tab(FakePage())
    assert stamp.is_file()


def test_preflight_captcha_iframe_stamps_cooldown(tmp_path, monkeypatch):
    stamp = tmp_path / "pp_datadome_cooldown.stamp"
    monkeypatch.setattr(pp, "_datadome_cooldown_path", lambda: stamp)
    monkeypatch.setattr(pp, "log_pp_403", lambda **kwargs: None)
    monkeypatch.setattr(pp, "page_looks_datadome_blocked", lambda *a, **k: False)

    class FakePage:
        url = "https://app.prizepicks.com/board"

        def evaluate(self, script):
            if "captcha-delivery" in script:
                return True
            return ""

    with pytest.raises(pp.PrizePicksFetchBlocked, match="captcha"):
        pp.preflight_pp_tab(FakePage())
    assert stamp.is_file()


def test_disconnect_cdp_browser_prefers_disconnect_over_close():
    calls = []

    class FakeBrowser:
        def disconnect(self):
            calls.append("disconnect")

        def close(self):
            calls.append("close")

    pp.disconnect_cdp_browser(FakeBrowser())
    assert calls == ["disconnect"]


def test_disconnect_cdp_browser_falls_back_to_close():
    calls = []

    class FakeBrowser:
        def close(self):
            calls.append("close")

    pp.disconnect_cdp_browser(FakeBrowser())
    assert calls == ["close"]


def test_disconnect_cdp_browser_none_safe():
    pp.disconnect_cdp_browser(None)


def test_league_counts_via_cdp_disconnects_on_exit(monkeypatch):
    """Mocked attach path: always disconnect; never opens a real browser."""
    disconnected = {"n": 0}

    class FakeBrowser:
        contexts = []

        def disconnect(self):
            disconnected["n"] += 1

    class FakeChromium:
        def connect_over_cdp(self, *a, **k):
            return FakeBrowser()

    class FakePw:
        chromium = FakeChromium()

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(
        "playwright.sync_api.sync_playwright",
        lambda: FakePw(),
    )
    out = pp.league_projection_counts_via_cdp("http://127.0.0.1:9222", timeout_ms=100)
    assert out == {}
    assert disconnected["n"] == 1


def test_fetch_projections_inpage_respects_cooldown_without_evaluate(tmp_path, monkeypatch):
    stamp = tmp_path / "pp_datadome_cooldown.stamp"
    stamp.write_text(str(__import__("time").time() + 9999), encoding="utf-8")
    monkeypatch.setattr(pp, "_datadome_cooldown_path", lambda: stamp)
    monkeypatch.setattr(pp, "refresh_lock_path", lambda: tmp_path / "refresh.lock")

    class BoomPage:
        def evaluate(self, *a, **k):
            raise AssertionError("evaluate must not run under cooldown")

    data, included, status, url = pp.fetch_projections_inpage(BoomPage(), "7")
    assert data == []
    assert status == 403
    assert url == "datadome-cooldown"
