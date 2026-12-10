"""Content-stamped static Cache-Control + gzip JSON ETag / 304."""
from __future__ import annotations

import time
from pathlib import Path


def test_static_cache_control_helpers():
    from ui_runner.app import _is_static_asset_path, _static_cache_control, static_ver

    assert _is_static_asset_path("/static/top_edges_badge_board.js")
    assert _is_static_asset_path("/static/css/site.css")
    assert not _is_static_asset_path("/api/slate-highlights")

    class _Args(dict):
        def get(self, key, default=None):
            return dict.get(self, key, default)

    stamp = static_ver("top_edges_badge_board.js")
    versioned = _static_cache_control("/static/top_edges_badge_board.js", _Args(v=stamp))
    assert "max-age=31536000" in versioned
    assert "immutable" in versioned

    # Manual HTML labels must NOT get a year of immutable cache.
    manual = _static_cache_control("/static/top_edges_badge_board.js", _Args(v="20261210nba1"))
    assert "max-age=3600" in manual
    assert "immutable" not in manual

    plain_js = _static_cache_control("/static/a.js", _Args())
    assert "max-age=3600" in plain_js
    assert "immutable" not in plain_js

    png = _static_cache_control("/static/logo.png", _Args())
    assert "max-age=86400" in png


def test_static_ver_changes_when_file_changes(tmp_path, monkeypatch):
    from ui_runner import app as appmod

    # Use a real static file so STATIC_DIR resolution works.
    target = Path(appmod.STATIC_DIR) / "top_edges_badge_board.js"
    assert target.is_file()
    before = appmod.static_ver("top_edges_badge_board.js")
    original = target.read_bytes()
    try:
        target.write_bytes(original + b"\n/* test-static-ver */\n")
        appmod._STATIC_VER_CACHE.pop("top_edges_badge_board.js", None)
        time.sleep(0.02)
        after = appmod.static_ver("top_edges_badge_board.js")
        assert after != before
    finally:
        target.write_bytes(original)
        appmod._STATIC_VER_CACHE.pop("top_edges_badge_board.js", None)


def test_content_stamp_static_gets_immutable():
    from ui_runner.app import app, static_ver

    client = app.test_client()
    stamp = static_ver("top_edges_badge_board.js")
    r = client.get(f"/static/top_edges_badge_board.js?v={stamp}")
    assert r.status_code == 200
    cc = r.headers.get("Cache-Control") or ""
    assert "max-age=31536000" in cc
    assert "immutable" in cc
    assert r.headers.get("ETag")


def test_manual_v_label_stays_short_cache():
    from ui_runner.app import app

    client = app.test_client()
    r = client.get("/static/top_edges_badge_board.js?v=20261210nba1")
    assert r.status_code == 200
    cc = r.headers.get("Cache-Control") or ""
    assert "max-age=3600" in cc
    assert "immutable" not in cc


def test_home_html_renders_content_stamp_v():
    from ui_runner.app import app, static_ver

    client = app.test_client()
    r = client.get("/")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    stamp = static_ver("top_edges_badge_board.js")
    assert f"top_edges_badge_board.js?v={stamp}" in html
    assert "static_ver(" not in html  # rendered, not raw jinja


def test_gz_json_etag_304_then_200_after_content_change(monkeypatch):
    from ui_runner import app as appmod

    state = {
        "payload": {
            "date": "2026-12-10",
            "generated_at": "t",
            "sports": {
                "nba": [
                    {
                        "player": "A",
                        "prop": "Points",
                        "pick_type": "Standard",
                        "dir": "OVER",
                        "l5_over": 5,
                        "edge": 1.0,
                    }
                ]
            },
        },
        "bust": "etag-test-a",
    }
    monkeypatch.setattr(appmod, "_selected_slate_sport_payload", lambda: state["payload"])
    monkeypatch.setattr(appmod, "_explorer_json_gz_bust_token", lambda: state["bust"])
    with appmod._GZ_CACHE_LOCK:
        appmod._gz_cache.clear()

    client = appmod.app.test_client()
    r1 = client.get("/api/slate-highlights", headers={"Accept-Encoding": "gzip"})
    assert r1.status_code == 200
    etag = r1.headers.get("ETag")
    assert etag
    assert r1.headers.get("Cache-Control", "").startswith("no-cache")

    r2 = client.get(
        "/api/slate-highlights",
        headers={"Accept-Encoding": "gzip", "If-None-Match": etag},
    )
    assert r2.status_code == 304
    assert r2.headers.get("ETag") == etag
    assert not r2.data

    # Publish a changed card → new content ETag must force 200, not a stale 304.
    state["payload"] = {
        "date": "2026-12-10",
        "generated_at": "t2",
        "sports": {
            "nba": [
                {
                    "player": "B",
                    "prop": "Rebounds",
                    "pick_type": "Standard",
                    "dir": "UNDER",
                    "l5_under": 5,
                    "edge": -2.0,
                }
            ]
        },
    }
    state["bust"] = "etag-test-b"
    with appmod._GZ_CACHE_LOCK:
        appmod._gz_cache.clear()

    r3 = client.get(
        "/api/slate-highlights",
        headers={"Accept-Encoding": "gzip", "If-None-Match": etag},
    )
    assert r3.status_code == 200
    assert r3.headers.get("ETag") != etag
    assert r3.data
