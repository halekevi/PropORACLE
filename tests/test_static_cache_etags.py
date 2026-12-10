"""Versioned static Cache-Control + gzip JSON ETag / 304."""
from __future__ import annotations


def test_static_cache_control_helpers():
    from ui_runner.app import _is_static_asset_path, _static_cache_control

    assert _is_static_asset_path("/static/top_edges_badge_board.js")
    assert _is_static_asset_path("/static/css/site.css")
    assert not _is_static_asset_path("/api/slate-highlights")

    class _Args(dict):
        def get(self, key, default=None):
            return dict.get(self, key, default)

    versioned = _static_cache_control("/static/a.js", _Args(v="abc"))
    assert "max-age=31536000" in versioned
    assert "immutable" in versioned

    plain_js = _static_cache_control("/static/a.js", _Args())
    assert "max-age=3600" in plain_js
    assert "immutable" not in plain_js

    png = _static_cache_control("/static/logo.png", _Args())
    assert "max-age=86400" in png


def test_versioned_static_overwrites_no_cache():
    from ui_runner.app import app

    client = app.test_client()
    r = client.get("/static/top_edges_badge_board.js?v=cache-test-1")
    assert r.status_code == 200
    cc = r.headers.get("Cache-Control") or ""
    assert "max-age=31536000" in cc
    assert "immutable" in cc
    assert r.headers.get("ETag")


def test_unversioned_js_still_short_cache():
    from ui_runner.app import app

    client = app.test_client()
    r = client.get("/static/top_edges_badge_board.js")
    assert r.status_code == 200
    cc = r.headers.get("Cache-Control") or ""
    assert "max-age=3600" in cc
    assert "immutable" not in cc


def test_gz_json_etag_304(monkeypatch):
    from ui_runner import app as appmod

    monkeypatch.setattr(
        appmod,
        "_selected_slate_sport_payload",
        lambda: {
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
    )
    monkeypatch.setattr(appmod, "_explorer_json_gz_bust_token", lambda: "etag-test-1")
    # Clear any prior gzip cache entry for this key.
    with appmod._GZ_CACHE_LOCK:
        appmod._gz_cache.clear()

    client = appmod.app.test_client()
    r1 = client.get(
        "/api/slate-highlights",
        headers={"Accept-Encoding": "gzip"},
    )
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
