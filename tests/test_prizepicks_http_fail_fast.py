"""NHL/Soccer fail-fast HTTP must reach the shared projections helper."""
from __future__ import annotations

from utils import prizepicks_http as http


def test_fetch_pp_projections_forwards_fail_fast(monkeypatch):
    seen = {}

    class _Mod:
        @staticmethod
        def fetch_projections(**kwargs):
            seen.update(kwargs)
            return [{"id": "1"}], []

    monkeypatch.setattr(http, "ensure_chrome131", lambda: None)
    monkeypatch.setattr(http, "log_http_backend_once", lambda: None)
    monkeypatch.setattr(http, "load_pp_api_module", lambda: _Mod)

    data, included = http.fetch_pp_projections(
        "8",
        fail_fast=True,
        forbid_max_cooldown_windows=0,
        max_pages=4,
        retries=2,
    )
    assert data == [{"id": "1"}]
    assert included == []
    assert seen["fail_fast"] is True
    assert seen["league_id"] == "8"
