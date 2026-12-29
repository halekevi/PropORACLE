"""Props Board Tomorrow section: slate_next_day.json writer and the date gate on the endpoint."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import write_slate_next_day as wsnd  # noqa: E402


def _row(player="A"):
    return {"player": player, "prop": "Points", "pick_type": "Goblin", "dir": "OVER", "line": 12.5}


def test_build_payload_empty_board_has_no_sports():
    assert wsnd.build_payload("2026-12-30", [])["sports"] == {}
    assert wsnd.build_payload("2026-12-30", [_row()])["sports"] == {"nba": [_row()]}


def test_write_payload_writes_both_copies_and_skips_unchanged(tmp_path):
    payload = wsnd.build_payload("2026-12-30", [_row()])
    written = wsnd.write_payload(payload, root=tmp_path)
    assert {p.parent.name for p in written} == {"templates", "runtime"}
    on_disk = json.loads((tmp_path / "ui_runner" / "templates" / wsnd.OUT_NAME).read_text(encoding="utf-8"))
    assert on_disk["date"] == "2026-12-30" and on_disk["sports"]["nba"][0]["player"] == "A"

    again = wsnd.build_payload("2026-12-30", [_row()])
    assert wsnd.write_payload(again, root=tmp_path) == []

    cleared = wsnd.write_payload(wsnd.build_payload("2026-12-30", []), root=tmp_path)
    assert len(cleared) == 2


def _client(monkeypatch, live_date, next_payload):
    import ui_runner.app as app_mod

    live = {"date": live_date, "generated_at": "x", "sports": {"nba": [_row("Today")]}}
    monkeypatch.setattr(app_mod, "_selected_slate_sport_payload", lambda: live)
    monkeypatch.setattr(app_mod, "_template_json_available", lambda name: True)
    monkeypatch.setattr(app_mod, "read_json_cached", lambda path, ttl=None: next_payload)
    return app_mod


def test_next_day_payload_only_after_live_date(monkeypatch):
    nxt = {"date": "2026-12-30", "sports": {"NBA": [_row("Tomorrow")]}}
    app_mod = _client(monkeypatch, "2026-12-29", nxt)
    got = app_mod._next_day_slate_payload()
    assert got and got["sports"]["nba"][0]["player"] == "Tomorrow"

    app_mod = _client(monkeypatch, "2026-12-30", nxt)
    assert app_mod._next_day_slate_payload() is None


def test_next_day_payload_none_when_empty(monkeypatch):
    app_mod = _client(monkeypatch, "2026-12-29", {"date": "2026-12-30", "sports": {}})
    assert app_mod._next_day_slate_payload() is None
