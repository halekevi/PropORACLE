"""Live publish accepts a mixer card and still refuses an empty tickets file."""
from __future__ import annotations

import json
from pathlib import Path

from utils.ui_live_json import live_ticket_errors, tickets_card_kind


def test_mixer_only_card_is_publishable():
    payload = {
        "date": "2026-12-20",
        "groups": [{"group_name": "NBA Core Power 2", "tickets": [{"ticket_no": 1}]}],
    }
    assert tickets_card_kind(payload) == "mixer_only"


def test_empty_tickets_are_blocked(tmp_path: Path):
    templates = tmp_path / "ui_runner" / "templates"
    runtime = tmp_path / "ui_runner" / "runtime"
    templates.mkdir(parents=True)
    runtime.mkdir(parents=True)
    empty = {"date": "2026-12-20", "groups": []}
    (templates / "tickets_latest.json").write_text(json.dumps(empty), encoding="utf-8")
    (runtime / "tickets_latest.json").write_text(json.dumps(empty), encoding="utf-8")
    errors = live_ticket_errors(tmp_path)
    assert errors
    assert any("empty" in err for err in errors)


def test_mixer_only_tickets_pass_guard(tmp_path: Path):
    templates = tmp_path / "ui_runner" / "templates"
    runtime = tmp_path / "ui_runner" / "runtime"
    templates.mkdir(parents=True)
    runtime.mkdir(parents=True)
    mixer = {
        "date": "2026-12-20",
        "groups": [{"group_name": "STRONG 3-Leg", "tickets": [{"ticket_no": 1}]}],
    }
    text = json.dumps(mixer)
    (templates / "tickets_latest.json").write_text(text, encoding="utf-8")
    (runtime / "tickets_latest.json").write_text(text, encoding="utf-8")
    assert live_ticket_errors(tmp_path) == []
