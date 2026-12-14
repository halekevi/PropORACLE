"""Scout Q&A auth, token header, and board cap."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ui_runner"))

import scout_qa  # noqa: E402


def test_local_env_fills_unset_keys_only(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "GEMINI_API_KEY=from-file\nGEMINI_MODEL=studio-model\nSCOUT_ACCESS_TOKEN=file-token\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("GEMINI_MODEL", "already-set")
    monkeypatch.delenv("SCOUT_ACCESS_TOKEN", raising=False)
    scout_qa.load_local_env(env_file)
    assert os.environ["GEMINI_API_KEY"] == "from-file"
    assert os.environ["GEMINI_MODEL"] == "already-set"
    assert os.environ["SCOUT_ACCESS_TOKEN"] == "file-token"


def test_gemini_key_falls_back_to_existing_google_key(monkeypatch):
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("GOOGLE_API_KEY", "google-key")
    monkeypatch.setenv("GEMINI_MODEL", "studio-model")
    key, model, err = scout_qa.gemini_settings()
    assert err == ""
    assert key == "google-key"
    assert model == "studio-model"


def test_token_header_only(monkeypatch):
    monkeypatch.setenv("SCOUT_ACCESS_TOKEN", "secret-token")
    assert scout_qa.header_token_matches("secret-token")
    assert not scout_qa.header_token_matches("")
    assert not scout_qa.header_token_matches("other")


def test_rate_limit_caps_at_30():
    scout_qa.reset_rate_limit()
    assert all(scout_qa.rate_limit_ok("user:1", now=1000 + i) for i in range(30))
    assert not scout_qa.rate_limit_ok("user:1", now=1030)


def test_board_filter_caps_at_50():
    rows = [
        {
            "player": f"Player {i}",
            "team": "BOS",
            "opp": "WAS",
            "prop": "Points",
            "line": 10.5,
            "dir": "OVER",
            "pick_type": "Goblin",
            "pp_projection_id": str(i),
        }
        for i in range(80)
    ]
    matched = scout_qa.filter_board_rows(rows, "BOS tonight")
    assert len(matched) == 50


def test_ask_scout_button_toggles_the_drawer():
    sys.path.insert(0, str(ROOT))
    from ui_runner.app import app

    client = app.test_client()
    home = client.get("/")
    assert home.status_code == 200
    assert b'id="scout-open"' in home.data
    assert b'aria-expanded="false"' in home.data
    js = client.get("/static/scout-drawer.js")
    assert js.status_code == 200
    assert b"toggleDrawer" in js.data
    assert b"placeBelowNav" in js.data


def test_unauthenticated_ask_is_401():
    os.environ.setdefault("PROPORACLE_ACCOUNTS_ENABLED", "0")
    sys.path.insert(0, str(ROOT))
    from ui_runner.app import app

    client = app.test_client()
    res = client.post("/api/scout/ask", json={"question": "Who is starting tonight?", "sport": "nba"})
    assert res.status_code == 401
    res_q = client.post(
        "/api/scout/ask?token=secret-token",
        json={"question": "Who is starting tonight?", "sport": "nba"},
        headers={"X-Scout-Token": "secret-token"},
    )
    assert res_q.status_code == 400
