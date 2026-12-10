"""Home slate summary and highlights stay small: counts, not full boards."""

from __future__ import annotations


def _payload():
    return {
        "date": "2026-12-10",
        "generated_at": "2026-12-10 21:00:00",
        "sports": {
            "nba": [
                {
                    "player": "A",
                    "prop": "Points",
                    "pick_type": "Standard",
                    "dir": "OVER",
                    "l5_over": 5,
                    "edge": 1.2,
                }
            ],
            "tennis": [
                {"player": "B", "prop": "Fantasy Score", "pick_type": "Standard", "dir": "OVER", "l5_over": 5},
                {
                    "player": "C",
                    "prop": "Games Won",
                    "pick_type": "Goblin",
                    "dir": "OVER",
                    "l5_over": 0.8,
                    "edge": 0.4,
                    "g1": 10,
                    "unused_model_blob": "x" * 500,
                },
                {"player": "D", "prop": "Aces", "pick_type": "Standard", "dir": "OVER", "l5_over": 2},
                {
                    "player": "E",
                    "prop": "Aces",
                    "pick_type": "Demon",
                    "dir": "OVER",
                    "l5_over": 5,
                    "edge": 3,
                },
            ],
            "cbb": [],
            "wcbb": [{"player": "W", "prop": "Points", "pick_type": "Standard", "dir": "OVER", "l5_over": "4/5"}],
        },
    }


def test_l5_hit_count_scales():
    from ui_runner.app import _l5_hit_count, _row_has_l5_side

    assert _l5_hit_count(4) == 4
    assert _l5_hit_count(0.8) == 4
    assert _l5_hit_count(80) == 4
    assert _l5_hit_count("4/5") == 4
    assert _l5_hit_count(2) == 2
    assert _row_has_l5_side({"l5_over": 0.8}) is True
    assert _row_has_l5_side({"last5_under": 3}) is False


def test_summary_counts_and_highlights_drop_full_boards(monkeypatch):
    from ui_runner import app as appmod

    monkeypatch.setattr(appmod, "_selected_slate_sport_payload", _payload)
    monkeypatch.setattr(appmod, "_explorer_json_gz_bust_token", lambda: "test-slate-summary-1")
    summary = appmod._slate_summary_from_payload(_payload())
    assert summary["date"] == "2026-12-10"
    assert summary["generated_at"] == "2026-12-10 21:00:00"
    assert summary["sports"]["nba"]["rows"] == 1
    assert summary["sports"]["nba"]["generated_at"] == "2026-12-10 21:00:00"
    # Fantasy dropped. Valid Demon stays in the explorer count. L5=2 standard stays.
    assert summary["sports"]["tennis"]["rows"] == 3
    assert summary["sports"]["cbb"]["rows"] == 0
    assert "generated_at" not in summary["sports"]["cbb"]
    assert summary["sports"]["wcbb"]["rows"] == 1
    assert summary["combined_rows"] == 5
    assert not isinstance(summary["sports"]["nba"]["rows"], list)

    highlights = appmod._slate_highlights_from_payload(_payload())
    players = [r["player"] for r in highlights["rows"]]
    # NBA is in-season on Home Top Edges; fantasy/Demon/L5<4 still drop.
    assert set(players) == {"A", "C"}
    tennis = next(r for r in highlights["rows"] if r["player"] == "C")
    assert tennis["sport"] == "TENNIS"
    assert "g1" not in tennis  # slim keys only
    assert "unused_model_blob" not in tennis
    nba = next(r for r in highlights["rows"] if r["player"] == "A")
    assert nba["sport"] == "NBA"

    client = appmod.app.test_client()
    res = client.get("/api/slate-summary")
    assert res.status_code == 200
    body = res.get_json()
    assert body["combined_rows"] == 5
    assert "player" not in res.get_data(as_text=True)

    hres = client.get("/api/slate-highlights")
    assert hres.status_code == 200
    hbody = hres.get_json()
    assert set(r["player"] for r in hbody["rows"]) == {"A", "C"}
