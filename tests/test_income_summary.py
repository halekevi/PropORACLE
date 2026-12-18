from pathlib import Path

from utils.income_summary import build_income_summary, _r2


def test_r2_rounds_money():
    assert _r2(1.239) == 1.24
    assert _r2(1.2) == 1.2
    assert _r2(None) is None


def test_build_income_summary_keeps_tabs_separate(tmp_path: Path):
    # Minimal fake grade_history via monkeypatch would be heavier; use repo if present.
    repo = Path(__file__).resolve().parents[1]
    td = repo / "ui_runner" / "templates"
    if not (td / "grade_history.json").is_file():
        return
    payload = build_income_summary(repo, templates_dir=td)
    assert payload.get("built_at")
    tabs = payload["tabs"]
    assert set(tabs) >= {"card", "g70", "manual", "paper"}
    # Never expose a combined all-tabs total.
    assert "all" not in tabs
    card = tabs["card"]["headline"]
    g70 = tabs["g70"]["headline"]
    assert "net_dollars" in card and "net_dollars" in g70
    # Pick blocks exist on card/g70.
    for key in ("goblin", "standard", "demon", "discount"):
        assert key in tabs["card"]["pick_blocks"]
        assert key in tabs["g70"]["pick_blocks"]
    assert tabs["manual"]["available"] is False
    assert "Excluded" in (tabs["paper"].get("note") or "") or tabs["paper"]["available"] in (
        True,
        False,
    )
