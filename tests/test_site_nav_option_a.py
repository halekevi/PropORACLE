"""Option A navbar: dark chips, gold underline (no dot), scorecard, compass, no clip CSS."""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAV = ROOT / "ui_runner" / "templates" / "_site_nav.html"
CSS = ROOT / "ui_runner" / "static" / "site-nav-unified.css"


def test_grades_uses_scorecard_svg():
    html = NAV.read_text(encoding="utf-8")
    assert 'ni-grade' in html
    assert 'rect x="5" y="4" width="14" height="17" rx="2"' in html
    assert "M9 12l2 2 4-4" in html
    assert "M9 17h6" in html
    # Distinct from income bars
    assert html.index("ni-grade") < html.index("ni-income")
    grade_chunk = html.split("ni-grade", 1)[1].split("ni-income", 1)[0]
    assert "M5 19V10" not in grade_chunk


def test_ask_scout_uses_compass_chip_not_magnifier_pill():
    html = NAV.read_text(encoding="utf-8")
    assert 'class="snav-scout"' in html
    assert "ni-scout" in html
    assert 'polygon points="15.8 8.2 13.7 13.7 8.2 15.8 10.3 10.3 15.8 8.2"' in html
    # No magnifying-glass path on scout-open
    scout = html.split('id="scout-open"', 1)[1].split("</button>", 1)[0]
    assert "M8.6 8.6L12 12" not in scout
    assert "ni-scout" in scout
    assert "snav-scout-label" in scout
    assert "Scout" in scout


def test_tickets_stub_and_payouts_dollar_svgs():
    html = NAV.read_text(encoding="utf-8")
    tick = html.split("ni-tick", 1)[1].split("ni-grade", 1)[0]
    assert "M2 9a3 3 0 0 1 0 6" in tick
    assert "M13 5v2" in tick
    pay = html.split("ni-pay", 1)[1].split("</a>", 1)[0]
    assert 'rect x="3" y="3"' in pay
    assert "M12 7v10" in pay
    assert "<circle" not in pay.split("</svg>", 1)[0]


def test_unified_css_kills_gold_dot_and_sets_underline():
    css = CSS.read_text(encoding="utf-8")
    assert "rgba(245, 158, 11, 0.08)" in css  # amber-500/8
    assert "border-bottom: 2px solid #d4af37" in css
    assert "a.active::after" in css
    assert "content: none !important" in css
    assert "width: 28px !important" in css
    assert "border-radius: 8px !important" in css
    assert "ni-scout" in css
    assert "rgba(212, 175, 55, 0.3)" in css


def test_right_cluster_shrink_0_and_tight_link_padding():
    css = CSS.read_text(encoding="utf-8")
    # Desktop block keeps right cluster from collapsing into tabs
    assert "flex-shrink: 0 !important" in css
    assert "padding: 0 12px !important" in css  # px-3
    assert "gap: 4px !important" in css  # gap-1
    # Must not force snav-right to shrink/clip at desktop
    assert "max-width: min(42vw, 420px)" not in css
    assert "snav-scout-label" in css
    assert ".scout-ask" in css
    # Brand not default link blue
    assert "a.snav-brand" in css
    assert "#f2f6fc" in css


def test_narrow_pane_hides_datetime_keeps_scout_label():
    css = CSS.read_text(encoding="utf-8")
    assert "max-width: 1600px" in css
    assert "nav-datetime-block" in css
    # Must not blank the whole Scout label at ≤1200
    assert "snav-scout-label {\n    display: none" not in css.replace("\r\n", "\n")


def test_pages_include_shared_nav():
    templates = ROOT / "ui_runner" / "templates"
    for name in (
        "index.html",
        "indexGrades.html",
        "tickets_built.html",
        "dashboard_income.html",
        "payout_calculator.html",
        "account.html",
    ):
        text = (templates / name).read_text(encoding="utf-8")
        assert "_site_nav.html" in text, name
