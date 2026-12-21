"""Railway host, grade-history cache, and income health stay off the heavy props scan."""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_public_origin_defaults_and_env(monkeypatch):
    import ui_runner.app as m

    monkeypatch.delenv("PROPORACLE_PUBLIC_BASE_URL", raising=False)
    monkeypatch.delenv("RAILWAY_PUBLIC_DOMAIN", raising=False)
    assert m.public_site_origin() == "https://web-production-f280f.up.railway.app"

    monkeypatch.setenv("RAILWAY_PUBLIC_DOMAIN", "web-production-f280f.up.railway.app")
    assert m.public_site_origin() == "https://web-production-f280f.up.railway.app"

    monkeypatch.setenv("PROPORACLE_PUBLIC_BASE_URL", "https://cards.example.test/")
    assert m.public_site_origin() == "https://cards.example.test"


def test_payout_log_uses_canonical_host():
    import ui_runner.app as m

    html = m.app.test_client().get("/payout/log").get_data(as_text=True)
    assert "web-production-9e6a5" not in html
    assert "https://web-production-f280f.up.railway.app" in html
    bundled = (ROOT / "mobile" / "www" / "payout_log.html").read_text(encoding="utf-8")
    assert "web-production-9e6a5" not in bundled
    assert "https://web-production-f280f.up.railway.app" in bundled


def test_grades_insights_shim_does_not_fetch():
    for rel in (
        "ui_runner/templates/indexGrades.html",
        "mobile/www/grades.html",
    ):
        text = (ROOT / rel).read_text(encoding="utf-8")
        block = text.split("if (path.includes('/api/grades/insights'))", 1)[1]
        block = block.split("if (path.includes(", 1)[0]
        assert "_origFetch" not in block


def test_income_health_does_not_read_graded_props(monkeypatch):
    import ui_runner.app as m

    monkeypatch.setattr(
        m,
        "_read_grade_history_runs",
        lambda: [{"date": "2026-12-01", "n_tickets": 1, "decided": 1}],
    )
    reads: list[str] = []
    orig = Path.read_text

    def wrapped(self, *args, **kwargs):
        reads.append(self.name)
        return orig(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", wrapped)
    rv = m.app.test_client().get("/income/health")
    assert rv.status_code == 200
    body = rv.get_json()
    assert body["total_rows"] == 1
    assert body["status"] in {"ok", "stale", "empty"}
    assert "graded_props_files" in body
    assert not any(name.startswith("graded_props_") for name in reads)


def test_grade_history_is_cached_and_tickets_stay_fresh(monkeypatch):
    import ui_runner.app as m

    calls = {"n": 0}

    def fake_runs():
        calls["n"] += 1
        return [{"date": "2026-12-01", "n_tickets": 1}]

    monkeypatch.setattr(m, "_read_grade_history_runs", fake_runs)
    monkeypatch.setattr(m, "_template_json_available", lambda _name: True)
    monkeypatch.setattr(
        m,
        "read_json_cached",
        lambda _path, ttl=None: {"groups": [], "date": "2026-12-21"},
    )
    client = m.app.test_client()
    history = client.get("/api/grade-history")
    assert history.status_code == 200
    assert "max-age=300" in history.headers["Cache-Control"]
    assert "no-store" not in history.headers["Cache-Control"]
    etag = history.headers["ETag"]
    assert etag.startswith('W/"')
    assert calls["n"] == 1
    again = client.get("/api/grade-history", headers={"If-None-Match": etag})
    assert again.status_code == 304
    assert calls["n"] == 1

    tickets = client.get("/api/tickets-latest")
    assert tickets.status_code == 200
    assert "no-store" in tickets.headers["Cache-Control"]
    assert "max-age=0" in tickets.headers["Cache-Control"]


def test_security_headers_favicon_and_versioned_static(monkeypatch):
    import ui_runner.app as m

    monkeypatch.delenv("RAILWAY_ENVIRONMENT", raising=False)
    client = m.app.test_client()
    ping = client.get("/ping")
    assert ping.headers["X-Content-Type-Options"] == "nosniff"
    assert ping.headers["X-Frame-Options"] == "SAMEORIGIN"
    assert ping.headers["Referrer-Policy"] == "strict-origin-when-cross-origin"
    assert "script-src" in ping.headers["Content-Security-Policy-Report-Only"]
    assert "Content-Security-Policy" not in ping.headers
    assert "Strict-Transport-Security" not in ping.headers

    secure = client.get("/ping", headers={"X-Forwarded-Proto": "https"})
    assert secure.headers["Strict-Transport-Security"] == "max-age=31536000; includeSubDomains"

    icon = client.get("/favicon.ico")
    assert icon.status_code == 200
    assert b"<svg" in icon.data

    versioned = client.get("/static/favicon.svg?v=20261221")
    assert versioned.status_code == 200
    assert versioned.headers["Cache-Control"] == "public, max-age=31536000, immutable"

    home = client.get("/")
    assert home.status_code == 200
    html = home.get_data(as_text=True)
    assert 'rel="icon"' in html
    assert 'name="description"' in html
    assert 'src="/static/my-slip.js?v=20260828myslip1" defer' in html


def test_railway_toml_keeps_ping_and_sets_restart_always():
    text = (ROOT / "railway.toml").read_text(encoding="utf-8")
    assert 'healthcheckPath = "/ping"' in text
    assert "healthcheckTimeout = 180" in text
    assert 'restartPolicyType = "ALWAYS"' in text
    assert "ui_runner/static/**" in text
    assert "Sports/" not in text
    assert "utils/**/*.py" in text
