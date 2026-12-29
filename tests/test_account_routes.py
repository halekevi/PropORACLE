"""Flask /account routes: signup, login, placed API."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_repo_log_writes(monkeypatch):
    """Test slips must not land in the repo's real-ticket and Goblin-delta logs."""
    from ui_runner.routes import account as account_routes

    monkeypatch.setattr(account_routes, "_record_manual_delta_quote", lambda **_: None)
    monkeypatch.setattr(account_routes, "_record_real_ticket_log", lambda **_: None)


def test_account_http_flow(tmp_path, monkeypatch):
    monkeypatch.setenv("PROPORACLE_ACCOUNTS_DB", str(tmp_path / "acct.db"))
    monkeypatch.setenv("PROPORACLE_SIGNUP_CODE", "letmein")
    monkeypatch.setenv("PROPORACLE_PASSWORD_RESET_CODE", "owner-reset-only")
    monkeypatch.setenv("PROPORACLE_SECRET_KEY", "test-secret-key-not-for-prod")
    monkeypatch.delenv("RAILWAY_ENVIRONMENT", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    monkeypatch.delenv("PROPORACLE_PASSWORD_RESET_CODE_ALT", raising=False)

    from ui_runner.app import app

    app.config["PROPORACLE_ACCOUNTS_ENABLED"] = True
    app.config["TESTING"] = True
    client = app.test_client()

    home = client.get("/account")
    assert home.status_code == 200
    assert b"Create account" in home.data

    bad = client.post(
        "/account",
        data={"action": "signup", "email": "me@x.com", "password": "password123", "signup_code": "nope"},
        follow_redirects=True,
    )
    assert b"incorrect" in bad.data.lower() or b"Sign-up code" in bad.data

    created = client.post(
        "/account",
        data={
            "action": "signup",
            "email": "me@x.com",
            "password": "password123",
            "signup_code": "letmein",
            "next": "/tickets",
        },
        follow_redirects=False,
    )
    assert created.status_code in (302, 303)
    assert created.headers["Location"].endswith("/tickets")

    me = client.get("/api/account/me?slate=2026-08-27")
    assert me.status_code == 200
    body = me.get_json()
    assert body["logged_in"] is True
    assert body["email"] == "me@x.com"

    client.post("/account", data={"action": "logout"}, follow_redirects=True)
    # Sign-up code must not reset passwords (friends/testers may hold it).
    bad_signup = client.post(
        "/account",
        data={
            "action": "reset_password",
            "email": "me@x.com",
            "password": "newpass456",
            "reset_code": "letmein",
        },
        follow_redirects=True,
    )
    assert b"incorrect" in bad_signup.data.lower()
    bad_temp = client.post(
        "/account",
        data={
            "action": "reset_password",
            "email": "me@x.com",
            "password": "newpass456",
            "reset_code": "proporacle-temp-reset",
        },
        follow_redirects=True,
    )
    assert b"incorrect" in bad_temp.data.lower()
    reset = client.post(
        "/account",
        data={
            "action": "reset_password",
            "email": "me@x.com",
            "password": "newpass456",
            "reset_code": "owner-reset-only",
            "next": "/tickets",
        },
        follow_redirects=False,
    )
    assert reset.status_code in (302, 303)
    assert reset.headers["Location"].endswith("/tickets")
    client.post("/account", data={"action": "logout"}, follow_redirects=True)
    stale = client.post(
        "/account",
        data={"action": "login", "email": "me@x.com", "password": "password123"},
        follow_redirects=True,
    )
    assert b"wrong" in stale.data.lower()
    ok_login = client.post(
        "/account",
        data={"action": "login", "email": "me@x.com", "password": "newpass456", "next": "/"},
        follow_redirects=False,
    )
    assert ok_login.status_code in (302, 303)

    client.post(
        "/account",
        data={
            "action": "save_prefs",
            "default_stake": "20",
            "preferred_groups": ["WNBA", "Goblin-100"],
        },
        follow_redirects=True,
    )
    me2 = client.get("/api/account/me").get_json()
    assert me2["default_stake"] == 20.0
    assert "WNBA" in me2["preferred_groups"]

    placed = client.post(
        "/api/account/placed",
        json={"slate_date": "2026-08-27", "fingerprint": "p|pts|10.5|OVER", "placed": True},
    )
    assert placed.status_code == 200
    assert "p|pts|10.5|OVER" in placed.get_json()["placed"]

    pnl = client.get("/api/account/pnl")
    assert pnl.status_code == 200
    body = pnl.get_json()
    assert body["placed"] >= 1
    assert "roi_pct" in body

    page = client.get("/account")
    assert page.status_code == 200
    assert b"Your tickets" in page.data
    assert b"ROI" in page.data

    hint = client.post(
        "/api/account/payout-hint",
        json={
            "product": "Power",
            "slate_date": "2026-08-27",
            "legs": [
                {"player": "A", "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "B", "prop": "Points", "line": 8.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "C", "prop": "Assists", "line": 2.5, "dir": "OVER", "pick_type": "Goblin"},
            ],
        },
    )
    assert hint.status_code == 200
    assert "n_correct" in hint.get_json()

    custom = client.post(
        "/api/account/custom-slip",
        json={
            "slate_date": "2026-08-27",
            "product": "Power",
            "stake": 20,
            "n_correct": {"3": 2.0, "first_place": 99.0},
            "legs": [
                {"player": "A", "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "B", "prop": "Points", "line": 8.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "C", "prop": "Assists", "line": 2.5, "dir": "OVER", "pick_type": "Goblin"},
            ],
        },
    )
    assert custom.status_code == 200
    assert custom.get_json()["ok"] is True
    fp = custom.get_json()["fingerprint"]
    fixed = client.post(
        "/api/account/placed-fix",
        json={
            "slate_date": "2026-08-27",
            "fingerprint": fp,
            "to_win": 1.9,
            "picks": [
                {"player": "A", "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "B", "prop": "Points", "line": 8.5, "dir": "OVER", "pick_type": "Goblin"},
                {"player": "C", "prop": "Assists", "line": 2.5, "dir": "UNDER", "pick_type": "Goblin"},
            ],
        },
    )
    assert fixed.status_code == 200
    pnl2 = client.get("/api/account/pnl").get_json()
    assert pnl2["placed"] >= 2
    hit = next(r for r in pnl2["rows"] if "A" in (r.get("label") or "") and "C" in (r.get("label") or ""))
    assert "1.9" in (hit.get("payout_text") or "")
    assert any(p.get("direction") == "UNDER" for p in hit.get("picks") or [])


def test_manual_tickets_settle_once_per_date_then_keep_result(tmp_path, monkeypatch):
    """Income Manual: one grade read per slate date, and old decided slips are not regraded."""
    monkeypatch.setenv("PROPORACLE_ACCOUNTS_DB", str(tmp_path / "acct.db"))
    monkeypatch.setenv("PROPORACLE_SIGNUP_CODE", "letmein")
    monkeypatch.setenv("PROPORACLE_SECRET_KEY", "test-secret-key-not-for-prod")
    monkeypatch.delenv("RAILWAY_ENVIRONMENT", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    from ui_runner import placed_pnl
    from ui_runner.app import app

    app.config["PROPORACLE_ACCOUNTS_ENABLED"] = True
    app.config["TESTING"] = True
    client = app.test_client()
    client.post(
        "/account",
        data={"action": "signup", "email": "slips@x.com", "password": "password123", "signup_code": "letmein"},
    )

    old_day = "2026-08-27"

    def _slip(players):
        resp = client.post(
            "/api/account/custom-slip",
            json={
                "slate_date": old_day,
                "product": "Power",
                "stake": 20,
                "n_correct": {"2": 3.0},
                "legs": [
                    {"player": p, "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Standard"}
                    for p in players
                ],
            },
        )
        assert resp.status_code == 200
        return resp.get_json()["fingerprint"]

    _slip(["A", "B"])
    fp_loss = _slip(["A", "C"])

    book = placed_pnl.GradeBook()
    book[("a", "points", "10.50", "OVER")] = "HIT"
    book[("b", "points", "10.50", "OVER")] = "HIT"
    book[("c", "points", "10.50", "OVER")] = "MISS"
    loads = []

    def _fake_load(day, *, root=None):
        loads.append(day)
        return book if day == old_day else placed_pnl.GradeBook()

    monkeypatch.setattr(placed_pnl, "load_grades", _fake_load)

    first = client.get("/api/account/manual-tickets?all=1").get_json()
    assert first["ok"] is True
    assert sorted(t["result"] for t in first["tickets"]) == ["LOSS", "WIN"]
    assert first["daily_rows"][0]["net_dollars"] == 20.0
    assert loads == [old_day]  # two slips, one read

    again = client.get("/api/account/manual-tickets?all=1").get_json()
    assert again["tickets"] == first["tickets"]
    assert loads == [old_day]  # stored results, no read

    book[("c", "points", "10.50", "OVER")] = "HIT"
    kept = client.get("/api/account/manual-tickets?all=1").get_json()
    assert sorted(t["result"] for t in kept["tickets"]) == ["LOSS", "WIN"]
    forced = client.get("/api/account/manual-tickets?all=1&refresh=1").get_json()
    assert sorted(t["result"] for t in forced["tickets"]) == ["WIN", "WIN"]
    assert loads == [old_day, old_day]

    # Editing a slip regrades that slip.
    book[("c", "points", "10.50", "OVER")] = "MISS"
    fixed = client.post(
        "/api/account/placed-fix",
        json={"slate_date": old_day, "fingerprint": fp_loss, "to_win": 2.5},
    )
    assert fixed.status_code == 200
    after = client.get("/api/account/manual-tickets?all=1").get_json()
    assert sorted(t["result"] for t in after["tickets"]) == ["LOSS", "WIN"]
    assert loads == [old_day, old_day, old_day]


def test_recent_manual_slip_is_regraded_each_load(tmp_path, monkeypatch):
    """A slip inside the regrade window picks up late grades without a refresh."""
    monkeypatch.setenv("PROPORACLE_ACCOUNTS_DB", str(tmp_path / "acct.db"))
    monkeypatch.setenv("PROPORACLE_SIGNUP_CODE", "letmein")
    monkeypatch.setenv("PROPORACLE_SECRET_KEY", "test-secret-key-not-for-prod")
    monkeypatch.delenv("RAILWAY_ENVIRONMENT", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    from ui_runner import placed_pnl
    from ui_runner.app import app
    from ui_runner.routes import account as account_routes

    app.config["PROPORACLE_ACCOUNTS_ENABLED"] = True
    app.config["TESTING"] = True
    client = app.test_client()
    client.post(
        "/account",
        data={"action": "signup", "email": "recent@x.com", "password": "password123", "signup_code": "letmein"},
    )
    day = account_routes._et_today().isoformat()
    resp = client.post(
        "/api/account/custom-slip",
        json={
            "slate_date": day,
            "product": "Power",
            "stake": 20,
            "n_correct": {"2": 3.0},
            "legs": [
                {"player": "A", "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Standard"},
                {"player": "B", "prop": "Points", "line": 10.5, "dir": "OVER", "pick_type": "Standard"},
            ],
        },
    )
    assert resp.status_code == 200

    book = placed_pnl.GradeBook()
    book[("a", "points", "10.50", "OVER")] = "HIT"
    book[("b", "points", "10.50", "OVER")] = "MISS"
    monkeypatch.setattr(
        placed_pnl,
        "load_grades",
        lambda d, *, root=None: book if d == day else placed_pnl.GradeBook(),
    )
    first = client.get(f"/api/account/manual-tickets?date={day}").get_json()
    assert first["tickets"][0]["result"] == "LOSS"
    book[("b", "points", "10.50", "OVER")] = "HIT"
    second = client.get(f"/api/account/manual-tickets?date={day}").get_json()
    assert second["tickets"][0]["result"] == "WIN"
