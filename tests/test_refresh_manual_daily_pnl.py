from ui_runner import account_store as store
from ui_runner.placed_pnl import snapshot_from_custom, ticket_fingerprint


def test_refresh_settles_manual_daily_pnl(tmp_path, monkeypatch):
    db = tmp_path / "accounts.db"
    monkeypatch.setenv("PROPORACLE_ACCOUNTS_DB", str(db))
    day = "2026-12-19"
    folder = tmp_path / "data" / "box_actuals" / day
    folder.mkdir(parents=True)
    (folder / f"actuals_nba_{day}.csv").write_text(
        "player,prop_type,actual\n"
        "Jrue Holiday,Two Pointers Attempted,7\n"
        "Tre Jones,Pts+Asts,28\n",
        encoding="utf-8",
    )
    user = store.create_user("manual@example.com", "password1")
    legs = [
        {
            "player": "Jrue Holiday",
            "prop_type": "Two Pointers Attempted",
            "line": 4,
            "direction": "OVER",
            "sport": "NBA",
            "pick_type": "Standard",
        },
        {
            "player": "Tre Jones",
            "prop_type": "Pts+Asts",
            "line": 15.5,
            "direction": "OVER",
            "sport": "NBA",
            "pick_type": "Standard",
        },
    ]
    snap = snapshot_from_custom(legs, product="Power", n_correct={"2": 3.0}, stake=20, group_name="MANUAL")
    store.set_placed(
        int(user["id"]),
        day,
        ticket_fingerprint(legs),
        True,
        stake=20,
        snapshot=snap,
    )

    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "refresh_manual_daily_pnl",
        Path(__file__).resolve().parents[1] / "scripts" / "refresh_manual_daily_pnl.py",
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    build_report = mod.build_report
    settle_user = mod.settle_user

    settled = settle_user(int(user["id"]), root=tmp_path)
    assert settled[0]["result"] == "WIN"
    assert settled[0]["net"] == 40.0
    report = build_report(db_path=db)
    daily = report["users"][0]["daily_rows"][0]
    assert daily["date"] == day
    assert daily["wins"] == 1
    assert daily["net_dollars"] == 40.0
    assert daily["pending"] == 0
