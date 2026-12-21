from ui_runner.routes.account import _manual_income_daily_rows


def _slip(stake, net, result, day="2026-12-16"):
    return {"slate_date": day, "stake": stake, "net": net, "result": result, "status": result.lower()}


def test_manual_income_rows_use_real_stakes():
    rows = _manual_income_daily_rows(
        [
            _slip(100, 40, "WIN"),
            _slip(20, 40, "WIN"),
            _slip(20, -20, "LOSS"),
            _slip(20, -20, "LOSS"),
            _slip(20, None, "PENDING", day="2026-12-19"),
        ]
    )
    by_day = {r["date"]: r for r in rows}
    day = by_day["2026-12-16"]
    assert day["tickets"] == 4
    assert day["net_dollars"] == 40.0
    assert day["staked"] == 160.0
    assert day["roi_pct"] == 25.0
    pending = by_day["2026-12-19"]
    assert pending["staked"] == 0.0 and pending["net_dollars"] == 0.0
    assert pending["pending"] == 1
    assert pending["wins"] == 0 and pending["losses"] == 0
