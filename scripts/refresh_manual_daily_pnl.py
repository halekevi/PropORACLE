#!/usr/bin/env python3
"""Re-settle Manual slips and print Daily P&L.

Income Manual is not a stored total. This rebuilds box actuals, grades every
manual slip from the latest actuals, and writes the daily rows.

  py -3.14 scripts/refresh_manual_daily_pnl.py
  py -3.14 scripts/refresh_manual_daily_pnl.py --days 14
  py -3.14 scripts/refresh_manual_daily_pnl.py --skip-actuals
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

sys.path.insert(0, str(ROOT / "scripts"))
from build_box_actuals import write_day  # noqa: E402
from ui_runner import account_store as store  # noqa: E402
from ui_runner.placed_pnl import settle_snapshot  # noqa: E402
from ui_runner.routes.account import _manual_income_daily_rows  # noqa: E402

REPORT = ROOT / "data" / "reports" / "manual_daily_pnl_latest.json"


def _is_manual(snap: dict[str, Any] | None) -> bool:
    name = str((snap or {}).get("group_name") or "").strip().upper()
    return name.startswith("MANUAL") or name.startswith("MY SLIP")


def refresh_actuals(start: str, end: str) -> int:
    written = 0
    cur = date.fromisoformat(start)
    last = date.fromisoformat(end)
    while cur <= last:
        written += write_day(cur.isoformat(), root=ROOT)
        cur += timedelta(days=1)
    return written


def settle_user(user_id: int, *, root: Path = ROOT) -> list[dict[str, Any]]:
    user = store.get_user(user_id) or {}
    settled: list[dict[str, Any]] = []
    for row in store.list_placed_rows(user_id, limit=500):
        snap = row.get("snapshot") if isinstance(row.get("snapshot"), dict) else None
        if not _is_manual(snap):
            continue
        settled.append(
            settle_snapshot(
                snap,
                fingerprint=str(row.get("fingerprint") or ""),
                slate_date=str(row.get("slate_date") or "")[:10],
                stake=row.get("stake") if row.get("stake") is not None else user.get("default_stake"),
                root=root,
            )
        )
    return settled


def build_report(*, db_path: Path) -> dict[str, Any]:
    users: list[dict[str, Any]] = []
    if db_path.is_file():
        for user_id in store.list_user_ids():
            settled = settle_user(user_id)
            daily = _manual_income_daily_rows(settled)
            pending = [
                {
                    "date": row.get("slate_date"),
                    "label": row.get("label"),
                    "legs": row.get("legs"),
                }
                for row in settled
                if str(row.get("status") or "").lower() == "pending"
                or str(row.get("result") or "").upper() == "PENDING"
            ]
            users.append(
                {
                    "user_id": user_id,
                    "tickets": len(settled),
                    "pending": len(pending),
                    "daily_rows": daily,
                    "pending_slips": pending,
                }
            )
    return {
        "built_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "accounts_db": str(db_path),
        "accounts_db_present": db_path.is_file(),
        "users": users,
    }


def _print_report(report: dict[str, Any]) -> None:
    if not report.get("accounts_db_present"):
        print(f"[manual-pnl] accounts db missing at {report.get('accounts_db')}")
        print("[manual-pnl] live /income still re-settles Manual Daily P&L on page load")
        return
    users = report.get("users") or []
    if not users:
        print("[manual-pnl] no accounts")
        return
    for user in users:
        print(
            f"[manual-pnl] user {user.get('user_id')} "
            f"tickets={user.get('tickets')} pending={user.get('pending')}"
        )
        for row in user.get("daily_rows") or []:
            print(
                "  {date}  tickets {tickets}  W{wins}-L{losses}  "
                "pending {pending}  staked ${staked:.2f}  net ${net_dollars:.2f}".format(
                    date=row.get("date"),
                    tickets=int(row.get("tickets") or 0),
                    wins=int(row.get("wins") or 0),
                    losses=int(row.get("losses") or 0),
                    pending=int(row.get("pending") or 0),
                    staked=float(row.get("staked") or 0),
                    net_dollars=float(row.get("net_dollars") or 0),
                )
            )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--start", default="")
    parser.add_argument("--end", default="")
    parser.add_argument("--skip-actuals", action="store_true")
    args = parser.parse_args()
    end = args.end or date.today().isoformat()
    start = args.start or (date.fromisoformat(end) - timedelta(days=max(args.days, 1) - 1)).isoformat()
    if not args.skip_actuals:
        n = refresh_actuals(start, end)
        print(f"[manual-pnl] box actuals {start} .. {end}: {n} files")
    report = build_report(db_path=store.accounts_db_path())
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    _print_report(report)
    print(f"[manual-pnl] wrote {REPORT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
