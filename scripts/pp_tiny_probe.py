#!/usr/bin/env python3
"""One-shot NBA tiny probe. Refuses to run while the DataDome cooldown is active.

After 11:30:04 PM ET, and only when the stamp is expired, this makes at most two
requests:
  league_id=7&per_page=10&page=1
  the same query plus sort=-start_time

It logs whether tomorrow-dated rows appear on page 1. It is not part of the pace loop.

  py -3.14 scripts/pp_tiny_probe.py
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.prizepicks_cdp import (  # noqa: E402
    cdp_board_ready,
    connect_over_cdp,
    datadome_cooldown_active,
    mark_datadome_cooldown,
    page_looks_datadome_blocked,
    pick_cdp_warmed_page,
    sanitize_http_snippet,
)

ET = ZoneInfo("America/New_York")
CDP = "http://127.0.0.1:9222"
EARLIEST = datetime(2026, 12, 14, 23, 30, 4, tzinfo=ET)
OUT = ROOT / "data" / "ledger" / "prop_tracker" / "tiny_probe.json"
LIVE_STAMP = Path(r"H:\PropORACLE_main_cp\data\cache\pp_datadome_cooldown.stamp")


def _stamp_until(path: Path) -> float:
    if not path.is_file():
        return 0.0
    try:
        return float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return 0.0


def cooldown_blocks(now: datetime | None = None) -> str:
    now = now or datetime.now(ET)
    if now < EARLIEST:
        return "refused: tiny probe waits until 2026-12-14 23:30:04 ET"
    local_stamp = ROOT / "data" / "cache" / "pp_datadome_cooldown.stamp"
    until = max(_stamp_until(local_stamp), _stamp_until(LIVE_STAMP))
    left = int(until - now.timestamp())
    if left > 0:
        return f"refused: cooldown active ({left}s left)"
    active, stamp_left = datadome_cooldown_active()
    if active:
        return f"refused: cooldown active ({stamp_left}s left)"
    return ""


def _page_dates(payload: dict) -> list[str]:
    included = {
        (str(item.get("type") or ""), str(item.get("id") or "")): item.get("attributes") or {}
        for item in payload.get("included") or []
        if isinstance(item, dict)
    }
    days: list[str] = []
    for item in payload.get("data") or []:
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        rel = item.get("relationships") if isinstance(item.get("relationships"), dict) else {}
        game = ((rel.get("new_game") or rel.get("game") or {}).get("data") or {})
        game_attrs = included.get((str(game.get("type") or ""), str(game.get("id") or "")), {})
        raw = str(game_attrs.get("start_time") or attrs.get("start_time") or "")
        if not raw:
            continue
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            days.append(raw[:10])
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=ET)
        days.append(parsed.astimezone(ET).date().isoformat())
    return days


def main() -> int:
    blocked = cooldown_blocks()
    if blocked:
        print(blocked)
        return 2
    from playwright.sync_api import sync_playwright

    tomorrow = "2026-12-15"
    results = []
    with sync_playwright() as p:
        browser = connect_over_cdp(p, CDP, timeout_ms=8_000)
        page = pick_cdp_warmed_page(browser.contexts[0]) if browser.contexts else None
        if page is None or not cdp_board_ready(page):
            print("refused: no warmed PrizePicks tab")
            return 2
        if page_looks_datadome_blocked(page):
            mark_datadome_cooldown(minutes=240)
            print("refused: datadome page")
            return 1
        for sort in ("", "-start_time"):
            raw = page.evaluate(
                """async ({ sort }) => {
                    let url = "https://api.prizepicks.com/projections?league_id=7&per_page=10&page=1&single_stat=true&game_mode=pickem";
                    if (sort) url += "&sort=" + encodeURIComponent(sort);
                    const r = await fetch(url, { credentials: "include", headers: { "accept": "application/json" } });
                    const text = await r.text();
                    let body = null;
                    try { body = JSON.parse(text); } catch (e) { body = null; }
                    return { status: r.status, body, text: text.slice(0, 200), url };
                }""",
                {"sort": sort},
            )
            status = int((raw or {}).get("status") or 0)
            if status in (401, 403, 429):
                mark_datadome_cooldown(minutes=240)
                print(f"HTTP {status} body={sanitize_http_snippet((raw or {}).get('text'))}")
                return 1
            days = _page_dates((raw or {}).get("body") or {})
            results.append({
                "sort": sort or None,
                "status": status,
                "url": (raw or {}).get("url"),
                "rows": len(days),
                "dates": days,
                "tomorrow_on_page_1": tomorrow in days,
            })
    report = {
        "checked_at": datetime.now(ET).isoformat(timespec="seconds"),
        "requests": len(results),
        "sort_puts_tomorrow_on_page_1": bool(results[1]["tomorrow_on_page_1"]) if len(results) > 1 else False,
        "unsorted_tomorrow_on_page_1": bool(results[0]["tomorrow_on_page_1"]) if results else False,
        "results": results,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
