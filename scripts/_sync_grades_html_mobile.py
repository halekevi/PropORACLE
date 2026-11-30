#!/usr/bin/env python3
"""Sync mobile/www/grades.html from ui_runner/templates/indexGrades.html (path rewrites)."""
from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parent.parent
src = (_REPO / "ui_runner" / "templates" / "indexGrades.html").read_text(encoding="utf-8")
content = src
NAV_MAP = {
    "/": "index.html",
    "/tickets": "tickets.html",
    "/grades": "grades.html",
    "/income": "income.html",
    "/payout": "payout.html",
    "/payout/log": "payout_log.html",
    "/payout/ladder": "payout_ladder.html",
    "/payout/examples": "payout_examples.html",
}
for route, target in sorted(NAV_MAP.items(), key=lambda kv: -len(kv[0])):
    content = re.sub(
        rf'href\s*=\s*(["\'])\s*{re.escape(route)}((?:\?[^"\']*)?)\s*\1',
        lambda m, t=target: f'href="{t}{m.group(2)}"',
        content,
        flags=re.IGNORECASE,
    )
content = content.replace(
    "const REPORT_URL_TEMPLATE = '/grades/slate_eval_{date}.html';",
    "const REPORT_URL_TEMPLATE = 'slate_eval_{date}.html';",
)
content = content.replace(
    "const TICKET_EVAL_URL_TEMPLATE = '/grades/ticket_eval_{date}.html';",
    "const TICKET_EVAL_URL_TEMPLATE = 'ticket_eval_{date}.html';",
)
content = content.replace(
    "fetch('/api/grades/report_dates', { cache: 'no-store' })",
    "fetch('grades_report_dates.json', { cache: 'no-store' })",
)
# Ensure offline keep-fade fetch works even without the full mobile bootstrap shim.
content = content.replace(
    "const urls = ['/api/grades/keep-fade', '/grades_keep_fade_latest.json', 'grades_keep_fade_latest.json'];",
    "const urls = ['grades_keep_fade_latest.json', '/api/grades/keep-fade', '/grades_keep_fade_latest.json'];",
)
out = _REPO / "mobile" / "www" / "grades.html"
out.write_text(content, encoding="utf-8")
print(f"Wrote {out} ({len(content):,} chars)")
print("injectGradesKeepFadeLedger:", "injectGradesKeepFadeLedger" in content)
print("grades-kf-ledger css:", "grades-kf-ledger" in content)
