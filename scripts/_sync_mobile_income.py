#!/usr/bin/env python3
"""Sync mobile/www/income.html from dashboard_income.html for offline bundle."""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "ui_runner" / "templates" / "dashboard_income.html"
DST = ROOT / "mobile" / "www" / "income.html"
OLD = DST
GRADES = ROOT / "mobile" / "www" / "grades.html"

src = SRC.read_text(encoding="utf-8")
old = OLD.read_text(encoding="utf-8") if OLD.exists() else ""
if '<nav class="snav' not in old and GRADES.exists():
    old = GRADES.read_text(encoding="utf-8")

nav_m = re.search(
    r'(<nav class="snav[\s\S]*?</nav>\s*(?:<div class="mobile-menu"[\s\S]*?</div>)?)',
    old,
)
bnav_m = re.search(r'(<nav class="mobile-bottom-nav"[\s\S]*?</nav>)', old)
nav = nav_m.group(1) if nav_m else ""
bnav = bnav_m.group(1) if bnav_m else ""
if nav:
    nav = re.sub(r'(href="income\.html" class=")[^"]*(")', r"\1active\2", nav)

content = src
content = re.sub(r"\{\%\s*set nav_active = 'income'\s*\%\}", "", content)
content = re.sub(r"\{\%\s*include\s+'_site_nav.html'\s*\%\}", nav, content)
content = content.replace('href="/static/', 'href="static/')
content = content.replace('src="/static/', 'src="static/')
content = content.replace(
    "fetch('/income/health')",
    "Promise.resolve({ ok: true, json: async () => ({ status: 'ok' }) })",
)
content = re.sub(r"\{\{.*?\}\}", "", content, flags=re.DOTALL)
content = re.sub(r"\{%.*?%\}", "", content, flags=re.DOTALL)
content = re.sub(r"\{#.*?#\}", "", content, flags=re.DOTALL)
content = re.sub(
    r'(<script id="income-daily-data" type="application/json">)[\s\S]*?(</script>)',
    r"\1[]\2",
    content,
)
views_path = ROOT / "data" / "income_ticket_views.json"
if not views_path.is_file():
    views_path = ROOT / "ui_runner" / "templates" / "income_ticket_views.json"
views_text = "{}"
if views_path.is_file():
    views_text = views_path.read_text(encoding="utf-8").strip() or "{}"
content = re.sub(
    r'(<script id="income-ticket-views" type="application/json">)[\s\S]*?(</script>)',
    lambda m: m.group(1) + views_text + m.group(2),
    content,
)
summary_path = ROOT / "data" / "income_summary.json"
if not summary_path.is_file():
    summary_path = ROOT / "ui_runner" / "templates" / "income_summary.json"
summary_text = "null"
if summary_path.is_file():
    summary_text = summary_path.read_text(encoding="utf-8").strip() or "null"
content = re.sub(
    r'(<script id="income-summary-data" type="application/json">)[\s\S]*?(</script>)',
    lambda m: m.group(1) + summary_text + m.group(2),
    content,
)
if bnav and "mobile-bottom-nav" not in content:
    content = content.replace("</body>", bnav + "\n</body>")

bootstrap = r"""
  <script>
    (function () {
      const HISTORY_URL = 'data/grade_history.json?v=20261221pnl';
      fetch(HISTORY_URL, { cache: 'no-store' })
        .then((r) => (r.ok ? r.json() : []))
        .catch(() => [])
        .then((raw) => {
          const rows = Array.isArray(raw) ? raw : (raw && Array.isArray(raw.runs) ? raw.runs : []);
          const daily = rows.map((r) => {
            const tickets = Number(r.n_tickets ?? r.tickets ?? 0);
            const wins = Number(r.wins ?? 0);
            const guarantees = Number(r.guarantees ?? 0);
            const losses = Number(r.losses ?? 0);
            const decided = Math.max(0, Number(r.decided ?? (wins + losses)));
            const paid = Math.max(0, Number(r.paid ?? (wins + guarantees)));
            const net = (r.net_dollars != null)
              ? Number(r.net_dollars)
              : (r.net_per_10 != null ? tickets * Number(r.net_per_10) : 0);
            const roi = Number(r.roi_pct ?? ((tickets > 0) ? (net / (tickets * 10) * 100) : 0));
            return {
              date: String(r.date || ''),
              track: String(r.track || r.source || 'graded_main'),
              tickets, wins, guarantees, losses, decided, paid,
              void_loss_ct: Number(r.void_loss_ct || 0),
              net_dollars: net,
              roi_pct: roi,
            };
          }).filter((r) => /^\d{4}-\d{2}-\d{2}$/.test(r.date));
          const boot = () => {
            if (typeof window.__proporacleIncomeBoot === 'function') {
              window.__proporacleIncomeBoot(daily);
              return true;
            }
            return false;
          };
          if (!boot()) {
            let tries = 0;
            const t = setInterval(() => {
              if (boot() || ++tries > 80) clearInterval(t);
            }, 50);
          }
        });
    })();
  </script>
"""
content = content.replace("</body>", bootstrap + "\n</body>")
DST.write_text(content, encoding="utf-8")
print(f"Wrote {DST} ({len(content)} bytes)")
