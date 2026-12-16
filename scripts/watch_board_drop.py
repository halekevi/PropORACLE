#!/usr/bin/env python3
"""Board-drop watcher: one PrizePicks /leagues read on the warm CDP session.

Logs every watch league's projection count with a timestamp so we can see
when boards first appear (and when they reach ~half of that night's peak)
without a full per-sport fetch.

  py -3.14 scripts/watch_board_drop.py
  py -3.14 scripts/watch_board_drop.py --summary-only --date 2026-12-16
  py -3.14 scripts/watch_board_drop.py --cdp http://127.0.0.1:9222

Does not register scheduled tasks. Skips when refresh.lock is held or
DataDome cooldown is active. Stops after the first 403 (cooldown stamped
+ pp_403_log.jsonl).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.pp_leagues import MULTI_DAY_BOARDS, WATCH_LEAGUES  # noqa: E402
from utils.prizepicks_cdp import (  # noqa: E402
    datadome_cooldown_active,
    league_projection_counts_via_cdp,
    log_pp_403,
    mark_datadome_cooldown,
    refresh_lock_path,
)

ET = ZoneInfo("America/New_York")
LOG_CSV = ROOT / "data" / "reports" / "board_drop_log.csv"
STATE_JSON = ROOT / "data" / "cache" / "board_drop_state.json"
TRIGGERS_JSONL = ROOT / "data" / "reports" / "board_drop_triggers.jsonl"
SUMMARY_DIR = ROOT / "data" / "reports" / "board_drop"
ACTIVE_SPORTS = ROOT / "config" / "active_sports.json"
CSV_FIELDS = [
    "ts_et",
    "ts_utc",
    "league_id",
    "sport",
    "count",
    "status",
    "delta",
    "active_config",
]


def _now_et() -> datetime:
    return datetime.now(ET)


def _load_active_config() -> tuple[set[str], set[str]]:
    """Return (active_keys, inactive_keys) from config/active_sports.json."""
    active: set[str] = set()
    inactive: set[str] = set()
    if not ACTIVE_SPORTS.is_file():
        return active, inactive
    try:
        raw = json.loads(ACTIVE_SPORTS.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return active, inactive
    for row in raw.get("active") or []:
        if isinstance(row, dict) and row.get("key"):
            active.add(str(row["key"]).upper())
    for row in raw.get("inactive") or []:
        if isinstance(row, dict) and row.get("key"):
            inactive.add(str(row["key"]).upper())
    return active, inactive


def _refresh_lock_held() -> tuple[bool, str]:
    path = refresh_lock_path()
    if not path.is_file():
        return False, ""
    try:
        line = path.read_text(encoding="utf-8", errors="replace").splitlines()[:1]
        text = line[0] if line else ""
    except OSError:
        text = ""
    age_min = (datetime.now() - datetime.fromtimestamp(path.stat().st_mtime)).total_seconds() / 60.0
    alive = False
    import re

    m = re.search(r"(\d{2,})", text)
    if m:
        pid = int(m.group(1))
        try:
            if os.name == "nt":
                import ctypes

                k = ctypes.windll.kernel32
                handle = k.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
                if handle:
                    alive = True
                    k.CloseHandle(handle)
            else:
                os.kill(pid, 0)
                alive = True
        except OSError:
            alive = False
    if alive and age_min < 180:
        return True, f"ageMin={int(age_min)} {text[:120]}"
    return False, ""


def _load_state() -> dict[str, Any]:
    if not STATE_JSON.is_file():
        return {"leagues": {}}
    try:
        raw = json.loads(STATE_JSON.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {"leagues": {}}
    except (OSError, json.JSONDecodeError):
        return {"leagues": {}}


def _save_state(state: dict[str, Any]) -> None:
    STATE_JSON.parent.mkdir(parents=True, exist_ok=True)
    STATE_JSON.write_text(json.dumps(state, indent=2), encoding="utf-8")


def _append_csv(rows: list[dict[str, Any]]) -> None:
    LOG_CSV.parent.mkdir(parents=True, exist_ok=True)
    new_file = not LOG_CSV.is_file()
    with LOG_CSV.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        if new_file:
            writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in CSV_FIELDS})


def _append_trigger(rec: dict[str, Any]) -> None:
    TRIGGERS_JSONL.parent.mkdir(parents=True, exist_ok=True)
    with TRIGGERS_JSONL.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _status_for(sport: str, count: int, inactive: set[str], active: set[str]) -> str:
    if count > 0:
        return "present"
    if sport in inactive or (active and sport not in active and sport not in {"NBAP", "NFLP", "NFLSZN", "WORLDCUP", "SOCCER1H"}):
        # Inactive config, or not listed as active → zero is expected.
        if sport in inactive:
            return "inactive"
        # Period boards / secondary boards may be empty even when parent is active.
        return "inactive" if sport.endswith(("1H", "1Q", "1P", "SZN", "P")) or sport in {"EUROGOLF", "NBAP"} else "empty"
    if sport in inactive:
        return "inactive"
    return "empty"


def poll_once(*, cdp: str) -> int:
    held, reason = _refresh_lock_held()
    if held:
        print(f"[board-drop] SKIP refresh.lock held ({reason})")
        return 0
    active_cd, left = datadome_cooldown_active()
    if active_cd:
        print(f"[board-drop] SKIP DataDome cooldown {left}s left")
        return 0

    try:
        counts = league_projection_counts_via_cdp(cdp)
    except Exception as exc:
        print(f"[board-drop] WARN CDP /leagues failed ({type(exc).__name__}: {exc})")
        active_cd, left = datadome_cooldown_active()
        if active_cd:
            try:
                log_pp_403(sport="WATCH", status=403, detail="board_drop_cdp_exception")
            except Exception:
                pass
            print(f"[board-drop] STOP after 403/cooldown ({left}s left)")
            return 124
        return 2
    if not counts:
        # Empty can mean no warm tab OR a silent block — check cooldown stamp.
        active_cd, left = datadome_cooldown_active()
        if active_cd:
            log_pp_403(sport="WATCH", status=403, detail="board_drop_leagues_blocked")
            print(f"[board-drop] STOP after 403/cooldown ({left}s left)")
            return 124
        print("[board-drop] WARN empty /leagues counts (no warm tab or empty body)")
        return 2

    # Detect status codes embedded by fetch path: mark_datadome may already have fired.
    active_cd, left = datadome_cooldown_active()
    if active_cd and left > 230 * 60:  # freshly stamped (~240m)
        log_pp_403(sport="WATCH", status=403, detail="board_drop_leagues_403")
        print("[board-drop] STOP first 403 on /leagues")
        return 124

    now = _now_et()
    ts_et = now.strftime("%Y-%m-%d %H:%M:%S")
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    active, inactive = _load_active_config()
    state = _load_state()
    leagues_state: dict[str, Any] = state.setdefault("leagues", {})
    rows: list[dict[str, Any]] = []
    triggers = 0

    for lid, sport in sorted(WATCH_LEAGUES.items(), key=lambda kv: kv[1]):
        count = int(counts.get(str(lid)) or counts.get(lid) or 0)
        prev = leagues_state.get(str(lid)) or {}
        prev_count = int(prev.get("count") or 0)
        delta = count - prev_count
        status = _status_for(sport, count, inactive, active)
        rows.append(
            {
                "ts_et": ts_et,
                "ts_utc": ts_utc,
                "league_id": str(lid),
                "sport": sport,
                "count": count,
                "status": status,
                "delta": delta,
                "active_config": "active" if sport in active else ("inactive" if sport in inactive else "unlisted"),
            }
        )
        # First appearance or material rise → queue a pull (logged; optional execute).
        first_seen = count > 0 and prev_count <= 0
        material_rise = count > 0 and delta >= max(25, int(0.15 * max(prev_count, 1)))
        if first_seen or material_rise:
            trig = {
                "ts_et": ts_et,
                "league_id": str(lid),
                "sport": sport,
                "count": count,
                "prev_count": prev_count,
                "reason": "first_seen" if first_seen else "count_rise",
                "multi_day_board": sport in MULTI_DAY_BOARDS,
            }
            _append_trigger(trig)
            triggers += 1
            print(
                f"[board-drop] TRIGGER {sport} lid={lid} {prev_count}->{count} "
                f"({trig['reason']})"
            )
        leagues_state[str(lid)] = {
            "sport": sport,
            "count": count,
            "status": status,
            "updated_et": ts_et,
            "first_nonzero_et": prev.get("first_nonzero_et")
            or (ts_et if count > 0 else ""),
            "peak_count": max(int(prev.get("peak_count") or 0), count),
            "peak_et": ts_et
            if count >= int(prev.get("peak_count") or 0)
            else prev.get("peak_et") or "",
        }

    state["last_poll_et"] = ts_et
    state["leagues"] = leagues_state
    _save_state(state)
    _append_csv(rows)
    nonzero = sum(1 for r in rows if int(r["count"]) > 0)
    print(
        f"[board-drop] {ts_et} leagues={len(rows)} nonzero={nonzero} "
        f"triggers={triggers} log={LOG_CSV}"
    )
    return 0


def write_daily_summary(date: str) -> Path:
    """Per league: first count>0 and first time count >= 50% of that day's peak."""
    SUMMARY_DIR.mkdir(parents=True, exist_ok=True)
    out = SUMMARY_DIR / f"board_drop_summary_{date}.json"
    if not LOG_CSV.is_file():
        payload = {"date": date, "leagues": [], "note": "no board_drop_log.csv yet"}
        out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return out

    by_league: dict[str, list[dict[str, str]]] = {}
    with LOG_CSV.open(encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            ts = str(row.get("ts_et") or "")
            if not ts.startswith(date):
                continue
            lid = str(row.get("league_id") or "")
            by_league.setdefault(lid, []).append(row)

    leagues = []
    for lid, rows in sorted(by_league.items(), key=lambda kv: WATCH_LEAGUES.get(kv[0], kv[0])):
        sport = WATCH_LEAGUES.get(lid, rows[0].get("sport") or "")
        counts = [(r.get("ts_et") or "", int(r.get("count") or 0), r.get("status") or "") for r in rows]
        peak = max((c for _, c, _ in counts), default=0)
        first_nonzero = next((ts for ts, c, _ in counts if c > 0), "")
        half = peak / 2.0 if peak else 0.0
        first_half = next((ts for ts, c, _ in counts if half > 0 and c >= half), "")
        last_status = counts[-1][2] if counts else ""
        leagues.append(
            {
                "league_id": lid,
                "sport": sport,
                "samples": len(counts),
                "peak_count": peak,
                "first_nonzero_et": first_nonzero or None,
                "first_half_peak_et": first_half or None,
                "last_status": last_status,
                "multi_day_board": sport in MULTI_DAY_BOARDS,
            }
        )

    payload = {
        "date": date,
        "built_at": _now_et().isoformat(timespec="seconds"),
        "leagues": leagues,
        "log": str(LOG_CSV),
    }
    out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"[board-drop] summary -> {out} leagues={len(leagues)}")
    for row in leagues:
        if row["peak_count"] <= 0 and row["last_status"] == "inactive":
            continue
        print(
            f"  {row['sport']:10} peak={row['peak_count']:5} "
            f"first={row['first_nonzero_et'] or '-':19} "
            f"half={row['first_half_peak_et'] or '-':19} "
            f"status={row['last_status']}"
        )
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cdp", default=os.environ.get("PROPORACLE_CDP_URL", "http://127.0.0.1:9222"))
    ap.add_argument("--summary-only", action="store_true")
    ap.add_argument("--date", default="", help="ET calendar date for summary (default: today ET)")
    ap.add_argument(
        "--also-summary",
        action="store_true",
        help="After a poll, rebuild today's daily summary",
    )
    args = ap.parse_args()
    date = (args.date or _now_et().strftime("%Y-%m-%d"))[:10]
    if args.summary_only:
        write_daily_summary(date)
        return 0
    code = poll_once(cdp=str(args.cdp))
    if args.also_summary or code == 0:
        write_daily_summary(date)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
