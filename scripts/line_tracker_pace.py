#!/usr/bin/env python3
"""One paced line-tracker tick.

/leagues every 15 minutes, shifted by 1–2 minutes, from 3 PM to 2 AM.
A failed /leagues tick does not fetch any board. One league board per later tick.
Any 401, 403, 429, or DataDome page writes the cooldown stamp before exit.
The next tick checks that stamp first and makes 0 PrizePicks calls.

  py -3.14 scripts/line_tracker_pace.py --dry-run
  py -3.14 scripts/line_tracker_pace.py --once
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from proporacle.data.prop_line_tracker import record_board  # noqa: E402
from utils.line_tracker_pace import (  # noqa: E402
    DROP_CLOCK_PATH,
    LIVE_ROOT,
    LIVE_STAMP,
    STATE_PATH,
    TICK_LOG_PATH,
    apply_board,
    apply_leagues,
    block_reason,
    board_date_counts,
    chrome_busy_reason,
    tomorrow_matchups,
    load_state,
    plan_tick,
    refresh_lock_reason,
    requests_this_hour,
    save_state,
    today_slate,
    tomorrow_slate,
    tracker_pulls,
)
from utils.pp_promo import extract_promo_fields  # noqa: E402
from utils.prizepicks_cdp import (  # noqa: E402
    cdp_board_ready,
    connect_over_cdp,
    datadome_cooldown_active,
    fetch_league_projection_counts_inpage,
    fetch_projections_inpage,
    last_http_detail,
    mark_datadome_cooldown,
    page_looks_datadome_blocked,
    pick_cdp_warmed_page,
    sanitize_http_snippet,
)

ET = ZoneInfo("America/New_York")
CDP = "http://127.0.0.1:9222"


def _command_lines() -> list[str]:
    import os

    try:
        raw = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process | ForEach-Object { \"$($_.ProcessId)`t$($_.CommandLine)\" }",
            ],
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    mine = {str(os.getpid()), str(os.getppid())}
    lines = []
    for line in raw.splitlines():
        pid, _, cmd = line.partition("\t")
        if pid.strip() in mine:
            continue
        if cmd.strip():
            lines.append(cmd.strip())
    return lines


PACE_LOCK = ROOT / "data" / "cache" / "refresh.lock"


def _busy() -> str:
    lock_text = ""
    for path in (PACE_LOCK, LIVE_ROOT / "data" / "cache" / "refresh.lock"):
        lock_text = refresh_lock_reason(path)
        if lock_text:
            break
    return chrome_busy_reason(lock_text=lock_text, command_lines=_command_lines())


def _hold_pace_lock() -> None:
    """Keep this PID on refresh.lock so the next 3-minute tick skips a long board pull."""
    PACE_LOCK.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(ET).isoformat(timespec="seconds")
    PACE_LOCK.write_text(f"line_tracker_pace | PID {os_getpid()} | {stamp}", encoding="utf-8")


def os_getpid() -> int:
    import os

    return os.getpid()


def _release_pace_lock() -> None:
    if not PACE_LOCK.is_file():
        return
    try:
        text = PACE_LOCK.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return
    if f"PID {os_getpid()}" not in text:
        return
    try:
        PACE_LOCK.unlink()
    except OSError:
        pass


def shared_cooldown() -> tuple[bool, int]:
    active, left = datadome_cooldown_active()
    if active:
        return True, left
    if not LIVE_STAMP.is_file():
        return False, 0
    try:
        until = float(LIVE_STAMP.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False, 0
    left = int(until - time.time())
    return (left > 0), max(0, left)


def write_block_stamp() -> None:
    """Write the worktree stamp, then copy those exact bytes to the main_cp stamp."""
    mark_datadome_cooldown(minutes=240)
    src = ROOT / "data" / "cache" / "pp_datadome_cooldown.stamp"
    try:
        LIVE_STAMP.parent.mkdir(parents=True, exist_ok=True)
        LIVE_STAMP.write_bytes(src.read_bytes())
    except OSError:
        pass


def _et_date(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text[:10] if len(text) >= 10 and text[4] == "-" else ""
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ET)
    return parsed.astimezone(ET).date().isoformat()


def records_from_board(family: str, data: list, included: list) -> list[dict]:
    people: dict[tuple[str, str], dict] = {}
    for item in included or []:
        if not isinstance(item, dict):
            continue
        people[(str(item.get("type") or ""), str(item.get("id") or ""))] = item.get("attributes") or {}
    out: list[dict] = []
    for item in data or []:
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
        rel = item.get("relationships") if isinstance(item.get("relationships"), dict) else {}
        player_rel = (rel.get("new_player") or rel.get("player") or {}).get("data") or {}
        player_attrs = people.get((str(player_rel.get("type") or ""), str(player_rel.get("id") or "")), {})
        game_rel = (rel.get("new_game") or rel.get("game") or {}).get("data") or {}
        game_id = str(game_rel.get("id") or "")
        game_attrs = people.get((str(game_rel.get("type") or ""), game_id), {})
        player = str(
            player_attrs.get("name")
            or player_attrs.get("display_name")
            or attrs.get("name")
            or ""
        ).strip()
        prop = str(attrs.get("stat_type") or attrs.get("projection_type") or "").strip()
        promo = extract_promo_fields(attrs)
        line = promo.get("line")
        pick = str(promo.get("pick_type") or "")
        day = _et_date(game_attrs.get("start_time") or attrs.get("start_time") or attrs.get("board_time"))
        if not player or not prop or line is None or not day:
            continue
        out.append(
            {
                "sport": family,
                "player": player,
                "prop": prop,
                "pick_type": pick,
                "line": line,
                "pp_original_line": promo.get("original_line"),
                "game_date": day,
                "game_id": game_id,
                "home_team": str(game_attrs.get("home_team") or ""),
                "away_team": str(game_attrs.get("away_team") or ""),
                "projection_id": str(item.get("id") or ""),
                "start_time": str(game_attrs.get("start_time") or attrs.get("start_time") or ""),
            }
        )
    return out


def _with_page(fn):
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = connect_over_cdp(p, CDP, timeout_ms=8_000)
        if not browser.contexts:
            raise RuntimeError("CDP browser has no context")
        page = pick_cdp_warmed_page(browser.contexts[0])
        if page is None or not cdp_board_ready(page):
            raise RuntimeError("No warmed PrizePicks tab on CDP")
        if page_looks_datadome_blocked(page):
            write_block_stamp()
            raise RuntimeError("datadome_page")
        return fn(page)


def _do_leagues() -> tuple[bool, dict[str, int], str, int, str]:
    def read(page):
        counts = fetch_league_projection_counts_inpage(page)
        detail = last_http_detail()
        status = int(detail.get("status") or 0)
        snippet = sanitize_http_snippet(detail.get("body_snippet") or "")
        cooling, left = datadome_cooldown_active()
        if cooling or status in (401, 403, 429):
            return False, {}, f"HTTP {status or 403}", status or 403, snippet
        if not counts or not any(int(n or 0) > 0 for n in counts.values()):
            return False, {}, "leagues_failed", status, snippet
        return True, {str(k): int(v) for k, v in counts.items()}, "", status or 200, ""

    try:
        return _with_page(read)
    except Exception as exc:
        snippet = sanitize_http_snippet(str(exc))
        reason = block_reason(error=str(exc), page_blocked="datadome" in str(exc).lower())
        if reason:
            write_block_stamp()
        return False, {}, f"leagues_failed: {exc}", 0, snippet


def _do_board(unit: dict, mode: str, checked_at: str, request_budget: int | None = None) -> tuple[int, str, int, list[dict], str]:
    _ = mode
    def read(page):
        data, included, status, _url = fetch_projections_inpage(
            page,
            unit["league_id"],
            max_pages=80,
            request_budget=request_budget,
        )
        detail = last_http_detail()
        snippet = sanitize_http_snippet(detail.get("body_snippet") or "")
        if status in (401, 403, 429):
            write_block_stamp()
            return 0, f"HTTP {status}", int(status), [], snippet
        if bool(detail.get("truncated")):
            return 0, "board_truncated", int(status or 0), [], snippet
        if status and status != 200 and not data:
            return 0, f"HTTP {status}", int(status), [], snippet
        rows = records_from_board(unit["family"], data, included)
        if rows:
            record_board(rows, unit["family"], fetched_at=checked_at)
        return len(rows), "", int(status or 0), rows, ""

    try:
        return _with_page(read)
    except Exception as exc:
        snippet = sanitize_http_snippet(str(exc))
        reason = block_reason(error=str(exc))
        if reason:
            write_block_stamp()
        return 0, str(exc), 0, [], snippet


def _log_tick(plan: dict) -> None:
    TICK_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with TICK_LOG_PATH.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(plan) + "\n")


def run_tick(
    *,
    now: datetime | None = None,
    dry_run: bool = False,
    once: bool = True,
    leagues_fetch=None,
    board_fetch=None,
    busy_reason: str | None = None,
    state_path: Path | None = None,
    drop_clock: Path | None = None,
    tick_log: Path | None = None,
) -> tuple[int, dict]:
    now = now or datetime.now(ET)
    state_path = state_path or STATE_PATH
    drop_clock = DROP_CLOCK_PATH if drop_clock is None else drop_clock
    cooling, left = shared_cooldown()
    state = load_state(state_path)
    units = tracker_pulls()
    plan = plan_tick(
        now=now,
        state=state,
        units=units,
        cooldown_active=cooling,
        chrome_busy=False,
    )
    plan["cooldown_seconds_left"] = left
    plan["prizepicks_calls"] = 0
    plan["checked_at"] = now.isoformat(timespec="seconds")
    if cooling:
        plan["action"] = "skip"
        plan["reason"] = "datadome_cooldown"
        plan["live_http"] = False
        if tick_log is not None or not dry_run:
            _write_tick(tick_log, plan)
        return 0, plan

    busy = _busy() if busy_reason is None else busy_reason
    plan = plan_tick(
        now=now,
        state=state,
        units=units,
        cooldown_active=False,
        chrome_busy=bool(busy),
    )
    plan["cooldown_seconds_left"] = left
    plan["busy"] = busy
    plan["prizepicks_calls"] = 0
    plan["checked_at"] = now.isoformat(timespec="seconds")
    plan["pull_units"] = [u["key"] for u in units]
    if dry_run or not once:
        plan["live_http"] = False
        return 0, plan

    plan["live_http"] = True
    hold_lock = plan["action"] in {"leagues", "board"} and (
        (plan["action"] == "leagues" and leagues_fetch is None)
        or (plan["action"] == "board" and board_fetch is None)
    )
    if hold_lock:
        _hold_pace_lock()
    try:
        return _run_live_action(plan, state, units, now, state_path, drop_clock, tick_log, leagues_fetch, board_fetch)
    finally:
        if hold_lock:
            _release_pace_lock()


def _run_live_action(plan, state, units, now, state_path, drop_clock, tick_log, leagues_fetch, board_fetch):
    if plan["action"] == "leagues":
        fetch = leagues_fetch or _do_leagues
        plan["prizepicks_calls"] = 1
        fetched = fetch()
        ok, counts, err, status = fetched[:4]
        snippet = sanitize_http_snippet(fetched[4] if len(fetched) > 4 else "")
        plan["http_status"] = status
        if status and status != 200:
            plan["body_snippet"] = snippet
            print(f"[pace] leagues HTTP {status} body={snippet}")
        if block_reason(status=status, error=err) or shared_cooldown()[0]:
            write_block_stamp()
            apply_leagues(state, now=now, counts=None, ok=False, drop_clock=None, units=units)
            save_state(state_path, state)
            plan["leagues_ok"] = False
            plan["error"] = err or block_reason(status=status, error=err)
            plan["body_snippet"] = snippet
            plan["blocked"] = True
            _write_tick(tick_log, plan)
            return 1, plan
        apply_leagues(state, now=now, counts=counts, ok=ok, drop_clock=drop_clock, units=units)
        save_state(state_path, state)
        plan["leagues_ok"] = ok
        plan["league_count_n"] = len(counts)
        if err:
            plan["error"] = err
            plan["body_snippet"] = snippet
        _write_tick(tick_log, plan)
        return 0, plan
    if plan["action"] == "board":
        unit = next(u for u in units if u["key"] == plan["unit"])
        # Pre-flight already refused a board that would not fit. Do not cap pages mid-pull.
        if board_fetch is None:
            fetched = _do_board(unit, plan["mode"], now.strftime("%Y-%m-%d %H:%M"), request_budget=None)
        else:
            fetched = board_fetch(unit, plan["mode"], now.strftime("%Y-%m-%d %H:%M"))
        page_count = int(last_http_detail().get("request_count") or 0)
        if board_fetch is not None:
            page_count = int(fetched[5]) if len(fetched) > 5 else 1
        plan["prizepicks_calls"] = max(1, page_count)
        rows_n, err, status, rows = fetched[:4]
        snippet = sanitize_http_snippet(fetched[4] if len(fetched) > 4 else "")
        plan["http_status"] = status
        if status and status != 200:
            plan["body_snippet"] = snippet
            print(f"[pace] board HTTP {status} body={snippet}")
        if block_reason(status=status, error=err) or shared_cooldown()[0]:
            write_block_stamp()
            plan["rows"] = 0
            plan["error"] = err or f"HTTP {status}"
            plan["body_snippet"] = snippet
            plan["blocked"] = True
            save_state(state_path, state)
            _write_tick(tick_log, plan)
            return 1, plan
        if err == "board_truncated" or bool(last_http_detail().get("truncated")) or (len(fetched) > 6 and bool(fetched[6])):
            from utils.line_tracker_pace import note_board, note_request

            note_request(state, now, max(1, page_count))
            note_board(state, now, max(1, page_count))
            plan["truncated"] = True
            plan["error"] = "board_truncated"
            plan["page_requests"] = max(1, page_count)
            save_state(state_path, state)
            _write_tick(tick_log, plan)
            return 0, plan
        today_n, tomorrow_n = board_date_counts(
            rows,
            today=today_slate(now),
            tomorrow=tomorrow_slate(now),
        )
        matchups = tomorrow_matchups(rows, tomorrow=tomorrow_slate(now))
        apply_board(
            state,
            now=now,
            unit_key=unit["key"],
            mode=plan["mode"],
            row_count=rows_n,
            today_rows=today_n,
            tomorrow_rows=tomorrow_n,
            unit=unit,
            drop_clock=drop_clock if plan["mode"] == "opening" else None,
            request_count=max(1, page_count),
            tomorrow_matchups=matchups,
        )
        plan["page_requests"] = max(1, page_count)
        save_state(state_path, state)
        plan["rows"] = rows_n
        plan["today_rows"] = today_n
        plan["tomorrow_rows"] = tomorrow_n
        plan["tomorrow_matchups"] = matchups
        if err:
            plan["error"] = err
            plan["body_snippet"] = snippet
        _write_tick(tick_log, plan)
        return 0, plan
    _write_tick(tick_log, plan)
    return 0, plan


def _write_tick(path: Path | None, plan: dict) -> None:
    target = path or TICK_LOG_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(plan) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    code, plan = run_tick(dry_run=bool(args.dry_run), once=bool(args.once))
    print(json.dumps(plan, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
