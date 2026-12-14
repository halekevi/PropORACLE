#!/usr/bin/env python3
"""Hourly paper check: when tomorrow's PrizePicks props first appear.

Also stores each prop's original line and later line moves.
Does not write /tickets and does not change scheduled tasks.

  py -3.14 scripts/watch_tomorrow_props.py
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from proporacle.data.prop_line_tracker import record_board, seed_watch_snapshot  # noqa: E402
from utils.pp_leagues import LEAGUES, sport_for  # noqa: E402
from utils.pp_promo import extract_promo_fields  # noqa: E402
from utils.prizepicks_cdp import (  # noqa: E402
    cdp_board_ready,
    connect_over_cdp,
    datadome_cooldown_active,
    fetch_league_projection_counts_inpage,
    fetch_projections_inpage,
    pick_cdp_warmed_page,
)

ET = ZoneInfo("America/New_York")
OUT = ROOT / "data" / "reports" / "tomorrow_props_watch.jsonl"
STATE = ROOT / "data" / "reports" / "tomorrow_props_first_seen.json"
ORIGINALS = ROOT / "data" / "reports" / "pp_line_originals.json"
SNAPSHOT = ROOT / "data" / "reports" / "pp_line_snapshot.json"
MOVES = ROOT / "data" / "reports" / "pp_line_moves.jsonl"
LOCK = ROOT / "data" / "cache" / "refresh.lock"
PARTIAL_FLOOR = 0.50

# Pipeline boards. Soccer and golf are rolled up from their league ids.
WATCH = (
    "NBA",
    "NBA1H",
    "NBA1Q",
    "NHL",
    "NHL1P",
    "CBB",
    "WCBB",
    "CFB",
    "NFL",
    "NFL1H",
    "NFL1Q",
    "SOCCER",
    "TENNIS",
    "GOLF",
    "MLB",
    "WNBA",
)
SOCCER_IDS = {
    row.league_id
    for row in LEAGUES
    if row.sport.startswith(("SOCCER", "EPL", "MLS", "UCL", "LALIGA", "BUNDESLIGA", "SERIEA", "LIGUE1", "LIGAMX"))
    and "1H" not in row.sport
    and "2H" not in row.sport
}
GOLF_IDS = {row.league_id for row in LEAGUES if row.sport in {"GOLF", "EUROGOLF", "LPGA", "LIVGOLF"}}


def _et_date(raw: object) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ET)
        return dt.astimezone(ET).date().isoformat()
    except ValueError:
        return text[:10]


def _family(sport: str) -> str:
    s = str(sport or "").upper()
    if s.startswith(("SOCCER", "EPL", "MLS", "UCL", "LALIGA", "BUNDESLIGA", "SERIEA", "LIGUE1", "LIGAMX")):
        return "SOCCER"
    if s in {"GOLF", "EUROGOLF", "LPGA", "LIVGOLF"}:
        return "GOLF"
    return s


def _lock_held() -> str:
    if not LOCK.is_file():
        return ""
    try:
        return LOCK.read_text(encoding="utf-8", errors="replace")[:160]
    except OSError:
        return "refresh.lock present"


def _load_json(path: Path) -> dict:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def _load_state() -> dict:
    return _load_json(STATE)


def _pick(raw: object) -> str:
    text = str(raw or "").strip().lower()
    if "dem" in text:
        return "Demon"
    if "gob" in text:
        return "Goblin"
    if "std" in text or text == "standard":
        return "Standard"
    if "disc" in text:
        return "Discount"
    return str(raw or "").strip()


def _line(raw: object) -> float | None:
    try:
        if raw is None or str(raw).strip() == "":
            return None
        return float(raw)
    except (TypeError, ValueError):
        return None


def _ladder_key(rec: dict) -> str:
    return "|".join(
        [
            str(rec.get("sport") or ""),
            str(rec.get("game_date") or ""),
            str(rec.get("player") or "").strip().lower(),
            str(rec.get("prop") or "").strip().lower(),
            str(rec.get("pick_type") or ""),
            str(rec.get("game_id") or ""),
        ]
    )


def _prop_key(rec: dict) -> str:
    # One PrizePicks projection id is one Goblin/Demon/Standard rung.
    # PrizePicks reissues ids, so a missing id falls back to the rung line.
    pid = str(rec.get("projection_id") or "").strip()
    if pid:
        return f"{rec.get('sport') or ''}|{pid}"
    line = rec.get("line")
    line_txt = "" if line is None else f"{float(line):.4f}"
    return f"{_ladder_key(rec)}|{line_txt}"


def _records(family: str, data: list, included: list) -> list[dict]:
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
        line = _line(promo.get("line"))
        pick = str(promo.get("pick_type") or "") or _pick(attrs.get("odds_type") or attrs.get("pick_type"))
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
                "pp_original_line": _line(promo.get("original_line")),
                "game_date": day,
                "game_id": game_id,
                "home_team": str(game_attrs.get("home_team") or ""),
                "away_team": str(game_attrs.get("away_team") or ""),
                "projection_id": str(item.get("id") or ""),
                "start_time": str(game_attrs.get("start_time") or attrs.get("start_time") or ""),
            }
        )
    return out


def _snap_row(rec: dict) -> dict:
    return {
        "sport": rec["sport"],
        "player": rec["player"],
        "prop": rec["prop"],
        "pick_type": rec["pick_type"],
        "line": rec["line"],
        "pp_original_line": rec.get("pp_original_line"),
        "game_date": rec["game_date"],
        "game_id": rec["game_id"],
        "projection_id": rec["projection_id"],
    }


def _move_row(rec: dict, saved: dict, prev_line: object, checked_at: str) -> dict:
    return {
        "sport": rec["sport"],
        "game_date": rec["game_date"],
        "player": rec["player"],
        "prop": rec["prop"],
        "pick_type": rec["pick_type"],
        "original_line": saved.get("original_line"),
        "prev_line": prev_line,
        "new_line": rec["line"],
        "first_seen_et": saved.get("first_seen_et"),
        "checked_at_et": checked_at,
        "projection_id": rec.get("projection_id"),
    }


def _remember_original(originals: dict, key: str, rec: dict, checked_at: str) -> tuple[dict, bool]:
    saved = originals.get(key) if isinstance(originals.get(key), dict) else None
    if saved:
        return saved, False
    saved = {
        "sport": rec["sport"],
        "player": rec["player"],
        "prop": rec["prop"],
        "pick_type": rec["pick_type"],
        "game_date": rec["game_date"],
        "game_id": rec["game_id"],
        "original_line": rec["line"],
        "pp_original_line": rec.get("pp_original_line"),
        "first_seen_et": checked_at,
        "projection_id": rec["projection_id"],
    }
    originals[key] = saved
    return saved, True


def _record_lines(checked_at: str, by_sport: dict[str, list[dict]], errors: dict[str, str]) -> dict:
    originals = _load_json(ORIGINALS)
    previous = _load_json(SNAPSHOT)
    prev_sports = previous.get("sports") if isinstance(previous.get("sports"), dict) else {}
    next_sports: dict[str, dict] = dict(prev_sports)
    moves: list[dict] = []
    appeared: list[dict] = []
    disappeared: list[dict] = []
    new_originals = 0
    skipped: list[str] = []

    for sport, rows in by_sport.items():
        if errors.get(sport):
            skipped.append(sport)
            continue
        current = {_prop_key(rec): rec for rec in rows}
        prev = prev_sports.get(sport) if isinstance(prev_sports.get(sport), dict) else {}
        if prev and len(current) < PARTIAL_FLOOR * len(prev):
            skipped.append(sport)
            continue

        matched_prev: set[str] = set()
        unmatched_curr: list[tuple[str, dict]] = []
        for key, rec in current.items():
            before = prev.get(key) if isinstance(prev.get(key), dict) else None
            if before:
                matched_prev.add(key)
                saved, created = _remember_original(originals, key, rec, checked_at)
                if created:
                    new_originals += 1
                if _line(before.get("line")) != rec["line"]:
                    moves.append(_move_row(rec, saved, before.get("line"), checked_at))
            else:
                unmatched_curr.append((key, rec))

        unmatched_prev = [
            (key, before)
            for key, before in prev.items()
            if key not in matched_prev and isinstance(before, dict)
        ]
        used_prev: set[str] = set()
        used_curr: set[str] = set()

        # Same rung, same line, new projection id: PrizePicks reissued the id.
        prev_by_rung: dict[tuple[str, float | None], list[tuple[str, dict]]] = {}
        for key, before in unmatched_prev:
            prev_by_rung.setdefault((_ladder_key(before), _line(before.get("line"))), []).append((key, before))
        still_curr: list[tuple[str, dict]] = []
        for key, rec in unmatched_curr:
            bucket = prev_by_rung.get((_ladder_key(rec), rec["line"])) or []
            if not bucket:
                still_curr.append((key, rec))
                continue
            old_key, before = bucket.pop(0)
            used_prev.add(old_key)
            used_curr.add(key)
            saved = originals.get(old_key) if isinstance(originals.get(old_key), dict) else None
            if saved:
                originals.pop(old_key, None)
                saved["projection_id"] = rec["projection_id"]
                originals[key] = saved
            else:
                saved, created = _remember_original(originals, key, rec, checked_at)
                if created:
                    new_originals += 1
        unmatched_curr = still_curr
        unmatched_prev = [(key, before) for key, before in unmatched_prev if key not in used_prev]

        # One leftover id on each side of a ladder, and the line moved a little:
        # treat that as the same rung after an id reissue.
        prev_ladders: dict[str, list[tuple[str, dict]]] = {}
        curr_ladders: dict[str, list[tuple[str, dict]]] = {}
        for key, before in unmatched_prev:
            prev_ladders.setdefault(_ladder_key(before), []).append((key, before))
        for key, rec in unmatched_curr:
            curr_ladders.setdefault(_ladder_key(rec), []).append((key, rec))
        still_curr = []
        for key, rec in unmatched_curr:
            ladder = _ladder_key(rec)
            olds = prev_ladders.get(ladder) or []
            news = curr_ladders.get(ladder) or []
            if len(olds) != 1 or len(news) != 1:
                still_curr.append((key, rec))
                continue
            old_key, before = olds[0]
            prev_line = _line(before.get("line"))
            if prev_line is None or abs(prev_line - rec["line"]) > max(2.0, abs(prev_line) * 0.25):
                still_curr.append((key, rec))
                continue
            used_prev.add(old_key)
            used_curr.add(key)
            saved = originals.get(old_key) if isinstance(originals.get(old_key), dict) else None
            if saved:
                originals.pop(old_key, None)
                saved["projection_id"] = rec["projection_id"]
                originals[key] = saved
            else:
                saved, created = _remember_original(originals, key, {**rec, "line": prev_line}, checked_at)
                if created:
                    new_originals += 1
                    saved["first_seen_et"] = checked_at
            if prev_line != rec["line"]:
                moves.append(_move_row(rec, saved, prev_line, checked_at))
        unmatched_curr = [(key, rec) for key, rec in still_curr if key not in used_curr]

        for key, rec in unmatched_curr:
            saved, created = _remember_original(originals, key, rec, checked_at)
            if created:
                new_originals += 1
            if prev:
                appeared.append(
                    {
                        "sport": rec["sport"],
                        "game_date": rec["game_date"],
                        "player": rec["player"],
                        "prop": rec["prop"],
                        "pick_type": rec["pick_type"],
                        "line": rec["line"],
                        "original_line": saved.get("original_line"),
                        "projection_id": rec.get("projection_id"),
                    }
                )
        if prev:
            for key, before in unmatched_prev:
                if key in used_prev:
                    continue
                disappeared.append(
                    {
                        "sport": before.get("sport"),
                        "game_date": before.get("game_date"),
                        "player": before.get("player"),
                        "prop": before.get("prop"),
                        "pick_type": before.get("pick_type"),
                        "line": before.get("line"),
                        "projection_id": before.get("projection_id"),
                    }
                )
        next_sports[sport] = {key: _snap_row(rec) for key, rec in current.items()}

    ORIGINALS.parent.mkdir(parents=True, exist_ok=True)
    ORIGINALS.write_text(json.dumps(originals, indent=2), encoding="utf-8")
    SNAPSHOT.write_text(
        json.dumps({"checked_at_et": checked_at, "sports": next_sports}, indent=2),
        encoding="utf-8",
    )
    summary = {
        "checked_at_et": checked_at,
        "new_originals": new_originals,
        "originals_total": len(originals),
        "moved": len(moves),
        "appeared": len(appeared),
        "disappeared": len(disappeared),
        "skipped_sports": skipped,
        "moves": moves,
        "appeared_props": appeared[:40],
        "disappeared_props": disappeared[:40],
    }
    with MOVES.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(summary) + "\n")
    summary["moves"] = moves[:25]
    return summary


def main() -> int:
    now = datetime.now(ET)
    tomorrow = (now.date() + timedelta(days=1)).isoformat()
    held = _lock_held()
    report: dict = {
        "checked_at_et": now.strftime("%Y-%m-%d %H:%M"),
        "tomorrow": tomorrow,
        "source": "prizepicks_cdp",
        "sports": {},
        "blocker": "",
    }
    if held:
        report["blocker"] = f"refresh.lock held: {held}"
        print(json.dumps(report, indent=2))
        return 0
    cooling, left = datadome_cooldown_active()
    if cooling:
        report["blocker"] = f"DataDome cooldown active ({left}s left)"
        print(json.dumps(report, indent=2))
        return 0
    if SNAPSHOT.is_file():
        seed_watch_snapshot(SNAPSHOT)

    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        try:
            browser = connect_over_cdp(p, "http://127.0.0.1:9222", timeout_ms=8_000)
        except Exception as exc:
            report["blocker"] = f"CDP down: {exc}"
            print(json.dumps(report, indent=2))
            return 1
        if not browser.contexts:
            report["blocker"] = "CDP browser has no context"
            print(json.dumps(report, indent=2))
            return 1
        page = pick_cdp_warmed_page(browser.contexts[0])
        if page is None or not cdp_board_ready(page):
            report["blocker"] = "No warmed PrizePicks tab on CDP"
            print(json.dumps(report, indent=2))
            return 1
        counts = fetch_league_projection_counts_inpage(page)
        cooling, left = datadome_cooldown_active()
        if cooling:
            report["blocker"] = f"HTTP 403 on league counts; cooldown {left}s"
            print(json.dumps(report, indent=2))
            return 1
        if not counts or not any(int(n or 0) > 0 for n in counts.values()):
            report["blocker"] = "league counts failed; no board fetch"
            print(json.dumps(report, indent=2))
            return 1
        by_id = {row.league_id: row.sport for row in LEAGUES}
        fetch_ids: list[str] = []
        for lid, sport in by_id.items():
            family = _family(sport)
            if family not in WATCH:
                continue
            if family == "SOCCER" and lid not in SOCCER_IDS:
                continue
            if family == "GOLF" and lid not in GOLF_IDS:
                continue
            if counts and int(counts.get(lid, 0) or 0) <= 0 and family not in {"SOCCER", "GOLF"}:
                continue
            if counts and family in {"SOCCER", "GOLF"} and int(counts.get(lid, 0) or 0) <= 0:
                continue
            fetch_ids.append(lid)

        buckets: dict[str, dict[str, int]] = {sport: {} for sport in WATCH}
        errors: dict[str, str] = {}
        board_rows: dict[str, list[dict]] = {sport: [] for sport in WATCH}
        for lid in fetch_ids:
            sport = by_id.get(lid) or sport_for(lid) or lid
            family = _family(sport)
            data, included, status, _url = fetch_projections_inpage(page, lid, max_pages=12)
            if status and status != 200 and not data:
                errors[family] = f"HTTP {status}"
                if status in (401, 403, 429):
                    report["blocker"] = f"HTTP {status}; further PrizePicks reads stopped"
                    break
                continue
            recs = _records(family, data, included)
            board_rows.setdefault(family, []).extend(recs)
            for rec in recs:
                day = rec["game_date"]
                buckets.setdefault(family, {})
                buckets[family][day] = buckets[family].get(day, 0) + 1

    state = _load_state()
    day_state = state.get(tomorrow) if isinstance(state.get(tomorrow), dict) else {}
    newly: list[str] = []
    for sport in WATCH:
        dates = buckets.get(sport) or {}
        tomorrow_n = int(dates.get(tomorrow, 0))
        today_n = int(dates.get(now.date().isoformat(), 0))
        first = day_state.get(sport) if isinstance(day_state.get(sport), dict) else {}
        if tomorrow_n > 0 and not first.get("first_seen_et"):
            first = {
                "first_seen_et": report["checked_at_et"],
                "rows": tomorrow_n,
            }
            newly.append(sport)
            day_state[sport] = first
        elif tomorrow_n > 0 and first:
            first["rows"] = tomorrow_n
            first["last_seen_et"] = report["checked_at_et"]
            day_state[sport] = first
        report["sports"][sport] = {
            "tomorrow_rows": tomorrow_n,
            "today_rows": today_n,
            "dates": dates,
            "first_seen_et": (day_state.get(sport) or {}).get("first_seen_et"),
            "error": errors.get(sport, ""),
            "appeared_this_check": sport in newly,
        }
    state[tomorrow] = day_state
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    with OUT.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(report) + "\n")
    report["newly_appeared"] = newly
    report["lines"] = _record_lines(report["checked_at_et"], board_rows, errors)
    tracked: dict[str, dict] = {}
    for sport, rows in board_rows.items():
        if errors.get(sport) or not rows:
            continue
        tracked[sport] = record_board(rows, sport, fetched_at=report["checked_at_et"])
    report["tracker"] = {
        sport: {
            "rows": item.get("rows"),
            "skipped": item.get("skipped"),
            "events": item.get("events"),
        }
        for sport, item in tracked.items()
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
