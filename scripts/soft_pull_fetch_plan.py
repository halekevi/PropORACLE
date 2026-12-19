#!/usr/bin/env python3
"""Soft-pull fetch plan: which sports hit PrizePicks this window.

Product cadence (stop at first 403; cooldown is 4 hours, then the next window may fetch):
  9PM  -- Day-ahead seed. Early posters first: NFL, CFB, CBB, NHL, then NBA.
         Soccer and tennis last. Tomorrow's NBA board is often still unposted at 9PM.
  1AM  -- Overnight posters / gaps vs 9PM (NHL, soccer, NBA). NBA1H/NBA1Q wait for 3:45.
         Skip a fresh day-ahead board. Goal: most of the slate on disk before 3:45.
  5AM  -- Fires 3:45. Finish full-game gaps, then period boards last so the site
         has the full morning card before ~5AM. Skip fresh day-ahead boards.
  8AM  -- Additional / moved lines (same refill plan as legacy 945AM). Starts at
         8:00 so the catch-up is ready by 9. Failed/empty/stale only.

Mid-day 1030 / 430 / promo / ladder stay Disabled (lean PP).

Also skips PP when ESPN shows no games that day (fail-open on errors).
CFB never uses the ESPN empty skip (bowl boards span slate+1 and lag ESPN).

Prior-window ESPN radar refill (data/cache/espn_radar_refill_latest.json):
  1AM / 5AM / 8AM force-include sports whose prior report marked radar status=failed
  (ESPN games + empty board). Partial is never auto-refetched from that list.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

_ET = ZoneInfo("America/New_York")
_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

# Sports that may call PrizePicks step1 for each soft-pull window.
_WINDOW_BASE: dict[str, list[str]] = {
    # Order is fetch order. Day-ahead: early posters first, NBA, then soccer/tennis last.
    # Tennis and soccer stay CDP-first on a standalone cascade; they must not run before
    # the other 9PM boards. WCBB stays with the CBB job.
    "9PM": ["NFL", "CFB", "CBB", "WCBB", "NHL", "GOLF", "NBA", "SOCCER", "TENNIS"],
    # 1AM: overnight posters / gaps. NBA1H and NBA1Q wait for 3:45 and 8AM.
    "1AM": ["NHL", "SOCCER", "NBA", "CBB", "CFB", "WCBB", "NFL", "TENNIS"],
    # 5AM (3:45): full-game gaps first, period boards last -- full card before ~5AM.
    "5AM": ["NBA", "NHL", "CBB", "CFB", "WCBB", "SOCCER", "NBA1H", "NBA1Q"],
    # 8AM additional lines (alias 945AM): refill failed/empty/stale only.
    "945AM": [
        "NBA",
        "NHL",
        "CBB",
        "CFB",
        "WCBB",
        "SOCCER",
        "NFL",
        "TENNIS",
        "GOLF",
        "NBA1H",
        "NBA1Q",
    ],
}
_WINDOW_BASE["8AM"] = list(_WINDOW_BASE["945AM"])

# At 5AM, these are day-ahead sports — skip PP when step1 already looks fresh.
_EARLY_FRESH_OK = frozenset({"NBA", "CFB", "NFL", "NHL", "SOCCER", "TENNIS", "CBB"})

# ESPN day-empty → skip PP (CFB excluded: multi-day bowl boards).
_ESPN_EMPTY_SKIP = frozenset({"NBA", "NHL", "NFL", "CBB", "WCBB", "SOCCER", "GOLF"})

_STEP1_CANDIDATES: dict[str, list[str]] = {
    "NBA": ["nba/step1_pp_props_today.csv", "nba/step1_nba_props.csv"],
    "NBA1H": ["nba1h/step1_nba1h_props.csv"],
    "NBA1Q": ["nba1q/step1_nba1q_props.csv"],
    "CBB": ["cbb/step1_cbb.csv", "cbb/step1_pp_props_today.csv"],
    "WCBB": ["wcbb/step1_wcbb.csv", "wcbb/step1_pp_props_today.csv"],
    "CFB": ["cfb/step1_cfb.csv", "cfb/step1_pp_props_today.csv"],
    "NFL": ["nfl/step1_pp_props_today.csv", "nfl/step1_nfl_props.csv"],
    "NHL": ["nhl/step1_nhl_props.csv"],
    "SOCCER": ["soccer/step1_soccer_props.csv"],
    "TENNIS": ["tennis/step1_pp_props_today.csv", "tennis/step1_tennis_props.csv"],
    "GOLF": ["golf/step1_golf_props.csv"],
}


def _norm_window(raw: str) -> str:
    w = (raw or "").strip().upper().replace(" ", "")
    if w in {"9PM", "DAYAHEAD", "DAY-AHEAD"}:
        return "9PM"
    if w in {"1AM", "01AM", "0100", "1:00"}:
        return "1AM"
    if w in {"5AM", "0345", "3:45", "345AM", "AM"}:
        return "5AM"
    # 8AM additional-lines pass uses the same refill plan as legacy 945AM.
    if w in {"945AM", "945", "9:45AM", "REFILL", "8AM", "0800", "8:00", "8:00AM"}:
        return "945AM"
    return w or "5AM"


def _step1_paths(root: Path, slate: str, sport: str) -> list[Path]:
    out = root / "outputs" / slate
    return [out / rel for rel in _STEP1_CANDIDATES.get(sport.upper(), [])]


def _csv_rows(path: Path) -> int:
    if not path.is_file() or path.stat().st_size < 20:
        return 0
    try:
        with path.open(encoding="utf-8", errors="ignore", newline="") as f:
            n = sum(1 for _ in csv.reader(f)) - 1
        return max(0, n)
    except OSError:
        return 0


def _best_step1(root: Path, slate: str, sport: str) -> tuple[Path | None, int]:
    best: Path | None = None
    best_n = 0
    for p in _step1_paths(root, slate, sport):
        n = _csv_rows(p)
        if n > best_n:
            best, best_n = p, n
    return best, best_n


def _read_status(root: Path, slate: str, sport: str) -> dict[str, Any] | None:
    d = root / "outputs" / slate / sport.lower()
    path = d / "step1_fetch_status.json"
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _fresh_from_day_ahead(root: Path, slate: str, sport: str) -> bool:
    """True when day-ahead already left a usable board (skip morning re-pull)."""
    path, n = _best_step1(root, slate, sport)
    if path is None or n <= 0:
        return False
    st = _read_status(root, slate, sport)
    # Prefer explicit ok; also accept a non-empty board whose mtime is from the
    # prior evening / early night (day-ahead), even if a later cooldown retry
    # stamped status=failed without wiping rows.
    try:
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=_ET)
    except OSError:
        mtime = None
    status = str((st or {}).get("status") or "").strip().lower()
    if status == "ok" and n > 0:
        return True
    if mtime is None:
        return n >= 50
    # Day-ahead typically lands 21:00–23:30 ET on slate-1; morning is after 03:00.
    hour = mtime.hour
    if n >= 50 and (hour >= 20 or hour <= 2):
        return True
    if n >= 50 and status in {"", "ok", "no_slate"} and hour < 4:
        return True
    return False


def _espn_game_count(sport: str, slate: str) -> tuple[int | None, str]:
    """Return (count, err). count None => unknown / do not skip."""
    sp = sport.upper()
    try:
        from utils.slate_schedule_gate import (
            load_name_board,
            load_soccer_games,
            load_team_games,
        )
    except Exception as exc:  # noqa: BLE001
        return None, f"import:{exc}"
    try:
        if sp == "SOCCER":
            games, err = load_soccer_games(slate)
            return (len(games), err or "")
        if sp in {"TENNIS", "GOLF"}:
            names, err = load_name_board(sp, slate)
            return (len(names), err or "")
        if sp in {"NBA1H", "NBA1Q"}:
            # Period boards follow the full-game NBA slate.
            games, err = load_team_games("NBA", slate)
            return (len(games), err or "")
        games, err = load_team_games(sp, slate)
        return (len(games), err or "")
    except Exception as exc:  # noqa: BLE001
        return None, f"espn:{exc}"


def _load_radar_refill(root: Path, slate: str) -> tuple[list[str], dict[str, Any] | None]:
    """Prior run's failed-only refill list (same slate). Partial ignored."""
    path = root / "data" / "cache" / "espn_radar_refill_latest.json"
    if not path.is_file():
        return [], None
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return [], None
    if not isinstance(body, dict):
        return [], None
    if str(body.get("slate") or "")[:10] != str(slate)[:10]:
        return [], body
    refill = [
        str(s).upper()
        for s in (body.get("refill") or body.get("failed") or [])
        if str(s).strip()
    ]
    # Dedupe, preserve order.
    return list(dict.fromkeys(refill)), body


def build_plan(
    *,
    window: str,
    slate: str,
    root: Path,
    skip_espn: bool = False,
) -> dict[str, Any]:
    win = _norm_window(window)
    base = list(_WINDOW_BASE.get(win, _WINDOW_BASE["5AM"]))
    fetch: list[str] = []
    skip_window: list[str] = []
    skip_fresh: list[str] = []
    skip_no_game: list[str] = []
    notes: list[str] = []
    radar_refill, radar_body = _load_radar_refill(root, slate)
    radar_force = set(radar_refill) if win in {"1AM", "5AM", "945AM"} else set()
    # 1AM must not pull NBA period boards, even when yesterday's radar marked them failed.
    if win == "1AM":
        radar_force -= {"NBA1H", "NBA1Q"}
        radar_refill = [sp for sp in radar_refill if sp not in {"NBA1H", "NBA1Q"}]

    for sport in base:
        sp = sport.upper()
        force = sp in radar_force
        # 1AM / 5AM: do not re-pull early posters / CFB when day-ahead left rows.
        if (
            win in {"1AM", "5AM"}
            and sp in _EARLY_FRESH_OK
            and not force
            and _fresh_from_day_ahead(root, slate, sp)
        ):
            skip_fresh.append(sp)
            notes.append(f"{sp}: skip_fresh (day-ahead board present)")
            continue
        if win == "945AM" and not force:
            # Refill only empties / failed — mirror late_fetch RefillOnly.
            path, n = _best_step1(root, slate, sp)
            st = _read_status(root, slate, sp)
            status = str((st or {}).get("status") or "").strip().lower()
            blocked = bool((st or {}).get("blocked"))
            if n > 0 and status == "ok" and not blocked:
                skip_fresh.append(sp)
                notes.append(f"{sp}: skip_fresh (945 ok n={n})")
                continue
            if n > 0 and status not in {"failed", "blocked", "no_slate", ""} and not blocked:
                # Non-empty with ambiguous status — still skip if healthy size.
                if n >= 50 and sp in _EARLY_FRESH_OK:
                    skip_fresh.append(sp)
                    notes.append(f"{sp}: skip_fresh (945 non-empty n={n})")
                    continue

        if not skip_espn and sp in _ESPN_EMPTY_SKIP and not force:
            count, err = _espn_game_count(sp, slate)
            if count is not None and count == 0 and not err:
                skip_no_game.append(sp)
                notes.append(f"{sp}: skip_no_game (ESPN empty)")
                continue
            if err:
                notes.append(f"{sp}: espn_fail_open ({err})")

        fetch.append(sp)
        if force:
            notes.append(f"{sp}: radar_refill (prior failed)")

    # Sports radar marked failed may sit outside this window's base list
    # (e.g. NHL after a skipped 9PM → 5AM). Force them onto the fetch allowlist.
    if radar_force:
        for sp in radar_refill:
            if sp not in fetch:
                fetch.append(sp)
                notes.append(f"{sp}: radar_refill_extra (not in window base)")
            # Do not leave a forced sport parked in skip_* lists.
            skip_fresh[:] = [x for x in skip_fresh if x != sp]
            skip_no_game[:] = [x for x in skip_no_game if x != sp]

    # Pipeline = sports that may run step1-8 this window. Fresh day-ahead boards
    # stay off (no PP and no rebuild) until the 8AM additional-lines refill.
    pipeline = list(dict.fromkeys(fetch))
    if win == "9PM":
        # Period boards + WCBB usually post after the full-game NBA card.
        skip_window = ["NBA1H", "NBA1Q", "WCBB"]
    elif win == "1AM":
        # Overnight gaps only. Period boards wait for 3:45 and 8AM.
        skip_window = ["GOLF", "MLB", "WNBA", "NBA1H", "NBA1Q"]
    elif win == "5AM":
        # Full morning card before ~5AM: periods are in the fetch list (last).
        # Keep NFL/tennis/golf off unless radar forces them.
        skip_window = [
            "NFL",
            "TENNIS",
            "GOLF",
            "MLB",
            "WNBA",
        ]
        if radar_force:
            skip_window = [s for s in skip_window if s not in radar_force]
    elif win == "945AM":
        # Rebuild path for fresh boards when step8 is missing (SkipFetch).
        pipeline = list(dict.fromkeys(fetch + skip_fresh))

    return {
        "window": win,
        "slate": slate,
        "fetch": fetch,
        "pipeline": pipeline,
        "skip_fresh": skip_fresh,
        "skip_no_game": skip_no_game,
        "skip_window": skip_window,
        "radar_refill": list(radar_refill),
        "radar_refill_from": (
            str((radar_body or {}).get("from_window") or "") if radar_body else ""
        ),
        "notes": notes,
        # Env payloads for run_pipeline / late_fetch.
        "env": {
            "PROPORACLE_SOFT_PULL_WINDOW": win,
            "PROPORACLE_PP_FETCH_SPORTS": ",".join(fetch),
            "PROPORACLE_PIPELINE_SPORTS": ",".join(pipeline),
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--window", required=True, help="9PM | 1AM | 5AM | 8AM/945AM")
    ap.add_argument("--date", required=True, help="Slate YYYY-MM-DD")
    ap.add_argument("--root", default=str(_REPO))
    ap.add_argument("--skip-espn", action="store_true")
    ap.add_argument("--json-out", default="", help="Optional path to write plan JSON")
    ap.add_argument("--print-env", action="store_true", help="Print KEY=value lines for env")
    args = ap.parse_args()
    root = Path(args.root)
    plan = build_plan(
        window=args.window,
        slate=args.date,
        root=root,
        skip_espn=bool(args.skip_espn),
    )
    if args.json_out:
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    if args.print_env:
        for k, v in plan["env"].items():
            print(f"{k}={v}")
    else:
        print(json.dumps(plan, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
