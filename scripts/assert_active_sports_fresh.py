#!/usr/bin/env python3
"""Freshness gate: publish when enough active sports are FRESH and slips exist.

Mirrors home-page /api/pipeline/status freshness signals:
  - slate_latest.json row counts (PENDING when empty)
  - generated_at / date wall-clock converted to US Eastern calendar day
  - strict game_day props for MLB/WNBA/Soccer/Tennis (+ NBA1H/1Q/NHL/NFL when in season)

"Active / expected" uses pipeline_slate_status.json first, then whether
that sport has a board for the target date:
  - off_season  → skip (not expected; e.g. summer NBA/NHL)
  - no_slate    → skip. Does not count against the gate, even if a leftover
                  step1 file still has rows.
  - complete / failed with a step1 that is empty, or whose dates are all
    other days → skip. The pipeline ran, but this date has no slate
    (Wednesday NBA, or NFL inside the 7-day board window).
  - A period board (nba1h / nba1q) whose parent is no_slate or off_season
    and which has no target-date rows → skip. A failed empty fetch is not
    a slate.
  - complete or failed WITH a target-date board → must be FRESH. A stale or
    missing published slate still fails the gate.
  - missing status for an in-season core sport, and no step1 to prove the
    board was empty → expected (catch a partial publish)

Also expect a sport when step1 has rows on the target date, even if status
is missing. Undated step1 rows still count as a slate. Rows dated only on
other days do not.

Exit codes:
  0  at least 60% of expected sports FRESH and tickets have slips (or none expected)
  1  I/O / usage error
  2  below the 60% fresh bar, or the combined slate has 0 slips
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[1]
ET = ZoneInfo("America/New_York")

# Match run_pipeline.ps1 / proporacle-home.js season gates (summer 2026).
NBA_SEASON_RESUME = "2026-10-01"
NHL_SEASON_RESUME = "2026-09-01"
NFL_SEASON_RESUME = "2026-08-13"  # match run_pipeline.ps1; override via PROPORACLE_NFL_RESUME
WNBA_SEASON_START = "2026-05-01"
WNBA_ALLSTAR_PAUSE_START = "2026-07-19"
WNBA_SEASON_RESUME = "2026-07-28"

# Core summer set always considered for the gate when in season.
# NFL/CFB scaffolding can show failed/no_slate without killing the summer daily.
SUMMER_CORE = ("mlb", "soccer", "tennis", "wnba")
# Added only after season resume dates (not summer scaffolding).
WINTER_CORE = ("nba", "nba1h", "nba1q", "nhl")
# Period slates follow the parent league. A failed empty 1H/1Q fetch is not
# its own slate when the parent board was no_slate or off_season.
PERIOD_PARENT = {
    "nba1h": "nba",
    "nba1q": "nba",
    "wnba1h": "wnba",
    "wnba1q": "wnba",
    "cfb1h": "cfb",
}

# Site SLATE_STRICT_GAME_DAY_SPORTS + tennis.
STRICT_GAME_DAY = frozenset({"nhl", "nfl", "mlb", "nba1h", "nba1q", "soccer", "wnba", "tennis"})

STEP1_CANDIDATES: dict[str, tuple[str, ...]] = {
    "mlb": (
        "outputs/{d}/mlb/step1_mlb_props.csv",
        "Sports/MLB/step1_mlb_props.csv",
    ),
    "soccer": (
        "outputs/{d}/soccer/step1_soccer_props.csv",
        "Sports/Soccer/outputs/step1_soccer_props.csv",
        "Sports/Soccer/step1_soccer_props.csv",
    ),
    "tennis": (
        "outputs/{d}/tennis/step1_tennis_props.csv",
        "Sports/Tennis/outputs/step1_tennis_props.csv",
        "Sports/Tennis/step1_tennis_props.csv",
    ),
    "wnba": (
        "outputs/{d}/wnba/step1_wnba_props.csv",
        "Sports/WNBA/step1_wnba_props.csv",
    ),
    "nba": (
        "outputs/{d}/nba/step1_pp_props_today.csv",
        "Sports/NBA/step1_pp_props_today.csv",
    ),
    "nhl": (
        "outputs/{d}/nhl/step1_nhl_props.csv",
        "Sports/NHL/outputs/step1_nhl_props.csv",
    ),
    "nba1h": (
        "outputs/{d}/nba1h/step1_nba1h_props.csv",
    ),
    "nba1q": (
        "outputs/{d}/nba1q/step1_nba1q_props.csv",
    ),
    "nfl": (
        "outputs/{d}/nfl/step1_pp_props_today.csv",
        "outputs/{d}/nfl/step1_nfl_props.csv",
        "Sports/NFL/outputs/step1_nfl_props.csv",
    ),
}


def _env_ymd(name: str, default: str) -> str:
    import os

    raw = (os.environ.get(name) or "").strip()
    return raw[:10] if len(raw) >= 10 else default


def eastern_today_ymd(now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(ET).date().strftime("%Y-%m-%d")


def ymd_in_eastern(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(ET).date().strftime("%Y-%m-%d")


def parse_pipeline_modified_as_utc(s: str) -> datetime | None:
    """Match proporacle-home.js parsePipelineModifiedAsUtc (UTC wall clock)."""
    import re

    m = re.match(
        r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})",
        (s or "").strip(),
    )
    if not m:
        return None
    return datetime(
        int(m.group(1)),
        int(m.group(2)),
        int(m.group(3)),
        int(m.group(4)),
        int(m.group(5)),
        int(m.group(6)),
        tzinfo=timezone.utc,
    )


def _ymd10(value: Any) -> str | None:
    text = str(value or "").strip()[:10]
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text
    return None


def _load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _csv_has_data_rows(path: Path) -> bool:
    if not path.is_file():
        return False
    try:
        with path.open(newline="", encoding="utf-8-sig") as fh:
            reader = csv.DictReader(fh)
            for _ in reader:
                return True
    except Exception:
        return False
    return False


def step1_has_props(repo: Path, sport: str, run_date: str) -> bool:
    for rel in STEP1_CANDIDATES.get(sport, ()):
        p = repo / rel.format(d=run_date)
        if _csv_has_data_rows(p):
            return True
    return False


def _row_board_ymd(row: dict[str, Any], today: str) -> str | None:
    """Calendar day on a step1 row. start_time covers boards that omit game_date."""
    ymd = row_game_date_et(row, today)
    if ymd:
        return ymd
    import re

    raw = str(row.get("start_time") or row.get("Start Time") or row.get("game_start") or "").strip()
    m = re.match(r"^(\d{4}-\d{2}-\d{2})", raw)
    return m.group(1) if m else None


def step1_board_for_date(repo: Path, sport: str, run_date: str) -> str:
    """How the first existing step1 file relates to run_date.

    missing — no candidate file
    empty   — header only
    target  — at least one row on run_date
    undated — data rows, but no date column (legacy boards still count)
    other   — data rows, and every dated row is a different day
    """
    existing: list[Path] = []
    for rel in STEP1_CANDIDATES.get(sport, ()):
        p = repo / rel.format(d=run_date)
        if p.is_file():
            existing.append(p)
            break
    if not existing:
        return "missing"
    path = existing[0]
    saw_row = False
    saw_date = False
    saw_target = False
    try:
        with path.open(newline="", encoding="utf-8-sig") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                if not isinstance(row, dict):
                    continue
                saw_row = True
                ymd = _row_board_ymd(row, run_date)
                if ymd:
                    saw_date = True
                    if ymd == run_date:
                        saw_target = True
                        break
    except Exception:
        return "missing"
    if not saw_row:
        return "empty"
    if saw_target:
        return "target"
    if not saw_date:
        return "undated"
    return "other"


def in_season_candidates(today: str) -> list[str]:
    """Sports that *could* be active today for the hard gate.

    Summer daily focuses on MLB/Soccer/Tennis/WNBA. NBA/NHL join after resume.
    NFL is only considered when status/fetch says it actually ran (see resolve_expected).
    """
    wnba_pause_start = _env_ymd("WNBA_PAUSE_START", WNBA_ALLSTAR_PAUSE_START)
    wnba_resume = _env_ymd(
        "WNBA_RESUME_DATE",
        _env_ymd("PROPORACLE_WNBA_RESUME", WNBA_SEASON_RESUME),
    )
    nba_resume = _env_ymd("NBA_SEASON_RESUME", NBA_SEASON_RESUME)
    nhl_resume = _env_ymd("NHL_SEASON_RESUME", NHL_SEASON_RESUME)

    out: list[str] = ["mlb", "soccer", "tennis"]
    wnba_off = wnba_pause_start <= today < wnba_resume
    if today >= WNBA_SEASON_START and not wnba_off:
        out.append("wnba")
    if today >= nba_resume:
        out.extend(["nba", "nba1h", "nba1q"])
    if today >= nhl_resume:
        out.append("nhl")
    return out


def load_pipeline_status(repo: Path, run_date: str) -> dict[str, str]:
    path = repo / "outputs" / run_date / "pipeline_slate_status.json"
    payload = _load_json(path)
    sports = payload.get("sports") or {}
    if not isinstance(sports, dict):
        return {}
    return {str(k).lower(): str(v or "").strip().lower() for k, v in sports.items()}


def slate_rows(slate: dict[str, Any], sport: str) -> list[dict[str, Any]]:
    sports = slate.get("sports") or {}
    if not isinstance(sports, dict):
        return []
    key = sport.lower()
    rows = sports.get(key) or sports.get(key.upper()) or []
    if not isinstance(rows, list):
        return []
    return [r for r in rows if isinstance(r, dict)]


def row_game_date_et(row: dict[str, Any], today_et: str) -> str | None:
    gd = _ymd10(row.get("game_date") or row.get("Game Date") or row.get("gameDate") or row.get("date"))
    if gd:
        return gd
    gt = str(row.get("game_time") or "").strip()
    import re

    m_iso = re.match(r"^(\d{4}-\d{2}-\d{2})", gt)
    if m_iso:
        return m_iso.group(1)
    m_md = re.match(r"^(\d{1,2})/(\d{1,2})(?:\b|[\sT])", gt)
    if m_md:
        y = today_et[:4]
        return f"{y}-{int(m_md.group(1)):02d}-{int(m_md.group(2)):02d}"
    return None


def sport_has_game_on_ymd(rows: list[dict[str, Any]], target: str, today_et: str) -> bool:
    if not target or not rows:
        return False
    return any(row_game_date_et(r, today_et) == target for r in rows)


def slate_build_modified_utc(slate: dict[str, Any]) -> datetime | None:
    ga = str(slate.get("generated_at") or "").strip()
    if ga:
        dt = parse_pipeline_modified_as_utc(ga.replace(" UTC", "").strip())
        if dt:
            return dt
    ds = _ymd10(slate.get("date"))
    if ds:
        try:
            return datetime.strptime(ds, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def resolve_expected(
    today: str,
    status: dict[str, str],
    repo: Path,
) -> tuple[list[str], list[tuple[str, str]], list[str]]:
    """Return (expected, skipped[(sport, reason)], failed_pipeline)."""
    expected: list[str] = []
    skipped: list[tuple[str, str]] = []
    failed_pipeline: list[str] = []

    candidates = list(in_season_candidates(today))
    # Opportunistic sports (NFL etc.): only if fetch/status prove they ran today.
    nfl_resume = _env_ymd(
        "NFL_SEASON_RESUME",
        _env_ymd("PROPORACLE_NFL_RESUME", NFL_SEASON_RESUME),
    )
    if today >= nfl_resume:
        st_nfl = status.get("nfl", "")
        if st_nfl == "complete" or step1_has_props(repo, "nfl", today):
            candidates.append("nfl")

    core_fail_set = frozenset(SUMMER_CORE) | frozenset(WINTER_CORE)

    for sport in candidates:
        st = status.get(sport, "")
        board = step1_board_for_date(repo, sport, today)
        has_target_slate = board in {"target", "undated"}

        if st == "off_season":
            skipped.append((sport, "off_season"))
            continue
        if st == "no_slate":
            # Pipeline already decided this date has no board. Leftover rows
            # in step1 do not put the sport back on the gate.
            skipped.append((sport, "no_slate (empty PP board after fetch)"))
            continue
        if board == "empty":
            skipped.append((sport, "no target-date slate (empty step1)"))
            continue
        if board == "other":
            skipped.append((sport, "no target-date slate (step1 dates are other days)"))
            continue
        if st == "failed":
            parent = PERIOD_PARENT.get(sport, "")
            parent_st = status.get(parent, "") if parent else ""
            if board == "missing" and parent_st in {"no_slate", "off_season"}:
                skipped.append(
                    (sport, f"no target-date slate (parent {parent} is {parent_st})")
                )
                continue
            if sport in core_fail_set or has_target_slate:
                failed_pipeline.append(sport)
                expected.append(sport)
            else:
                skipped.append((sport, "failed_non_core_scaffolding"))
            continue
        if st == "complete":
            expected.append(sport)
            continue
        # Missing / unknown status: expect core sports, or a step1 that is
        # actually dated today. Other-day rows were skipped above.
        if has_target_slate or sport in SUMMER_CORE or sport in WINTER_CORE:
            expected.append(sport)
        else:
            skipped.append((sport, "not_in_status_and_no_props"))

    # Dedupe preserve order
    seen: set[str] = set()
    expected_u = []
    for s in expected:
        if s not in seen:
            seen.add(s)
            expected_u.append(s)
    return expected_u, skipped, failed_pipeline


def classify_sport(
    sport: str,
    slate: dict[str, Any],
    today_et: str,
    *,
    require_game_day: bool = True,
) -> tuple[str, dict[str, Any]]:
    """Return (FRESH|PENDING|STALE, detail)."""
    rows = slate_rows(slate, sport)
    detail: dict[str, Any] = {"rows": len(rows)}

    if not rows:
        return "PENDING", detail

    mod = slate_build_modified_utc(slate)
    mod_et = ymd_in_eastern(mod) if mod else None
    detail["modified_et"] = mod_et
    detail["modified_utc"] = mod.strftime("%Y-%m-%d %H:%M:%S") if mod else None

    # Day-ahead (9PM) builds tomorrow's slate on today's wall clock, so --today is
    # D+1 while generated_at is still D. Accept either the slate date or Eastern
    # wall-clock today so overnight publish is not false-STALE until midnight.
    wall_et = eastern_today_ymd()
    fresh = bool(mod_et and mod_et in {today_et, wall_et})
    detail["wall_et"] = wall_et

    tennis_day = _ymd10(slate.get("tennis_date")) or today_et
    soccer_day = _ymd10(slate.get("soccer_date")) or today_et
    if sport == "tennis":
        target = tennis_day
    elif sport == "soccer":
        target = soccer_day
    else:
        target = today_et
    detail["game_day_target"] = target

    has_games: bool | None = None
    if sport in STRICT_GAME_DAY:
        has_games = sport_has_game_on_ymd(rows, target, today_et)
        detail["game_day"] = has_games
        if require_game_day and fresh and has_games is False:
            fresh = False

    if fresh:
        return "FRESH", detail
    if mod_et and mod_et != today_et:
        return "STALE", detail
    if has_games is False:
        return "STALE", detail
    return "STALE", detail


def assert_active_sports_fresh(
    repo: Path,
    today: str = "",
    templates_dir: Path | None = None,
    *,
    require_game_day: bool = True,
    require_sports: list[str] | None = None,
) -> dict[str, Any]:
    today = today or eastern_today_ymd()
    templates_dir = templates_dir or (repo / "ui_runner" / "templates")
    slate_path = templates_dir / "slate_latest.json"
    slate = _load_json(slate_path)
    status = load_pipeline_status(repo, today)

    if require_sports:
        # Explicit override: ignore off_season / no_slate skips; every listed sport must be FRESH.
        expected = [s.strip().lower() for s in require_sports if str(s).strip()]
        skipped: list[tuple[str, str]] = []
        failed_pipeline = [s for s in expected if status.get(s) == "failed"]
    else:
        expected, skipped, failed_pipeline = resolve_expected(today, status, repo)

    results: dict[str, Any] = {}
    bad: list[str] = []

    for sport, reason in skipped:
        results[sport] = {"badge": "SKIP", "reason": reason}

    for sport in expected:
        badge, detail = classify_sport(
            sport, slate, today, require_game_day=require_game_day
        )
        entry = {"badge": badge, **detail}
        if sport in failed_pipeline:
            entry["pipeline"] = "failed"
            if badge == "FRESH":
                # Pipeline said failed even if leftover rows look fresh — still fail.
                entry["badge"] = "FAILED"
                badge = "FAILED"
        results[sport] = entry
        if badge != "FRESH":
            bad.append(sport)

    fresh_count = sum(
        1 for sport in expected if results.get(sport, {}).get("badge") == "FRESH"
    )
    total_active = len(expected)
    min_fresh = math.ceil(total_active * 0.6) if total_active else 0
    slip_count = _ticket_slip_count(templates_dir, today)
    ok = (total_active == 0) or (fresh_count >= min_fresh and slip_count > 0)
    if ok and not bad:
        message = "OK: all expected active sports FRESH"
    elif ok:
        message = (
            f"OK: publishing with {fresh_count}/{total_active} fresh "
            f"(skipped: {', '.join(bad)})"
        )
    elif total_active and fresh_count >= min_fresh and slip_count <= 0:
        message = f"BAD: {fresh_count}/{total_active} fresh but combined slate has 0 slips"
    else:
        message = (
            f"BAD: {fresh_count}/{total_active} fresh (need {min_fresh}); "
            f"not FRESH: {', '.join(bad)}"
        )
    report = {
        "ok": ok,
        "today_et": today,
        "slate_path": str(slate_path),
        "slate_date": _ymd10(slate.get("date")),
        "slate_generated_at": slate.get("generated_at"),
        "pipeline_status": status,
        "expected": expected,
        "skipped": [{"sport": s, "reason": r} for s, r in skipped],
        "failed_pipeline": failed_pipeline,
        "sports": results,
        "bad": bad,
        "fresh_count": fresh_count,
        "total_active": total_active,
        "min_fresh": min_fresh,
        "slip_count": slip_count,
        "message": message,
    }
    return report


def _ticket_slip_count(templates_dir: Path, today: str) -> int:
    """Slips on today's tickets_latest.json. A different slate date counts as 0."""
    path = templates_dir / "tickets_latest.json"
    if not path.is_file():
        return 0
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return 0
    if not isinstance(data, dict):
        return 0
    ticket_date = str(data.get("date") or "")[:10]
    if ticket_date and ticket_date != today:
        return 0
    groups = data.get("groups") or []
    slips = 0
    for group in groups:
        if isinstance(group, dict):
            slips += len(group.get("tickets") or [])
    return slips


def _print_report(report: dict[str, Any]) -> None:
    print(f"[ACTIVE-SPORTS-FRESH] {report['message']}")
    print(f"  today_et={report['today_et']} slate_date={report.get('slate_date')}")
    print(f"  expected=[{', '.join(report.get('expected') or [])}]")
    for item in report.get("skipped") or []:
        print(f"  SKIP  {item['sport']}: {item['reason']}")
    sports = report.get("sports") or {}
    for sport in sorted(sports.keys()):
        info = sports[sport]
        badge = info.get("badge")
        if badge == "SKIP":
            continue
        rows = info.get("rows", "?")
        mod = info.get("modified_et") or "—"
        gd = info.get("game_day")
        gd_s = "" if gd is None else f" game_day={gd}"
        pipe = info.get("pipeline")
        pipe_s = f" pipeline={pipe}" if pipe else ""
        print(f"  {badge:7} {sport}: rows={rows} modified_et={mod}{gd_s}{pipe_s}")
    fresh_count = int(report.get("fresh_count") or 0)
    total = int(report.get("total_active") or 0)
    failed = report.get("bad") or []
    if report.get("ok") and failed:
        print(f"[FRESHNESS] Publishing with {fresh_count}/{total} sports")
        print(f"[FRESHNESS] Skipped (failed): {', '.join(failed)}")
    elif not report.get("ok"):
        print(f"FRESHNESS GATE FAILED: {fresh_count}/{total} fresh")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, default=REPO_ROOT)
    p.add_argument("--today", default="", help="ET slate day YYYY-MM-DD (default: now ET)")
    p.add_argument(
        "--templates-dir",
        type=Path,
        default=None,
        help="Directory containing slate_latest.json (default: ui_runner/templates)",
    )
    p.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write full JSON report",
    )
    p.add_argument(
        "--no-game-day",
        action="store_true",
        help="Only require modified_et == today (skip strict game_day row check)",
    )
    p.add_argument(
        "--require",
        default="",
        help=(
            "Comma-separated sports that must be FRESH (overrides auto active set / "
            "off_season+no_slate skips). Example: mlb,soccer,tennis,wnba. "
            "Default auto: in-season core sports that have a slate for --today. "
            "no_slate and off_season do not count. An empty step1, or a step1 "
            "whose games are all other days, does not count. A sport that does "
            "have today's board still has to be FRESH."
        ),
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Always exit 0 after printing (for manual inspection)",
    )
    args = p.parse_args(argv)

    repo = args.repo.resolve()
    if not repo.is_dir():
        print(f"[ACTIVE-SPORTS-FRESH] repo not found: {repo}", file=sys.stderr)
        return 1

    try:
        require = [s.strip().lower() for s in str(args.require or "").split(",") if s.strip()]
        report = assert_active_sports_fresh(
            repo,
            today=args.today,
            templates_dir=args.templates_dir.resolve() if args.templates_dir else None,
            require_game_day=not args.no_game_day,
            require_sports=require or None,
        )
    except Exception as exc:
        print(f"[ACTIVE-SPORTS-FRESH] error: {exc}", file=sys.stderr)
        return 1

    _print_report(report)

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"  wrote {args.json_out}")

    if args.dry_run:
        return 0
    return 0 if report["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
