#!/usr/bin/env python3
"""Paper-only daily tickets: NBA Goblin Over, lowest rung, 100% current-season hit.

No bets are placed. This does not write live /tickets and does not change
scheduled tasks.

  py -3.14 scripts/build_paper_season_goblin_tickets.py
  py -3.14 scripts/build_paper_season_goblin_tickets.py --date 2026-12-13 --no-scrape
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.injury_gate import normalize_inj_status  # noqa: E402
from utils.nba_minutes_role import attach_minutes_role_columns  # noqa: E402
from utils.pp_board_prop_map import box_cols_for  # noqa: E402
from utils.proporacle_ref_db import resolve_ref_db  # noqa: E402
from utils.season_prop_leaders import (  # noqa: E402
    _canon_for_family,
    _fold,
    clamp_hit_counts,
    clear_caches,
    stamp_board_sea,
)

ET = ZoneInfo("America/New_York")
OUT_DIR = ROOT / "data" / "reports" / "paper_tickets"
LOG_JSONL = ROOT / "data" / "reports" / "rung_payout_log.jsonl"
RUNNING = OUT_DIR / "running_log.csv"
SLATE = ROOT / "ui_runner" / "runtime" / "slate_sport_nba.json"
INJURIES = ROOT / "data" / "injuries" / "injuries_latest.csv"

RANK_NOTE = {
    "team_off_rank": "1 = highest L10 points per game (best offense). 30 = lowest scoring.",
    "opp_stat_def_rank": "1 = stingiest L10 defense for that prop (fewest allowed). 30 = most allowed.",
    "filter_name": "weak offense, leaky defense",
    "filter_ge_15": (
        "Tier B is the weak-offense, leaky-defense filter: team_off_rank >= 15 "
        "and opp_stat_def_rank >= 15. Rank 1 is the strong side. This is not an efficient-team filter."
    ),
}


def _stamp_line_watch(leg: dict[str, Any]) -> None:
    """Record a 0.50-or-lower Goblin and a missing Standard. Do not drop the leg."""
    line = _num(leg.get("goblin_line"))
    leg["line_le_0_50"] = int(line is not None and line <= 0.5)
    leg["standard_missing"] = int(leg.get("standard_line") in (None, ""))


def _num(v: object) -> float | None:
    if v in (None, ""):
        return None
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _board_fetched_at(date: str) -> str:
    """Newest PrizePicks fetched_at for this slate date (from dated step1 if present)."""
    candidates = [
        ROOT / "outputs" / date / "nba" / "step1_pp_props_today.csv",
        ROOT / "outputs" / date / "step1_nba_props.csv",
        ROOT / "Sports" / "NBA" / "step1_nba_props.csv",
    ]
    best = ""
    for path in candidates:
        if not path.is_file():
            continue
        try:
            with path.open(encoding="utf-8-sig", newline="") as fh:
                for row in csv.DictReader(fh):
                    fa = str(row.get("fetched_at") or "").strip()
                    if fa and fa > best:
                        best = fa
        except Exception:
            continue
        if best:
            break
    return best


def _load_slate(path: Path) -> tuple[str, list[dict[str, Any]]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    rows = [r for r in (payload.get("rows") or []) if isinstance(r, dict)]
    date = str(payload.get("date") or "")[:10]
    return date, rows


def _hits_exceed(row: dict[str, Any]) -> bool:
    pairs = (
        ("season_over_hits", "season_n"),
        ("l5_over", "l5_games_played"),
        ("l10_over", "l10_games_played"),
        ("l10_over", "season_n"),
    )
    for hit_k, n_k in pairs:
        hits = _num(row.get(hit_k))
        n = _num(row.get(n_k))
        if hits is not None and n is not None and hits > n:
            return True
    return False


def _nba_boxes(start: str, as_of: str) -> pd.DataFrame:
    db = resolve_ref_db()
    con = sqlite3.connect(str(db))
    try:
        df = pd.read_sql_query(
            "select * from nba where game_date >= ? and game_date < ?",
            con,
            params=(start, as_of),
        )
    finally:
        con.close()
    return df


def _team_ranks(df: pd.DataFrame, prop_canon: str) -> tuple[dict[str, int], dict[str, int]]:
    """L10 ranks as of the slate date. See RANK_NOTE."""
    if df.empty:
        return {}, {}
    cols = box_cols_for("NBA", prop_canon) or ()
    work = df.copy()
    work["team"] = work["team"].astype(str).str.upper()
    # Opponent for a team-game is the other team in that event.
    if "event_id" in work.columns:
        sides = work.groupby("event_id")["team"].apply(lambda s: sorted(set(s.astype(str)))).to_dict()
    else:
        sides = {}
    team_games: list[dict[str, Any]] = []
    grouped = work.groupby(["game_date", "event_id", "team"], dropna=False)
    for (game_date, event_id, team), g in grouped:
        pts = float(pd.to_numeric(g["pts"], errors="coerce").fillna(0).sum()) if "pts" in g.columns else None
        stat = None
        if cols and all(c in g.columns for c in cols):
            stat = float(sum(pd.to_numeric(g[c], errors="coerce").fillna(0).sum() for c in cols))
        opp = ""
        others = [t for t in sides.get(event_id, []) if t != str(team)]
        if others:
            opp = others[0]
        elif "home_team" in g.columns and "away_team" in g.columns:
            home = str(g["home_team"].iloc[0]).upper()
            away = str(g["away_team"].iloc[0]).upper()
            opp = away if str(team).upper() == home else home
        team_games.append(
            {
                "game_date": str(game_date)[:10],
                "team": str(team).upper(),
                "opp": str(opp).upper(),
                "pts": pts,
                "stat": stat,
            }
        )
    tg = pd.DataFrame(team_games)
    if tg.empty:
        return {}, {}
    tg = tg.sort_values("game_date")
    off_vals: dict[str, float] = {}
    allow_vals: dict[str, float] = {}
    for team, g in tg.groupby("team"):
        window = g.tail(10)
        if window["pts"].notna().any():
            off_vals[str(team)] = float(window["pts"].mean())
        # Allowed = opponent's stat in those same games.
        allowed = []
        for rec in window.itertuples(index=False):
            hit = tg[(tg["team"] == rec.opp) & (tg["game_date"] == rec.game_date)]
            if not hit.empty and pd.notna(hit["stat"].iloc[0]):
                allowed.append(float(hit["stat"].iloc[0]))
        if allowed:
            allow_vals[str(team)] = float(sum(allowed) / len(allowed))
    off_rank = {
        team: int(rank)
        for team, rank in pd.Series(off_vals).rank(ascending=False, method="min").items()
    }
    def_rank = {
        team: int(rank)
        for team, rank in pd.Series(allow_vals).rank(ascending=True, method="min").items()
    }
    return off_rank, def_rank


def _injury_map() -> dict[str, str]:
    if not INJURIES.is_file():
        return {}
    df = pd.read_csv(INJURIES)
    if df.empty or "player" not in df.columns:
        return {}
    if "sport" in df.columns:
        df = df[df["sport"].astype(str).str.upper().eq("NBA")]
    out: dict[str, str] = {}
    for rec in df.to_dict("records"):
        status = normalize_inj_status(rec)
        if status:
            out[_fold(rec.get("player"))] = status
    return out


def _minutes_flags(players: list[dict[str, Any]], as_of: str) -> dict[str, str]:
    if not players:
        return {}
    frame = pd.DataFrame(
        [
            {
                "player": p["player"],
                "team": p["team"],
                "PLAYER_NAME": p["player"],
                "min_last5_avg": pd.NA,
            }
            for p in players
        ]
    )
    try:
        stamped = attach_minutes_role_columns(frame, as_of=datetime.strptime(as_of, "%Y-%m-%d").date())
    except Exception as exc:
        return {"__error__": str(exc)}
    out: dict[str, str] = {}
    for rec in stamped.to_dict("records"):
        flag = str(rec.get("minutes_flag") or "").strip()
        starter = str(rec.get("starter_flag") or "").strip()
        bits = [b for b in (flag, f"starter:{starter}" if starter else "") if b]
        out[_fold(rec.get("player"))] = "|".join(bits)
    return out


def _role_blocked(flag: str) -> bool:
    """Skip a real role/minutes change. no_minutes_data alone is not a skip.

    The minutes attach stamps no_minutes_data whenever L5 minutes are blank,
    even when season minutes are present. That token is recorded, not used
    as the skip by itself.
    """
    toks = {t.strip() for t in str(flag or "").split("|") if t.strip()}
    return bool(
        toks
        & {
            "role_changed",
            "team_changed",
            "bench_minutes_L5",
            "minutes_down",
            "stale_box",
            "season_minutes_missing",
        }
    )


def _game_key(row: dict[str, Any]) -> str:
    team = str(row.get("team") or "").upper()
    opp = str(row.get("opp") or "").upper()
    pair = "-".join(sorted([team, opp]))
    return f"{pair}|{str(row.get('game_date') or '')[:10]}"


def _pack(legs: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    remaining = list(legs)
    tickets: list[list[dict[str, Any]]] = []
    while len(remaining) >= size:
        ticket: list[dict[str, Any]] = []
        games: set[str] = set()
        leftover: list[dict[str, Any]] = []
        for leg in remaining:
            if len(ticket) < size and leg["game_key"] not in games:
                ticket.append(leg)
                games.add(leg["game_key"])
            else:
                leftover.append(leg)
        if len(ticket) < size:
            need = size - len(ticket)
            ticket.extend(leftover[:need])
            leftover = leftover[need:]
        tickets.append(ticket)
        remaining = leftover
    return tickets


def _ticket_record(
    *,
    date: str,
    tier: str,
    size: int,
    idx: int,
    legs: list[dict[str, Any]],
    built_at: str,
) -> dict[str, Any]:
    games = [leg["game_key"] for leg in legs]
    return {
        "ticket_id": f"PAPER-{date}-{tier}-{size}-{idx:02d}",
        "date": date,
        "size": size,
        "tier": tier,
        "paper_only": True,
        "same_game": len(games) != len(set(games)),
        "shared_leg_pool_across_sizes": True,
        "built_at": built_at,
        "power_n_correct": {},
        "flex_n_correct": {},
        "payout_source": "",
        "payout_blocker": "",
        "legs": legs,
    }


def _break_even(power_x: float | None, n: int) -> float | None:
    if power_x is None or power_x <= 1 or n <= 0:
        return None
    return round(power_x ** (-1.0 / n), 4)


def _write_probe(tickets: list[dict[str, Any]], date: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "date": date,
                "kind": "paper_season_goblin_probe",
                "note": "Paper only. Never submitted.",
                "groups": [
                    {
                        "group_name": "PAPER 100% SEASON GOBLIN",
                        "tickets": [
                            {
                                "ticket_id": t["ticket_id"],
                                "probe": True,
                                "legs": [
                                    {
                                        "player": leg["player"],
                                        "prop_type": leg["prop"],
                                        "line": leg["goblin_line"],
                                        "standard_line": leg["standard_line"],
                                        "direction": "OVER",
                                        "pick_type": "Goblin",
                                        "sport": "NBA",
                                    }
                                    for leg in t["legs"]
                                ],
                            }
                            for t in tickets
                        ],
                    }
                ],
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def _scrape(tickets_path: Path, date: str, out: Path) -> tuple[Path | None, str]:
    cmd = [
        sys.executable,
        "-X",
        "utf8",
        str(ROOT / "scripts" / "collect_payout_data.py"),
        "--tickets",
        str(tickets_path),
        "--cdp-url",
        "http://127.0.0.1:9222",
        "--output",
        str(out),
        "--date",
        date,
        "--fields",
        "power_min_x,power_first_x,min_guarantee,flex_min,flex_n_correct",
        "--no-write-back",
        "--force-lock",
        "--gentle",
        "--max-runtime-sec",
        "240",
    ]
    try:
        run = subprocess.run(
            cmd,
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=300,
        )
    except subprocess.TimeoutExpired:
        return None, "CDP scrape exceeded 300 seconds"
    if run.returncode != 0 or not out.is_file():
        tail = (run.stdout or run.stderr or "")[-400:]
        return None, f"collect_payout_data exit {run.returncode}: {tail}"
    return out, ""


def _apply_capture(tickets: list[dict[str, Any]], capture: Path | None, blocker: str) -> None:
    by_id: dict[str, dict[str, Any]] = {}
    if capture and capture.is_file():
        raw = json.loads(capture.read_text(encoding="utf-8"))
        for rec in raw.get("slips") or raw.get("rows") or []:
            if isinstance(rec, dict) and rec.get("ticket_id"):
                by_id[str(rec["ticket_id"])] = rec
    for ticket in tickets:
        rec = by_id.get(ticket["ticket_id"])
        if not rec or rec.get("power_min_x") in (None, ""):
            ticket["payout_blocker"] = blocker or str((rec or {}).get("error") or "no N-correct quote")
            continue
        power = _num(rec.get("power_min_x"))
        ticket["power_n_correct"] = {str(ticket["size"]): power} if power is not None else {}
        flex = rec.get("flex_n_correct") if isinstance(rec.get("flex_n_correct"), dict) else {}
        ticket["flex_n_correct"] = flex
        ticket["payout_source"] = "live_cdp"
        ticket["break_even_ticket"] = _break_even(power, int(ticket["size"]))
        if not flex:
            ticket["payout_blocker"] = "Power quoted; Flex N-correct ladder missing"


def _append_payout_log(date: str, tickets: list[dict[str, Any]]) -> None:
    rec = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "date": date,
        "kind": "paper_season_goblin_payout",
        "paper_only": True,
        "observed": [
            {
                "ticket_id": t["ticket_id"],
                "n_legs": t["size"],
                "tier": t["tier"],
                "power_n_correct": t.get("power_n_correct") or {},
                "flex_n_correct": t.get("flex_n_correct") or {},
                "payout_blocker": t.get("payout_blocker") or "",
                "legs": [
                    {
                        "player": leg["player"],
                        "prop": leg["prop"],
                        "goblin_line": leg["goblin_line"],
                        "standard_line": leg["standard_line"],
                        "delta": leg["delta"],
                    }
                    for leg in t["legs"]
                ],
            }
            for t in tickets
        ],
    }
    LOG_JSONL.parent.mkdir(parents=True, exist_ok=True)
    with LOG_JSONL.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\n")


def _grade_file(path: Path) -> dict[str, Any] | None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    date = str(payload.get("date") or "")[:10]
    if len(date) != 10:
        return None
    boxes = _nba_boxes(date, "9999-12-31")
    boxes = boxes[boxes["game_date"].astype(str).str[:10] == date] if not boxes.empty else boxes
    if boxes.empty:
        return {"date": date, "graded": False, "reason": "no NBA box scores for that date yet"}
    # Grade only if every ticket game looks finished: at least one box row that date.
    tickets = payload.get("tickets") or []
    won = 0
    legs_hit = 0
    legs_total = 0
    voided = 0
    by_tier: dict[str, dict[str, int]] = {}
    for ticket in tickets:
        tier = str(ticket.get("tier") or "")
        bucket = by_tier.setdefault(tier, {"tickets": 0, "won": 0, "legs_hit": 0, "legs_total": 0, "void": 0})
        bucket["tickets"] += 1
        ticket_void = False
        ticket_hit = True
        for leg in ticket.get("legs") or []:
            legs_total += 1
            bucket["legs_total"] += 1
            fold = _fold(leg.get("player"))
            rows = boxes[boxes["player"].map(_fold) == fold]
            if rows.empty:
                ticket_void = True
                continue
            minutes = pd.to_numeric(rows["minutes"], errors="coerce").fillna(0)
            if float(minutes.max()) <= 0:
                ticket_void = True
                continue
            prop = _canon_for_family("NBA", leg.get("prop"))
            cols = box_cols_for("NBA", prop) or ()
            if not cols or any(c not in rows.columns for c in cols):
                ticket_void = True
                continue
            actual = float(sum(pd.to_numeric(rows[c], errors="coerce").fillna(0).iloc[0] for c in cols))
            line = _num(leg.get("goblin_line"))
            hit = line is not None and actual > line
            leg["actual"] = actual
            leg["grade"] = "HIT" if hit else "MISS"
            if hit:
                legs_hit += 1
                bucket["legs_hit"] += 1
            else:
                ticket_hit = False
        if ticket_void:
            ticket["grade"] = "VOID"
            voided += 1
            bucket["void"] += 1
        elif ticket_hit:
            ticket["grade"] = "WIN"
            won += 1
            bucket["won"] += 1
        else:
            ticket["grade"] = "LOSS"
    payload["graded_at"] = datetime.now(timezone.utc).isoformat()
    payload["tickets"] = tickets
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return {
        "date": date,
        "graded": True,
        "tickets_built": len(tickets),
        "tickets_won": won,
        "tickets_void": voided,
        "legs_hit": legs_hit,
        "legs_total": legs_total,
        "by_tier": by_tier,
    }


def _append_running(rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    fields = [
        "date",
        "tier",
        "tickets_built",
        "tickets_won",
        "tickets_void",
        "legs_hit",
        "legs_total",
        "win_rate",
    ]
    existing: list[dict[str, str]] = []
    if RUNNING.is_file():
        with RUNNING.open(encoding="utf-8", newline="") as fh:
            existing = list(csv.DictReader(fh))
    keep = [r for r in existing if r.get("date") not in {row["date"] for row in rows}]
    with RUNNING.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for row in keep + rows:
            writer.writerow({k: row.get(k, "") for k in fields})


def _write_no_board(date: str, *, reason: str, board_fetched_at: str = "") -> dict[str, Any]:
    """Distinct from NO_TICKET: the sport board itself is missing."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    built_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "date": date,
        "paper_only": True,
        "status": "NO_BOARD",
        "built_at": built_at,
        "board_fetched_at": board_fetched_at,
        "sport": "NBA",
        "reason": reason,
        "tickets": [],
        "tier_a_available": [],
        "tier_b_available": [],
    }
    json_path = OUT_DIR / f"paper_tickets_{date}.json"
    csv_path = OUT_DIR / f"paper_tickets_{date}.csv"
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=["ticket_id", "size", "tier", "player", "prop", "reason", "built_at"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "ticket_id": "NO_BOARD",
                "size": "",
                "tier": "",
                "player": "",
                "prop": "",
                "reason": reason,
                "built_at": built_at,
            }
        )
    summary = {
        "date": date,
        "status": "NO_BOARD",
        "board_fetched_at": board_fetched_at,
        "tickets_built": 0,
        "reason": reason,
        "json": str(json_path),
        "csv": str(csv_path),
    }
    (OUT_DIR / f"paper_tickets_{date}_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    line = (
        f"{date} NO_BOARD board_fetched_at={board_fetched_at or 'unknown'} "
        f"reason={reason}"
    )
    (OUT_DIR / "daily_summary.txt").write_text(line + "\n", encoding="utf-8")
    print(line)
    print(json.dumps(summary, indent=2))
    return summary


def build(date: str, *, scrape: bool) -> dict[str, Any]:
    clear_caches()
    if not SLATE.is_file():
        return _write_no_board(date or datetime.now(ET).strftime("%Y-%m-%d"), reason="missing_slate_json")
    slate_date, rows = _load_slate(SLATE)
    if not date:
        date = slate_date or datetime.now(ET).strftime("%Y-%m-%d")
    board_fetched_at = _board_fetched_at(date)
    dated = [
        r
        for r in rows
        if str(r.get("game_date") or r.get("Game Date") or r.get("date") or "")[:10] == date
    ]
    if not dated:
        # Empty or wrong-date board file — not a thin 100% pool.
        return _write_no_board(
            date,
            reason="no_rows_for_slate_date",
            board_fetched_at=board_fetched_at,
        )
    rows = dated
    before_bad = sum(1 for r in rows if _hits_exceed(r))
    disk_n = {id(r): _num(r.get("season_n")) for r in rows}
    for r in rows:
        r["sport"] = "NBA"
    stamped = stamp_board_sea(rows, as_of=date)
    clamp_hit_counts(rows)
    after_bad = sum(1 for r in rows if _hits_exceed(r))
    gp_changed = sum(
        1
        for r in rows
        if disk_n.get(id(r)) is not None
        and _num(r.get("season_n")) is not None
        and int(disk_n[id(r)] or 0) != int(_num(r.get("season_n")) or 0)
    )

    boxes = _nba_boxes("2026-10-01", date)
    injuries = _injury_map()
    rank_cache: dict[str, tuple[dict[str, int], dict[str, int]]] = {}

    standard_lines: dict[tuple[str, str], float] = {}
    goblins = []
    for r in rows:
        prop = _canon_for_family("NBA", r.get("prop") or r.get("prop_type"))
        line = _num(r.get("line"))
        kind = str(r.get("pick_type") or "").lower()
        if kind == "standard" and line is not None:
            standard_lines[(_fold(r.get("player")), prop)] = line
        if kind != "goblin":
            continue
        if str(r.get("dir") or r.get("direction") or "OVER").upper() != "OVER":
            continue
        if line is None:
            continue
        goblins.append(r)

    lowest: dict[tuple[str, str], dict[str, Any]] = {}
    for r in goblins:
        prop = _canon_for_family("NBA", r.get("prop") or r.get("prop_type"))
        key = (_fold(r.get("player")), prop)
        prev = lowest.get(key)
        if prev is None or float(r["line"]) < float(prev["line"]):
            lowest[key] = r

    skipped = {
        "not_100": 0,
        "under_10_games": 0,
        "unverified_season": 0,
        "out_or_doubtful": 0,
        "role_flag": 0,
        "hits_gt_games": 0,
        "ungradeable_prop": 0,
    }
    qualified: list[dict[str, Any]] = []
    for (fold, prop), r in lowest.items():
        n = _num(r.get("season_n"))
        hits = _num(r.get("season_over_hits"))
        if str(prop).startswith("quarters_"):
            # Box map uses full-game points for this chip, so a 3.5 line is
            # almost always a fake 100%. The quarter count is not in the box log.
            skipped["ungradeable_prop"] += 1
            continue
        if n is None or hits is None:
            skipped["unverified_season"] += 1
            continue
        if hits > n:
            skipped["hits_gt_games"] += 1
            continue
        if n < 10:
            skipped["under_10_games"] += 1
            continue
        if int(hits) != int(n) or abs(hits - n) > 1e-9:
            skipped["not_100"] += 1
            continue
        status = injuries.get(fold) or normalize_inj_status(r)
        if status in {"OUT", "Doubtful"}:
            skipped["out_or_doubtful"] += 1
            continue
        std = _num(r.get("standard_line"))
        if std is None:
            std = standard_lines.get((fold, prop))
        delta = None if std is None else round(std - float(r["line"]), 2)
        if prop not in rank_cache:
            rank_cache[prop] = _team_ranks(boxes, prop)
        off_ranks, def_ranks = rank_cache[prop]
        team = str(r.get("team") or "").upper()
        opp = str(r.get("opp") or "").upper()
        qualified.append(
            {
                "player": r.get("player"),
                "player_fold": fold,
                "team": team,
                "opp": opp,
                "prop": r.get("prop") or r.get("prop_type"),
                "prop_canon": prop,
                "goblin_line": float(r["line"]),
                "standard_line": std,
                "delta": delta,
                "season_hits": int(hits),
                "season_n": int(n),
                "season_hit_pct": 100.0,
                "flag_15_games": int(n) >= 15,
                "team_off_rank": off_ranks.get(team),
                "opp_stat_def_rank": def_ranks.get(opp),
                "injury_status": status or "",
                "game_key": _game_key(r),
                "game_date": str(r.get("game_date") or date)[:10],
            }
        )

    flags = _minutes_flags(qualified, date)
    minutes_error = flags.pop("__error__", "")
    last_box: dict[str, str] = {}
    if not boxes.empty and "player" in boxes.columns:
        for player, g in boxes.groupby(boxes["player"].map(_fold)):
            last_box[str(player)] = str(g["game_date"].astype(str).str[:10].max())
    kept: list[dict[str, Any]] = []
    for leg in qualified:
        flag = flags.get(leg["player_fold"], "")
        last = last_box.get(leg["player_fold"], "")
        leg["last_box_date"] = last
        cutoff = (datetime.strptime(date, "%Y-%m-%d") - timedelta(days=7)).strftime("%Y-%m-%d")
        if not last or last < cutoff:
            flag = "|".join(x for x in (flag, "stale_box") if x)
        if "season_minutes_missing" not in flag and "starter:unknown" in flag and "no_minutes_data" in flag:
            flag = "|".join(x for x in (flag, "season_minutes_missing") if x)
        leg["minutes_flag"] = flag
        leg["starter_flag"] = ""
        if "starter:" in flag:
            leg["starter_flag"] = flag.split("starter:")[-1]
        if _role_blocked(flag):
            skipped["role_flag"] += 1
            continue
        _stamp_line_watch(leg)
        kept.append(leg)

    # One prop per player: more games, then larger rung distance.
    by_player: dict[str, dict[str, Any]] = {}
    for leg in kept:
        prev = by_player.get(leg["player_fold"])
        if prev is None:
            by_player[leg["player_fold"]] = leg
            continue
        better = (leg["season_n"], leg["delta"] or -1) > (prev["season_n"], prev["delta"] or -1)
        if better:
            by_player[leg["player_fold"]] = leg
    tier_a = sorted(
        by_player.values(),
        key=lambda x: (-int(x["season_n"]), -(x["delta"] or 0), str(x["player"])),
    )
    tier_b = [
        leg
        for leg in tier_a
        if (leg.get("team_off_rank") or 0) >= 15 and (leg.get("opp_stat_def_rank") or 0) >= 15
    ]

    built_at = datetime.now(timezone.utc).isoformat()
    tickets: list[dict[str, Any]] = []
    notes: list[str] = []
    for tier, pool in (("A", tier_a), ("B", tier_b)):
        for size in (6, 5):
            packed = _pack(pool, size)
            if not packed:
                notes.append(f"Tier {tier} {size}-leg: no ticket ({len(pool)} legs)")
                continue
            for i, legs in enumerate(packed, 1):
                tickets.append(
                    _ticket_record(date=date, tier=tier, size=size, idx=i, legs=legs, built_at=built_at)
                )

    blocker = ""
    capture_path = None
    if scrape and tickets:
        probe = OUT_DIR / f"paper_probe_tickets_{date}.json"
        _write_probe(tickets, date, probe)
        capture_path, blocker = _scrape(probe, date, OUT_DIR / f"paper_payout_capture_{date}.json")
        if capture_path is None and not blocker:
            blocker = "payout capture wrote no file"
    elif not scrape:
        blocker = "scrape skipped"
    elif not tickets:
        blocker = "no tickets to quote"
    _apply_capture(tickets, capture_path, blocker)
    if not tickets:
        blocker = blocker or "no ticket to quote"
    _append_payout_log(date, tickets)

    # Grade earlier paper files.
    graded_rows: list[dict[str, Any]] = []
    grade_notes: list[str] = []
    if OUT_DIR.is_dir():
        for path in sorted(OUT_DIR.glob("paper_tickets_*.json")):
            prior = path.stem.replace("paper_tickets_", "")
            if prior >= date:
                continue
            result = _grade_file(path)
            if not result:
                continue
            if not result.get("graded"):
                grade_notes.append(f"{prior}: {result.get('reason')}")
                continue
            for tier, bucket in (result.get("by_tier") or {}).items():
                built = int(bucket.get("tickets") or 0)
                wins = int(bucket.get("won") or 0)
                graded_rows.append(
                    {
                        "date": prior,
                        "tier": tier,
                        "tickets_built": built,
                        "tickets_won": wins,
                        "tickets_void": bucket.get("void") or 0,
                        "legs_hit": bucket.get("legs_hit") or 0,
                        "legs_total": bucket.get("legs_total") or 0,
                        "win_rate": round(wins / built, 4) if built else "",
                    }
                )
    _append_running(graded_rows)
    if not RUNNING.is_file():
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        with RUNNING.open("w", encoding="utf-8", newline="") as fh:
            csv.DictWriter(
                fh,
                fieldnames=[
                    "date",
                    "tier",
                    "tickets_built",
                    "tickets_won",
                    "tickets_void",
                    "legs_hit",
                    "legs_total",
                    "win_rate",
                ],
            ).writeheader()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    board_fetched_at = _board_fetched_at(date)
    payload = {
        "date": date,
        "paper_only": True,
        "built_at": built_at,
        "board_fetched_at": board_fetched_at,
        "sport": "NBA",
        "rule": "lowest Goblin Over, current-season hit rate 100%, season_n >= 10",
        "rank_note": RANK_NOTE,
        "prereq": {
            "slate_rows": len(rows),
            "stamped": stamped,
            "hits_gt_games_before": before_bad,
            "hits_gt_games_after": after_bad,
            "season_n_changed_by_restamp": gp_changed,
            "box_max_date_exclusive_as_of": date,
            "board_fetched_at": board_fetched_at,
        },
        "skipped": skipped,
        "minutes_error": minutes_error,
        "tier_a_legs": len(tier_a),
        "tier_b_legs": len(tier_b),
        "tier_b_name": "weak offense, leaky defense",
        "tier_a_available": tier_a,
        "tier_b_available": tier_b,
        "line_watch": [
            {
                "player": leg.get("player"),
                "prop": leg.get("prop"),
                "goblin_line": leg.get("goblin_line"),
                "line_le_0_50": leg.get("line_le_0_50"),
                "standard_line": leg.get("standard_line"),
                "standard_missing": leg.get("standard_missing"),
                "delta": leg.get("delta"),
            }
            for leg in tier_a
            if leg.get("line_le_0_50") or leg.get("standard_missing")
        ],
        "tickets": tickets,
        "notes": notes,
        "grade_notes": grade_notes,
        "payout_blocker": blocker if not any(t.get("power_n_correct") for t in tickets) else "",
    }
    json_path = OUT_DIR / f"paper_tickets_{date}.json"
    csv_path = OUT_DIR / f"paper_tickets_{date}.csv"
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        fields = [
            "ticket_id",
            "size",
            "tier",
            "player",
            "team",
            "opp",
            "prop",
            "goblin_line",
            "line_le_0_50",
            "standard_line",
            "standard_missing",
            "delta",
            "season_hits",
            "season_n",
            "team_off_rank",
            "opp_stat_def_rank",
            "injury_status",
            "starter_flag",
            "minutes_flag",
            "built_at",
        ]
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for ticket in tickets:
            for leg in ticket["legs"]:
                writer.writerow(
                    {
                        "ticket_id": ticket["ticket_id"],
                        "size": ticket["size"],
                        "tier": ticket["tier"],
                        "built_at": ticket["built_at"],
                        **{k: leg.get(k, "") for k in fields if k in leg},
                    }
                )
        if not tickets:
            for tier, pool in (("A", tier_a), ("B", tier_b)):
                for leg in pool:
                    writer.writerow(
                        {
                            "ticket_id": "NO_TICKET",
                            "size": "",
                            "tier": tier,
                            "built_at": built_at,
                            **{k: leg.get(k, "") for k in fields if k in leg},
                        }
                    )
    summary = {
        "date": date,
        "board_fetched_at": board_fetched_at,
        "tier_a_legs": len(tier_a),
        "tier_b_legs": len(tier_b),
        "tier_b_name": "weak offense, leaky defense",
        "line_le_0_50": sum(1 for leg in tier_a if leg.get("line_le_0_50")),
        "standard_missing": sum(1 for leg in tier_a if leg.get("standard_missing")),
        "tickets_built": len(tickets),
        "json": str(json_path),
        "csv": str(csv_path),
        "csv_rows": sum(len(t["legs"]) for t in tickets),
        "notes": notes,
        "payout_blocker": payload["payout_blocker"],
        "quoted": sum(1 for t in tickets if t.get("power_n_correct")),
        "grade_notes": grade_notes,
        "prereq": payload["prereq"],
        "skipped": skipped,
        "minutes_error": minutes_error,
    }
    (OUT_DIR / f"paper_tickets_{date}_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    line = (
        f"{date} board_fetched_at={board_fetched_at or 'unknown'} "
        f"legs A={len(tier_a)} B={len(tier_b)} tickets={len(tickets)} "
        f"won=ungraded running_win_rate=n/a break_even=n/a payout={blocker or 'quoted'}"
    )
    (OUT_DIR / "daily_summary.txt").write_text(line + "\n", encoding="utf-8")
    print(line)
    print(json.dumps(summary, indent=2))
    return summary


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="")
    ap.add_argument("--no-scrape", action="store_true")
    args = ap.parse_args()
    build(str(args.date or "")[:10], scrape=not args.no_scrape)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
