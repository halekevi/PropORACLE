"""Ticket-based Income views: sport / track P&L and gated-leg hit rates.

Built from the playable card (Goblin-100 + mixer) and from settled manual
slips. Board-prop even-money singles are not used here.
"""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

VIEWS_NAME = "income_ticket_views.json"
CARD_STAKE = 10.0
DEFAULT_LOOKBACK_DAYS = 90

_SKIP_GROUP = re.compile(
    r"^(?:YOLO|Probability|High-Prob|Paper)\b",
    re.I,
)
_G100 = re.compile(r"Goblin-?(?:100|70)", re.I)
_MIXER = re.compile(
    r"(?:\bCore\b|\b\d+-Leg\b|\b(?:Goblin|Standard|Mixed)\b)",
    re.I,
)


def views_paths(repo_root: Path, *, templates_dir: Path | None = None) -> list[Path]:
    td = templates_dir or (repo_root / "ui_runner" / "templates")
    return [
        repo_root / "data" / VIEWS_NAME,
        td / VIEWS_NAME,
        repo_root / "mobile" / "www" / "data" / VIEWS_NAME,
    ]


def load_income_ticket_views(
    repo_root: Path, *, templates_dir: Path | None = None
) -> dict[str, Any] | None:
    best: dict[str, Any] | None = None
    best_ts = ""
    for path in views_paths(repo_root, templates_dir=templates_dir):
        if not path.is_file():
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict):
            continue
        ts = str(raw.get("built_at") or "")
        if best is None or ts >= best_ts:
            best = raw
            best_ts = ts
    return best


def card_track_for_group(group_name: str) -> str | None:
    """Goblin-100 or mixer. YOLO, ladders, and parlays stay out. STRONG is MAIN."""
    name = str(group_name or "").strip()
    if not name or _SKIP_GROUP.search(name):
        return None
    if _G100.search(name):
        return "goblin100"
    if name.upper().startswith("STRONG") or _MIXER.search(name):
        return "mixer"
    return None


def sport_bucket(legs: Iterable[dict[str, Any]]) -> str:
    sports: set[str] = set()
    for leg in legs or []:
        if not isinstance(leg, dict):
            continue
        sport = str(leg.get("sport") or "").strip().upper()
        if sport:
            sports.add(sport)
    if len(sports) == 1:
        return next(iter(sports))
    if not sports:
        return "Unknown"
    return "Mixed"


def face_of(pick_type: object) -> str | None:
    pick = str(pick_type or "").strip().lower()
    if "demon" in pick:
        return None
    if "goblin" in pick or pick in {"g", "gob"}:
        return "Goblin"
    return "Standard"


def manual_track(group_name: str, legs: Iterable[dict[str, Any]]) -> str:
    if _G100.search(str(group_name or "")):
        return "goblin100"
    faces = {face_of(leg.get("pick_type")) for leg in legs if isinstance(leg, dict)}
    faces.discard(None)
    if faces == {"Goblin"}:
        return "goblin"
    if faces == {"Standard"}:
        return "standard"
    if faces:
        return "mix"
    return "manual"


def card_quoted_x(ticket: dict[str, Any], n_legs: object) -> float | None:
    """All-hit quote for break-even. Never 1st place and never a haircut banner."""
    try:
        n = int(n_legs)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        n = 0
    pay = ticket.get("payout") if isinstance(ticket.get("payout"), dict) else {}
    raw_table = None
    if isinstance(pay, dict):
        raw_table = pay.get("n_correct")
    if raw_table is None:
        raw_table = ticket.get("n_correct")
    table: dict[int, float] = {}
    if isinstance(raw_table, dict):
        for key, val in raw_table.items():
            label = str(key).strip().lower()
            if "first" in label or "sweep" in label or "place" in label:
                continue
            try:
                table[int(key)] = float(val)
            except (TypeError, ValueError):
                continue
    if n in table and table[n] > 1.0:
        return table[n]
    for raw in (
        ticket.get("display_min_x"),
        pay.get("audit_all_hit_x") if isinstance(pay, dict) else None,
    ):
        try:
            quoted = float(raw)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if math.isfinite(quoted) and quoted > 1.0:
            return quoted
    return None


def break_even_rate(quoted_x: object, n_legs: object) -> float | None:
    """Independent-leg rate that makes a Power slip break even at this quote."""
    try:
        payout = float(quoted_x)  # type: ignore[arg-type]
        n = int(n_legs)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if not math.isfinite(payout) or payout <= 1.0 or n < 2:
        return None
    return payout ** (-1.0 / n)


def _r2(v: float | None) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(x):
        return None
    return round(x, 2)


def _money_bucket() -> dict[str, Any]:
    return {
        "tickets": 0,
        "wins": 0,
        "losses": 0,
        "guarantees": 0,
        "decided": 0,
        "paid": 0,
        "net": 0.0,
        "staked": 0.0,
    }


def _add_settled(bucket: dict[str, Any], row: dict[str, Any], *, stake_fallback: float) -> None:
    status = str(row.get("status") or "").lower()
    result = str(row.get("result") or "").upper()
    if status == "pending" or result == "PENDING":
        return
    try:
        stake = float(row.get("stake") if row.get("stake") is not None else stake_fallback)
    except (TypeError, ValueError):
        stake = stake_fallback
    if stake <= 0:
        stake = stake_fallback
    try:
        net = float(row.get("net") if row.get("net") is not None else 0.0)
    except (TypeError, ValueError):
        net = 0.0
    bucket["tickets"] += 1
    if result in {"WIN", "CASH", "LOSS"}:
        bucket["staked"] += stake
        bucket["net"] += net
        bucket["decided"] += 1
    if result == "WIN":
        bucket["wins"] += 1
        bucket["paid"] += 1
    elif result == "CASH":
        bucket["guarantees"] += 1
        bucket["paid"] += 1
    elif result == "LOSS":
        bucket["losses"] += 1


def _finish_money(bucket: dict[str, Any]) -> dict[str, Any]:
    staked = float(bucket.get("staked") or 0.0)
    net = float(bucket.get("net") or 0.0)
    decided = int(bucket.get("decided") or 0)
    paid = int(bucket.get("paid") or 0)
    out = dict(bucket)
    out["net"] = _r2(net) or 0.0
    out["staked"] = _r2(staked) or 0.0
    out["roi_pct"] = _r2((net / staked) * 100.0) if staked else 0.0
    out["win_rate"] = _r2((100.0 * paid / decided) if decided else None)
    return out


def views_from_settled(
    settled: list[dict[str, Any]],
    *,
    stake_fallback: float,
    track_for,
) -> dict[str, list[dict[str, Any]]]:
    """Roll settled slips into daily sport and track rows."""
    sport_map: dict[tuple[str, str], dict[str, Any]] = {}
    track_map: dict[tuple[str, str], dict[str, Any]] = {}
    for row in settled:
        if not isinstance(row, dict):
            continue
        day = str(row.get("slate_date") or row.get("date") or "")[:10]
        if len(day) != 10:
            continue
        legs = row.get("picks") or row.get("legs") or []
        if not isinstance(legs, list):
            legs = []
        sport = sport_bucket(legs)
        track = str(track_for(row) or "manual")
        sport_key = (day, sport)
        track_key = (day, track)
        sport_map.setdefault(sport_key, {"date": day, "sport": sport, **_money_bucket()})
        track_map.setdefault(track_key, {"date": day, "track": track, **_money_bucket()})
        _add_settled(sport_map[sport_key], row, stake_fallback=stake_fallback)
        _add_settled(track_map[track_key], row, stake_fallback=stake_fallback)
    sport_rows = [_finish_money(v) for v in sport_map.values() if v["tickets"]]
    track_rows = [_finish_money(v) for v in track_map.values() if v["tickets"]]
    sport_rows.sort(key=lambda r: (str(r["date"]), str(r["sport"])))
    track_rows.sort(key=lambda r: (str(r["date"]), str(r["track"])))
    return {"sport_daily": sport_rows, "track_daily": track_rows}


def _leg_key(day: str, leg: dict[str, Any]) -> tuple[str, str, str, str, str, str]:
    player = " ".join(str(leg.get("player") or "").strip().lower().split())
    prop = " ".join(str(leg.get("prop_type") or leg.get("prop") or "").strip().lower().split())
    try:
        line = f"{float(leg.get('line')):.2f}"
    except (TypeError, ValueError):
        line = str(leg.get("line") or "")
    direction = str(leg.get("direction") or leg.get("dir") or "").strip().upper()
    if direction == "LOWER":
        direction = "UNDER"
    sport = str(leg.get("sport") or "").strip().upper() or "Unknown"
    return (day, player, prop, line, direction, sport)


def gated_leg_rows(
    day: str,
    tickets: list[dict[str, Any]],
    marks_by_fp: dict[str, list[str]],
) -> list[dict[str, Any]]:
    """Unique HIT/MISS gated legs for one slate, with slip break-even."""
    seen: dict[tuple[str, str, str, str, str, str], dict[str, Any]] = {}
    for ticket in tickets:
        fp = str(ticket.get("fingerprint") or "")
        marks = marks_by_fp.get(fp) or []
        legs = ticket.get("picks") or ticket.get("legs") or []
        if not isinstance(legs, list):
            continue
        be = break_even_rate(ticket.get("quoted_x"), ticket.get("n_legs") or len(legs))
        for i, leg in enumerate(legs):
            if not isinstance(leg, dict):
                continue
            face = face_of(leg.get("pick_type"))
            if face is None:
                continue
            mark = marks[i] if i < len(marks) else ""
            if mark not in {"HIT", "MISS"}:
                continue
            key = _leg_key(day, leg)
            slot = seen.get(key)
            if slot is None:
                slot = {
                    "date": day,
                    "sport": key[5],
                    "face": face,
                    "hit": 1 if mark == "HIT" else 0,
                    "be_sum": 0.0,
                    "be_n": 0,
                }
                seen[key] = slot
            if be is not None:
                slot["be_sum"] += be
                slot["be_n"] += 1
    buckets: dict[tuple[str, str], dict[str, Any]] = {}
    for slot in seen.values():
        key = (str(slot["sport"]), str(slot["face"]))
        agg = buckets.setdefault(
            key,
            {
                "date": day,
                "sport": slot["sport"],
                "face": slot["face"],
                "hits": 0,
                "decided": 0,
                "be_sum": 0.0,
                "be_n": 0,
            },
        )
        agg["hits"] += int(slot["hit"])
        agg["decided"] += 1
        agg["be_sum"] += float(slot["be_sum"])
        agg["be_n"] += int(slot["be_n"])
    out = []
    for agg in buckets.values():
        decided = int(agg["decided"])
        be_n = int(agg["be_n"])
        out.append(
            {
                "date": day,
                "sport": agg["sport"],
                "face": agg["face"],
                "hits": int(agg["hits"]),
                "decided": decided,
                "hit_rate": _r2((100.0 * agg["hits"] / decided) if decided else None),
                "break_even": _r2((100.0 * agg["be_sum"] / be_n) if be_n else None),
            }
        )
    out.sort(key=lambda r: (str(r["sport"]), str(r["face"])))
    return out


def _ticket_eval():
    """Ticket eval is the Card headline grader. Import lazily — workbook IO is heavy."""
    import sys

    root = Path(__file__).resolve().parents[1]
    scripts = str(root / "scripts")
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    import build_ticket_eval as te  # noqa: WPS433

    return te


def _card_dates(repo_root: Path) -> list[str]:
    dates: set[str] = set()
    folder = repo_root / "ui_runner" / "templates"
    for path in folder.glob("graded_props_????-??-??.json"):
        day = path.stem.replace("graded_props_", "")
        if len(day) == 10:
            dates.add(day)
    runs = repo_root / "ui_runner" / "data" / "ticket_runs"
    if runs.is_dir():
        for path in runs.iterdir():
            if path.is_dir() and len(path.name) == 10:
                dates.add(path.name)
    data = repo_root / "ui_runner" / "data"
    for path in data.glob("combined_slate_tickets_????-??-??.json"):
        day = path.stem.replace("combined_slate_tickets_", "")
        if len(day) == 10:
            dates.add(day)
    return sorted(dates)


def _eval_leg_grades(te: Any, ticket: dict[str, Any], indices: dict, injury: Any) -> list[str]:
    grades: list[str] = []
    for leg in ticket.get("legs") or []:
        if not isinstance(leg, dict):
            continue
        row = te._match_leg_to_row_multi(leg, indices)
        try:
            line_f = float(leg.get("line"))
        except (TypeError, ValueError):
            line_f = None
        direction = str(leg.get("direction") or "").strip().upper()
        actual = row["actual"] if row else None
        grade_raw = row["grade_raw"] if row else ""
        void_note = row.get("void_note", "") if row else ""
        if row and row.get("line") is not None and line_f is None:
            line_f = row["line"]
        grade = te._leg_grade(actual, line_f, direction, grade_raw, void_note)
        grade = te._resolve_void_pending_if_injury_dnp(
            grade, leg, actual, line_f, grade_raw, void_note, injury
        )
        grades.append(str(grade or "UNGRADED"))
    return grades


def _marks_from_eval(grades: list[str]) -> list[str]:
    out = []
    for grade in grades:
        if grade == "UNGRADED":
            out.append("PENDING")
        elif grade in {"HIT", "MISS", "VOID"}:
            out.append(grade)
        else:
            out.append("PENDING")
    return out


def _row_from_eval_outcome(
    *,
    day: str,
    group_name: str,
    track: str,
    ticket: dict[str, Any],
    marks: list[str],
    outcome: dict[str, Any],
) -> dict[str, Any] | None:
    """Map ticket_eval money onto the Income settled-row shape. Skip headline exclusions."""
    if outcome.get("pending"):
        return None
    if any(mark == "PENDING" for mark in marks):
        return None
    if marks and all(mark == "VOID" for mark in marks):
        return None
    result_raw = str(outcome.get("result") or "")
    if result_raw == "VOID_LOSS":
        return None
    if result_raw in {"WIN", "SWEEP"}:
        result, status = "WIN", "win"
    elif result_raw == "MIN GUARANTEE":
        result, status = "CASH", "cash"
    elif result_raw == "LOSS":
        result, status = "LOSS", "loss"
    else:
        return None
    picks = []
    for leg in ticket.get("legs") or []:
        if not isinstance(leg, dict) or not str(leg.get("player") or "").strip():
            continue
        picks.append(
            {
                "sport": str(leg.get("sport") or ""),
                "player": str(leg.get("player") or "").strip(),
                "prop_type": str(leg.get("prop_type") or leg.get("prop") or "").strip(),
                "direction": str(leg.get("direction") or leg.get("dir") or "").strip().upper(),
                "line": leg.get("line"),
                "pick_type": str(leg.get("pick_type") or ""),
            }
        )
    try:
        net = float(outcome.get("net_10") or 0.0)
    except (TypeError, ValueError):
        net = 0.0
    n_legs = len(picks) or len(marks)
    quoted = card_quoted_x(ticket, n_legs)
    from ui_runner.placed_pnl import ticket_fingerprint

    fingerprint = ticket_fingerprint(picks)
    return {
        "slate_date": day,
        "fingerprint": fingerprint,
        "group_name": group_name,
        "track": track,
        "stake": CARD_STAKE,
        "n_legs": n_legs,
        "legs": marks,
        "picks": picks,
        "quoted_x": quoted,
        "status": status,
        "result": result,
        "net": round(net, 2),
        "returned": round(CARD_STAKE + net, 2),
    }


def settle_card_day(repo_root: Path, day: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Settle playable-card tickets for one date at $10. Returns (settled, leg rows).

    Uses the same ticket card, group filter, actuals, and money model as
    ``build_ticket_eval`` so sport nets add up to the Card daily total.
    """
    from utils.ticket_100_pool import ticket_excluded_from_winrate

    te = _ticket_eval()
    path = te.find_ticket_payload_path(day)
    if path is None:
        return [], []
    try:
        payload = te._load_tickets(path, day)
        te._enrich_payload_ticket_payouts(payload, day)
        issued = te.is_issued_ticket_card(path)
        payload = te._filter_payload_groups(
            payload,
            drop_duplicate_players=not issued,
            leg_hygiene=not issued,
        )
    except Exception:
        return [], []
    tennis = te._resolve_tennis_match_date_from_payload(day, payload)
    candidates = te._dated_candidates(day, tennis_match_date=tennis)
    merge_dates, _ = te.resolve_ticket_eval_graded_merge_dates(day, payload, [])
    indices = te._load_actuals_indices(
        candidates, merge_dates, slate_date=day, payload=payload
    )
    injury = te._injury_dnp_by_sport(merge_dates)
    settled: list[dict[str, Any]] = []
    marks_by_fp: dict[str, list[str]] = {}
    for group in payload.get("groups") or []:
        if not isinstance(group, dict):
            continue
        gname = str(group.get("group_name") or "")
        track = card_track_for_group(gname)
        if track is None:
            continue
        for ticket in group.get("tickets") or []:
            if not isinstance(ticket, dict):
                continue
            if ticket_excluded_from_winrate(ticket, gname):
                continue
            grades = _eval_leg_grades(te, ticket, indices, injury)
            marks = _marks_from_eval(grades)
            outcome = te._ticket_eval_money_outcome(gname, grades, ticket)
            row = _row_from_eval_outcome(
                day=day,
                group_name=gname,
                track=track,
                ticket=ticket,
                marks=marks,
                outcome=outcome if isinstance(outcome, dict) else {},
            )
            if row is None:
                continue
            settled.append(row)
            marks_by_fp[str(row.get("fingerprint") or "")] = list(row.get("legs") or [])
    legs = gated_leg_rows(day, settled, marks_by_fp)
    return settled, legs


def build_income_ticket_views(
    repo_root: Path,
    *,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    dates: list[str] | None = None,
) -> dict[str, Any]:
    if dates is None:
        dates = _card_dates(repo_root)
        if lookback_days > 0 and dates:
            dates = dates[-lookback_days:]
    sport_daily: list[dict[str, Any]] = []
    track_daily: list[dict[str, Any]] = []
    leg_daily: list[dict[str, Any]] = []
    used: list[str] = []
    for day in dates:
        settled, legs = settle_card_day(repo_root, day)
        if not settled and not legs:
            continue
        rolled = views_from_settled(
            settled,
            stake_fallback=CARD_STAKE,
            track_for=lambda row: row.get("track") or "mixer",
        )
        sport_daily.extend(rolled["sport_daily"])
        track_daily.extend(rolled["track_daily"])
        leg_daily.extend(legs)
        used.append(day)
    built = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {
        "built_at": built,
        "source": "ticket_eval card + actuals",
        "stake_per_ticket": CARD_STAKE,
        "dates": used,
        "date_min": used[0] if used else None,
        "date_max": used[-1] if used else None,
        "sport_daily": sport_daily,
        "track_daily": track_daily,
        "leg_daily": leg_daily,
    }


def _merge_views(existing: dict[str, Any], fresh: dict[str, Any], dates: list[str]) -> dict[str, Any]:
    drop = {str(d)[:10] for d in dates}
    out = dict(fresh)
    for key in ("sport_daily", "track_daily", "leg_daily"):
        kept = [
            row
            for row in (existing.get(key) or [])
            if isinstance(row, dict) and str(row.get("date") or "")[:10] not in drop
        ]
        kept.extend(fresh.get(key) or [])
        kept.sort(key=lambda r: (str(r.get("date") or ""), str(r.get("sport") or r.get("track") or ""), str(r.get("face") or "")))
        out[key] = kept
    used = sorted(
        {
            str(row.get("date") or "")[:10]
            for key in ("sport_daily", "track_daily", "leg_daily")
            for row in out.get(key) or []
            if isinstance(row, dict) and len(str(row.get("date") or "")[:10]) == 10
        }
    )
    out["dates"] = used
    out["date_min"] = used[0] if used else None
    out["date_max"] = used[-1] if used else None
    return out


def write_income_ticket_views(
    repo_root: Path,
    *,
    templates_dir: Path | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    dates: list[str] | None = None,
) -> dict[str, Any]:
    payload = build_income_ticket_views(repo_root, lookback_days=lookback_days, dates=dates)
    if dates:
        existing = load_income_ticket_views(repo_root, templates_dir=templates_dir)
        if isinstance(existing, dict):
            payload = _merge_views(existing, payload, dates)
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    written: list[str] = []
    for path in views_paths(repo_root, templates_dir=templates_dir):
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            written.append(str(path))
        except OSError:
            continue
    payload["_written"] = written
    return payload


def manual_views_from_settled(settled: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    rolled = views_from_settled(
        settled,
        stake_fallback=20.0,
        track_for=lambda row: manual_track(
            str(row.get("group_name") or ""),
            row.get("picks") or [],
        ),
    )
    marks_by_fp = {
        str(row.get("fingerprint") or ""): list(row.get("legs") or [])
        for row in settled
        if isinstance(row, dict)
    }
    by_day: dict[str, list[dict[str, Any]]] = {}
    for row in settled:
        if not isinstance(row, dict):
            continue
        day = str(row.get("slate_date") or "")[:10]
        if len(day) == 10:
            by_day.setdefault(day, []).append(row)
    legs: list[dict[str, Any]] = []
    for day, rows in sorted(by_day.items()):
        legs.extend(gated_leg_rows(day, rows, marks_by_fp))
    rolled["leg_daily"] = legs
    return rolled
