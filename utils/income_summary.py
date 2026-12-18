"""Precomputed Income summary for /income (no graded_props scans).

Built from grade_history.json after each ticket-eval / sync. The page and
``/income/health`` read this file only — last-built stamp, not live rescans.

Tabs stay separate (never one combined total):
  card | g70 | manual | paper

Within card/g70, pick_blocks are Goblin / Standard / Demon / Discount.
Paper is its own tab and is excluded from Card / G70 / Manual.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from utils.income_tracks import (
    G70_START,
    is_card_track,
    is_g70_track,
    is_paper_track,
    norm_track,
)
from utils.proporacle_data_root import load_best_grade_history_runs, persistent_data_dir

SUMMARY_NAME = "income_summary.json"
STAKE_PER_TICKET = 10.0
DEFAULT_CHART_DAYS = 30
DEFAULT_TABLE_DAYS = 30
PICK_BLOCK_KEYS = ("goblin", "standard", "demon", "discount")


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


def _i(v: object, default: int = 0) -> int:
    try:
        return int(float(v))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def summary_write_paths(repo_root: Path, *, templates_dir: Path | None = None) -> list[Path]:
    td = templates_dir or (repo_root / "ui_runner" / "templates")
    return [
        persistent_data_dir(repo_root) / SUMMARY_NAME,
        repo_root / "data" / SUMMARY_NAME,
        td / SUMMARY_NAME,
        repo_root / "mobile" / "www" / "data" / SUMMARY_NAME,
    ]


def summary_read_paths(repo_root: Path, *, templates_dir: Path | None = None) -> list[Path]:
    """Newest-first candidates for the Income page."""
    paths = summary_write_paths(repo_root, templates_dir=templates_dir)
    # Prefer persistent / data over bundled templates when both exist.
    return paths


def load_income_summary(
    repo_root: Path, *, templates_dir: Path | None = None
) -> dict[str, Any] | None:
    best: dict[str, Any] | None = None
    best_ts = ""
    for path in summary_read_paths(repo_root, templates_dir=templates_dir):
        if not path.is_file():
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict):
            continue
        ts = str(raw.get("built_at") or "")
        if best is None or ts > best_ts:
            best = raw
            best_ts = ts
    return best


def _row_from_history(r: dict[str, Any]) -> dict[str, Any] | None:
    d = str(r.get("date") or "").strip()[:10]
    if len(d) != 10:
        return None
    n_tickets = max(0, _i(r.get("n_tickets") if r.get("n_tickets") is not None else r.get("tickets")))
    wins = max(0, _i(r.get("wins")))
    guarantees = max(0, _i(r.get("guarantees")))
    losses = max(0, _i(r.get("losses")))
    void_loss_ct = max(0, _i(r.get("void_loss_ct")))
    decided = wins + guarantees + losses
    if decided <= 0:
        decided = n_tickets
    paid = wins + guarantees
    net_per_10 = float(r.get("net_per_10") or 0.0)
    if r.get("net_dollars") is not None:
        net_dollars = float(r.get("net_dollars") or 0.0)
    else:
        net_dollars = net_per_10 * n_tickets
    roi_pct = float(r.get("roi_pct") or 0.0)
    if n_tickets > 0 and abs(roi_pct) < 1e-12 and abs(net_dollars) > 1e-12:
        roi_pct = (net_dollars / (n_tickets * STAKE_PER_TICKET)) * 100.0
    track = norm_track(r.get("track")) or "legacy"
    return {
        "date": d,
        "track": track,
        "tickets": n_tickets,
        "wins": wins,
        "losses": losses,
        "guarantees": guarantees,
        "void_loss_ct": void_loss_ct,
        "decided": decided,
        "paid": paid,
        "net_dollars": _r2(net_dollars) or 0.0,
        "roi_pct": _r2(roi_pct) or 0.0,
        "win_rate": _r2((100.0 * paid / decided) if decided > 0 else None),
    }


def _aggregate_days(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse same-date rows (multiple tracks) into one day line for a tab."""
    by_date: dict[str, dict[str, Any]] = {}
    for r in rows:
        d = str(r.get("date") or "")[:10]
        if not d:
            continue
        agg = by_date.get(d)
        if agg is None:
            agg = {
                "date": d,
                "tickets": 0,
                "wins": 0,
                "losses": 0,
                "guarantees": 0,
                "void_loss_ct": 0,
                "decided": 0,
                "paid": 0,
                "net_dollars": 0.0,
            }
            by_date[d] = agg
        for k in ("tickets", "wins", "losses", "guarantees", "void_loss_ct", "decided", "paid"):
            agg[k] += _i(r.get(k))
        agg["net_dollars"] += float(r.get("net_dollars") or 0.0)
    out: list[dict[str, Any]] = []
    for d in sorted(by_date.keys()):
        agg = by_date[d]
        tickets = _i(agg["tickets"])
        decided = _i(agg["decided"])
        paid = _i(agg["paid"])
        net = _r2(agg["net_dollars"]) or 0.0
        roi = _r2((net / (tickets * STAKE_PER_TICKET) * 100.0) if tickets else 0.0) or 0.0
        out.append(
            {
                "date": d,
                "tickets": tickets,
                "wins": _i(agg["wins"]),
                "losses": _i(agg["losses"]),
                "guarantees": _i(agg["guarantees"]),
                "void_loss_ct": _i(agg["void_loss_ct"]),
                "decided": decided,
                "paid": paid,
                "net_dollars": net,
                "roi_pct": roi,
                "win_rate": _r2((100.0 * paid / decided) if decided else None),
            }
        )
    return out


def _headline_from_daily(daily: list[dict[str, Any]]) -> dict[str, Any]:
    tickets = sum(_i(r.get("tickets")) for r in daily)
    decided = sum(_i(r.get("decided")) for r in daily)
    paid = sum(_i(r.get("paid")) for r in daily)
    net = _r2(sum(float(r.get("net_dollars") or 0.0) for r in daily)) or 0.0
    dates = [str(r.get("date") or "")[:10] for r in daily if r.get("date")]
    win_rate = _r2((100.0 * paid / decided) if decided else None)
    roi = _r2((net / (tickets * STAKE_PER_TICKET) * 100.0) if tickets else 0.0) or 0.0
    return {
        "net_dollars": net,
        "win_rate_pct": win_rate,
        "tickets": tickets,
        "decided": decided,
        "paid": paid,
        "roi_pct": roi,
        "date_min": min(dates) if dates else None,
        "date_max": max(dates) if dates else None,
    }


def _pick_bucket(track: str) -> str | None:
    """Map history track → Goblin/Standard/Demon/Discount when possible."""
    t = norm_track(track)
    if t in {"goblin70", "goblin_only", "goblin_only_3leg"} or t.startswith("goblin"):
        return "goblin"
    if t in {"standard_only"} or t.startswith("standard"):
        return "standard"
    if "demon" in t:
        return "demon"
    if "discount" in t:
        return "discount"
    # Mixed MAIN card (Std+Gob) is not a single pick block.
    return None


def _empty_pick_block(*, note: str) -> dict[str, Any]:
    return {
        "available": False,
        "note": note,
        "headline": {
            "net_dollars": 0.0,
            "win_rate_pct": None,
            "tickets": 0,
            "decided": 0,
            "paid": 0,
            "roi_pct": 0.0,
            "date_min": None,
            "date_max": None,
        },
        "daily": [],
    }


def _pick_blocks_from_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by: dict[str, list[dict[str, Any]]] = {k: [] for k in PICK_BLOCK_KEYS}
    for r in rows:
        bucket = _pick_bucket(str(r.get("track") or ""))
        if bucket:
            by[bucket].append(r)
    out: dict[str, Any] = {}
    for key in PICK_BLOCK_KEYS:
        part = by[key]
        if not part:
            out[key] = _empty_pick_block(
                note="No graded history rows tagged for this pick type yet."
            )
            continue
        daily = _aggregate_days(part)
        out[key] = {
            "available": True,
            "note": None,
            "headline": _headline_from_daily(daily),
            "daily": daily,
        }
    return out


def _tab_payload(rows: list[dict[str, Any]], *, label: str) -> dict[str, Any]:
    daily = _aggregate_days(rows)
    return {
        "label": label,
        "available": True,
        "headline": _headline_from_daily(daily),
        "daily": daily,
        "pick_blocks": _pick_blocks_from_rows(rows),
    }


def _paper_tab(repo_root: Path) -> dict[str, Any]:
    """Paper is separate — never rolled into Card/G70/Manual."""
    log = repo_root / "data" / "reports" / "paper_tickets" / "running_log.csv"
    daily: list[dict[str, Any]] = []
    if log.is_file():
        try:
            import csv

            with log.open(encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    d = str(row.get("date") or "")[:10]
                    if len(d) != 10:
                        continue
                    tickets = _i(row.get("tickets_built"))
                    wins = _i(row.get("tickets_won"))
                    voids = _i(row.get("tickets_void"))
                    # Paper log has no net yet — keep counts only.
                    daily.append(
                        {
                            "date": d,
                            "tickets": tickets,
                            "wins": wins,
                            "losses": max(0, tickets - wins - voids),
                            "guarantees": 0,
                            "void_loss_ct": voids,
                            "decided": max(0, tickets - voids),
                            "paid": wins,
                            "net_dollars": 0.0,
                            "roi_pct": 0.0,
                            "win_rate": _r2(
                                (100.0 * wins / tickets) if tickets else None
                            ),
                        }
                    )
        except OSError:
            daily = []
    daily.sort(key=lambda r: str(r.get("date") or ""))
    if not daily:
        return {
            "label": "Paper",
            "available": False,
            "note": "Paper tickets stay off real P&L until graded paper rows exist.",
            "headline": _headline_from_daily([]),
            "daily": [],
            "pick_blocks": {k: _empty_pick_block(note="Paper pick blocks not graded yet.") for k in PICK_BLOCK_KEYS},
        }
    return {
        "label": "Paper",
        "available": True,
        "note": "Paper only — excluded from Card / G70 / Manual.",
        "headline": _headline_from_daily(daily),
        "daily": daily,
        "pick_blocks": {k: _empty_pick_block(note="Paper pick blocks not graded yet.") for k in PICK_BLOCK_KEYS},
    }


def build_income_summary(
    repo_root: Path,
    *,
    templates_dir: Path | None = None,
    built_at: datetime | None = None,
) -> dict[str, Any]:
    td = templates_dir or (repo_root / "ui_runner" / "templates")
    runs = load_best_grade_history_runs(repo_root, templates_dir=td)
    rows: list[dict[str, Any]] = []
    for raw in runs:
        if not isinstance(raw, dict):
            continue
        # Never pull paper into Card/G70 even if mis-tagged.
        if is_paper_track(raw.get("track")) or bool(raw.get("paper")):
            continue
        row = _row_from_history(raw)
        if row:
            rows.append(row)

    card_rows = [r for r in rows if is_card_track(r.get("track")) and not is_g70_track(r.get("track"))]
    g70_rows = [r for r in rows if is_g70_track(r.get("track"))]

    ts = (built_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    built = ts.isoformat().replace("+00:00", "Z")

    return {
        "built_at": built,
        "source": "grade_history",
        "stake_per_ticket": STAKE_PER_TICKET,
        "g70_start": G70_START,
        "defaults": {
            "tab": "card",
            "chart_days": DEFAULT_CHART_DAYS,
            "table_days": DEFAULT_TABLE_DAYS,
        },
        "tabs": {
            "card": _tab_payload(card_rows, label="Card"),
            "g70": _tab_payload(g70_rows, label="G70"),
            "manual": {
                "label": "Manual",
                "available": False,
                "note": "Manual / placed slips load from the account API — not mixed into Card or G70.",
                "headline": _headline_from_daily([]),
                "daily": [],
                "pick_blocks": {
                    k: _empty_pick_block(note="Manual pick blocks come from placed slips.")
                    for k in PICK_BLOCK_KEYS
                },
            },
            "paper": _paper_tab(repo_root),
        },
        "history_rows": len(rows),
    }


def write_income_summary(
    repo_root: Path,
    *,
    templates_dir: Path | None = None,
    built_at: datetime | None = None,
) -> dict[str, Any]:
    payload = build_income_summary(
        repo_root, templates_dir=templates_dir, built_at=built_at
    )
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    written: list[str] = []
    for path in summary_write_paths(repo_root, templates_dir=templates_dir):
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            written.append(str(path))
        except OSError:
            continue
    payload["_written"] = written
    return payload
