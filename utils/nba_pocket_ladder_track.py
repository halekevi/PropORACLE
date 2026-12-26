"""NBA pocket★ladder forward track. Logged only. Not placed / not on /tickets.

Rule (confirmed 2026-11-02): pocket minutes = L5 MPG bands
(LOW ≤20 / MEDIUM ≤30 / HIGH >30), not season Min Tier. Season tier stays
visible for role-change context (e.g. Cameron Johnson HIGH→MEDIUM).

★ladder cells (Goblin 10/5|9/5, Std OVER 8/4, Std UNDER 9/5) are appended to
``data/reports/track_comparison.jsonl`` with track ``nba_pocket_ladder`` and
``placed`` false. Grade them as their own group — no history yet as of
2026-11-02.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

TRACK = "nba_pocket_ladder"
_LOG = Path(__file__).resolve().parents[1] / "data" / "reports" / "track_comparison.jsonl"


def _clean(v: object) -> str:
    return str(v or "").strip()


def _leg_key(row: Mapping[str, Any]) -> str:
    return "|".join(
        [
            _clean(row.get("player")).lower(),
            _clean(row.get("prop") or row.get("prop_type")).lower(),
            _clean(row.get("pick_type")).lower(),
            _clean(row.get("side") or row.get("dir") or row.get("Direction")).upper(),
            _clean(row.get("line")),
            _clean(row.get("nba_pocket_cell") or row.get("ladder_cell")),
        ]
    )


def pocket_ladder_leg_record(
    row: Mapping[str, Any],
    *,
    date: str,
) -> dict[str, Any] | None:
    """One ★ladder leg for the forward book. None when not a ladder hit."""
    if not bool(row.get("nba_pocket_ladder")):
        return None
    tag = _clean(row.get("nba_pocket_highlight") or row.get("nba_pocket_tag"))
    if "★" not in tag and "POCKET" not in tag.upper():
        return None
    return {
        "track": TRACK,
        "placed": False,
        "date": str(date)[:10],
        "sport": _clean(row.get("sport") or "NBA").upper() or "NBA",
        "player": _clean(row.get("player")),
        "prop": _clean(row.get("prop") or row.get("prop_type")),
        "pick_type": _clean(row.get("pick_type")),
        "direction": _clean(row.get("side") or row.get("dir") or row.get("Direction")).upper(),
        "line": row.get("line"),
        "team": _clean(row.get("team")),
        "opp": _clean(row.get("opp_team") or row.get("opp")),
        "matchup": _clean(row.get("matchup")),
        "pocket_tag": tag,
        "ladder_cell": _clean(row.get("nba_pocket_cell")),
        "minutes_tier_season": _clean(row.get("minutes_tier") or row.get("Min Tier")),
        "minutes_tier_l5": _clean(
            row.get("minutes_tier_l5")
            or row.get("Min Tier L5")
            or row.get("nba_pocket_minutes")
        ),
        "min_last5_avg": row.get("min_last5_avg"),
        "minutes_flag": _clean(row.get("minutes_flag") or row.get("Minutes Flag")),
        "def_tier": _clean(row.get("def") or row.get("Def Tier")),
        "shot_role": _clean(row.get("shot_role") or row.get("Shot Role")),
        "l5_over": row.get("l5_over"),
        "l5_under": row.get("l5_under"),
        "l10_over": row.get("l10_over"),
        "l10_under": row.get("l10_under"),
        "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def record_nba_pocket_ladder_legs(
    rows: Iterable[Mapping[str, Any]],
    *,
    date: str,
    log_path: Path | None = None,
) -> dict[str, Any]:
    """Append unique ★ladder legs for ``date``; replace prior same-date+key lines."""
    path = log_path or _LOG
    path.parent.mkdir(parents=True, exist_ok=True)
    date_s = str(date)[:10]

    fresh: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        rec = pocket_ladder_leg_record(row, date=date_s)
        if not rec:
            continue
        key = _leg_key(rec)
        if key in seen:
            continue
        seen.add(key)
        fresh.append(rec)

    kept: list[str] = []
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                o = json.loads(line)
            except json.JSONDecodeError:
                kept.append(line)
                continue
            if o.get("track") == TRACK and o.get("date") == date_s:
                # drop prior slate snapshot; rewrite below
                continue
            kept.append(line)

    with path.open("w", encoding="utf-8") as fh:
        for line in kept:
            fh.write(line + "\n")
        for rec in fresh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    by_cell: dict[str, int] = {}
    for rec in fresh:
        cell = rec.get("ladder_cell") or "?"
        by_cell[cell] = by_cell.get(cell, 0) + 1
    return {
        "track": TRACK,
        "date": date_s,
        "n": len(fresh),
        "by_cell": by_cell,
        "path": str(path),
    }
