"""Backfill tennis_match_games.json gaps (side path).

Aug 24–Sep 11 and Dec 7–9 are filled from ESPN scoreboards (Sackmann 2026
file only reaches 2026-05-25, so it cannot cover those dates). Aces / DF are
copied from Sackmann only where tourney dates overlap the cache.

  py -3.14 scripts/backfill_tennis_match_gaps.py
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
_TENNIS = _REPO / "Sports" / "Tennis"
sys.path.insert(0, str(_TENNIS / "scripts"))
sys.path.insert(0, str(_REPO))

from tennis_shared import (  # noqa: E402
    build_sackmann_player_index,
    ensure_sackmann_matches,
    iter_scoreboard_matches,
    load_match_games_cache,
    norm_key,
)

CACHE = _TENNIS / "cache" / "tennis_match_games.json"
GAP_RANGES = (("2026-08-24", "2026-09-11"), ("2026-12-07", "2026-12-09"))


def _daterange(a: str, b: str) -> list[str]:
    cur = date.fromisoformat(a)
    end = date.fromisoformat(b)
    out = []
    while cur <= end:
        out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _gap_dates() -> list[str]:
    out: list[str] = []
    for a, b in GAP_RANGES:
        out.extend(_daterange(a, b))
    return out


def _iso(d: object) -> str:
    s = str(d or "").strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10]


def _count(cache: dict) -> dict:
    dates: Counter[str] = Counter()
    n = aces = dfs = 0
    for v in cache.values():
        if not isinstance(v, list):
            continue
        for m in v:
            if not isinstance(m, dict):
                continue
            n += 1
            d = _iso(m.get("match_date_utc") or m.get("date"))
            if d:
                dates[d] += 1
            if m.get("aces") is not None:
                aces += 1
            if m.get("double_faults") is not None:
                dfs += 1
    gaps = set(_gap_dates())
    return {
        "matches": n,
        "with_aces": aces,
        "with_double_faults": dfs,
        "dates": len(dates),
        "date_min": min(dates) if dates else None,
        "date_max": max(dates) if dates else None,
        "gap_dates_present": sum(1 for d in gaps if dates.get(d, 0) > 0),
        "gap_dates_total": len(gaps),
        "gap_match_rows": int(sum(dates.get(d, 0) for d in gaps)),
    }


def main() -> int:
    cache = load_match_games_cache(CACHE)
    before = _count(cache)
    gaps = _gap_dates()
    added = 0
    seen: set[tuple[str, str]] = set()
    for lst in cache.values():
        if not isinstance(lst, list):
            continue
        for m in lst:
            if not isinstance(m, dict):
                continue
            aid = str(m.get("espn_athlete_id") or "")
            cid = str(m.get("competition_id") or "")
            if aid:
                seen.add((aid, cid))

    for day in gaps:
        ymd = day.replace("-", "")
        for tour in ("ATP", "WTA"):
            try:
                matches = list(iter_scoreboard_matches(tour, ymd))
            except Exception as exc:
                print(f"  [warn] ESPN {tour} {day}: {exc}")
                continue
            for m in matches:
                aid = str(m.get("espn_athlete_id") or "")
                cid = str(m.get("competition_id") or "").strip()
                key = (aid, cid or f"{m.get('match_date_utc')}|{m.get('opponent')}")
                if not aid or key in seen:
                    continue
                seen.add(key)
                m = dict(m)
                m["source"] = "espn_gap_backfill"
                cache.setdefault(aid, []).append(m)
                pk = str(m.get("player_key") or "").strip()
                if pk:
                    cache.setdefault(f"pk:{pk}", []).append(m)
                added += 1
        print(f"  ESPN gap day {day} done (added so far {added})")

    # Sackmann aces/DF on overlapping dates only (file ends ~2026-05-25).
    sack = ensure_sackmann_matches(force_fetch=False)
    idx = build_sackmann_player_index(sack)
    ace_writes = 0
    sack_max = None
    for rows in idx.values():
        for r in rows:
            d = _iso(r.get("date"))
            if d and (sack_max is None or d > sack_max):
                sack_max = d
    for key, lst in cache.items():
        if not isinstance(lst, list):
            continue
        for m in lst:
            if not isinstance(m, dict):
                continue
            if m.get("aces") is not None and m.get("double_faults") is not None:
                continue
            pk = str(m.get("player_key") or norm_key(m.get("player") or "")).strip()
            if key.startswith("pk:") and not pk:
                pk = key[3:]
            d = _iso(m.get("match_date_utc") or m.get("date"))
            if not pk or not d:
                continue
            cands = [r for r in (idx.get(pk) or []) if _iso(r.get("date")) == d]
            if not cands:
                continue
            rec = cands[0]
            if m.get("aces") is None and rec.get("aces") is not None:
                m["aces"] = rec.get("aces")
                ace_writes += 1
            if m.get("double_faults") is None and rec.get("double_faults") is not None:
                m["double_faults"] = rec.get("double_faults")
                ace_writes += 1

    for lst in cache.values():
        if isinstance(lst, list):
            lst.sort(key=lambda x: str(x.get("match_date_utc") or ""), reverse=True)

    CACHE.write_text(json.dumps(cache, indent=0), encoding="utf-8")
    after = _count(cache)
    report = {
        "before": before,
        "after": after,
        "added_espn_gap_entries": added,
        "ace_df_field_writes": ace_writes,
        "sackmann_date_max": sack_max,
        "sackmann_note": (
            "Sackmann 2026 combined file ends before the Aug–Dec cache window, "
            "so aces/DF stay empty on ESPN Sep–Dec rows until a newer Sackmann dump or ESPN serve stats."
        ),
        "gap_ranges": list(GAP_RANGES),
        "cache": str(CACHE),
    }
    out = _REPO / "data" / "reports" / "tennis_match_gap_backfill.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"WROTE {CACHE}")
    print(f"WROTE {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
