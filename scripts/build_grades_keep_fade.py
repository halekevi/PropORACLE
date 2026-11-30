#!/usr/bin/env python3
"""
Build a compact Grades keep / fade / watch ledger for Props Board.

Reads data/graded_analysis_latest.json (Matrix + Best/Worst + player ranks).
Writes data/grades_keep_fade_latest.json and mirrors into ui_runner/templates + mobile/www.

Observe-only: sorts / badges the board. Does not change ticket gates.

Usage:
  py -3.14 scripts/build_grades_keep_fade.py
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_REPO = Path(__file__).resolve().parent.parent
_IN = _REPO / "data" / "graded_analysis_latest.json"
_OUT = _REPO / "data" / "grades_keep_fade_latest.json"
_MIRRORS = (
    _REPO / "ui_runner" / "templates" / "grades_keep_fade_latest.json",
    _REPO / "mobile" / "www" / "grades_keep_fade_latest.json",
)

MIN_N = 20
KEEP_HR = 0.60
FADE_HR = 0.50


def _f(v: Any, default: float = 0.0) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def _i(v: Any, default: int = 0) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _slice_key(s: dict) -> str:
    sport = str(s.get("sport") or "").strip().upper()
    pick = str(s.get("pick_type") or "").strip().lower()
    direction = str(s.get("direction") or "").strip().upper()
    tier = str(s.get("tier") or "").strip().upper()
    return f"{sport}|{pick}|{direction}|{tier}"


def _prop_key(p: dict) -> str:
    prop = str(p.get("prop_type") or "").strip().casefold()
    direction = str(p.get("direction") or "").strip().upper()
    return f"{prop}|{direction}"


def _player_key(p: dict) -> str:
    name = str(p.get("player") or "").strip().casefold()
    sport = str(p.get("sport") or "").strip().upper()
    return f"{name}|{sport}"


def build_ledger(analysis: dict, *, min_n: int = MIN_N) -> dict[str, Any]:
    keep_slices: list[dict] = []
    fade_slices: list[dict] = []
    watch_slices: list[dict] = []

    for s in analysis.get("top_slices") or []:
        if not isinstance(s, dict):
            continue
        n = _i(s.get("n"))
        hr = _f(s.get("hit_rate"))
        if n < min_n:
            continue
        row = {
            "key": _slice_key(s),
            "sport": str(s.get("sport") or "").strip().upper(),
            "pick_type": str(s.get("pick_type") or "").strip().lower(),
            "direction": str(s.get("direction") or "").strip().upper(),
            "tier": str(s.get("tier") or "").strip().upper(),
            "hit_rate": round(hr, 4),
            "n": n,
            "label": (
                f"{str(s.get('sport') or '').upper()} "
                f"{str(s.get('pick_type') or '').title()} "
                f"{str(s.get('direction') or '').upper()} "
                f"Tier {str(s.get('tier') or '').upper()} "
                f"· {hr:.0%} (n={n})"
            ),
        }
        pick = row["pick_type"]
        # Demons never Keep even if a thin slice looked ok.
        if pick == "demon" or hr < FADE_HR:
            fade_slices.append(row)
        elif hr >= KEEP_HR and pick != "demon":
            keep_slices.append(row)
        else:
            watch_slices.append(row)

    for s in analysis.get("avoid_slices") or []:
        if not isinstance(s, dict):
            continue
        n = _i(s.get("n"))
        hr = _f(s.get("hit_rate"), 1.0)
        if n < min_n or hr >= FADE_HR:
            continue
        key = _slice_key(s)
        if any(x["key"] == key for x in fade_slices):
            continue
        fade_slices.append(
            {
                "key": key,
                "sport": str(s.get("sport") or "").strip().upper(),
                "pick_type": str(s.get("pick_type") or "").strip().lower(),
                "direction": str(s.get("direction") or "").strip().upper(),
                "tier": str(s.get("tier") or "").strip().upper(),
                "hit_rate": round(hr, 4),
                "n": n,
                "label": (
                    f"{str(s.get('sport') or '').upper()} "
                    f"{str(s.get('pick_type') or '').title()} "
                    f"{str(s.get('direction') or '').upper()} "
                    f"Tier {str(s.get('tier') or '').upper()} "
                    f"· {hr:.0%} (n={n})"
                ),
            }
        )

    keep_props: list[dict] = []
    fade_props: list[dict] = []
    for p in analysis.get("prop_type_rankings") or []:
        if not isinstance(p, dict):
            continue
        n = _i(p.get("n"))
        hr = _f(p.get("hit_rate"))
        if n < min_n:
            continue
        row = {
            "key": _prop_key(p),
            "prop_type": str(p.get("prop_type") or "").strip(),
            "direction": str(p.get("direction") or "").strip().upper(),
            "hit_rate": round(hr, 4),
            "n": n,
            "label": f"{p.get('prop_type')} {p.get('direction')} · {hr:.0%} (n={n})",
        }
        if hr >= KEEP_HR:
            keep_props.append(row)
        elif hr < FADE_HR:
            fade_props.append(row)

    pr = analysis.get("player_rankings") or {}
    hot_players = []
    cold_players = []
    for p in pr.get("top_30") or []:
        if isinstance(p, dict) and p.get("player") and _i(p.get("n")) >= min_n:
            hot_players.append(
                {
                    "key": _player_key(p),
                    "player": str(p.get("player")).strip(),
                    "sport": str(p.get("sport") or "").strip().upper(),
                    "hit_rate": round(_f(p.get("hit_rate")), 4),
                    "n": _i(p.get("n")),
                }
            )
    for p in pr.get("bottom_20") or []:
        if isinstance(p, dict) and p.get("player") and _i(p.get("n")) >= min_n:
            cold_players.append(
                {
                    "key": _player_key(p),
                    "player": str(p.get("player")).strip(),
                    "sport": str(p.get("sport") or "").strip().upper(),
                    "hit_rate": round(_f(p.get("hit_rate")), 4),
                    "n": _i(p.get("n")),
                }
            )

    # Lookup maps for the board (fast client-side match).
    slice_tag = {}
    for row in keep_slices:
        slice_tag[row["key"]] = {"tag": "KEEP", "hit_rate": row["hit_rate"], "n": row["n"]}
    for row in fade_slices:
        slice_tag[row["key"]] = {"tag": "FADE", "hit_rate": row["hit_rate"], "n": row["n"]}
    for row in watch_slices:
        slice_tag.setdefault(
            row["key"], {"tag": "WATCH", "hit_rate": row["hit_rate"], "n": row["n"]}
        )

    prop_hr = {}
    for row in keep_props + fade_props:
        prop_hr[row["key"]] = {"hit_rate": row["hit_rate"], "n": row["n"]}

    player_tag = {}
    for row in hot_players:
        player_tag[row["key"]] = {"tag": "HOT", "hit_rate": row["hit_rate"], "n": row["n"]}
    for row in cold_players:
        player_tag[row["key"]] = {"tag": "COLD", "hit_rate": row["hit_rate"], "n": row["n"]}

    dr = analysis.get("date_range") or {}
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "graded_analysis_latest.json",
        "date_range": {"min": dr.get("min"), "max": dr.get("max")},
        "min_n": min_n,
        "rules": {
            "keep_hr": KEEP_HR,
            "fade_hr": FADE_HR,
            "note": (
                "KEEP = Matrix/Best cells ≥60% with n≥min_n (Demons excluded). "
                "FADE = avoid cells <50% or Demon. "
                "WATCH = in-between. Board grades_edge = cell_hr × (L5/5); observe-only."
            ),
        },
        "summary": {
            "keep": [r["label"] for r in keep_slices[:8]],
            "fade": [r["label"] for r in fade_slices[:8]],
            "watch": [r["label"] for r in watch_slices[:6]],
            "keep_props": [r["label"] for r in keep_props[:8]],
            "fade_props": [r["label"] for r in fade_props[:8]],
        },
        "lookups": {
            "slices": slice_tag,
            "props": prop_hr,
            "players": player_tag,
        },
        "counts": {
            "keep_slices": len(keep_slices),
            "fade_slices": len(fade_slices),
            "watch_slices": len(watch_slices),
            "keep_props": len(keep_props),
            "fade_props": len(fade_props),
            "hot_players": len(hot_players),
            "cold_players": len(cold_players),
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--min-n", type=int, default=MIN_N)
    ap.add_argument("--input", type=Path, default=_IN)
    ap.add_argument("--output", type=Path, default=_OUT)
    args = ap.parse_args()

    if not args.input.is_file():
        print(f"missing {args.input}")
        return 1
    analysis = json.loads(args.input.read_text(encoding="utf-8"))
    ledger = build_ledger(analysis, min_n=args.min_n)
    text = json.dumps(ledger, indent=2, ensure_ascii=False) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(text, encoding="utf-8")
    print(f"Wrote {args.output}")
    for m in _MIRRORS:
        m.parent.mkdir(parents=True, exist_ok=True)
        m.write_text(text, encoding="utf-8")
        print(f"Mirrored {m.relative_to(_REPO)}")
    c = ledger["counts"]
    print(
        f"KEEP slices={c['keep_slices']} props={c['keep_props']} | "
        f"FADE slices={c['fade_slices']} props={c['fade_props']} | "
        f"WATCH={c['watch_slices']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
