#!/usr/bin/env python3
"""CHECK-FIRST: compare full PP board vs in_game=false-only using saved raw captures.

No PrizePicks network I/O. Reads data/cache/pp_raw/**/*.json.gz

Decision rule (do NOT ship filter unless safe):
  Skipping in_game=true must not drop any real pregame/shooting/combo props
  (Two Pointers Attempted, FG Attempted, PRA, Rebounds, Points, …).
"""
from __future__ import annotations

import argparse
import gzip
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PROTECTED = {
    "two pointers attempted",
    "fg attempted",
    "field goals attempted",
    "pra",
    "rebounds",
    "points",
    "pts",
    "assists",
    "3-pt made",
    "3pt made",
    "three pointers made",
    "ft attempted",
    "free throws attempted",
}


def _norm_prop(s: str) -> str:
    return re.sub(r"\s+", " ", str(s or "").strip().lower())


def _load_pages(path: Path) -> list[dict[str, Any]]:
    raw = gzip.open(path, "rt", encoding="utf-8").read() if path.suffix == ".gz" else path.read_text(encoding="utf-8")
    raw = raw.strip()
    if not raw:
        return []
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError:
        # concatenated page objects
        try:
            obj = json.loads("[" + raw.replace("}{", "},{") + "]")
        except json.JSONDecodeError:
            return []
    if isinstance(obj, list):
        return [x for x in obj if isinstance(x, dict)]
    if isinstance(obj, dict):
        return [obj]
    return []


def _proj_rows(pages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for page in pages:
        included = {str(x.get("id")): x for x in (page.get("included") or []) if isinstance(x, dict)}
        for obj in page.get("data") or []:
            if not isinstance(obj, dict):
                continue
            attrs = obj.get("attributes") or {}
            if not isinstance(attrs, dict):
                attrs = {}
            # Resolve player name when present on included
            player = attrs.get("player_name") or attrs.get("name") or ""
            rel = (obj.get("relationships") or {}).get("new_player") or {}
            data = rel.get("data") if isinstance(rel, dict) else None
            if isinstance(data, dict) and data.get("id") in included:
                inc_attrs = included[str(data["id"])].get("attributes") or {}
                player = inc_attrs.get("name") or player
            prop = (
                attrs.get("stat_type")
                or attrs.get("projection_type")
                or attrs.get("line_score_type")
                or attrs.get("odds_type")
                or ""
            )
            in_game = attrs.get("in_game")
            if in_game is None:
                in_game = attrs.get("is_live")
            # Some partner dumps omit the flag; treat missing as unknown.
            rows.append(
                {
                    "id": str(obj.get("id") or ""),
                    "player": str(player or ""),
                    "prop": str(prop or ""),
                    "line": attrs.get("line_score"),
                    "in_game": in_game,
                    "odds_type": attrs.get("odds_type") or attrs.get("rank") or "",
                }
            )
    return rows


def analyze_capture(path: Path) -> dict[str, Any]:
    rows = _proj_rows(_load_pages(path))
    by_flag: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        key = str(r.get("in_game")).lower() if r.get("in_game") is not None else "unknown"
        by_flag[key].append(r)

    def keyset(rs: list[dict[str, Any]]) -> set[tuple[str, str, str]]:
        out: set[tuple[str, str, str]] = set()
        for r in rs:
            out.add((_norm_prop(r["player"]), _norm_prop(r["prop"]), str(r.get("line"))))
        return out

    full = keyset(rows)
    pregame = keyset(by_flag.get("false", []) + by_flag.get("0", []))
    live = keyset(by_flag.get("true", []) + by_flag.get("1", []))
    unknown = keyset(by_flag.get("unknown", []))

    # If we only kept pregame (in_game=false), what disappears from full?
    dropped = full - pregame if pregame else set()
    # Protected props among dropped
    protected_dropped = [
        {"player": p, "prop": prop, "line": line}
        for (p, prop, line) in sorted(dropped)
        if prop in PROTECTED or any(prop.startswith(x) for x in PROTECTED)
    ]
    prop_counts = Counter(_norm_prop(r["prop"]) for r in rows)
    return {
        "path": str(path),
        "n_rows": len(rows),
        "n_full": len(full),
        "n_pregame_flag": len(pregame),
        "n_live_flag": len(live),
        "n_unknown_flag": len(unknown),
        "in_game_value_counts": {k: len(v) for k, v in by_flag.items()},
        "dropped_if_pregame_only": len(dropped),
        "protected_dropped_count": len(protected_dropped),
        "protected_dropped_sample": protected_dropped[:20],
        "top_props": prop_counts.most_common(15),
        "safe_to_skip_in_game": bool(pregame) and len(protected_dropped) == 0 and len(dropped) == 0,
        "recommendation": (
            "SKIP_IN_GAME_OK"
            if (pregame and len(protected_dropped) == 0 and len(dropped) == 0)
            else "LEAVE_IN_GAME_INTACT"
        ),
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--raw-root",
        default=str(ROOT / "data" / "cache" / "pp_raw"),
        help="Saved PP captures root",
    )
    ap.add_argument("--sport", default="NBA", help="Sport prefix in filename (NBA, CBB, …)")
    ap.add_argument("--json-out", default="")
    args = ap.parse_args()
    root = Path(args.raw_root)
    sport = str(args.sport).strip().upper()
    files = sorted(root.rglob(f"{sport}__*.json*"), key=lambda p: p.stat().st_mtime, reverse=True)
    files = [p for p in files if p.is_file() and p.stat().st_size > 1000]
    if not files:
        print(json.dumps({"error": "no_captures", "sport": sport, "root": str(root)}, indent=2))
        return 2
    # Prefer captures that include BOTH pregame + live flags (true filter test).
    scored: list[tuple[int, dict[str, Any]]] = []
    for p in files[:20]:
        rep = analyze_capture(p)
        score = 0
        if rep["n_pregame_flag"] and rep["n_live_flag"]:
            score = 3
        elif rep["n_live_flag"]:
            score = 2
        elif rep["n_pregame_flag"]:
            score = 1
        scored.append((score, rep))
    scored.sort(key=lambda x: (x[0], x[1]["n_rows"]), reverse=True)
    primary = scored[0][1]
    # Also treat protected props that exist ONLY on live rows as blockers.
    if primary.get("n_live_flag", 0) > 0 and primary.get("n_pregame_flag", 0) > 0:
        # safe_to_skip already uses dropped set; force leave-intact if any protected dropped
        if primary["protected_dropped_count"] > 0:
            primary["safe_to_skip_in_game"] = False
            primary["recommendation"] = "LEAVE_IN_GAME_INTACT"
    print(json.dumps(primary, indent=2))
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(primary, indent=2) + "\n", encoding="utf-8")
    print(
        f"recommendation={primary['recommendation']} protected_dropped={primary['protected_dropped_count']} "
        f"dropped={primary['dropped_if_pregame_only']}",
        file=sys.stderr,
    )
    # Exit 0 = analyzed; never auto-ships a filter.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
