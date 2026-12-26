#!/usr/bin/env python3
"""Preregistered NBA minutes-tier as-of report (protocol minutes_tier_1.0).

Starters ≥28 / rotation 18–28 / bench <18 by as-of L5 mpg.
Goblin OVER + Standard O/U for Points, Rebounds, Assists.
Observe-only — no tickets.

  py -3.14 scripts/report_nba_minutes_tier_asof.py
"""
from __future__ import annotations

import json
import random
import re
import sqlite3
import sys
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from analyze_graded_history import (  # noqa: E402
    _norm_dir,
    _norm_pick,
    _norm_sport,
    _parse_hit,
)
from utils.comparison_tracks import wilson_band  # noqa: E402
from utils.dnp_zero_void import is_dnp_zero_actual  # noqa: E402

PROTOCOL = "minutes_tier_1.0"
WILSON_Z = 2.241402727604948
BOOT_DRAWS = 5000
BOOT_SEED = 20261031
BE_GOBLIN = 0.70
BE_STANDARD = 0.55
MIN_N = 100
MIN_NIGHTS = 5

OUT_JSON = ROOT / "data" / "reports" / "nba_minutes_tier_asof_latest.json"
OUT_MD = ROOT / "data" / "reports" / "nba_minutes_tier_asof_latest.md"
GRADED = ROOT / "ui_runner" / "templates"

PROPS = {
    "points": "pts",
    "rebounds": "reb",
    "assists": "ast",
}
TIERS = ("starter", "rotation", "bench")


def _db() -> Path | None:
    for p in (
        ROOT / "data" / "cache" / "proporacle_ref.db",
        ROOT / "Sports" / "NBA" / "data" / "cache" / "proporacle_ref.db",
    ):
        if p.is_file():
            return p
    return None


def _norm_player(s: object) -> str:
    t = unicodedata.normalize("NFKD", str(s or "").strip().lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]", "", t)


def _parse_date(raw: object) -> str | None:
    s = str(raw or "").strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    digits = re.sub(r"\D", "", s)
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def _wilson(hits: int, n: int) -> tuple[float | None, float | None]:
    band = wilson_band(hits, n, z=WILSON_Z)
    if not band:
        return None, None
    return float(band[0]), float(band[1])


def _night_band(rates: list[float]) -> tuple[float | None, float | None]:
    if not rates:
        return None, None
    rng = random.Random(BOOT_SEED)
    n = len(rates)
    stats = []
    for _ in range(BOOT_DRAWS):
        sample = [rates[rng.randrange(n)] for _ in range(n)]
        stats.append(sum(sample) / n)
    stats.sort()
    return stats[int(0.0125 * (BOOT_DRAWS - 1))], stats[int(0.9875 * (BOOT_DRAWS - 1))]


def _tier_from_mpg(mpg: float | None) -> str | None:
    if mpg is None:
        return None
    if mpg >= 28:
        return "starter"
    if mpg >= 18:
        return "rotation"
    return "bench"


def _cushion_bin(c: float | None) -> str:
    if c is None:
        return "unk"
    if c < 0:
        return "<0"
    if c < 1:
        return "0-1"
    if c < 2:
        return "1-2"
    return ">=2"


# --- box index: player -> [(date, minutes, pts, reb, ast), ...] ---


def _load_boxes() -> dict[str, list[tuple[str, float, float, float, float]]]:
    path = _db()
    out: dict[str, list[tuple[str, float, float, float, float]]] = defaultdict(list)
    if not path:
        return out
    con = sqlite3.connect(str(path))
    try:
        have = {r[1] for r in con.execute("PRAGMA table_info(nba)")}
        sw = "season_window" in have
        q = (
            "SELECT game_date, player, minutes, pts, reb, ast"
            + (", season_window" if sw else "")
            + " FROM nba"
        )
        for row in con.execute(q):
            gd = _parse_date(row[0])
            if not gd:
                continue
            if sw and str(row[6] or "").lower() == "preseason":
                continue
            pn = _norm_player(row[1])
            if not pn:
                continue
            try:
                mins = float(row[2]) if row[2] is not None else None
                pts = float(row[3]) if row[3] is not None else None
                reb = float(row[4]) if row[4] is not None else None
                ast = float(row[5]) if row[5] is not None else None
            except (TypeError, ValueError):
                continue
            if mins is None or mins != mins:
                continue
            out[pn].append(
                (
                    gd,
                    mins,
                    pts if pts == pts else 0.0,
                    reb if reb == reb else 0.0,
                    ast if ast == ast else 0.0,
                )
            )
    finally:
        con.close()
    for pn in out:
        out[pn].sort(key=lambda x: x[0])
    return out


_BOXES: dict[str, list[tuple[str, float, float, float, float]]] | None = None


def boxes() -> dict[str, list[tuple[str, float, float, float, float]]]:
    global _BOXES
    if _BOXES is None:
        _BOXES = _load_boxes()
    return _BOXES


def asof_l5(
    player: str, game_date: str, prop: str
) -> tuple[str | None, float | None, float | None, list[float]]:
    """Return (tier, mpg, cushion_worst_minus_line_helper_vals, prop_vals).

    Prop vals are last 5 before D; mpg is mean minutes of those 5.
    """
    gd = _parse_date(game_date)
    if not gd:
        return None, None, None, []
    col = {"points": 2, "rebounds": 3, "assists": 4}[prop]
    prior = [g for g in boxes().get(_norm_player(player), []) if g[0] < gd]
    if len(prior) < 5:
        return None, None, None, []
    window = prior[-5:]
    mpg = sum(g[1] for g in window) / 5.0
    vals = [float(g[col]) for g in window]
    return _tier_from_mpg(mpg), mpg, None, vals


def _load_raw() -> tuple[list[dict[str, Any]], dict[str, int]]:
    audits: dict[str, int] = defaultdict(int)
    rows: list[dict[str, Any]] = []
    for path in sorted(p for p in GRADED.glob("graded_props_*.json") if ".bak_" not in p.name):
        file_date = path.stem.replace("graded_props_", "")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        legs = data if isinstance(data, list) else (data.get("props") or data.get("legs") or [])
        if not isinstance(legs, list):
            continue
        for leg in legs:
            if _norm_sport(leg.get("sport")) != "NBA":
                continue
            pt = _norm_pick(leg.get("pick_type"))
            if pt not in {"goblin", "standard"}:
                continue
            prop = str(leg.get("prop") or "").strip().lower().replace("_", " ")
            if prop not in PROPS:
                continue
            side = _norm_dir(leg.get("direction") or leg.get("over_under"))
            if pt == "goblin" and side != "OVER":
                continue
            if pt == "standard" and side not in {"OVER", "UNDER"}:
                continue
            try:
                line = float(leg.get("line") if leg.get("line") is not None else leg.get("Line"))
            except (TypeError, ValueError):
                continue
            player = str(leg.get("player") or "").strip()
            if not player:
                continue
            gd = _parse_date(leg.get("game_date") or leg.get("Game Date") or file_date)
            if not gd:
                audits["no_date"] += 1
                continue
            board = _parse_date(leg.get("source_board_date") or leg.get("board_date") or file_date)
            if board and gd and board != gd:
                audits["date_mismatch"] += 1
                continue

            is_void = False
            result = str(leg.get("result") or "").strip().upper()
            if is_dnp_zero_actual(leg) or result in {"VOID", "DNP"}:
                is_void = True
            hit = None if is_void else _parse_hit(leg.get("result"))
            if not is_void and hit is None:
                if result in {"PUSH", "UNKNOWN", ""}:
                    audits["skip_result"] += 1
                    continue
                audits["skip_unparsed"] += 1
                continue

            tier, mpg, _, vals = asof_l5(player, gd, prop)
            if tier is None:
                audits["unranked_minutes"] += 1
                # still count for coverage of unranked
                rows.append(
                    {
                        "player": player,
                        "player_norm": _norm_player(player),
                        "prop": prop,
                        "pick": pt,
                        "side": side,
                        "line": line,
                        "game_date": gd,
                        "tier": "unranked",
                        "mpg": mpg,
                        "void": is_void,
                        "hit": hit,
                        "cushion": None,
                        "cushion_bin": "unk",
                        "l5_vals": vals,
                    }
                )
                continue

            if side == "OVER":
                cushion = (min(vals) - line) if vals else None
            else:
                cushion = (line - max(vals)) if vals else None

            rows.append(
                {
                    "player": player,
                    "player_norm": _norm_player(player),
                    "prop": prop,
                    "pick": pt,
                    "side": side,
                    "line": line,
                    "game_date": gd,
                    "tier": tier,
                    "mpg": round(mpg, 2) if mpg is not None else None,
                    "void": is_void,
                    "hit": hit,
                    "cushion": None if cushion is None else round(cushion, 3),
                    "cushion_bin": _cushion_bin(cushion),
                    "l5_vals": vals,
                }
            )
            audits["kept"] += 1
    return rows, dict(audits)


def _ppn_dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One leg per player × prop × night × pick × side (hardest line)."""
    groups: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        key = (r["game_date"], r["player_norm"], r["prop"], r["pick"], r["side"])
        groups[key].append(r)
    out = []
    for _k, glist in groups.items():
        if glist[0]["side"] == "OVER":
            out.append(max(glist, key=lambda x: x["line"]))
        else:
            out.append(min(glist, key=lambda x: x["line"]))
    return out


def _summarize_decided(legs: list[dict[str, Any]]) -> dict[str, Any]:
    decided = [r for r in legs if not r.get("void") and r.get("hit") is not None]
    voids = [r for r in legs if r.get("void")]
    hits = sum(1 for r in decided if r["hit"] == 1)
    n = len(decided)
    lo, hi = _wilson(hits, n)
    by_night: dict[str, list[int]] = defaultdict(list)
    for r in decided:
        by_night[r["game_date"]].append(int(r["hit"]))
    rates = [sum(v) / len(v) for v in by_night.values() if v]
    nlo, nhi = _night_band(rates)
    rate = hits / n if n else None
    return {
        "legs_total": len(legs),
        "void_n": len(voids),
        "void_rate": round(len(voids) / len(legs), 4) if legs else None,
        "n": n,
        "hits": hits,
        "misses": n - hits,
        "hit_rate": None if rate is None else round(rate, 4),
        "wilson_975_lo": None if lo is None else round(lo, 4),
        "wilson_975_hi": None if hi is None else round(hi, 4),
        "nights": len(by_night),
        "night_cluster_975_lo": None if nlo is None else round(nlo, 4),
        "night_cluster_975_hi": None if nhi is None else round(nhi, 4),
        "player_nights": len({(r["game_date"], r["player_norm"]) for r in legs}),
    }


def _paired_delta(
    test: list[dict[str, Any]], ctrl: list[dict[str, Any]]
) -> dict[str, Any]:
    def night_rates(legs: list[dict[str, Any]]) -> dict[str, float]:
        by: dict[str, list[int]] = defaultdict(list)
        for r in legs:
            if r.get("void") or r.get("hit") is None:
                continue
            by[r["game_date"]].append(int(r["hit"]))
        return {d: sum(v) / len(v) for d, v in by.items() if v}

    tr = night_rates(test)
    cr = night_rates(ctrl)
    paired = sorted(set(tr) & set(cr))
    deltas = [tr[d] - cr[d] for d in paired]
    dlo, dhi = _night_band(deltas) if deltas else (None, None)
    ts = _summarize_decided(test)
    cs = _summarize_decided(ctrl)
    pooled = None
    if ts["hit_rate"] is not None and cs["hit_rate"] is not None:
        pooled = round(ts["hit_rate"] - cs["hit_rate"], 4)
    return {
        "delta_pooled": pooled,
        "paired_nights": len(paired),
        "delta_night_mean": (
            None if not deltas else round(sum(deltas) / len(deltas), 4)
        ),
        "delta_975_lo": None if dlo is None else round(dlo, 4),
        "delta_975_hi": None if dhi is None else round(dhi, 4),
        "lift": bool(dlo is not None and dlo > 0),
    }


def _interesting(pick: str, cell: dict[str, Any], delta: dict[str, Any] | None) -> bool:
    be = BE_GOBLIN if pick == "goblin" else BE_STANDARD
    n = cell["n"]
    nights = cell["nights"]
    lo = cell["wilson_975_lo"]
    nlo = cell["night_cluster_975_lo"]
    rate_ok = (lo is not None and lo > be) or (nlo is not None and nlo > be)
    # starter is control — interesting if clears bar alone; non-starter needs Δ lift too
    return bool(n >= MIN_N and nights >= MIN_NIGHTS and rate_ok and (delta is None or delta.get("lift")))


def _family_key(pick: str, side: str) -> str:
    if pick == "goblin":
        return "goblin_over"
    return f"standard_{side.lower()}"


def build(rows: list[dict[str, Any]]) -> dict[str, Any]:
    ranked = [r for r in rows if r["tier"] in TIERS]
    cells: list[dict[str, Any]] = []
    cushion_tables: list[dict[str, Any]] = []

    families = (
        ("goblin", "OVER"),
        ("standard", "OVER"),
        ("standard", "UNDER"),
    )
    props_plus = list(PROPS.keys()) + ["ALL"]

    for prop in props_plus:
        for pick, side in families:
            fam = _family_key(pick, side)
            by_tier: dict[str, list[dict[str, Any]]] = {
                t: [
                    r
                    for r in ranked
                    if r["tier"] == t
                    and r["pick"] == pick
                    and r["side"] == side
                    and (prop == "ALL" or r["prop"] == prop)
                ]
                for t in TIERS
            }
            starter_legs = by_tier["starter"]
            for tier in TIERS:
                legs = by_tier[tier]
                cell = _summarize_decided(legs)
                delta = None if tier == "starter" else _paired_delta(legs, starter_legs)
                interesting = _interesting(
                    pick, cell, None if tier == "starter" else delta
                )
                # For starter, interesting = clears bar alone (no delta required)
                if tier == "starter":
                    be = BE_GOBLIN if pick == "goblin" else BE_STANDARD
                    interesting = bool(
                        cell["n"] >= MIN_N
                        and cell["nights"] >= MIN_NIGHTS
                        and (
                            (cell["wilson_975_lo"] is not None and cell["wilson_975_lo"] > be)
                            or (
                                cell["night_cluster_975_lo"] is not None
                                and cell["night_cluster_975_lo"] > be
                            )
                        )
                    )
                cells.append(
                    {
                        "prop": prop,
                        "family": fam,
                        "tier": tier,
                        "cell": cell,
                        "delta_vs_starter": delta,
                        "interesting_observe_only": interesting,
                    }
                )

            # cushion bins for Goblin OVER only
            if pick == "goblin":
                for tier in TIERS:
                    legs = [r for r in by_tier[tier] if not r.get("void")]
                    bins: dict[str, list[dict[str, Any]]] = defaultdict(list)
                    for r in legs:
                        bins[r["cushion_bin"]].append(r)
                    for b in ("<0", "0-1", "1-2", ">=2", "unk"):
                        sub = bins.get(b, [])
                        sc = _summarize_decided(sub)
                        cushion_tables.append(
                            {
                                "prop": prop,
                                "tier": tier,
                                "cushion_bin": b,
                                **sc,
                            }
                        )

    return {"cells": cells, "cushion_bins": cushion_tables}


def _pct(x: Any) -> str:
    return "—" if x is None else f"{100 * float(x):.1f}%"


def to_md(payload: dict[str, Any]) -> str:
    lines = [
        f"# NBA minutes-tier as-of (`{PROTOCOL}`)",
        "",
        f"Generated: {payload.get('generated_at')}",
        "",
        "Observe-only. Tiers by as-of L5 mpg: starter ≥28, rotation 18–28, bench <18. "
        "Control = starter. Lift only if Δ lo > 0. Tickets not wired.",
        "",
        "## Coverage",
        "",
        f"- ranked legs (PPN): {payload['audits'].get('ppn_ranked')}",
        f"- voids among ranked: {payload['audits'].get('void_ranked')}",
        f"- unranked (thin L5 min): {payload['audits'].get('unranked_minutes')}",
        "",
        "## Primary cells (pooled ALL props + by prop)",
        "",
        "| Prop | Family | Tier | n / nights | Rate | W97.5 lo | Night lo | Void% | Δ vs starter | Δ lo | Lift | Interesting |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for c in payload.get("cells") or []:
        # show ALL and points first-ish via sort already
        cell = c["cell"]
        d = c.get("delta_vs_starter") or {}
        lines.append(
            f"| {c['prop']} | {c['family']} | {c['tier']} | {cell['n']}/{cell['nights']} | "
            f"{_pct(cell['hit_rate'])} | {_pct(cell['wilson_975_lo'])} | "
            f"{_pct(cell['night_cluster_975_lo'])} | {_pct(cell['void_rate'])} | "
            f"{_pct(d.get('delta_pooled'))} | {_pct(d.get('delta_975_lo'))} | "
            f"{'YES' if d.get('lift') else ('—' if c['tier']=='starter' else 'no')} | "
            f"{'YES' if c['interesting_observe_only'] else 'no'} |"
        )

    lines.extend(
        [
            "",
            "## Goblin cushion bins (decided only)",
            "",
            "| Prop | Tier | Bin | n | Rate | W97.5 lo |",
            "|---|---|---|---:|---:|---:|",
        ]
    )
    for row in payload.get("cushion_bins") or []:
        if row["n"] == 0 and row["cushion_bin"] == "unk":
            continue
        if row["n"] == 0:
            continue
        lines.append(
            f"| {row['prop']} | {row['tier']} | {row['cushion_bin']} | {row['n']} | "
            f"{_pct(row['hit_rate'])} | {_pct(row['wilson_975_lo'])} |"
        )
    lines.extend(["", "Tickets: off until forward freeze + bar.", ""])
    return "\n".join(lines)


def main() -> int:
    print(f"[{PROTOCOL}] loading…", flush=True)
    raw, audits = _load_raw()
    print(f"  raw rows (incl unranked): {len(raw)}", flush=True)
    ppn = _ppn_dedupe(raw)
    ranked = [r for r in ppn if r["tier"] in TIERS]
    print(f"  PPN deduped: {len(ppn)}  ranked: {len(ranked)}", flush=True)

    built = build(ppn)
    payload = {
        "protocol_version": PROTOCOL,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "ticket_wiring": False,
        "break_even": {"goblin": BE_GOBLIN, "standard": BE_STANDARD},
        "tiers": {"starter": ">=28", "rotation": "18-28", "bench": "<18"},
        "audits": {
            **audits,
            "ppn_total": len(ppn),
            "ppn_ranked": len(ranked),
            "void_ranked": sum(1 for r in ranked if r.get("void")),
            "by_tier": {
                t: sum(1 for r in ranked if r["tier"] == t) for t in TIERS
            },
        },
        "cells": built["cells"],
        "cushion_bins": built["cushion_bins"],
    }
    OUT_JSON.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    OUT_MD.write_text(to_md(payload), encoding="utf-8")
    print(f"WROTE {OUT_JSON}")
    print(f"WROTE {OUT_MD}")

    print("\n=== ALL props Goblin OVER by tier ===", flush=True)
    for c in payload["cells"]:
        if c["prop"] != "ALL" or c["family"] != "goblin_over":
            continue
        cell = c["cell"]
        d = c.get("delta_vs_starter") or {}
        print(
            f"  {c['tier']}: n={cell['n']} rate={cell['hit_rate']} "
            f"wlo={cell['wilson_975_lo']} void={cell['void_rate']} "
            f"Δ={d.get('delta_pooled')} Δlo={d.get('delta_975_lo')} "
            f"interesting={c['interesting_observe_only']}",
            flush=True,
        )
    print("\n=== ALL props Standard by tier ===", flush=True)
    for c in payload["cells"]:
        if c["prop"] != "ALL" or not str(c["family"]).startswith("standard"):
            continue
        cell = c["cell"]
        print(
            f"  {c['family']} {c['tier']}: n={cell['n']} rate={cell['hit_rate']} "
            f"wlo={cell['wilson_975_lo']} void={cell['void_rate']}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
