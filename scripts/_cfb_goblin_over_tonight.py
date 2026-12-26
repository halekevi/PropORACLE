#!/usr/bin/env python3
"""Tonight's CFB Goblin OVER ticket stack (L5=5 keep gates).

CFB note: L10>=8 is NOT a keep gate (unlike the NBA Goblin offer). We still
tag L10>=8 as a bonus column. Pass Yards = L5=5+cover (D N/A). Rush Yards =
L5=5+D+cover. Player TDs / rush_att / kick_pts faded.

  py -3.14 scripts/_cfb_goblin_over_tonight.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MAIN_CP = REPO.parent / "PropORACLE_main_cp"

from utils.cfb_keep_gates import (  # noqa: E402
    LIST_FADE_GOBLIN_OVER,
    cfb_l8_bonus,
    cfb_pass_yards_goblin_skip_d,
    cfb_ticket_fade,
)
from utils.prop_norm import canon_prop  # noqa: E402

# Same floors as utils.cfb_goblin_forward_shadow
COVER_FLOOR = {
    "pass_yds": 15.0,
    "rush_yds": 8.0,
    "rec_yds": 8.0,
    "pass_rush_yds": 15.0,
}

# All-Goblin 3-leg Power: 25th pct of logged scrapes (workspace rule).
PAY_3LEG_GOBLIN = 1.65
PAY_NOTE = (
    "All-Goblin 3-leg Power quotes 25th pct of logged scrapes = 1.65x "
    "(n=27, range 1.3–3.5). Scrape live N-correct before submit; "
    "never use 1st-place multipliers."
)


def _num(v) -> float | None:
    if v is None or v == "":
        return None
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    if n != n:
        return None
    return n


def _edge(row: dict) -> float | None:
    for k in ("Edge", "edge", "cover", "gap", "l5_gap"):
        v = _num(row.get(k))
        if v is not None:
            return v
    return None


def _d_ok(row: dict, skip_d: bool) -> bool:
    if skip_d:
        return True
    raw = str(row.get("Def Tier") or row.get("def_tier") or "").strip()
    return bool(raw) and (
        "weak" in raw.lower() or "below" in raw.lower()
    )


def find_step8(date: str) -> Path:
    cands = [
        MAIN_CP / "outputs" / date / "cfb" / f"step8_cfb_direction_clean_{date}.xlsx",
        MAIN_CP / "outputs" / date / "cfb" / "step8_cfb_direction_clean.xlsx",
        REPO / "outputs" / date / "cfb" / f"step8_cfb_direction_clean_{date}.xlsx",
        REPO / "outputs" / date / "cfb" / "step8_cfb_direction_clean.xlsx",
    ]
    for p in cands:
        if p.is_file():
            return p
    raise SystemExit(f"no CFB step8 for {date}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    args = ap.parse_args()
    path = find_step8(args.date)
    df = pd.read_excel(path)
    s1 = MAIN_CP / "outputs" / args.date / "cfb" / "step1_cfb.csv"
    fetched = None
    if s1.is_file():
        s1df = pd.read_csv(s1, nrows=2)
        if "fetched_at" in s1df.columns:
            fetched = str(s1df["fetched_at"].iloc[0])

    kept = []
    for r in df.to_dict("records"):
        pick = str(r.get("Pick Type") or "")
        side = str(r.get("Direction") or "").upper()
        if pick.lower() != "goblin" or side != "OVER":
            continue
        prop_raw = str(r.get("Prop") or "")
        prop = canon_prop("CFB", prop_raw)
        rec = {
            "sport": "CFB",
            "prop": prop,
            "Prop": prop_raw,
            "pick_type": pick,
            "Pick Type": pick,
            "side": side,
            "Direction": side,
            **r,
        }
        if cfb_ticket_fade(rec):
            continue
        if prop in LIST_FADE_GOBLIN_OVER:
            continue
        l5 = _num(r.get("L5 Over"))
        l10 = _num(r.get("L10 Over"))
        if l5 is None or l5 < 5:
            continue
        edge = _edge(r)
        floor = COVER_FLOOR.get(prop)
        cover_ok = floor is not None and edge is not None and edge >= floor
        skip_d = cfb_pass_yards_goblin_skip_d(rec)
        d_ok = _d_ok(r, skip_d)
        if prop == "pass_yds":
            if not cover_ok:
                continue
            reason = "pass_yds L5=5+cover (D N/A)"
        elif prop == "rush_yds":
            if not (cover_ok and d_ok):
                continue
            reason = "rush_yds L5=5+D+cover"
        else:
            # No other CFB Goblin OVER keep-ticket cells in keep file.
            continue
        kept.append(
            {
                "player": r.get("Player"),
                "team": r.get("Team"),
                "opp": r.get("Opp"),
                "prop": prop_raw,
                "prop_key": prop,
                "line": _num(r.get("Line")),
                "l5_over": int(l5),
                "l10_over": int(l10) if l10 is not None else None,
                "l10_ge8": bool(l10 is not None and l10 >= 8),
                "edge": edge,
                "cover_floor": floor,
                "def_tier": r.get("Def Tier"),
                "d_ok": d_ok,
                "skip_d": skip_d,
                "l8_bonus": cfb_l8_bonus(rec),
                "game_time": str(r.get("Game Time") or ""),
                "reason": reason,
            }
        )

    out = pd.DataFrame(kept)
    if len(out):
        out = out.sort_values(
            ["prop_key", "l10_ge8", "edge"], ascending=[True, False, False]
        ).reset_index(drop=True)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    reports = REPO / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    csv_path = reports / f"cfb_goblin_over_ticket_{args.date}_{stamp}.csv"
    latest_csv = reports / "cfb_goblin_over_ticket_latest.csv"
    md_path = reports / "cfb_goblin_over_ticket_latest.md"
    if len(out):
        out.to_csv(csv_path, index=False)
        out.to_csv(latest_csv, index=False)

    l10_n = int(out["l10_ge8"].sum()) if len(out) else 0
    lines = [
        f"# CFB Goblin OVER ticket stack — {args.date}",
        "",
        f"- Board: `{path}`",
        f"- step1 fetched_at: **{fetched}**",
        f"- Gate: CFB keep (Pass = L5=5+cover, no D; Rush = L5=5+D+cover).",
        f"- **L10≥8 is not a CFB keep gate** (tagged as bonus only). "
        f"L10≥8 subset: **{l10_n}/{len(out)}**.",
        f"- Faded: Player TDs, Rush Attempts, Kicking Points, Demons.",
        f"- Pay line (quote only): **{PAY_3LEG_GOBLIN}x** all-Goblin 3-leg Power "
        f"(25th pct logged). {PAY_NOTE}",
        f"- Built: {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
        f"## Stack ({len(out)} legs)",
        "",
        "| # | Player | Team | Opp | Prop | Line | L5 | L10 | L10≥8 | Edge | D | Why |",
        "|---:|---|---|---|---|---:|---:|---:|---|---:|---|---|",
    ]
    for i, r in enumerate(out.itertuples(index=False), start=1):
        l10s = "—" if r.l10_over is None else str(r.l10_over)
        dlab = "N/A" if r.skip_d else (str(r.def_tier or "") + (" ✓" if r.d_ok else " ✗"))
        lines.append(
            f"| {i} | {r.player} | {r.team} | {r.opp} | {r.prop} | {r.line} | "
            f"{r.l5_over} | {l10s} | {'Y' if r.l10_ge8 else '—'} | "
            f"{r.edge:.1f} | {dlab} | {r.reason} |"
        )
    if not len(out):
        lines.append("| _(none cleared)_ | | | | | | | | | | | |")

    lines += [
        "",
        "## Suggested 3-leg Power shapes",
        "",
        "Flat $20 · all-Goblin · quote **1.65x** until live N-correct scrape. "
        "Same-game OK. Prefer L10≥8 when choosing among equals.",
        "",
    ]
    # Build a few disjoint slips preferring L10>=8 then edge
    if len(out):
        pool = out.copy()
        slips = []
        used = set()
        for _ in range(3):
            legs = []
            for r in pool.itertuples(index=False):
                key = (str(r.player).lower(), str(r.prop_key))
                if key in used:
                    continue
                # max 2 props per player already one prop here
                legs.append(r)
                used.add(key)
                if len(legs) == 3:
                    break
            if len(legs) < 3:
                break
            slips.append(legs)
        for i, legs in enumerate(slips, start=1):
            lines.append(f"### Slip {i} (quote {PAY_3LEG_GOBLIN}x)")
            for r in legs:
                lines.append(
                    f"- {r.player} ({r.team}) {r.prop} **O{r.line}** "
                    f"L5={r.l5_over}/5 L10={r.l10_over} edge={r.edge:.1f}"
                )
            lines.append("")

    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    meta = {
        "date": args.date,
        "step8": str(path),
        "fetched_at": fetched,
        "n_legs": len(out),
        "n_l10_ge8": l10_n,
        "pay_3leg_goblin_x": PAY_3LEG_GOBLIN,
        "pay_note": PAY_NOTE,
    }
    (reports / "cfb_goblin_over_ticket_latest.json").write_text(
        json.dumps(meta, indent=2) + "\n", encoding="utf-8"
    )
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
