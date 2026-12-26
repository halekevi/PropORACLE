#!/usr/bin/env python3
"""Full-category gate test on cfb_master_tape_ledger selection_clean.

Order matters: **gate legs first**, then dedupe to unique player-games among
only the legs that passed. Majority HIT/MISS within those gated variants;
**ties count as MISS** (conservative; matches the corrected gate-first table).

Receiving Yards is marked provisional (DNP vs 0-catch still open).

  py -3.14 scripts/cfb_ledger_gate_test.py
"""
from __future__ import annotations

import json
import math
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")
TAPE = _MAIN / "data" / "reports" / "cfb_master_tape_ledger.csv"
if not TAPE.is_file():
    TAPE = _REPO / "data" / "reports" / "cfb_master_tape_ledger.csv"
OUT_JSON = _REPO / "data" / "reports" / "cfb_ledger_gate_test.json"
OUT_CSV = _REPO / "data" / "reports" / "cfb_ledger_gate_test.csv"

# Quote floors used as ticketability bars (per-leg independent BE).
GOBLIN_2X = 1.40  # scrape floor / logged band low
GOBLIN_3X = 1.65  # 25th pct all-Goblin 3-leg
STD_2X = 3.0
STD_3X = 5.0  # typical Power-3 Standard quote proxy

PROVISIONAL_PROPS = frozenset({"Receiving Yards"})


def wilson_band(hits: int, n: int, z: float = 1.96) -> tuple[float | None, float | None]:
    if n <= 0:
        return None, None
    p = hits / n
    den = 1.0 + z * z / n
    center = (p + z * z / (2.0 * n)) / den
    margin = z * math.sqrt((p * (1.0 - p) / n) + (z * z / (4.0 * n * n))) / den
    return center - margin, center + margin


def per_leg_be(quote: float, n_legs: int) -> float:
    return float(quote) ** (-1.0 / n_legs)


def _book(pick: object, side: object) -> str:
    p = str(pick or "").strip().lower()
    s = str(side or "").strip().upper()
    if "goblin" in p:
        pk = "Goblin"
    elif "demon" in p:
        pk = "Demon"
    else:
        pk = "Standard"
    if s.startswith("U"):
        sd = "UNDER"
    else:
        sd = "OVER"
    return f"{pk} {sd}"


def _dedupe_player_games(df: pd.DataFrame) -> pd.DataFrame:
    """One row per (slate_date, player_fold, prop, book) among *already-gated* legs.

    Majority HIT across the gated line variants only. Ties → MISS.
    """
    if df.empty:
        return pd.DataFrame(
            columns=[
                "pg",
                "slate_date",
                "player",
                "player_fold",
                "team",
                "prop",
                "book",
                "hit",
                "n_line_variants",
                "was_tie",
            ]
        )
    work = df.copy()
    work["book"] = [_book(p, s) for p, s in zip(work["pick_type"], work["direction"])]
    work["hit_i"] = (work["result"].astype(str).str.upper() == "HIT").astype(int)
    work["pg"] = (
        work["slate_date"].astype(str).str[:10]
        + "|"
        + work["player_fold"].astype(str)
        + "|"
        + work["prop"].astype(str)
        + "|"
        + work["book"]
    )
    rows = []
    n_ties = 0
    for pg, g in work.groupby("pg", sort=False):
        hits = int(g["hit_i"].sum())
        n = len(g)
        misses = n - hits
        was_tie = hits == misses
        if was_tie:
            n_ties += 1
        # Strict majority HIT; tie or miss majority → MISS
        hit = 1 if hits > misses else 0
        r0 = g.iloc[0]
        rows.append(
            {
                "pg": pg,
                "slate_date": str(r0["slate_date"])[:10],
                "player": r0["player"],
                "player_fold": r0["player_fold"],
                "team": r0.get("team"),
                "prop": r0["prop"],
                "book": r0["book"],
                "hit": hit,
                "n_line_variants": n,
                "was_tie": was_tie,
            }
        )
    out = pd.DataFrame(rows)
    out.attrs["n_ties"] = n_ties
    return out


def _cell_rows(pg: pd.DataFrame, label: str) -> list[dict]:
    out = []
    if pg.empty:
        return out
    for (prop, book), g in pg.groupby(["prop", "book"], dropna=False):
        h = int(g["hit"].sum())
        n = int(len(g))
        lo, hi = wilson_band(h, n)
        rate = h / n if n else None
        is_goblin = str(book).startswith("Goblin")
        be2 = per_leg_be(GOBLIN_2X if is_goblin else STD_2X, 2)
        be3 = per_leg_be(GOBLIN_3X if is_goblin else STD_3X, 3)
        provisional = str(prop) in PROVISIONAL_PROPS
        clears_2 = lo is not None and lo > be2
        clears_3 = lo is not None and lo > be3
        ticketable = clears_2 and clears_3 and n >= 20 and not provisional
        observe = clears_2 and clears_3 and (provisional or n < 20)
        out.append(
            {
                "gate": label,
                "prop": prop,
                "book": book,
                "h": h,
                "n": n,
                "rate": None if rate is None else round(rate, 4),
                "wilson_lo": None if lo is None else round(lo, 4),
                "wilson_hi": None if hi is None else round(hi, 4),
                "be_goblin2_or_std2": round(be2, 4),
                "be_goblin3_or_std3": round(be3, 4),
                "clears_2leg_be": clears_2,
                "clears_3leg_be": clears_3,
                "provisional": provisional,
                "ticketable": ticketable,
                "observe_only": observe,
                "verdict": (
                    "PROVISIONAL"
                    if provisional and (clears_2 or clears_3)
                    else (
                        "TICKETABLE"
                        if ticketable
                        else (
                            "OBSERVE"
                            if observe
                            else ("THIN" if n < 20 else "FAIL")
                        )
                    )
                ),
            }
        )
    return sorted(out, key=lambda r: (-(r["n"] or 0), r["prop"], r["book"]))


def main() -> int:
    df = pd.read_csv(TAPE, low_memory=False)
    clean = df[
        (df["selection_clean"] == True)  # noqa: E712
        & (df["result"].astype(str).str.upper().isin(["HIT", "MISS"]))
    ].copy()
    clean = clean[~clean["pick_type"].astype(str).str.contains("Demon", case=False, na=False)]

    # Gate columns as booleans
    clean["gate_l5_eq5"] = clean["gate_l5_eq5"].fillna(False).astype(bool)
    clean["gate_cover_ok"] = clean["gate_cover_ok"].fillna(False).astype(bool)
    clean["gate_d_pass"] = clean["gate_d_pass"].fillna(False).astype(bool)
    clean["gate_stack_ok"] = clean["gate_stack_ok"].fillna(False).astype(bool)

    gate_slices: dict[str, pd.DataFrame] = {
        "ungated": clean,
        "l5eq5": clean[clean["gate_l5_eq5"]],
        "l5eq5_cover": clean[clean["gate_l5_eq5"] & clean["gate_cover_ok"]],
        # L5=5 + cover + D (Pass Yards Goblin OVER skips D inside gate_stack_ok)
        "stack": clean[clean["gate_stack_ok"]],
    }

    print(f"tape={TAPE}")
    print(f"selection_clean decided legs={len(clean):,}")
    print("dedupe: gate first → majority within gated variants → ties as MISS")

    all_cells: list[dict] = []
    gate_pg_counts: dict[str, int] = {}
    ties_by_gate: dict[str, int] = {}

    for label, legs in gate_slices.items():
        pg = _dedupe_player_games(legs)
        gate_pg_counts[label] = int(len(pg))
        ties_by_gate[label] = int(pg.attrs.get("n_ties", 0))
        cells = _cell_rows(pg, label)
        all_cells.extend(cells)
        print(
            f"\n=== {label} (gated legs={len(legs):,} "
            f"unique pg={len(pg):,} ties_as_miss={ties_by_gate[label]}) ==="
        )
        show = [
            c
            for c in cells
            if c["n"] >= 15
            and (
                c["book"] in {"Goblin OVER", "Standard UNDER", "Standard OVER"}
                or c["ticketable"]
                or c["provisional"]
            )
        ][:25]
        for c in show:
            print(
                f"  {c['prop']:22} {c['book']:16} "
                f"{c['h']:3}/{c['n']:<3} {c['rate']:.1%} "
                f"W95[{c['wilson_lo']:.1%},{c['wilson_hi']:.1%}] "
                f"be2={c['be_goblin2_or_std2']:.1%} be3={c['be_goblin3_or_std3']:.1%} "
                f"{c['verdict']}"
            )

    ticketable = [c for c in all_cells if c["ticketable"]]
    provisional = [
        c for c in all_cells if c["provisional"] and c["gate"] in {"l5eq5_cover", "stack", "l5eq5"}
    ]
    summary = {
        "tape": str(TAPE),
        "n_clean_legs": int(len(clean)),
        "dedupe_policy": (
            "Gate legs first, then majority HIT across gated line variants only; "
            "ties count as MISS. Do not score ungated variants into a gated cell."
        ),
        "ties_note": (
            "Dropping ties instead of scoring them as misses raises gated Goblin "
            "OVER rates ~3pp and shrinks n (e.g. Rec L5+cover 166/208 vs 166/216). "
            "Published cells use ties-as-MISS to match the corrected table."
        ),
        "quote_bars": {
            "goblin_2": GOBLIN_2X,
            "goblin_3": GOBLIN_3X,
            "standard_2": STD_2X,
            "standard_3": STD_3X,
            "be_goblin_2leg": per_leg_be(GOBLIN_2X, 2),
            "be_goblin_3leg": per_leg_be(GOBLIN_3X, 3),
            "be_standard_2leg": per_leg_be(STD_2X, 2),
            "be_standard_3leg": per_leg_be(STD_3X, 3),
        },
        "provisional_props": sorted(PROVISIONAL_PROPS),
        "note": (
            "Receiving Yards provisional until DNP vs 0-catch is checked. "
            "Do not quote the old ~83% Rec Goblin OVER — that was a thinner slate set; "
            "9/12 (~68%) and 9/04 (~73%) pull the ledger rate down."
        ),
        "ticketable_cells": ticketable,
        "provisional_gated_cells": provisional,
        "cells": all_cells,
        "gate_pg_counts": gate_pg_counts,
        "ties_as_miss_by_gate": ties_by_gate,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    pd.DataFrame(all_cells).to_csv(OUT_CSV, index=False)

    print("\n=== TICKETABLE (Wilson lo > 2-leg & 3-leg BE, n>=20, not provisional) ===")
    if not ticketable:
        print("  (none)")
    for c in ticketable:
        print(
            f"  [{c['gate']}] {c['prop']} | {c['book']} "
            f"{c['h']}/{c['n']} {c['rate']:.1%} Wlo={c['wilson_lo']:.1%}"
        )

    # Spot-check vs the corrected table
    want = {
        ("l5eq5_cover", "Receiving Yards", "Goblin OVER"): (166, 216),
        ("stack", "Receiving Yards", "Goblin OVER"): (44, 62),
        ("l5eq5_cover", "Pass Yards", "Goblin OVER"): (44, 58),
        ("l5eq5_cover", "Rush Yards", "Goblin OVER"): (102, 137),
        ("stack", "Rush Yards", "Goblin OVER"): (19, 23),
        ("l5eq5", "Receptions", "Goblin OVER"): (48, 59),
        ("l5eq5_cover", "Pass TDs", "Goblin OVER"): (28, 37),
    }
    print("\n=== check vs corrected table ===")
    by = {(c["gate"], c["prop"], c["book"]): c for c in all_cells}
    for key, (eh, en) in want.items():
        c = by.get(key)
        if not c:
            print(f"  MISSING {key}")
            continue
        ok = c["h"] == eh and c["n"] == en
        print(
            f"  {'OK' if ok else 'DIFF'} {key[0]:12} {key[1]:18} "
            f"got {c['h']}/{c['n']} expect {eh}/{en} "
            f"rate={c['rate']:.1%} Wlo={c['wilson_lo']:.1%}"
        )

    print(f"\nwrote {OUT_JSON}")
    print(f"wrote {OUT_CSV}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
