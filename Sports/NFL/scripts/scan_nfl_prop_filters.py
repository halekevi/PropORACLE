#!/usr/bin/env python3
"""Choose one tighter filter per prop on W1-5; check on W6-8. Lock before W9+.

Uses the fixed nfl_leg_training_rows.csv. Does not promote filters to the live
ticket path — locks live in nfl_prop_filter_locks.json for a W9+ judgment only.

  py -3 Sports/NFL/scripts/scan_nfl_prop_filters.py
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any, Callable

import pandas as pd

_REPO = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(_REPO)]

TRAIN = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_training_rows.csv"
REPORT = _REPO / "Sports" / "NFL" / "data" / "nfl_prop_filter_scan_report.md"
LOCKS = _REPO / "Sports" / "NFL" / "data" / "nfl_prop_filter_locks.json"
BACKFILL = _REPO / "Sports" / "NFL" / "data" / "nfl_prop_backfill_inventory.md"

CHOOSE_WEEKS = {1, 2, 3, 4, 5}
HOLDOUT_WEEKS = {6, 7, 8}
# Pooled W9–W11 judgment only — never choose here, never score week-by-week.
JUDGE_FROM_WEEK = 9
JUDGE_THROUGH_WEEK = 11
JUDGE_EXTEND_WEEK = 12
PROMOTION_RULE = {
    "id": "w9_w11_pooled_3pp_n30_extend_w12",
    "set_before": "W9 grades",
    "judge": "pooled W9–W11 only — never week-by-week",
    "min_lift_pp_vs_gate": 3.0,
    "min_filtered_legs": 30,
    "pool": "all filtered legs across W9–W11 combined",
    "compare_to": "same prop/side/pick parent gate on the same pooled window",
    "dropped_legs": (
        "also report hit rate of gate legs the filter cuts; filter earns a place "
        "only if dropped HR is clearly worse than kept HR"
    ),
    "if_n_below_min_at_w11": (
        f"extend the pooled window through W{JUDGE_EXTEND_WEEK} and do not decide yet"
    ),
    "on_pass": "set live_ticket true and flip NFL_TIGHT_FILTERS_LIVE / per-prop wire",
    "on_fail": "leave off and drop the lock (status=dropped_after_judge_window)",
    "note": (
        "W6–8 holdout lifts of ~+3pp are within week noise and are NOT enough "
        "to turn a filter on early. Cost of tightening is ~15–20% of legs. "
        "At ~9–12 filtered legs/week, receptions and tackles_ast may land near 27 "
        f"by W{JUDGE_THROUGH_WEEK} — extend to W{JUDGE_EXTEND_WEEK} rather than "
        "force a thin call."
    ),
}
W9_W11_REPORT_MUST_INCLUDE = [
    "filtered HR vs parent-gate HR (lift_vs_gate_pp)",
    "filtered n (pooled)",
    "dropped_legs hits/n and HR (gate legs cut by the filter)",
    "kept vs dropped: filter only passes if kept clearly beats dropped",
    f"if filtered n < 30 at W{JUDGE_THROUGH_WEEK}: status=extend_to_w{JUDGE_EXTEND_WEEK}, no decision",
]
MIN_PROP_ROWS = 80
MIN_HOLDOUT_N = 15
MIN_CHOOSE_GATE_N = 20


FilterFn = Callable[[pd.DataFrame], pd.Series]


def _hr(df: pd.DataFrame) -> tuple[int, int, float | None]:
    n = len(df)
    if n == 0:
        return 0, 0, None
    h = int(df["hit"].sum())
    return h, n, h / n


def _fmt(h: int, n: int, hr: float | None) -> str:
    if n == 0 or hr is None:
        return "0/0"
    return f"{h}/{n} = {100 * hr:.0f}%"


def _lift_pp(a: float | None, b: float | None) -> float | None:
    if a is None or b is None:
        return None
    return round((a - b) * 100, 1)


def _vs_gate_label(lift_pp: float | None, *, thin: bool = False) -> str:
    if lift_pp is None:
        return "n/a"
    if lift_pp < -0.05:
        return "worse"
    if thin:
        return "better_thin" if lift_pp > 0.05 else "flat_thin"
    if lift_pp > 0.05:
        return "better"
    return "flat"


def _dropped_from_parent(parent: pd.DataFrame, kept: pd.DataFrame) -> dict[str, Any]:
    """Gate legs the filter cuts — must be worse than kept for a real earn."""
    if parent.empty:
        return {
            "dropped_holdout": "0/0",
            "dropped_holdout_n": 0,
            "dropped_hr": None,
            "kept_hr": None,
        }
    # Index-based drop when both are slices of the same frame.
    dropped = parent.loc[parent.index.difference(kept.index)]
    dh, dn, dhr = _hr(dropped)
    _kh, _kn, khr = _hr(kept)
    return {
        "dropped_holdout": _fmt(dh, dn, dhr),
        "dropped_holdout_n": dn,
        "dropped_hr": dhr,
        "kept_hr": khr,
    }


def _gate_mask(df: pd.DataFrame) -> pd.Series:
    """Directional L5=5 + L10>=8 (training gate70 when present)."""
    if "gate70" in df.columns:
        return pd.to_numeric(df["gate70"], errors="coerce").fillna(0).astype(int) == 1
    l5 = pd.to_numeric(df["l5_hits"], errors="coerce")
    l10 = pd.to_numeric(df["l10_hits"], errors="coerce")
    return (l5 >= 5 - 1e-9) & (l10 >= 8 - 1e-9)


def _filters_for(prop: str, side: str, pick: str) -> dict[str, FilterFn]:
    """Candidate tighteners on top of the current gate (or base for Goblin)."""
    l5 = lambda d: pd.to_numeric(d["l5_hits"], errors="coerce")
    l10 = lambda d: pd.to_numeric(d["l10_hits"], errors="coerce")
    cover = lambda d: pd.to_numeric(d.get("cover_pct"), errors="coerce")

    out: dict[str, FilterFn] = {
        "L10>=9": lambda d: l10(d) >= 9 - 1e-9,
        "L10>=10": lambda d: l10(d) >= 10 - 1e-9,
        "L5=5": lambda d: l5(d) >= 5 - 1e-9,
        "L5=5 + L10>=9": lambda d: (l5(d) >= 5 - 1e-9) & (l10(d) >= 9 - 1e-9),
        "cover>=0.20": lambda d: cover(d) >= 0.20,
        "cover>=0.30": lambda d: cover(d) >= 0.30,
        "L5=5 | cover>=0.30": lambda d: (l5(d) >= 5 - 1e-9) | (cover(d) >= 0.30),
    }
    # Keep list short for Standard UNDER keepers Kevin named.
    if pick == "Standard" and side == "UNDER":
        return {
            "L10>=9": out["L10>=9"],
            "L10>=10": out["L10>=10"],
            "L5=5": out["L5=5"],
            "cover>=0.30": out["cover>=0.30"],
            "L5=5 | cover>=0.30": out["L5=5 | cover>=0.30"],
            "L5=5 + L10>=9": out["L5=5 + L10>=9"],
        }
    # Rush Overs: team_str_gap shelved 2026-11-01 — season-snapshot ranks leaked
    # future weeks; no choose+holdout lift. Columns stay on the training file for
    # a future as-of-ranks / Odds-API-spread retry. Do not re-add gap filters here
    # until that retry. Rush Overs stay off tickets.
    if prop in {"rush_attempts", "rushing_yards"} and side == "OVER":
        return {
            "L5=5": out["L5=5"],
            "L10>=8": lambda d: l10(d) >= 8 - 1e-9,
            "L5=5 + L10>=8": lambda d: (l5(d) >= 5 - 1e-9) & (l10(d) >= 8 - 1e-9),
            "cover>=0.20": out["cover>=0.20"],
        }
    if pick == "Goblin" and side == "OVER":
        return {
            "L5=5": out["L5=5"],
            "L10>=8": lambda d: l10(d) >= 8 - 1e-9,
            "L10>=9": out["L10>=9"],
            "L5=5 + L10>=8": lambda d: (l5(d) >= 5 - 1e-9) & (l10(d) >= 8 - 1e-9),
            "L5=5 + L10>=9": out["L5=5 + L10>=9"],
            "cover>=0.20": out["cover>=0.20"],
        }
    return out


def _cell(df: pd.DataFrame, prop: str, side: str, pick: str) -> pd.DataFrame:
    pick_u = df["pick_type"].astype(str)
    return df[
        (df["prop_norm"].astype(str) == prop)
        & (df["side"].astype(str).str.upper() == side)
        & (pick_u.str.contains(pick, case=False, na=False))
    ].copy()


def scan_cell(
    df: pd.DataFrame, prop: str, side: str, pick: str
) -> dict[str, Any] | None:
    cell = _cell(df, prop, side, pick)
    if len(cell) < MIN_PROP_ROWS:
        return None
    choose = cell[cell["week"].isin(CHOOSE_WEEKS)]
    hold = cell[cell["week"].isin(HOLDOUT_WEEKS)]
    if len(hold) < MIN_HOLDOUT_N:
        return {
            "prop": prop,
            "side": side,
            "pick_type": pick,
            "n_all": len(cell),
            "status": "thin_holdout",
            "base_all": _fmt(*_hr(cell)),
            "note": f"holdout n={len(hold)} < {MIN_HOLDOUT_N}",
        }

    base_c = _hr(choose)
    base_h = _hr(hold)
    # Current gate: L5=5+L10>=8. For Std UNDER skip-L5 chips also report L10>=8-only.
    g_choose = choose[_gate_mask(choose)]
    g_hold = hold[_gate_mask(hold)]
    gate_c = _hr(g_choose)
    gate_h = _hr(g_hold)

    # For receiving_yards / receptions Standard UNDER the live keep skips L5=5.
    skip_l5 = prop in {"receiving_yards", "receptions"} and side == "UNDER" and pick == "Standard"
    if skip_l5:
        l10 = pd.to_numeric(choose["l10_hits"], errors="coerce")
        l10h = pd.to_numeric(hold["l10_hits"], errors="coerce")
        keep_c = choose[l10 >= 8 - 1e-9]
        keep_h = hold[l10h >= 8 - 1e-9]
        keep_label = "L10>=8 (live keep; skips L5=5)"
        gate_c = _hr(keep_c)
        gate_h = _hr(keep_h)
        parent_choose = keep_c
        parent_hold = keep_h
    else:
        keep_label = "L5=5 + L10>=8"
        parent_choose = g_choose
        parent_hold = g_hold

    candidates = []
    for name, fn in _filters_for(prop, side, pick).items():
        # Apply tightener on top of parent gate. Goblin L5=5 may also be
        # scored on the ungated base for discovery — but lift_vs_gate is always
        # filter HR − parent-gate HR (never ungated base).
        on_base = pick == "Goblin" and name == "L5=5"
        if on_base:
            c_sub = choose[fn(choose)]
            h_sub = hold[fn(hold)]
        else:
            if parent_choose.empty:
                continue
            c_sub = parent_choose[fn(parent_choose)]
            h_sub = parent_hold[fn(parent_hold)] if len(parent_hold) else parent_hold
        ch, cn, chr_ = _hr(c_sub)
        hh, hn, hhr = _hr(h_sub)
        if cn < MIN_CHOOSE_GATE_N or hn < 10:
            continue
        if chr_ is None:
            continue
        # Discovery choose-lift may use base for Goblin L5=5; reported lift is vs gate.
        lift_vs_gate_c = _lift_pp(chr_, gate_c[2])
        lift_vs_gate_h = _lift_pp(hhr, gate_h[2])
        if on_base:
            lift_c_disc = _lift_pp(chr_, base_c[2])
            vol_ok = cn >= 10
            if lift_c_disc is None or lift_c_disc < 1.0 or not vol_ok:
                continue
        else:
            if gate_c[2] is None:
                continue
            lift_c_disc = lift_vs_gate_c
            vol_ok = cn >= 0.40 * max(len(parent_choose), 1)
            if lift_c_disc is None or lift_c_disc < 1.0 or not vol_ok:
                continue
        # Held vs gate (the only holdout score that matters).
        held = (
            lift_vs_gate_h is not None
            and hhr is not None
            and gate_h[2] is not None
            and hhr + 1e-12 >= gate_h[2] - 0.02
            and lift_vs_gate_h >= -1.0
        )
        held_strong = lift_vs_gate_h is not None and lift_vs_gate_h >= 0.5
        drop = _dropped_from_parent(parent_hold if not on_base else hold, h_sub)
        candidates.append(
            {
                "filter": name,
                "choose": _fmt(ch, cn, chr_),
                "holdout": _fmt(hh, hn, hhr),
                "lift_choose_pp": lift_c_disc,
                "lift_vs_gate_holdout_pp": lift_vs_gate_h,
                # Alias kept for older report strings; always vs gate.
                "lift_holdout_pp": lift_vs_gate_h,
                "vs_gate": _vs_gate_label(
                    lift_vs_gate_h, thin=hn < 20 or (gate_h[1] or 0) < 20
                ),
                "held": bool(held_strong or (held and lift_vs_gate_h is not None and lift_vs_gate_h >= 0)),
                "choose_n": cn,
                "holdout_n": hn,
                "holdout_hr": hhr,
                "on_base_not_gate": on_base,
                **drop,
            }
        )

    # Rank: held first, then lift vs gate, then holdout HR
    candidates.sort(
        key=lambda x: (
            int(x["held"]),
            x["lift_vs_gate_holdout_pp"] or -999,
            x["holdout_hr"] or 0,
            x["lift_choose_pp"] or -999,
        ),
        reverse=True,
    )
    best = candidates[0] if candidates else None
    return {
        "prop": prop,
        "side": side,
        "pick_type": pick,
        "n_all": len(cell),
        "status": "ok",
        "base_choose": _fmt(*base_c),
        "base_holdout": _fmt(*base_h),
        "gate_label": keep_label,
        "gate_choose": _fmt(*gate_c),
        "gate_holdout": _fmt(*gate_h),
        "best": best,
        "candidates_held": [c for c in candidates if c["held"]][:5],
        "skip_l5_keep": skip_l5,
    }


def write_backfill_inventory(train: pd.DataFrame) -> None:
    lines = [
        "# NFL prop backfill inventory",
        "",
        "## Do we have pre-season / 2025 PrizePicks boards?",
        "",
        "**No.** `data/line_history.db` NFL rows start `2026-09-19`. Zero 2025 NFL "
        "fetched_at / game_date. Sports/NFL step1 archives on disk: two files "
        "(`2026-06-01`, `2026-09-27`). No NFL Odds API / line_movement caches.",
        "",
        "August graded_nfl folders on main_cp are thin preseason (20–189 rows) and "
        "are not RS PrizePicks boards. Sportsbook lines as a PP stand-in would be "
        "rough-check only — not recommended for filter locks.",
        "",
        "## Graded rows in the fixed training file",
        "",
        f"Rows: **{len(train)}**. Weeks: "
        f"{sorted(int(w) for w in train['week'].unique())}.",
        "",
        "| Prop | n | Max week | Notes |",
        "|---|---:|---:|---|",
    ]
    by = (
        train.groupby("prop_norm")
        .agg(n=("hit", "size"), max_w=("week", "max"), min_w=("week", "min"))
        .sort_values("n", ascending=False)
    )
    watch = {
        "kicking_points",
        "fg_made",
        "passing_yards",
        "passing_tds",
        "rush_attempts",
        "int",
    }
    for prop, r in by.iterrows():
        note = ""
        if int(r["n"]) >= MIN_PROP_ROWS:
            note = "scannable (≥80)"
        elif prop in watch:
            note = "watch — need ~80 (likely W10–11)"
        elif int(r["n"]) < 40:
            note = "too thin"
        lines.append(f"| {prop} | {int(r['n'])} | {int(r['max_w'])} | {note} |")
    lines += [
        "",
        "## Timeline",
        "",
        "- **Backfill:** not available from saved PP boards (one session cannot invent them).",
        "- **New weeks:** ~700 graded rows/week all props; thin chips reach n=80 ~W10–11.",
        "- **W9 grades** exist on main_cp (2026-10-29+) — included when training "
        f"max_week≥{JUDGE_FROM_WEEK}. Locked filters are judged on W{JUDGE_FROM_WEEK}+ only.",
        "",
    ]
    BACKFILL.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"WROTE {BACKFILL}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--train", type=Path, default=TRAIN)
    ap.add_argument(
        "--write-locks",
        action="store_true",
        help="Overwrite nfl_prop_filter_locks.json (default: report only).",
    )
    args = ap.parse_args()
    df = pd.read_csv(args.train)
    df["week"] = pd.to_numeric(df["week"], errors="coerce").astype(int)
    df["hit"] = pd.to_numeric(df["hit"], errors="coerce").astype(int)
    write_backfill_inventory(df)

    # Cells to scan: Standard UNDER keepers + Goblin OVER chips Kevin named + watch.
    cells = [
        ("receiving_yards", "UNDER", "Standard"),
        ("receptions", "UNDER", "Standard"),
        ("rushing_yards", "UNDER", "Standard"),
        ("tackles_ast", "UNDER", "Standard"),
        ("sacks", "UNDER", "Standard"),
        ("kicking_points", "UNDER", "Standard"),
        ("receiving_yards", "OVER", "Goblin"),
        ("receptions", "OVER", "Goblin"),
        ("rush_attempts", "OVER", "Goblin"),
        ("rush_attempts", "OVER", "Standard"),
        ("rushing_yards", "OVER", "Goblin"),
        ("rushing_yards", "OVER", "Standard"),
        ("tackles_ast", "OVER", "Goblin"),
        ("tackles_ast", "OVER", "Standard"),
        ("sacks", "OVER", "Standard"),
        ("receiving_yards", "OVER", "Standard"),
        ("receptions", "OVER", "Standard"),
        ("fg_made", "OVER", "Goblin"),
        ("passing_yards", "OVER", "Goblin"),
        ("passing_tds", "OVER", "Goblin"),
    ]

    results = []
    for prop, side, pick in cells:
        r = scan_cell(df, prop, side, pick)
        if r:
            results.append(r)

    # --- Locks (chosen on W1-5 / checked W6-8; judge W9+ only) ---
    # Primary: L10>=9 on receiving_yards / receptions Standard UNDER.
    # Sacks UNDER: leave alone. Goblin / Standard OVER: observe only (not locked).
    locks: list[dict[str, Any]] = []
    observe: list[dict[str, Any]] = []
    forced = [
        {
            "prop": "receiving_yards",
            "side": "UNDER",
            "pick_type": "Standard",
            "filter": "L10>=9",
            "parent_gate": "L10>=8 (live keep; skips L5=5)",
            "status": "locked_pending_w9_w11",
            "live_ticket": False,
            "reason": (
                "Primary lock. W6–8 lift alone is not enough — "
                "judge pooled W9–W11 under promotion_rule."
            ),
        },
        {
            "prop": "receptions",
            "side": "UNDER",
            "pick_type": "Standard",
            "filter": "L10>=9",
            "parent_gate": "L10>=8 (live keep; skips L5=5)",
            "status": "locked_pending_w9_w11",
            "live_ticket": False,
            "reason": (
                "Primary lock. W6–8 lift alone is not enough — "
                "judge pooled W9–W11 under promotion_rule."
            ),
        },
    ]

    primary_keys = {
        ("receiving_yards", "UNDER", "Standard"),
        ("receptions", "UNDER", "Standard"),
    }

    for r in results:
        if r.get("status") != "ok":
            continue
        best = r.get("best")
        key = (r["prop"], r["side"], r["pick_type"])
        if not best or not best.get("held"):
            continue
        if key in primary_keys:
            continue
        if r["prop"] == "sacks" and r["side"] == "UNDER":
            continue  # already strong; leave alone
        # tackles_ast L10>=9 was a miss on Kevin's pass — only keep if different filter
        if r["prop"] == "tackles_ast" and best["filter"] == "L10>=9":
            continue
        lift_g = best.get("lift_vs_gate_holdout_pp")
        entry = {
            "prop": r["prop"],
            "side": r["side"],
            "pick_type": r["pick_type"],
            "filter": best["filter"],
            "parent_gate": r["gate_label"],
            "gate_holdout": r["gate_holdout"],
            "filter_holdout": best["holdout"],
            "holdout_n": best["holdout_n"],
            "lift_vs_gate_holdout_pp": lift_g,
            "vs_gate": best.get("vs_gate")
            or _vs_gate_label(lift_g, thin=int(best.get("holdout_n") or 0) < 20),
            "dropped_holdout": best.get("dropped_holdout"),
            "dropped_holdout_n": best.get("dropped_holdout_n"),
            "held_on_w6_8": True,
            "live_ticket": False,
        }
        # Only Standard UNDER with holdout n>=20 and lift vs GATE gets a lock.
        if (
            r["pick_type"] == "Standard"
            and r["side"] == "UNDER"
            and int(best.get("holdout_n") or 0) >= 20
            and (lift_g is None or lift_g >= 0)
        ):
            entry["status"] = "locked_pending_w9_w11"
            entry["reason"] = (
                "Held on fixed-file W6-8 (n≥20). Still pending pooled "
                "W9–W11 promotion_rule (extend W12 if n<30) before live."
            )
            locks.append(entry)
        else:
            entry["status"] = "observe_only"
            if lift_g is not None and lift_g < 0:
                entry["reason"] = (
                    f"NOT a win vs gate. Filter {best['holdout']} vs gate "
                    f"{r['gate_holdout']} ({lift_g:+.1f}pp). "
                    "Do not read as a lift. Observe only."
                )
            else:
                entry["reason"] = (
                    f"lift_vs_gate={lift_g}pp on thin/OVER/Goblin sample — "
                    "observe only; not under promotion_rule."
                )
            observe.append(entry)

    # Fill L10>=9 holdout stats + dropped legs for the two primary locks
    for fr in forced:
        cell = _cell(df, fr["prop"], fr["side"], fr["pick_type"])
        hold = cell[cell["week"].isin(HOLDOUT_WEEKS)]
        choose = cell[cell["week"].isin(CHOOSE_WEEKS)]
        l10c = pd.to_numeric(choose["l10_hits"], errors="coerce")
        l10h = pd.to_numeric(hold["l10_hits"], errors="coerce")
        parent_c = choose[l10c >= 8 - 1e-9]
        parent_h = hold[l10h >= 8 - 1e-9]
        tight_c = parent_c[pd.to_numeric(parent_c["l10_hits"], errors="coerce") >= 9 - 1e-9]
        tight_h = parent_h[pd.to_numeric(parent_h["l10_hits"], errors="coerce") >= 9 - 1e-9]
        fr["gate_choose"] = _fmt(*_hr(parent_c))
        fr["gate_holdout"] = _fmt(*_hr(parent_h))
        fr["filter_choose"] = _fmt(*_hr(tight_c))
        fr["filter_holdout"] = _fmt(*_hr(tight_h))
        ph = _hr(parent_h)[2]
        th = _hr(tight_h)[2]
        fr["lift_vs_gate_holdout_pp"] = _lift_pp(th, ph)
        fr["held_on_w6_8"] = bool(
            th is not None and ph is not None and th + 1e-12 >= ph
        )
        fr["holdout_n"] = len(tight_h)
        drop = _dropped_from_parent(parent_h, tight_h)
        fr["dropped_holdout"] = drop["dropped_holdout"]
        fr["dropped_holdout_n"] = drop["dropped_holdout_n"]
        if drop["dropped_hr"] is not None and drop["kept_hr"] is not None:
            fr["dropped_holdout_note"] = (
                f"kept {100*drop['kept_hr']:.0f}% vs dropped "
                f"{100*drop['dropped_hr']:.0f}% on W6–8"
            )

    locks = forced + locks

    payload = {
        "choose_weeks": sorted(CHOOSE_WEEKS),
        "holdout_weeks": sorted(HOLDOUT_WEEKS),
        "judge_weeks": list(range(JUDGE_FROM_WEEK, JUDGE_THROUGH_WEEK + 1)),
        "judge_from_week": JUDGE_FROM_WEEK,
        "judge_through_week": JUDGE_THROUGH_WEEK,
        "judge_extend_week": JUDGE_EXTEND_WEEK,
        "live_ticket": False,
        "promotion_rule": PROMOTION_RULE,
        "w9_w11_report_must_include": W9_W11_REPORT_MUST_INCLUDE,
        "note": (
            "Primary locks: receiving_yards / receptions Standard UNDER L10>=9; "
            "tackles_ast UNDER cover>=0.30 (Cursor pick). Sacks UNDER left alone. "
            "Goblin OVER observe-only — lift_vs_gate is vs parent gate, not ungated "
            "base. Promote only if promotion_rule passes on pooled W9–W11 "
            f"(extend W{JUDGE_EXTEND_WEEK} if n<30)."
        ),
        "locks": locks,
        "observe": observe,
    }
    if args.write_locks:
        LOCKS.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        print(f"WROTE {LOCKS}")
    else:
        print(
            f"SKIP locks write (pass --write-locks to overwrite {LOCKS.name}); "
            "promotion_rule / observe fixes already hand-set in JSON."
        )

    # Report
    lines: list[str] = []
    lines.append("# NFL prop filter scan (fixed training file)")
    lines.append("")
    lines.append(
        f"Choose filters on **W{min(CHOOSE_WEEKS)}–{max(CHOOSE_WEEKS)}**; "
        f"check on **W{min(HOLDOUT_WEEKS)}–{max(HOLDOUT_WEEKS)}**. "
        f"**Pooled W{JUDGE_FROM_WEEK}–{JUDGE_THROUGH_WEEK}** is the promotion window "
        f"(≥{PROMOTION_RULE['min_lift_pp_vs_gate']:g}pp vs gate, "
        f"n≥{PROMOTION_RULE['min_filtered_legs']} filtered). "
        f"If n<30 at W{JUDGE_THROUGH_WEEK}, extend to W{JUDGE_EXTEND_WEEK} and do not decide. "
        "Never week-by-week."
    )
    lines.append("")
    lines.append(
        "W9–W11 report must also include **dropped-legs HR** (gate legs the filter cuts). "
        "A filter only earns its place if what it cuts is clearly worse than what it keeps."
    )
    lines.append("")
    lines.append(f"Training rows: {len(df)}. Min prop n: {MIN_PROP_ROWS}.")
    lines.append("")
    lines.append("## Locked filters (pending W9–W11, not live)")
    lines.append("")
    lines.append(
        "| Prop | Side | Pick | Filter | Gate | Filter | Lift vs gate | Dropped | Held? |"
    )
    lines.append("|---|---|---|---|---|---|---:|---|---|")
    for fr in locks:
        lines.append(
            f"| {fr['prop']} | {fr['side']} | {fr['pick_type']} | {fr['filter']} | "
            f"{fr.get('gate_holdout', '—')} | "
            f"{fr.get('filter_holdout', '—')} | "
            f"{fr.get('lift_vs_gate_holdout_pp', fr.get('lift_holdout_pp', '—'))} | "
            f"{fr.get('dropped_holdout', '—')} | "
            f"{'yes' if fr.get('held_on_w6_8') else 'no'} |"
        )
    lines.append("")
    if observe:
        lines.append("## Observe only (not locked) — lift is **vs gate**, not ungated base")
        lines.append("")
        lines.append(
            "| Prop | Side | Pick | Filter | Gate holdout | Filter holdout | "
            "Lift vs gate | vs gate |"
        )
        lines.append("|---|---|---|---|---|---|---:|---|")
        for fr in observe:
            lines.append(
                f"| {fr['prop']} | {fr['side']} | {fr['pick_type']} | {fr['filter']} | "
                f"{fr.get('gate_holdout', '—')} | "
                f"{fr.get('filter_holdout', fr.get('holdout', '—'))} | "
                f"{fr.get('lift_vs_gate_holdout_pp', '—')} | "
                f"{fr.get('vs_gate', '—')} |"
            )
        lines.append("")
        lines.append(
            "Negative lift_vs_gate means the filter is **worse than the gate** "
            "(e.g. Goblin receiving_yards L5=5 73% vs gate 83%). Those are not wins."
        )
        lines.append("")
    lines.append(
        "Live tickets still use the existing keep gates. "
        f"After W{JUDGE_THROUGH_WEEK}, check each lock once against "
        f"`promotion_rule` (pooled, ≥{PROMOTION_RULE['min_lift_pp_vs_gate']:g}pp, "
        f"n≥{PROMOTION_RULE['min_filtered_legs']}, dropped legs clearly worse); "
        f"if n<30 extend to W{JUDGE_EXTEND_WEEK}. "
        "Do not turn filters on from W6–8 lifts. Sacks UNDER: no change."
    )
    lines.append("")
    lines.append("## Scan results")
    lines.append("")
    for r in results:
        lines.append(
            f"### {r['prop']} {r['side']} {r['pick_type']} (n={r['n_all']})"
        )
        lines.append("")
        if r.get("status") != "ok":
            lines.append(f"- {r.get('note') or r.get('status')}")
            lines.append("")
            continue
        lines.append(f"- Base choose / holdout: {r['base_choose']} / {r['base_holdout']}")
        lines.append(
            f"- Parent gate ({r['gate_label']}): "
            f"{r['gate_choose']} / {r['gate_holdout']}"
        )
        best = r.get("best")
        if not best:
            lines.append("- No tighter filter lifted the choose set (≥1pp, enough volume).")
        else:
            held = "HELD" if best["held"] else "choose-only"
            lines.append(
                f"- Best: **{best['filter']}** → choose {best['choose']}, "
                f"holdout {best['holdout']} "
                f"(lift vs gate {best.get('lift_vs_gate_holdout_pp')}pp, "
                f"vs_gate={best.get('vs_gate')}) [{held}]"
            )
        held_list = r.get("candidates_held") or []
        if held_list:
            lines.append("- Other held: " + ", ".join(
                f"{c['filter']} ({c['holdout']})" for c in held_list[:4]
            ))
        lines.append("")

    lines.append("## Thin / watch (not locked)")
    lines.append("")
    lines.append(
        "Props under 80 rows stay off the scan. Closest: kicking_points UNDER, "
        "fg_made / passing_yards / passing_tds Goblin OVER — re-scan at n≥80 (~W10–11). "
        "See `nfl_prop_backfill_inventory.md`."
    )
    lines.append("")
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"WROTE {REPORT}")
    print(REPORT.read_text(encoding="utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
