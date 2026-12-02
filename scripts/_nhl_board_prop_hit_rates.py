#!/usr/bin/env python3
"""NHL board-prop hit rates from graded_props (Goblin/Demon/Standard × direction × deviation)."""
from __future__ import annotations

import glob
import json
import math
import re
from collections import Counter
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

# PrizePicks NHL board tabs (2026-12-01 screenshot) → graded prop keys.
BOARD_PROPS = [
    "Shots On Goal",
    "Points",
    "Goalie Saves",
    "Skater Fantasy Score",
    "Goalie Saves (Combo)",
    "Goals",
    "Goalie Fantasy Score",
    "Shots On Goal (Combo)",
    "Hits",
    "Assists",
    "Faceoffs Won",
    "Time On Ice",
    "Goals Allowed",
    "Plus/Minus",
    "Goals (Combo)",
    "Power Play Points",
    "Blocked Shots",
    "Points (Combo)",
]

PROP_ALIASES = {
    "shots on goal": "shots_on_goal",
    "shots_on_goal": "shots_on_goal",
    "sog": "shots_on_goal",
    "points": "points",
    "goalie saves": "goalie_saves",
    "goalie_saves": "goalie_saves",
    "saves": "goalie_saves",
    "skater fantasy score": "skater_fantasy_score",
    "skater_fantasy": "skater_fantasy_score",
    "fantasy score": "skater_fantasy_score",
    "goalie saves (combo)": "goalie_saves_combo",
    "goalie_saves_combo": "goalie_saves_combo",
    "goals": "goals",
    "goalie fantasy score": "goalie_fantasy_score",
    "goalie_fantasy": "goalie_fantasy_score",
    "shots on goal (combo)": "shots_on_goal_combo",
    "shots_on_goal_combo": "shots_on_goal_combo",
    "hits": "hits",
    "assists": "assists",
    "faceoffs won": "faceoffs_won",
    "faceoffs_won": "faceoffs_won",
    "faceoffs": "faceoffs_won",
    "time on ice": "time_on_ice",
    "time_on_ice": "time_on_ice",
    "toi": "time_on_ice",
    "goals allowed": "goals_allowed",
    "goals_allowed": "goals_allowed",
    "plus/minus": "plus_minus",
    "plus_minus": "plus_minus",
    "plus minus": "plus_minus",
    "goals (combo)": "goals_combo",
    "goals_combo": "goals_combo",
    "power play points": "power_play_points",
    "power_play_points": "power_play_points",
    "ppp": "power_play_points",
    "blocked shots": "blocked_shots",
    "blocked_shots": "blocked_shots",
    "blocks": "blocked_shots",
    "points (combo)": "points_combo",
    "points_combo": "points_combo",
}

BOARD_KEY = {
    "Shots On Goal": "shots_on_goal",
    "Points": "points",
    "Goalie Saves": "goalie_saves",
    "Skater Fantasy Score": "skater_fantasy_score",
    "Goalie Saves (Combo)": "goalie_saves_combo",
    "Goals": "goals",
    "Goalie Fantasy Score": "goalie_fantasy_score",
    "Shots On Goal (Combo)": "shots_on_goal_combo",
    "Hits": "hits",
    "Assists": "assists",
    "Faceoffs Won": "faceoffs_won",
    "Time On Ice": "time_on_ice",
    "Goals Allowed": "goals_allowed",
    "Plus/Minus": "plus_minus",
    "Goals (Combo)": "goals_combo",
    "Power Play Points": "power_play_points",
    "Blocked Shots": "blocked_shots",
    "Points (Combo)": "points_combo",
}


def wilson(h: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = h / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    m = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (round(c - m, 3), round(c + m, 3))


def norm_prop(raw: object) -> str:
    s = str(raw or "").strip().lower()
    s = s.replace("-", " ").replace("/", " ")
    key = re.sub(r"\s+", " ", s).strip()
    snake = key.replace(" ", "_")
    return PROP_ALIASES.get(key) or PROP_ALIASES.get(snake) or snake


def norm_pick(v: object) -> str:
    s = str(v or "").strip().lower()
    if "goblin" in s:
        return "Goblin"
    if "demon" in s:
        return "Demon"
    if "standard" in s or s in {"std", "—", "-", ""}:
        if "goblin" in s or "demon" in s:
            pass
        if s in {"", "—", "-", "nan", "none", "null"}:
            return "—"
        return "Standard"
    return str(v or "—")


def norm_dir(v: object) -> str:
    s = str(v or "").strip().upper()
    if s.startswith("O"):
        return "OVER"
    if s.startswith("U"):
        return "UNDER"
    return s or "—"


def load_nhl() -> pd.DataFrame:
    rows = []
    files = sorted(glob.glob(str(ROOT / "ui_runner" / "templates" / "graded_props_*.json")))
    for f in files:
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        date = d.get("date") or Path(f).stem[-10:]
        for r in d.get("props") or []:
            if str(r.get("sport") or "").strip().upper() != "NHL":
                continue
            hit = r.get("hit")
            result = str(r.get("result") or "").upper()
            if hit is None:
                if result == "HIT":
                    hit = 1
                elif result == "MISS":
                    hit = 0
                else:
                    continue
            try:
                hit_i = int(hit)
            except Exception:
                continue
            if hit_i not in (0, 1):
                continue
            rows.append(
                {
                    "date": str(date)[:10],
                    "player": r.get("player") or "",
                    "team": r.get("team") or "",
                    "prop_raw": r.get("prop") or "",
                    "prop": norm_prop(r.get("prop")),
                    "pick_type": norm_pick(r.get("pick_type")),
                    "direction": norm_dir(r.get("direction") or r.get("over_under")),
                    "line": r.get("line"),
                    "deviation_level": r.get("deviation_level") or 0,
                    "hit": hit_i,
                }
            )
    return pd.DataFrame(rows)


def cell(g: pd.DataFrame) -> dict:
    n = int(len(g))
    h = int(g["hit"].sum())
    lo, hi = wilson(h, n)
    return {
        "n": n,
        "hits": h,
        "hr": round(h / n, 3) if n else None,
        "wilson_lo": lo,
        "wilson_hi": hi,
        "player_days": int(g[["date", "player"]].drop_duplicates().shape[0]),
        "dates": int(g["date"].nunique()),
    }


def fmt_row(label: str, c: dict, extra: str = "") -> str:
    if not c["n"]:
        return f"  {label}: n=0"
    band = f"[{c['wilson_lo']:.0%}-{c['wilson_hi']:.0%}]"
    return (
        f"  {label}: {c['hr']:.1%} ({c['hits']}/{c['n']}) {band} "
        f"player_days={c['player_days']} dates={c['dates']}{extra}"
    )


def main() -> None:
    import sys

    sys.path.insert(0, str(ROOT))
    from utils.deviation_hit_rates import (
        deviation_label,
        ensure_deviation_levels,
        summarize_deviation_hit_rates,
    )

    df = load_nhl()
    if df.empty:
        print("No NHL graded rows found.")
        return

    df = ensure_deviation_levels(df, sport="NHL", prop_col="prop")
    df["dev_label"] = [
        deviation_label(pt, lv) or ("Standard" if pt == "Standard" else "")
        for pt, lv in zip(df["pick_type"], df["deviation_level"])
    ]

    print(f"NHL graded HIT/MISS: {len(df):,} rows | {df['date'].min()} → {df['date'].max()} | {df['date'].nunique()} dates")
    print(f"Props seen in grades: {df['prop'].value_counts().to_dict()}")
    print()

    board_keys = set(BOARD_KEY.values())
    graded_props = set(df["prop"].unique())
    print("=== Board coverage vs grades ===")
    for board, key in BOARD_KEY.items():
        n = int((df["prop"] == key).sum())
        mark = "GRADED" if n else "NO GRADES"
        print(f"  [{mark}] {board:28s} → {key:24s} n={n}")
    extra = sorted(graded_props - board_keys)
    if extra:
        print(f"  Extra graded (not on board list): {extra}")
    print()

    # Overall by face
    print("=== Overall by pick_type × direction ===")
    for keys, g in df.groupby(["pick_type", "direction"], dropna=False):
        print(fmt_row(f"{keys[0]} {keys[1]}", cell(g)))
    print()

    # Per board prop
    print("=== Per board prop (pick_type × direction, n≥10) ===")
    for board, key in BOARD_KEY.items():
        sub = df[df["prop"] == key]
        print(f"\n## {board} ({key})  total_decided={len(sub)}")
        if sub.empty:
            print("  (ungraded / not in graded_props)")
            continue
        for (pt, d), g in sorted(
            sub.groupby(["pick_type", "direction"], dropna=False),
            key=lambda kv: (-cell(kv[1])["hr"] if len(kv[1]) else 0, -len(kv[1])),
        ):
            c = cell(g)
            if c["n"] < 10:
                continue
            print(fmt_row(f"{pt} {d}", c))

        # Deviation ladder for Goblin/Demon
        recs = summarize_deviation_hit_rates(sub, sport="NHL", min_n=10, include_prop=False)
        if recs:
            print("  deviation ladder:")
            for r in recs:
                lab = r.get("label") or f"{r.get('pick_type')} {r.get('deviation_level')}"
                print(
                    f"    {lab} {r.get('direction','')}: "
                    f"{r.get('hr')} ({r.get('hits')}/{r.get('n')}) "
                    f"[{r.get('wilson_lo')}-{r.get('wilson_hi')}]"
                )

    # Best cells n≥40
    print("\n=== Best cells (n≥40) across board props ===")
    rows = []
    for (prop, pt, d), g in df[df["prop"].isin(board_keys)].groupby(
        ["prop", "pick_type", "direction"], dropna=False
    ):
        c = cell(g)
        if c["n"] < 40:
            continue
        rows.append({"prop": prop, "pick_type": pt, "direction": d, **c})
    rows.sort(key=lambda r: (-(r["hr"] or 0), -r["n"]))
    for r in rows[:40]:
        print(
            f"  {r['prop']:22s} {r['pick_type']:8s} {r['direction']:5s} "
            f"{r['hr']:.1%} ({r['hits']}/{r['n']}) [{r['wilson_lo']:.0%}-{r['wilson_hi']:.0%}]"
        )

    # Goblin OVER by prop + deviation (deep vs shallow)
    print("\n=== Goblin OVER by prop × deviation (n≥20) ===")
    gob = df[(df["pick_type"] == "Goblin") & (df["direction"] == "OVER") & (df["prop"].isin(board_keys))]
    for (prop, lab), g in sorted(
        gob.groupby(["prop", "dev_label"], dropna=False),
        key=lambda kv: (-cell(kv[1])["hr"] if len(kv[1]) else 0, -len(kv[1])),
    ):
        c = cell(g)
        if c["n"] < 20 or not lab:
            continue
        print(fmt_row(f"{prop:22s} {lab}", c))

    print("\n=== Demon OVER by prop (n≥40) — soft-fav context ===")
    dem = df[(df["pick_type"] == "Demon") & (df["direction"] == "OVER") & (df["prop"].isin(board_keys))]
    for prop, g in sorted(dem.groupby("prop"), key=lambda kv: (-cell(kv[1])["hr"], -len(kv[1]))):
        c = cell(g)
        if c["n"] < 40:
            continue
        print(fmt_row(prop, c))

    out = ROOT / "data" / "reports" / "nhl_board_prop_hit_rates.json"
    payload = {
        "date_min": df["date"].min(),
        "date_max": df["date"].max(),
        "n_dates": int(df["date"].nunique()),
        "n_rows": int(len(df)),
        "prop_counts": Counter(df["prop"].tolist()),
        "board_coverage": {
            board: int((df["prop"] == key).sum()) for board, key in BOARD_KEY.items()
        },
        "best_cells_n40": rows[:80],
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    print(f"\nWrote {out}")


if __name__ == "__main__":
    main()
