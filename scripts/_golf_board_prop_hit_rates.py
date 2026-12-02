#!/usr/bin/env python3
"""PGA/Golf board-prop hit rates: historical step8 × ESPN round cache.

Golf is not in graded_props yet, so this backtests pipeline boards against
Sports/Golf/cache/golf_round_cache.csv.
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "Sports" / "Golf" / "cache" / "golf_round_cache.csv"
OUT = ROOT / "data" / "reports" / "golf_board_prop_hit_rates.json"

BOARD_PROPS = [
    "Strokes",
    "Birdies Or Better",
    "Pars",
    "Bogeys or Worse",
]

PROP_KEY = {
    "strokes": "strokes",
    "birdies or better": "birdies_or_better",
    "birdies_or_better": "birdies_or_better",
    "pars": "pars",
    "par": "pars",
    "bogeys or worse": "bogeys_or_worse",
    "bogeys_or_worse": "bogeys_or_worse",
    "bogeys plus": "bogeys_or_worse",
}


def wilson(h: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = h / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    m = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (round(c - m, 3), round(c + m, 3))


def player_key(name: object) -> str:
    s = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", s).strip().lower()


def norm_prop(raw: object) -> str | None:
    s = str(raw or "").strip().lower()
    s = re.sub(r"\s+", " ", s)
    if "matchup" in s or "fairway" in s or "green" in s or "holes played" in s:
        return None
    return PROP_KEY.get(s) or PROP_KEY.get(s.replace(" ", "_"))


def norm_pick(v: object) -> str:
    s = str(v or "").strip().lower()
    if "goblin" in s:
        return "Goblin"
    if "demon" in s:
        return "Demon"
    if "standard" in s or s in {"", "—", "-", "nan"}:
        return "Standard"
    return "Standard"


def norm_dir(v: object) -> str:
    s = str(v or "").strip().upper()
    if s.startswith("O") or s in {"MORE", "OVER"}:
        return "OVER"
    if s.startswith("U") or s in {"LESS", "UNDER"}:
        return "UNDER"
    return ""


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
        "player_days": int(g[["board_date", "player"]].drop_duplicates().shape[0]),
        "dates": int(g["board_date"].nunique()),
    }


def fmt(label: str, c: dict) -> str:
    if not c["n"]:
        return f"  {label}: n=0"
    return (
        f"  {label}: {c['hr']:.1%} ({c['hits']}/{c['n']}) "
        f"[{c['wilson_lo']:.0%}-{c['wilson_hi']:.0%}] "
        f"player_days={c['player_days']} dates={c['dates']}"
    )


def load_step8() -> pd.DataFrame:
    rows = []
    for p in sorted((ROOT / "outputs").glob("*/golf/step8_golf_direction.csv")):
        slate = p.parent.parent.name
        try:
            df = pd.read_csv(p, dtype=str).fillna("")
        except Exception:
            continue
        if df.empty:
            continue
        for _, r in df.iterrows():
            prop = norm_prop(r.get("prop_type") or r.get("Prop"))
            if not prop:
                continue
            direction = norm_dir(
                r.get("final_bet_direction") or r.get("bet_direction") or r.get("direction")
            )
            if not direction:
                continue
            rows.append(
                {
                    "slate": slate,
                    "player": str(r.get("player") or "").strip(),
                    "player_key": player_key(r.get("player")),
                    "prop": prop,
                    "prop_raw": str(r.get("prop_type") or ""),
                    "pick_type": norm_pick(r.get("pick_type")),
                    "direction": direction,
                    "line": pd.to_numeric(r.get("line"), errors="coerce"),
                    "start_time": str(r.get("start_time") or ""),
                    "tournament": str(r.get("tournament") or r.get("event") or ""),
                }
            )
    return pd.DataFrame(rows)


def attach_board_date(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    ts = pd.to_datetime(out["start_time"], utc=True, errors="coerce")
    try:
        et = ts.dt.tz_convert("America/New_York")
    except Exception:
        et = ts
    out["board_date"] = et.dt.strftime("%Y-%m-%d")
    # fallback to slate folder date when start_time missing
    miss = out["board_date"].isna() | (out["board_date"] == "NaT")
    out.loc[miss, "board_date"] = out.loc[miss, "slate"]
    return out


def match_actuals(boards: pd.DataFrame, cache: pd.DataFrame) -> pd.DataFrame:
    cache = cache.copy()
    cache["player_key"] = cache["player_name"].map(player_key)
    cache["tournament_date"] = cache["tournament_date"].astype(str).str[:10]
    cache["round"] = pd.to_numeric(cache["round"], errors="coerce")
    for c in ("strokes", "birdies_or_better", "pars", "bogeys_or_worse", "holes_played"):
        cache[c] = pd.to_numeric(cache[c], errors="coerce")

    # Index: player_key -> list of round rows
    by_player: dict[str, pd.DataFrame] = {
        k: g for k, g in cache.groupby("player_key", sort=False)
    }

    actuals = []
    holes_list = []
    match_how = []
    for r in boards.itertuples(index=False):
        pk = r.player_key
        bd = str(r.board_date or "")[:10]
        g = by_player.get(pk)
        if g is None or not bd:
            actuals.append(float("nan"))
            holes_list.append(float("nan"))
            match_how.append("no_player")
            continue
        bd_ts = pd.Timestamp(bd)
        # tournament week: event start on/before board day, within 6 days
        cand = g.copy()
        cand["_td"] = pd.to_datetime(cand["tournament_date"], errors="coerce")
        cand = cand[(cand["_td"].notna()) & (cand["_td"] <= bd_ts) & ((bd_ts - cand["_td"]).dt.days <= 6)]
        # Full rounds only — partial scorecards crush Pars / Birdies / Bogeys vs 18-hole lines.
        cand = cand[cand["holes_played"].fillna(0) >= 18]
        if cand.empty:
            actuals.append(float("nan"))
            holes_list.append(float("nan"))
            match_how.append("no_tournament")
            continue
        # Prefer round index from days since tournament start (Thu=0 → round 1)
        cand = cand.assign(_round_guess=(bd_ts - cand["_td"]).dt.days + 1)
        exact = cand[cand["round"] == cand["_round_guess"]]
        if not exact.empty:
            row = exact.sort_values("tournament_date").iloc[-1]
            how = "round_offset"
        else:
            cand = cand.assign(_err=(cand["round"] - cand["_round_guess"]).abs())
            row = cand.sort_values(["_err", "tournament_date"]).iloc[-1]
            how = "nearest_round"
        val = row.get(r.prop)
        try:
            actuals.append(float(val) if pd.notna(val) else float("nan"))
        except Exception:
            actuals.append(float("nan"))
        try:
            holes_list.append(float(row.get("holes_played")))
        except Exception:
            holes_list.append(float("nan"))
        match_how.append(how)

    out = boards.copy()
    out["actual"] = actuals
    out["holes_played"] = holes_list
    out["match_how"] = match_how
    return out


def grade(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    line = pd.to_numeric(out["line"], errors="coerce")
    actual = pd.to_numeric(out["actual"], errors="coerce")
    holes = None
    # push on integer equality
    push = actual.notna() & line.notna() & (actual == line)
    over_hit = (out["direction"] == "OVER") & actual.notna() & line.notna() & (actual > line)
    under_hit = (out["direction"] == "UNDER") & actual.notna() & line.notna() & (actual < line)
    over_miss = (out["direction"] == "OVER") & actual.notna() & line.notna() & (actual < line)
    under_miss = (out["direction"] == "UNDER") & actual.notna() & line.notna() & (actual > line)
    hit = pd.Series(pd.NA, index=out.index, dtype="Float64")
    hit = hit.mask(over_hit | under_hit, 1.0)
    hit = hit.mask(over_miss | under_miss, 0.0)
    # pushes → leave NA (exclude)
    hit = hit.mask(push, pd.NA)
    out["hit"] = hit
    out["push"] = push.astype(int)
    return out


def main() -> None:
    if not CACHE.is_file():
        print(f"Missing round cache: {CACHE}")
        return
    cache = pd.read_csv(CACHE)
    boards = load_step8()
    if boards.empty:
        print("No golf step8 boards found.")
        return
    boards = attach_board_date(boards)
    print(
        f"Boards: {len(boards):,} rows | props={boards['prop'].value_counts().to_dict()} "
        f"| picks={boards['pick_type'].value_counts().to_dict()} "
        f"| slates={boards['slate'].nunique()}"
    )

    graded = match_actuals(boards, cache)
    graded = grade(graded)
    decided = graded[graded["hit"].isin([0.0, 1.0])].copy()
    decided["hit"] = decided["hit"].astype(int)

    print(
        f"Matched actuals: {graded['actual'].notna().sum():,}/{len(graded):,} | "
        f"decided={len(decided):,} pushes={int(graded['push'].sum())} | "
        f"match={graded['match_how'].value_counts().to_dict()}"
    )
    if decided.empty:
        print("No decided grades — cannot compute hit rates.")
        return

    print(
        f"Window: {decided['board_date'].min()} → {decided['board_date'].max()} "
        f"({decided['board_date'].nunique()} board days)"
    )
    print("\n=== Overall by pick_type × direction ===")
    for (pt, d), g in sorted(
        decided.groupby(["pick_type", "direction"]),
        key=lambda kv: (-cell(kv[1])["hr"], -len(kv[1])),
    ):
        print(fmt(f"{pt} {d}", cell(g)))

    print("\n=== Board props (screenshot tabs) ===")
    display = {
        "strokes": "Strokes",
        "birdies_or_better": "Birdies Or Better",
        "pars": "Pars",
        "bogeys_or_worse": "Bogeys or Worse",
    }
    for key, label in display.items():
        sub = decided[decided["prop"] == key]
        print(f"\n## {label}  decided={len(sub)}")
        if sub.empty:
            print("  (no decided grades)")
            continue
        for (pt, d), g in sorted(
            sub.groupby(["pick_type", "direction"]),
            key=lambda kv: (-cell(kv[1])["hr"] if len(kv[1]) else 0, -len(kv[1])),
        ):
            c = cell(g)
            if c["n"] < 5:
                continue
            print(fmt(f"{pt} {d}", c))

    print("\n=== Best cells n≥20 ===")
    rows = []
    for (prop, pt, d), g in decided.groupby(["prop", "pick_type", "direction"]):
        c = cell(g)
        if c["n"] < 20:
            continue
        rows.append({"prop": prop, "pick_type": pt, "direction": d, **c})
    rows.sort(key=lambda r: (-(r["hr"] or 0), -r["n"]))
    for r in rows:
        print(
            f"  {display.get(r['prop'], r['prop']):20s} {r['pick_type']:8s} {r['direction']:5s} "
            f"{r['hr']:.1%} ({r['hits']}/{r['n']}) [{r['wilson_lo']:.0%}-{r['wilson_hi']:.0%}]"
        )

    # Deviation-ish: Goblin line depth vs Standard sibling when available — skip if thin
    print("\n=== Ungraded / excluded board noise ===")
    print("  Fantasy: not on PP board tabs")
    print("  Matchups / GIR / Fairways / Holes Played: excluded from board-tab report")
    print(
        f"  Unmatched board rows: {int((graded['actual'].isna()).sum())} "
        f"(no ESPN round join)"
    )

    payload = {
        "source": "step8_golf_direction.csv × golf_round_cache.csv",
        "note": "Golf absent from graded_props; this is a round-cache backtest.",
        "board_date_min": decided["board_date"].min(),
        "board_date_max": decided["board_date"].max(),
        "n_decided": int(len(decided)),
        "n_boards": int(len(graded)),
        "match_how": graded["match_how"].value_counts().to_dict(),
        "best_cells_n20": rows,
        "by_prop_pick_dir": [
            {
                "prop": prop,
                "pick_type": pt,
                "direction": d,
                **cell(g),
            }
            for (prop, pt, d), g in decided.groupby(["prop", "pick_type", "direction"])
            if len(g) >= 5
        ],
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"\nWrote {OUT}")


if __name__ == "__main__":
    main()
