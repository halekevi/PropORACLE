#!/usr/bin/env python3
"""Sample Receiving Yards no-actuals-row legs vs CFB boxscore participation.

Classifies each sampled leg as:
  dnp          — player absent from that game's box (or MIN<=0)
  zero_catch   — in box, played, REC_YDS==0 and REC==0
  has_yards    — in box with REC_YDS>0 (attach/name/date miss — not a true no-row)
  unknown      — no box file coverage for that slate window

  py -3.14 scripts/cfb_rec_yds_dnp_sample.py
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")
OWN = _MAIN / "data" / "reports" / "cfb_master_tape_own_l5.csv"
LEDGER = _MAIN / "data" / "reports" / "cfb_master_tape_ledger.csv"
BOX = _MAIN / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"
if not BOX.is_file():
    BOX = _REPO / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"
OUT = _REPO / "data" / "reports" / "cfb_rec_yds_dnp_sample.json"

SAMPLE_N = 80
# Thu/Fri boards often tip Sat/Sun — need +5 (same issue as ledger neighbor attach).
WINDOW = (-1, 5)


def norm_player(x: object) -> str:
    s = "" if pd.isna(x) else str(x)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.casefold().replace("'", "").replace(".", " ").replace("-", " ")
    s = re.sub(r"[^a-z0-9\s]", "", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_date(x: object) -> str:
    s = str(x or "").strip()
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10]


def window_dates(slate: str) -> list[str]:
    d0 = datetime.strptime(slate[:10], "%Y-%m-%d").date()
    lo, hi = WINDOW
    return [(d0 + timedelta(days=i)).isoformat() for i in range(lo, hi + 1)]


def wilson_low(hits: int, n: int, z: float = 1.96) -> float | None:
    if n <= 0:
        return None
    p = hits / n
    den = 1.0 + z * z / n
    center = (p + z * z / (2.0 * n)) / den
    margin = z * math.sqrt((p * (1.0 - p) / n) + (z * z / (4.0 * n * n))) / den
    return center - margin


def load_box_index() -> dict[str, dict[str, list[dict]]]:
    """date -> player_norm -> list of box rows."""
    df = pd.read_csv(BOX, low_memory=False)
    df["game_date"] = df["game_date"].map(norm_date)
    df["player_norm"] = df["player_norm"].astype(str).map(norm_player)
    df["REC_YDS"] = pd.to_numeric(df["REC_YDS"], errors="coerce").fillna(0.0)
    df["REC"] = pd.to_numeric(df["REC"], errors="coerce").fillna(0.0)
    df["MIN"] = pd.to_numeric(df["MIN"], errors="coerce")
    idx: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    cols = ["game_date", "player_norm", "REC_YDS", "REC", "MIN", "team_id", "opp_team_abbr"]
    for r in df[cols].itertuples(index=False):
        pn = r.player_norm
        if not pn or pn == "nan":
            continue
        idx[str(r.game_date)][pn].append(
            {
                "rec_yds": float(r.REC_YDS),
                "rec": float(r.REC),
                "min": None if pd.isna(r.MIN) else float(r.MIN),
                "team_id": r.team_id,
                "opp": r.opp_team_abbr,
            }
        )
    return idx


def classify(pn: str, slate: str, box_idx) -> tuple[str, dict]:
    dates = window_dates(slate)
    # Prefer exact/near dates that have this player
    hits = []
    for d in dates:
        for row in box_idx.get(d, {}).get(pn, []):
            hits.append((d, row))
    if not hits:
        # Any coverage that night at all?
        covered = any(d in box_idx and len(box_idx[d]) > 100 for d in dates)
        return ("unknown" if not covered else "dnp"), {"dates_checked": dates, "box_hits": 0}

    # Pick closest date
    slate_d = datetime.strptime(slate[:10], "%Y-%m-%d").date()
    hits.sort(
        key=lambda x: abs(
            (datetime.strptime(x[0], "%Y-%m-%d").date() - slate_d).days
        )
    )
    d, row = hits[0]
    minutes = row["min"]
    rec_yds = row["rec_yds"] if row["rec_yds"] is not None else 0.0
    rec = row["rec"] if row["rec"] is not None else 0.0
    detail = {
        "box_date": d,
        "min": minutes,
        "rec_yds": rec_yds,
        "rec": rec,
        "box_hits": len(hits),
    }
    if minutes is not None and minutes <= 0:
        return "dnp", detail
    if rec_yds > 0 or rec > 0:
        return "has_yards", detail
    return "zero_catch", detail


def main() -> int:
    theirs = pd.read_csv(OWN, low_memory=False)
    pool = theirs[
        (theirs["prop"].astype(str) == "Receiving Yards")
        & (theirs["result_status"].astype(str).str.upper() == "NO_ACTUALS_ROW")
    ].copy()
    pool["player_fold"] = pool["player"].map(norm_player)
    pool["slate_date"] = pool["slate_date"].astype(str).str[:10]

    print(f"pool NO_ACTUALS_ROW Rec Yards n={len(pool)}")
    print("by slate:\n", pool.groupby("slate_date").size().sort_values(ascending=False).head(12).to_string())

    # Stratified by slate: weight by pool size, unique player per slate first
    uniq = pool.drop_duplicates(subset=["slate_date", "player_fold"])
    parts = []
    for d, g in uniq.groupby("slate_date"):
        # ~proportional share of SAMPLE_N
        share = max(2, int(round(SAMPLE_N * len(g) / max(len(uniq), 1))))
        parts.append(g.sample(n=min(share, len(g)), random_state=42))
    sample = pd.concat(parts)
    if len(sample) > SAMPLE_N:
        sample = sample.sample(n=SAMPLE_N, random_state=44)
    elif len(sample) < SAMPLE_N:
        extra = pool.drop(sample.index, errors="ignore")
        need = SAMPLE_N - len(sample)
        if len(extra) and need > 0:
            sample = pd.concat([sample, extra.sample(n=min(need, len(extra)), random_state=45)])
    print(f"sample n={len(sample)} (unique players in pool={len(uniq)})")

    print(f"loading box {BOX}…")
    box_idx = load_box_index()
    print(f"box dates={len(box_idx)}")

    results = []
    counts: Counter = Counter()
    for _, r in sample.iterrows():
        pn = r["player_fold"]
        slate = r["slate_date"]
        kind, detail = classify(pn, slate, box_idx)
        counts[kind] += 1
        results.append(
            {
                "slate_date": slate,
                "player": r["player"],
                "player_fold": pn,
                "team": r.get("team"),
                "opp": r.get("opp"),
                "line": r.get("line"),
                "direction": r.get("direction"),
                "pick_type": r.get("pick_type"),
                "class": kind,
                **detail,
            }
        )

    n = len(results)
    # Implications for OVER rates if we void DNPs vs grade 0-catch as MISS for OVER
    # Among no-row legs that are Goblin OVER: zero_catch → MISS, dnp → VOID (exclude)
    gob = [x for x in results if "goblin" in str(x.get("pick_type") or "").lower()
           and str(x.get("direction") or "").upper().startswith("O")]
    gob_n = len(gob)
    gob_zf = sum(1 for x in gob if x["class"] == "zero_catch")
    gob_dnp = sum(1 for x in gob if x["class"] == "dnp")
    gob_hy = sum(1 for x in gob if x["class"] == "has_yards")
    gob_unk = sum(1 for x in gob if x["class"] == "unknown")

    summary = {
        "pool_n": int(len(pool)),
        "sample_n": n,
        "box_path": str(BOX),
        "counts": dict(counts),
        "shares": {k: round(v / n, 4) for k, v in counts.items()} if n else {},
        "goblin_over_in_sample": {
            "n": gob_n,
            "zero_catch": gob_zf,
            "dnp": gob_dnp,
            "has_yards": gob_hy,
            "unknown": gob_unk,
        },
        "implication": (
            "If zero_catch dominates, Rec Goblin OVER is flattered (missing MISS legs). "
            "If dnp dominates, those legs should void and the 76.9% gated cell stands. "
            "has_yards means the no-row label was an attach miss, not absence."
        ),
        "wilson_note": (
            f"sample zero_catch share={counts.get('zero_catch',0)}/{n}; "
            f"dnp share={counts.get('dnp',0)}/{n}"
        ),
        "sampled": results,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print("\nclass counts:", dict(counts))
    print("shares:", summary["shares"])
    print("Goblin OVER subset:", summary["goblin_over_in_sample"])
    print("\nsamples:")
    for row in results[:15]:
        print(
            f"  {row['slate_date']} {row['player']:22} {row['class']:11} "
            f"box={row.get('box_date')} rec_yds={row.get('rec_yds')} min={row.get('min')}"
        )
    print(f"\nwrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
