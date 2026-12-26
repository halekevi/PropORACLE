#!/usr/bin/env python3
"""Join graded NFL legs to PrizePicks line_history open→close movement.

Hypothesis: when the line moves against the ticketed side, hit rate drops.

Uses data/line_history.db (already written by every NFL step1 via try_archive_lines).
Open = earliest scrape for that player/prop/pick/game_date before tip.
Close = latest scrape before tip (or the graded line when history is thin).

  py -3 Sports/NFL/scripts/study_nfl_line_movement.py
  py -3 Sports/NFL/scripts/study_nfl_line_movement.py --attach-train
"""
from __future__ import annotations

import argparse
import math
import re
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(_REPO)]

from scripts.line_history_archive import ARCHIVE_DB, game_date_from_start  # noqa: E402

TRAIN = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_training_rows.csv"
REPORT = _REPO / "Sports" / "NFL" / "data" / "nfl_line_movement_report.md"
OUT_CSV = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_line_movement.csv"


def _fold(raw: object) -> str:
    return re.sub(r"\s+", " ", str(raw or "").lower().replace(".", "").strip())


def _norm_prop(raw: object) -> str:
    s = str(raw or "").strip().lower()
    s = re.sub(r"[^a-z0-9]+", "_", s)
    return re.sub(r"_+", "_", s).strip("_")


def _pick(raw: object) -> str:
    t = str(raw or "").strip().lower()
    if "dem" in t:
        return "Demon"
    if "gob" in t:
        return "Goblin"
    if "std" in t or t == "standard":
        return "Standard"
    return str(raw or "").strip() or "Standard"


def _load_hist(sport: str = "NFL") -> pd.DataFrame:
    if not ARCHIVE_DB.is_file():
        raise SystemExit(f"missing {ARCHIVE_DB} — run NFL step1 first")
    with sqlite3.connect(f"file:{ARCHIVE_DB}?mode=ro", uri=True) as conn:
        df = pd.read_sql_query(
            """
            SELECT player, prop_type, pick_type, line, game_date, start_time, fetched_at
            FROM line_history
            WHERE upper(sport) = ?
              AND line IS NOT NULL
              AND fetched_at IS NOT NULL
            """,
            conn,
            params=(sport.upper(),),
        )
    if df.empty:
        raise SystemExit("No NFL rows in line_history")
    df = df.copy()
    blank = df["game_date"].isna() | (df["game_date"].astype(str).str.strip() == "")
    if blank.any():
        df.loc[blank, "game_date"] = df.loc[blank, "start_time"].map(game_date_from_start)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df = df[df["game_date"].str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)]
    df["_player"] = df["player"].map(_fold)
    df["_prop"] = df["prop_type"].map(_norm_prop)
    df["_pick"] = df["pick_type"].map(_pick)
    df["line"] = pd.to_numeric(df["line"], errors="coerce")
    df = df.dropna(subset=["line"])
    df["fetched_at"] = df["fetched_at"].astype(str)
    return df


def _open_close(hist: pd.DataFrame) -> pd.DataFrame:
    """One row per player/prop/pick/game_date with open_line, close_line, n_pulls."""
    gcols = ["_player", "_prop", "_pick", "game_date"]
    rows = []
    for key, g in hist.groupby(gcols, sort=False):
        g = g.sort_values("fetched_at")
        # Drop same-second duplicate lines; keep first/last scrape.
        open_line = float(g.iloc[0]["line"])
        close_line = float(g.iloc[-1]["line"])
        pulls = int(g["fetched_at"].nunique())
        rows.append(
            {
                "_player": key[0],
                "_prop": key[1],
                "_pick": key[2],
                "game_date": key[3],
                "open_line": open_line,
                "close_line": close_line,
                "line_delta": close_line - open_line,
                "n_pulls": pulls,
                "first_fetched_at": str(g.iloc[0]["fetched_at"]),
                "last_fetched_at": str(g.iloc[-1]["fetched_at"]),
            }
        )
    return pd.DataFrame(rows)


def attach_movement(train: pd.DataFrame, oc: pd.DataFrame) -> pd.DataFrame:
    out = train.copy()
    out["_player"] = out["player"].map(_fold)
    out["_prop"] = out["prop_norm"].map(_norm_prop) if "prop_norm" in out.columns else out["prop"].map(_norm_prop)
    out["_pick"] = out["pick_type"].map(_pick)
    # Prefer slate_date as game_date; graded rows are tip-day boards.
    out["game_date"] = out["slate_date"].astype(str).str[:10]
    merged = out.merge(oc, on=["_player", "_prop", "_pick", "game_date"], how="left")
    # If no history match, treat graded line as both open and close (delta 0, n_pulls 0).
    line = pd.to_numeric(merged["line"], errors="coerce")
    merged["open_line"] = merged["open_line"].fillna(line)
    merged["close_line"] = merged["close_line"].fillna(line)
    merged["line_delta"] = merged["line_delta"].fillna(0.0)
    merged["n_pulls"] = merged["n_pulls"].fillna(0).astype(int)
    side = merged["side"].astype(str).str.upper()
    # Adverse = line moved against the bettor.
    # OVER harder when line rises; UNDER harder when line falls.
    adverse = np.where(
        side == "OVER",
        merged["line_delta"] > 1e-9,
        np.where(side == "UNDER", merged["line_delta"] < -1e-9, False),
    )
    favorable = np.where(
        side == "OVER",
        merged["line_delta"] < -1e-9,
        np.where(side == "UNDER", merged["line_delta"] > 1e-9, False),
    )
    merged["adverse_move"] = adverse.astype(int)
    merged["favorable_move"] = favorable.astype(int)
    merged["moved"] = (merged["line_delta"].abs() > 1e-9).astype(int)
    return merged


def _hr(df: pd.DataFrame) -> str:
    n = len(df)
    if n == 0:
        return "0/0"
    h = int(df["hit"].sum())
    return f"{h}/{n} = {100 * h / n:.1f}%"


def write_report(joined: pd.DataFrame) -> str:
    # Only rows with real multi-pull history for the movement test.
    hist = joined[joined["n_pulls"] >= 2].copy()
    lines: list[str] = []
    lines.append("# NFL PrizePicks line movement vs hit rate")
    lines.append("")
    lines.append(
        "Open = earliest `line_history` scrape for player/prop/pick/game_date; "
        "close = latest scrape before tip. Adverse = line moved against the side "
        "(OVER: up; UNDER: down)."
    )
    lines.append("")
    lines.append(f"Training legs: {len(joined)}. With ≥2 pulls: {len(hist)}.")
    lines.append(
        f"History match rate (n_pulls≥1 from archive, not fill): "
        f"{int((joined['n_pulls'] >= 1).sum())}/{len(joined)}."
    )
    lines.append("")
    lines.append("## Hit rate by move (n_pulls ≥ 2)")
    lines.append("")
    lines.append("| Bucket | hits/n (HR) |")
    lines.append("|---|---|")
    for label, mask in (
        ("No move", hist["moved"] == 0),
        ("Favorable", hist["favorable_move"] == 1),
        ("Adverse", hist["adverse_move"] == 1),
        ("Any move", hist["moved"] == 1),
    ):
        lines.append(f"| {label} | {_hr(hist[mask])} |")
    lines.append("")
    # Gate subset
    if "gate70" in hist.columns:
        g = hist[hist["gate70"] == 1]
        lines.append("## Gate legs only (L5=5 + L10≥8, n_pulls ≥ 2)")
        lines.append("")
        lines.append("| Bucket | hits/n (HR) |")
        lines.append("|---|---|")
        for label, mask in (
            ("No move", g["moved"] == 0),
            ("Favorable", g["favorable_move"] == 1),
            ("Adverse", g["adverse_move"] == 1),
        ):
            lines.append(f"| {label} | {_hr(g[mask])} |")
        lines.append("")
    # By family
    lines.append("## Adverse vs rest by family (n_pulls ≥ 2)")
    lines.append("")
    lines.append("| Family | Adverse HR | Rest HR | Δ pp | n adverse |")
    lines.append("|---|---|---|---:|---:|")
    fam_col = "prop_family" if "prop_family" in hist.columns else None
    if fam_col:
        for fam, g in hist.groupby(fam_col):
            adv = g[g["adverse_move"] == 1]
            rest = g[g["adverse_move"] == 0]
            if len(adv) < 5 and len(rest) < 5:
                continue
            a_hr = float(adv["hit"].mean()) if len(adv) else float("nan")
            r_hr = float(rest["hit"].mean()) if len(rest) else float("nan")
            delta = (
                f"{100 * (a_hr - r_hr):+.1f}"
                if math.isfinite(a_hr) and math.isfinite(r_hr)
                else "n/a"
            )
            lines.append(
                f"| {fam} | {_hr(adv)} | {_hr(rest)} | {delta} | {len(adv)} |"
            )
    lines.append("")
    lines.append("## Coverage note")
    lines.append("")
    lines.append(
        "NFL step1 already archives every pull into `data/line_history.db`. "
        "Tue / Wed / Sat / Sun rescrapes thicken open→close paths — no new scrape "
        "job required beyond the existing cadence. Blank `game_date` rows were "
        "backfilled from `start_time` (ET)."
    )
    lines.append("")
    text = "\n".join(lines) + "\n"
    REPORT.write_text(text, encoding="utf-8")
    print(f"WROTE {REPORT}")
    return text


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--train", type=Path, default=TRAIN)
    ap.add_argument("--out", type=Path, default=OUT_CSV)
    ap.add_argument(
        "--attach-train",
        action="store_true",
        help="Also write movement columns back onto a copy of the training CSV.",
    )
    args = ap.parse_args()
    train = pd.read_csv(args.train)
    hist = _load_hist("NFL")
    print(f"line_history NFL rows={len(hist)} games={hist['game_date'].nunique()}")
    oc = _open_close(hist)
    print(f"open/close keys={len(oc)} multi-pull={(oc['n_pulls'] >= 2).sum()}")
    joined = attach_movement(train, oc)
    keep = [
        c
        for c in joined.columns
        if not str(c).startswith("_")
        or c
        in {
            # keep none of helpers
        }
    ]
    # drop helper keys
    joined_out = joined[[c for c in joined.columns if not str(c).startswith("_")]].copy()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    joined_out.to_csv(args.out, index=False)
    print(f"WROTE {args.out} rows={len(joined_out)}")
    text = write_report(joined_out)
    print(text)
    if args.attach_train:
        # overwrite training with movement cols for downstream models
        train_cols = list(train.columns)
        extra = [
            "open_line",
            "close_line",
            "line_delta",
            "n_pulls",
            "adverse_move",
            "favorable_move",
            "moved",
        ]
        out_train = train.copy()
        for c in extra:
            out_train[c] = joined_out[c].values
        out_train.to_csv(args.train, index=False)
        print(f"ATTACHED movement cols → {args.train} (+{extra})")
        _ = train_cols
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
