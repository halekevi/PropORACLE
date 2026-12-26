#!/usr/bin/env python3
"""
NFL step2 — normalize PrizePicks prop types and infer position group.

Reads step1 CSV, writes NFL/data/outputs/step2_clean_props.csv

Run from repo NFL folder (or anywhere with paths adjusted):
  set NFL_PIPELINE_ACTIVE=1
  py -3.14 scripts/step2_clean_props.py
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import pandas as pd

_SCRIPT_DIR = Path(__file__).resolve().parent
_NFL_ROOT = _SCRIPT_DIR.parent
_REPO_ROOT = _SCRIPT_DIR.resolve().parents[2]
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from _nfl_pipeline_active import require_nfl_pipeline_active_or_exit
from utils.nfl_prop_defense import fill_opp_team_from_game
from utils.nfl_unsupported_props import mark_football_unsupported_props

PASSING_PROPS = frozenset(
    {
        "passing_yards",
        "passing_tds",
        "pass_attempts",
        "completions",
        "interceptions",
    }
)
RUSHING_PROPS = frozenset({"rushing_yards", "rushing_attempts", "rushing_tds", "carries"})
RECEIVING_PROPS = frozenset({"receiving_yards", "receptions", "targets", "receiving_tds"})
SCORING_PROPS = frozenset({"anytime_td", "first_touchdown", "first_td"})
DEFENSE_PROPS = frozenset({"sacks", "tackles", "solo_tackles", "assisted_tackles", "defensive_interceptions"})


def _norm_prop(raw: str) -> str:
    s = str(raw or "").strip().lower()
    s = re.sub(r"[^a-z0-9]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    return s


def _pos_bucket(pos_raw: str) -> str:
    p = str(pos_raw or "").strip().upper()
    if not p:
        return ""
    if p in ("QB",):
        return "QB"
    if p in ("RB", "FB"):
        return "RB"
    if p in ("TE",):
        return "TE"
    if p in ("WR",):
        return "WR"
    if p in ("DST", "DEF", "D", "D/ST"):
        return "DEF"
    if "LB" in p or "DE" in p or "DT" in p or "CB" in p or "S" in p or "DB" in p:
        return "DEF"
    return ""


def _position_group_from_row(norm_prop: str, pos_raw: str) -> str:
    bucket = _pos_bucket(pos_raw)
    if norm_prop == "interceptions" and bucket == "DEF":
        return "DEF"
    if norm_prop in PASSING_PROPS:
        return bucket if bucket == "QB" else ("QB" if not bucket else bucket)
    if norm_prop in RUSHING_PROPS:
        if bucket == "QB":
            return "QB"
        return "RB" if not bucket else bucket
    if norm_prop in RECEIVING_PROPS:
        if bucket in ("TE", "RB", "QB"):
            return bucket
        return "WR" if not bucket else bucket
    if norm_prop in SCORING_PROPS:
        return bucket or "UNK"
    if norm_prop in DEFENSE_PROPS:
        return "DEF"
    return bucket or "UNK"


def main() -> None:
    require_nfl_pipeline_active_or_exit()

    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/outputs/step1_pp_props_today.csv")
    ap.add_argument("--output", default="data/outputs/step2_clean_props.csv")
    ap.add_argument("--date", default="", help="Slate date YYYY-MM-DD. Drops tips before this date.")
    ap.add_argument("--horizon-days", type=int, default=7, help="Keep slate date through this many days ahead.")
    args = ap.parse_args()

    in_path = Path(args.input)
    if not in_path.is_file():
        print(f"[NFL step2] Missing input: {in_path}")
        sys.exit(1)

    df = pd.read_csv(in_path, encoding="utf-8-sig")
    if df.empty:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(out, index=False, encoding="utf-8-sig")
        print(f"[NFL step2] Wrote empty {out}")
        return

    # NFLP (44) stays; NFLSZN season-long is not a game board.
    lid = df["league_id"].astype(str) if "league_id" in df.columns else pd.Series("", index=df.index)
    lg = df["league"].astype(str).str.upper() if "league" in df.columns else pd.Series("", index=df.index)
    szn = lid.eq("163") | lg.eq("NFLSZN")
    n_szn = int(szn.sum()) if len(df) else 0
    if n_szn:
        df = df.loc[~szn].reset_index(drop=True)
        print(f"[NFL step2] Dropped {n_szn} NFLSZN rows (NFL + NFLP game boards only)")

    if df.empty:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(out, index=False, encoding="utf-8-sig")
        print(f"[NFL step2] Wrote empty {out} after dropping NFLSZN")
        return

    prop_col = "prop_type" if "prop_type" in df.columns else ""
    if not prop_col:
        print("[NFL step2] prop_type column missing")
        sys.exit(1)

    df = df.copy()
    df["prop_type_normalized"] = df[prop_col].map(_norm_prop)
    pos_col = "pos" if "pos" in df.columns else None
    pos_series = df[pos_col] if pos_col else pd.Series([""] * len(df))
    df["position_group"] = [
        _position_group_from_row(p, str(pos_series.iloc[i]))
        for i, p in enumerate(df["prop_type_normalized"])
    ]
    df = fill_opp_team_from_game(df)
    df = mark_football_unsupported_props(df, prop_col="prop_type_normalized")

    # Light junk + slate filter. The Step 5 Bouncer stays put: it runs after
    # ESPN team ids exist. This pass only drops rows that cannot be scored.
    name_col = "player_name" if "player_name" in df.columns else ("player" if "player" in df.columns else "")
    before = len(df)
    junk = pd.Series(False, index=df.index)
    if name_col:
        junk = junk | df[name_col].fillna("").astype(str).str.strip().isin(["", "nan", "None"])
    if "team" in df.columns:
        junk = junk | df["team"].fillna("").astype(str).str.strip().isin(["", "nan", "None"])
    line_num = pd.to_numeric(df["line"] if "line" in df.columns else df.get("line_score"), errors="coerce")
    junk = junk | line_num.isna() | (line_num < 0)
    n_junk = int(junk.sum())
    if n_junk:
        df = df.loc[~junk].reset_index(drop=True)
    n_off = 0
    slate = str(args.date or "").strip()[:10]
    if slate and "game_date" in df.columns:
        gd = df["game_date"].astype(str).str[:10]
        try:
            end = (pd.Timestamp(slate) + pd.Timedelta(days=max(0, int(args.horizon_days)))).strftime("%Y-%m-%d")
        except Exception:
            end = slate
        off = gd.ne("") & gd.ne("nan") & ((gd < slate) | (gd > end))
        n_off = int(off.sum())
        if n_off:
            df = df.loc[~off].reset_index(drop=True)
    print(
        f"[NFL step2] drops junk={n_junk} off_slate={n_off} "
        f"kept={len(df)}/{before} window={slate or '-'}..+{int(args.horizon_days)}d"
    )

    from utils.pick_line_standard import (
        attach_standard_line_and_deviation,
        log_goblin_standard_line_fill,
    )

    # PrizePicks leaves standard_line blank on Goblin/Demon rows. Copy the
    # same-game Standard sibling. Do not invent a yardage offset.
    df = attach_standard_line_and_deviation(
        df,
        sport="nfl",
        player_col=name_col or "player_name",
        prop_norm_col="prop_type_normalized",
        line_col="line" if "line" in df.columns else "line_score",
        pick_type_col="pick_type",
        backfill_goblin=False,
        preserve_existing_standard_line=True,
        normalize_pick_type=True,
        reclassify_discounts=False,
    )
    log_goblin_standard_line_fill(df, tag="[NFL step2]")
    n_unsup = int(pd.to_numeric(df["unsupported_prop"], errors="coerce").fillna(0).sum())
    if n_unsup:
        print(f"[NFL step2] unsupported_prop={n_unsup} (period/first-N; no box L5)")

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_path, index=False, encoding="utf-8-sig")
    print(f"[NFL step2] Wrote {out_path} rows={len(df)}")


if __name__ == "__main__":
    main()
