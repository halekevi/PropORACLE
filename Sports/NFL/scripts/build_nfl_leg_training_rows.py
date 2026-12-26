#!/usr/bin/env python3
"""Build Sports/NFL/data/nfl_leg_training_rows.csv from graded W1..latest.

One row per unique player-game x prop x side x pick_type.
Skip VOID / NO_ACTUAL / DNP / Demon / PUSH. Dedupe ladder rungs.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(_REPO)]

from utils.defense_tiers import def_tier_from_overall_rank  # noqa: E402
from utils.nfl_espn_context import canon_nfl_abbr  # noqa: E402
from utils.nfl_prop_defense import (  # noqa: E402
    RECEIVING_PROPS,
    prop_def_axis,
)

OUT_CSV = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_training_rows.csv"
SNAP_PATH = _REPO / "Sports" / "NFL" / "data" / "nfl_snap_pct_cache.json"
UNIT_RANKS = _REPO / "Sports" / "NFL" / "data" / "nfl_team_unit_ranks.csv"
WEEK1_THU = date(2026, 9, 3)  # 2026 RS week-1 Thursday


def _norm_prop(raw: object) -> str:
    s = str(raw or "").strip().lower()
    s = re.sub(r"[^a-z0-9]+", "_", s)
    return re.sub(r"_+", "_", s).strip("_")


def _fold_player(raw: object) -> str:
    return re.sub(r"\s+", " ", str(raw or "").lower().replace(".", "").strip())


def nfl_week(d: date) -> int:
    if d < WEEK1_THU:
        return 0
    return (d - WEEK1_THU).days // 7 + 1


def prop_family(prop: object) -> str:
    """Explicit families — do not dump sacks/TDs/targets into pass."""
    p = _norm_prop(prop)
    if p in {"sacks", "sack", "sacks_taken", "qb_sacks_taken"} or p.endswith("_sacks"):
        return "sacks"
    if (
        p in {"anytime_tds", "player_touchdowns", "touchdowns", "tds"}
        or p.endswith("_tds")
        or p.endswith("_td")
        or "touchdown" in p
    ):
        return "tds"
    if (
        p in RECEIVING_PROPS
        or p in {"rec_targets", "targets", "longest_reception", "yards_on_first_reception"}
        or "receiv" in p
        or p.startswith("rec_")
        or "reception" in p
    ):
        return "receiving"
    if p in {"fantasy_score", "fantasy"}:
        return "fantasy"
    if "punt" in p:
        return "special_teams"
    if p in {"int", "interceptions", "def_int"} or "intercept" in p:
        return "turnovers"
    axis = prop_def_axis(prop)
    if axis == "rush" or "rush" in p:
        return "rush"
    if axis == "kick" or "kick" in p or p.startswith("fg"):
        return "kicking"
    if axis == "opp_rush_off" or "tackle" in p:
        return "tackles"
    if "pass" in p or p in {"completions", "completion_percentage"}:
        return "pass"
    return "other"


# Boxscore column map for as-of L5 cover / min_m (games strictly before slate).
_PROP_TO_BOX = {
    "passing_yards": "PASS_YDS",
    "pass_yards": "PASS_YDS",
    "pass_yds": "PASS_YDS",
    "passing_tds": "PASS_TD",
    "pass_tds": "PASS_TD",
    "pass_attempts": "PASS_ATT",
    "passing_attempts": "PASS_ATT",
    "pass_completions": "PASS_CMP",
    "completions": "PASS_CMP",
    "int": "PASS_INT",
    "interceptions": "PASS_INT",
    "rushing_yards": "RUSH_YDS",
    "rush_yards": "RUSH_YDS",
    "rush_yds": "RUSH_YDS",
    "rushing_attempts": "RUSH_ATT",
    "rush_attempts": "RUSH_ATT",
    "rushing_tds": "RUSH_TD",
    "rush_tds": "RUSH_TD",
    "longest_rush": "RUSH_LONG",
    "receiving_yards": "REC_YDS",
    "rec_yards": "REC_YDS",
    "rec_yds": "REC_YDS",
    "receptions": "REC",
    "rec": "REC",
    "receiving_tds": "REC_TD",
    "rec_tds": "REC_TD",
    "rec_targets": "REC_TGT",
    "targets": "REC_TGT",
    "longest_reception": "REC_LONG",
    "sacks": "SACK",
    "sack": "SACK",
    "tackles": "TACK_TOT",
    "tackles_ast": "TACK_TOT",
    "tackles_assists": "TACK_TOT",
    "kicking_points": "KICK_PTS",
    "kicking_pts": "KICK_PTS",
    "fg_made": "KICK_FG",
    "field_goals_made": "KICK_FG",
}


def _graded_roots() -> list[Path]:
    # Prefer main_cp (full nightly grades) over the thinner Cursor checkout.
    roots = []
    for r in (Path(r"H:/PropORACLE_main_cp"), _REPO.parent / "PropORACLE_main_cp", _REPO):
        if r.exists() and (r / "outputs").exists():
            roots.append(r)
    out: list[Path] = []
    seen: set[str] = set()
    for r in roots:
        key = str(r.resolve()).lower()
        if key not in seen:
            seen.add(key)
            out.append(r)
    return out


def _load_graded(max_week: int) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    seen_dates: set[str] = set()
    for root in _graded_roots():
        for p in sorted((root / "outputs").glob("*/graded_nfl_*.xlsx")):
            d = p.parent.name
            try:
                dd = date.fromisoformat(d)
            except ValueError:
                continue
            wk = nfl_week(dd)
            if wk < 1 or wk > max_week:
                continue
            if d in seen_dates:
                continue
            try:
                df = pd.read_excel(p, sheet_name="Box Raw")
            except Exception as e:
                print(f"skip {p}: {e}")
                continue
            if df.empty:
                continue
            df = df.copy()
            df["slate_date"] = d
            df["week"] = wk
            df["source_root"] = str(root)
            frames.append(df)
            seen_dates.add(d)
            print(f"graded {d} W{wk} rows={len(df)} from {root.name}")
    if not frames:
        raise SystemExit("No graded NFL rows found for W1..max_week")
    return pd.concat(frames, ignore_index=True)


def _load_step8_index() -> dict[str, pd.DataFrame]:
    """slate_date -> step8 frame (best available)."""
    by: dict[str, pd.DataFrame] = {}
    paths: list[Path] = []
    for root in _graded_roots():
        paths.extend(root.rglob("step8_nfl_direction_clean*.parquet"))
        paths.extend(root.rglob("step8_nfl_direction_clean*.xlsx"))
    # prefer parquet, then dated files
    for p in sorted(paths, key=lambda x: (0 if x.suffix == ".parquet" else 1, str(x))):
        # date from name or parent
        m = re.search(r"(20\d{2}-\d{2}-\d{2})", p.name) or re.search(
            r"(20\d{2}-\d{2}-\d{2})", str(p.parent)
        )
        if not m:
            continue
        d = m.group(1)
        if d in by:
            continue
        try:
            if p.suffix == ".parquet":
                df = pd.read_parquet(p)
            else:
                df = pd.read_excel(p)
        except Exception as e:
            print(f"step8 skip {p}: {e}")
            continue
        by[d] = df
        print(f"step8 {d} rows={len(df)} ({p.name})")
    return by


def _load_snap() -> dict[str, float]:
    if not SNAP_PATH.exists():
        return {}
    obj = json.loads(SNAP_PATH.read_text(encoding="utf-8"))
    players = obj.get("players") or {}
    out: dict[str, float] = {}
    for k, v in players.items():
        if not isinstance(v, dict):
            continue
        name = _fold_player(v.get("player") or k)
        try:
            snap = float(v.get("snap_pct_L3"))
        except (TypeError, ValueError):
            continue
        if name and math.isfinite(snap) and snap > 0:
            # 0.0 in the cache is missing/inactive noise for most defensive rows.
            out[name] = snap
    return out


def _load_box_by_player() -> dict[str, pd.DataFrame]:
    """player_norm -> box rows sorted by game_date ascending."""
    path = _REPO / "Sports" / "NFL" / "data" / "cache" / "nfl_boxscore_cache.csv"
    if not path.exists():
        return {}
    df = pd.read_csv(path, low_memory=False)
    if "player_norm" not in df.columns or "game_date" not in df.columns:
        return {}
    df = df.copy()
    df["game_date"] = pd.to_datetime(df["game_date"], errors="coerce")
    df = df.dropna(subset=["game_date"])
    df["player_norm"] = df["player_norm"].astype(str).map(_fold_player)
    out: dict[str, pd.DataFrame] = {}
    for name, g in df.groupby("player_norm", sort=False):
        out[str(name)] = g.sort_values("game_date")
    print(f"box cache players={len(out)}")
    return out


def _box_l5_values(
    box_by_player: dict[str, pd.DataFrame],
    player: str,
    prop_norm: str,
    slate: str,
) -> list[float]:
    g = box_by_player.get(_fold_player(player))
    if g is None or g.empty:
        return []
    col = _PROP_TO_BOX.get(_norm_prop(prop_norm))
    if not col or col not in g.columns:
        return []
    try:
        slate_d = pd.Timestamp(slate)
    except Exception:
        return []
    prior = g[g["game_date"] < slate_d]
    if prior.empty:
        return []
    vals = pd.to_numeric(prior[col], errors="coerce").dropna().tolist()
    # newest last in sorted asc → take last 5
    return [float(v) for v in vals[-5:]]


def _load_pace_by_team_date() -> dict[tuple[str, str], str]:
    """(team, slate_date) -> pace_tier from game_context caches."""
    out: dict[tuple[str, str], str] = {}
    for p in sorted((_REPO / "Sports" / "NFL" / "data").glob("game_context_cache_*.csv")):
        m = re.search(r"(20\d{2}-\d{2}-\d{2})", p.name)
        if not m:
            continue
        d = m.group(1)
        try:
            df = pd.read_csv(p)
        except Exception:
            continue
        for _, r in df.iterrows():
            team = str(r.get("team") or "").strip().upper()
            tier = str(r.get("pace_tier") or "").strip()
            if team and tier:
                out[(team, d)] = tier
    return out


def _col(df: pd.DataFrame, *names: str) -> str | None:
    lower = {str(c).strip().lower(): c for c in df.columns}
    for n in names:
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def _tier_from_rank(rank: object) -> str:
    return def_tier_from_overall_rank(rank, 32, na_label="")


def _dir_hits(row: pd.Series, side: str, which: str) -> float:
    side_u = side.upper()
    if which == "l5":
        over_k, under_k = "l5_over", "l5_under"
    else:
        over_k, under_k = "l10_over", "l10_under"
    key = over_k if side_u == "OVER" else under_k
    # also Title Case from step8 merge
    for k in (key, key.replace("_", " "), "L5 Over" if which == "l5" and side_u == "OVER" else None):
        if k and k in row.index and pd.notna(row.get(k)):
            try:
                return float(row.get(k))
            except (TypeError, ValueError):
                pass
    # graded aliases
    for k in row.index:
        kl = str(k).lower().replace(" ", "_")
        if which == "l5" and side_u == "OVER" and kl in {"l5_over", "l5over"}:
            try:
                return float(row.get(k))
            except (TypeError, ValueError):
                return float("nan")
        if which == "l5" and side_u == "UNDER" and kl in {"l5_under", "l5under"}:
            try:
                return float(row.get(k))
            except (TypeError, ValueError):
                return float("nan")
        if which == "l10" and side_u == "OVER" and kl in {"l10_over", "l10over"}:
            try:
                return float(row.get(k))
            except (TypeError, ValueError):
                return float("nan")
        if which == "l10" and side_u == "UNDER" and kl in {"l10_under", "l10under"}:
            try:
                return float(row.get(k))
            except (TypeError, ValueError):
                return float("nan")
    return float("nan")


def _stat_window(row: pd.Series, n: int = 5) -> list[float]:
    vals: list[float] = []
    for i in range(1, n + 1):
        for key in (f"Stat G{i}", f"stat_g{i}", f"StatG{i}"):
            if key in row.index and pd.notna(row.get(key)):
                try:
                    vals.append(float(row.get(key)))
                except (TypeError, ValueError):
                    pass
                break
    return vals


def _cover_min_from_window(vals: list[float], line: float, side: str) -> tuple[float, float]:
    if not vals or not math.isfinite(line) or abs(line) < 1e-9:
        return float("nan"), float("nan")
    side_u = side.upper()
    mean_v = float(np.mean(vals))
    if side_u == "OVER":
        cover = mean_v - line
        margins = [v - line for v in vals]
    else:
        cover = line - mean_v
        margins = [line - v for v in vals]
    return cover / line, (min(margins) / line if margins else float("nan"))


def _pick_d_tier(row: pd.Series, family: str) -> str:
    # Prefer explicit Def Tier when axis matches; else rank→tier on correct axis.
    def_tier = str(row.get("def_tier") or row.get("Def Tier") or "").strip()
    axis = str(row.get("Def Axis") or row.get("def_axis") or "").strip().lower()
    if family == "rush":
        rank = row.get("Opp Rush Def Rank", row.get("opp_rush_def_rank"))
        return _tier_from_rank(rank) or def_tier
    if family in {"tackles", "sacks"}:
        rank = row.get("Opp Rush Off Rank", row.get("opp_rush_off_rank"))
        return _tier_from_rank(rank) or def_tier
    if family == "kicking":
        rank = row.get("Opp FG Def Rank", row.get("opp_fg_def_rank"))
        return _tier_from_rank(rank) or def_tier
    # pass / receiving / tds / fantasy
    rank = row.get("Opp Pass Def Rank", row.get("opp_pass_def_rank"))
    t = _tier_from_rank(rank)
    return t or def_tier


def _not_elite_off(row: pd.Series, family: str) -> float:
    if family == "rush":
        rank = row.get("Team Rush Off Rank", row.get("team_rush_off_rank"))
    else:
        rank = row.get("Team Pass Off Rank", row.get("team_pass_off_rank"))
    tier = _tier_from_rank(rank)
    if not tier:
        ident = str(row.get("Off Identity") or row.get("off_identity") or "").lower()
        if "elite" in ident:
            return 0.0
        if ident:
            return 1.0
        return float("nan")
    return 0.0 if tier == "Elite" else 1.0


def _load_unit_rank_map() -> dict[str, dict[str, float]]:
    """team -> score O/D ranks from nfl_team_unit_ranks.csv (1=best).

    Current file is a season snapshot (not as-of each slate). Odds API spreads
    are preferred when credits return; this is the closest stand-in for script.
    """
    if not UNIT_RANKS.is_file():
        return {}
    df = pd.read_csv(UNIT_RANKS, encoding="utf-8-sig")
    out: dict[str, dict[str, float]] = {}
    for _, r in df.iterrows():
        team = canon_nfl_abbr(r.get("team"))
        if not team:
            continue
        try:
            off = float(r.get("score_off_rank"))
            deff = float(r.get("score_def_rank"))
        except (TypeError, ValueError):
            continue
        if not (math.isfinite(off) and math.isfinite(deff)):
            continue
        out[team] = {"score_off_rank": off, "score_def_rank": deff}
    return out


def _team_strength_gap(
    ranks: dict[str, dict[str, float]],
    team: object,
    opp: object,
) -> dict[str, float]:
    """Own vs opp scoring O/D ranks. Positive gap = own team weaker.

    team_str_gap_off = own_off_rank − opp_off_rank
    team_str_gap_def = own_def_rank − opp_def_rank
    team_str_gap     = off + def (script stand-in for spread / implied total)
    """
    nan = float("nan")
    blank = {
        "team_score_off_rank": nan,
        "team_score_def_rank": nan,
        "opp_score_off_rank": nan,
        "opp_score_def_rank": nan,
        "team_str_gap_off": nan,
        "team_str_gap_def": nan,
        "team_str_gap": nan,
    }
    t = canon_nfl_abbr(team)
    o = canon_nfl_abbr(opp)
    tr = ranks.get(t)
    or_ = ranks.get(o)
    if not tr or not or_:
        return blank
    own_off = float(tr["score_off_rank"])
    own_def = float(tr["score_def_rank"])
    opp_off = float(or_["score_off_rank"])
    opp_def = float(or_["score_def_rank"])
    gap_off = own_off - opp_off
    gap_def = own_def - opp_def
    return {
        "team_score_off_rank": own_off,
        "team_score_def_rank": own_def,
        "opp_score_off_rank": opp_off,
        "opp_score_def_rank": opp_def,
        "team_str_gap_off": gap_off,
        "team_str_gap_def": gap_def,
        "team_str_gap": gap_off + gap_def,
    }


def _merge_step8(graded: pd.DataFrame, step8_by_date: dict[str, pd.DataFrame]) -> pd.DataFrame:
    pieces: list[pd.DataFrame] = []
    for d, g in graded.groupby("slate_date", sort=False):
        s8 = step8_by_date.get(str(d))
        g = g.copy()
        g["_player_key"] = g["player"].map(_fold_player)
        g["_prop_key"] = g["prop_type_norm"].map(_norm_prop) if "prop_type_norm" in g.columns else ""
        if s8 is None or s8.empty:
            pieces.append(g)
            continue
        s = s8.copy()
        pc = _col(s, "Player", "player")
        pr = _col(s, "Prop", "prop", "prop_type")
        ln = _col(s, "Line", "line")
        dr = _col(s, "Direction", "direction", "bet_direction", "side")
        pt = _col(s, "Pick Type", "pick_type")
        if not pc or not pr:
            pieces.append(g)
            continue
        s["_player_key"] = s[pc].map(_fold_player)
        s["_prop_key"] = s[pr].map(_norm_prop)
        if ln:
            s["_line"] = pd.to_numeric(s[ln], errors="coerce")
        if dr:
            s["_side"] = s[dr].astype(str).str.upper().str.strip()
        if pt:
            s["_pick"] = s[pt].astype(str).str.strip()
        # Prefer player+prop+line+side when available, else player+prop.
        if "_line" in s.columns and "_side" in s.columns and "line" in g.columns:
            g = g.copy()
            g["_line"] = pd.to_numeric(g["line"], errors="coerce")
            g["_side"] = g["side"].astype(str).str.upper().str.strip() if "side" in g.columns else ""
            s2 = s.drop_duplicates(subset=["_player_key", "_prop_key", "_line", "_side"], keep="first")
            keep_cols = [
                c
                for c in s2.columns
                if (c not in g.columns or c.startswith("_") or c in {"_line", "_side"})
            ]
            merged = g.merge(
                s2[
                    ["_player_key", "_prop_key", "_line", "_side"]
                    + [c for c in keep_cols if c not in {"_player_key", "_prop_key", "_line", "_side"}]
                ],
                on=["_player_key", "_prop_key", "_line", "_side"],
                how="left",
                suffixes=("", "_s8"),
            )
            # fill remaining from player+prop
            miss = merged.filter(like="Stat G").isna().all(axis=1) if any(
                str(c).startswith("Stat G") for c in merged.columns
            ) else pd.Series([True] * len(merged), index=merged.index)
            if miss.any():
                s3 = s.drop_duplicates(subset=["_player_key", "_prop_key"], keep="first")
                fill_cols = [c for c in s3.columns if str(c).startswith("Stat G") or c in {
                    "Snap L3", "Opp Pass Def Rank", "Opp Rush Def Rank", "Opp Rush Off Rank",
                    "Opp FG Def Rank", "Team Pass Off Rank", "Team Rush Off Rank",
                    "Off Identity", "Def Tier", "Def Axis", "Game Total", "Projection",
                    "L5 Over", "L5 Under", "L10 Over", "L10 Under",
                }]
                fill_cols = [c for c in fill_cols if c in s3.columns]
                extra = s3[["_player_key", "_prop_key"] + fill_cols]
                merged = merged.merge(extra, on=["_player_key", "_prop_key"], how="left", suffixes=("", "_fill"))
                for c in fill_cols:
                    fill_c = f"{c}_fill"
                    if fill_c in merged.columns:
                        merged[c] = merged[c].combine_first(merged[fill_c]) if c in merged.columns else merged[fill_c]
                        merged.drop(columns=[fill_c], inplace=True, errors="ignore")
        else:
            s = s.drop_duplicates(subset=["_player_key", "_prop_key"], keep="first")
            keep_cols = [c for c in s.columns if c not in g.columns or c.startswith("_")]
            merged = g.merge(
                s[["_player_key", "_prop_key"] + [c for c in keep_cols if c not in {"_player_key", "_prop_key"}]],
                on=["_player_key", "_prop_key"],
                how="left",
                suffixes=("", "_s8"),
            )
        pieces.append(merged)
    return pd.concat(pieces, ignore_index=True)


def _gate70_flag(row: dict[str, Any]) -> int:
    """Research / ticket-stack proxy: directional L5=5 and L10>=8."""
    try:
        l5 = float(row.get("l5_hits"))
        l10 = float(row.get("l10_hits"))
    except (TypeError, ValueError):
        return 0
    if not (math.isfinite(l5) and math.isfinite(l10)):
        return 0
    return int(l5 >= 5 - 1e-9 and l10 >= 8 - 1e-9)


def build(max_week: int = 8) -> pd.DataFrame:
    raw = _load_graded(max_week)
    # normalize core fields
    if "prop_type_norm" not in raw.columns:
        raw["prop_type_norm"] = raw.get("prop_type", raw.get("Prop", ""))
    if "bet_direction" not in raw.columns:
        raw["bet_direction"] = raw.get("direction", raw.get("side", ""))
    if "pick_type" not in raw.columns:
        raw["pick_type"] = raw.get("Pick Type", "Standard")

    raw["player"] = raw["player"].astype(str)
    # drop combos
    raw = raw[~raw["player"].str.contains(r"\+", regex=True, na=False)].copy()
    raw["prop_norm"] = raw["prop_type_norm"].map(_norm_prop)
    raw["side"] = raw["bet_direction"].astype(str).str.upper().str.strip()
    raw["pick_type"] = raw["pick_type"].astype(str).str.strip()
    raw["line"] = pd.to_numeric(raw["line"], errors="coerce")
    raw["result_u"] = raw["result"].astype(str).str.upper().str.strip()
    raw["void_u"] = raw.get("void_reason_grade", pd.Series([""] * len(raw))).astype(str).str.upper()

    # filters
    raw = raw[raw["side"].isin(["OVER", "UNDER"])]
    raw = raw[~raw["pick_type"].str.contains("Demon", case=False, na=False)]
    raw = raw[raw["result_u"].isin(["HIT", "MISS"])]
    raw = raw[~raw["void_u"].str.contains("DNP|NO_ACTUAL|NOT_ON_GAME|VOID", regex=True, na=False)]

    step8 = _load_step8_index()
    merged = _merge_step8(raw, step8)
    snaps = _load_snap()
    pace_map = _load_pace_by_team_date()
    box_by_player = _load_box_by_player()
    unit_ranks = _load_unit_rank_map()
    print(f"unit ranks teams={len(unit_ranks)}")

    rows: list[dict[str, Any]] = []
    for _, r in merged.iterrows():
        side = str(r.get("side") or "").upper()
        line = r.get("line")
        try:
            line_f = float(line)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(line_f) or abs(line_f) < 1e-9:
            continue
        prop_n = str(r.get("prop_norm") or r.get("prop_type_norm") or "")
        family = prop_family(prop_n)
        l5 = _dir_hits(r, side, "l5")
        l10 = _dir_hits(r, side, "l10")
        player = str(r.get("player") or "")
        slate = str(r.get("slate_date") or "")
        vals = _stat_window(r, 5)
        # Prefer real box L5 when step8 Stat G is thin/missing.
        if len(vals) < 2:
            vals = _box_l5_values(box_by_player, player, prop_n, slate)
        # Only trust cover/min_m from a real L5 window — never projection fallback
        # (that produced fake 0.0 covers when projection == line).
        if len(vals) >= 2:
            cover_pct, min_m_pct = _cover_min_from_window(vals, line_f, side)
        else:
            cover_pct, min_m_pct = float("nan"), float("nan")

        team = str(r.get("team") or r.get("Team") or "").strip().upper()
        snap = snaps.get(_fold_player(player))
        # Kickers / tackles / sacks: offense snap% is the wrong series → null.
        if family in {"kicking", "tackles", "sacks", "special_teams"} or snap is None:
            snap_out = float("nan")
        else:
            snap_out = float(snap)

        pace = pace_map.get((team, slate))
        if not pace:
            gt = r.get("Game Total", r.get("game_total"))
            try:
                gt_f = float(gt)
                pace = "HIGH" if gt_f >= 48 else ("LOW" if gt_f <= 40 else "NORMAL")
            except (TypeError, ValueError):
                pace = ""

        d_tier = _pick_d_tier(r, family)
        not_elite = _not_elite_off(r, family)
        opp = r.get("opp_team") or r.get("Opp")
        str_gap = _team_strength_gap(unit_ranks, team, opp)
        hit = 1 if str(r.get("result_u")) == "HIT" else 0
        row = {
            "slate_date": slate,
            "week": int(r.get("week") or 0),
            "player": player,
            "team": team,
            "opp_team": opp,
            "prop": r.get("prop_type_norm") or prop_n,
            "prop_norm": prop_n,
            "prop_family": family,
            "side": side,
            "pick_type": r.get("pick_type"),
            "line": line_f,
            "hit": hit,
            "result": r.get("result_u"),
            "actual": r.get("actual"),
            "l5_hits": l5,
            "l10_hits": l10,
            "min_m_pct": min_m_pct,
            "cover_pct": cover_pct,
            "snap_l3": snap_out,
            "opp_d_tier": d_tier,
            "opp_d_axis": prop_def_axis(prop_n),
            "not_elite_off": not_elite,
            "pace_tier": pace,
            "l5_window_n": len(vals),
            **str_gap,
        }
        row["gate70"] = _gate70_flag(row)
        rows.append(row)

    df = pd.DataFrame(rows)
    if df.empty:
        raise SystemExit("No training rows after filters")

    # Dedupe ladder: player x slate x prop x side x pick_type
    df["_pkey"] = (
        df["player"].map(_fold_player)
        + "|"
        + df["slate_date"].astype(str)
        + "|"
        + df["prop_norm"].astype(str)
        + "|"
        + df["side"]
        + "|"
        + df["pick_type"].astype(str).str.lower()
    )

    def _dedupe_group(g: pd.DataFrame) -> pd.DataFrame:
        if len(g) == 1:
            return g
        g5 = g[g["l5_hits"] >= 5 - 1e-9]
        if len(g5):
            # deepest L5=5 rung: OVER max line, UNDER min line
            if str(g5.iloc[0]["side"]).upper() == "OVER":
                return g5.loc[[g5["line"].idxmax()]]
            return g5.loc[[g5["line"].idxmin()]]
        # closest to median line of the group
        med = float(g["line"].median())
        idx = (g["line"] - med).abs().idxmin()
        return g.loc[[idx]]

    deduped = df.groupby("_pkey", group_keys=False).apply(_dedupe_group, include_groups=False)
    deduped = deduped.reset_index(drop=True)
    # restore prop_norm if apply dropped helper oddly
    if "prop_norm" not in deduped.columns and "prop" in deduped.columns:
        deduped["prop_norm"] = deduped["prop"].map(_norm_prop)

    print(
        f"raw_decided={len(df)} deduped={len(deduped)} "
        f"weeks={sorted(deduped['week'].unique().tolist())} "
        f"gate70={int(deduped['gate70'].sum())}"
    )
    return deduped


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--max-week", type=int, default=8)
    ap.add_argument("--out", type=Path, default=OUT_CSV)
    args = ap.parse_args()
    df = build(max_week=int(args.max_week))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(args.out, index=False)
    print(f"WROTE {args.out} rows={len(df)}")
    # tiny summary
    print(df.groupby("week")["hit"].agg(["count", "mean"]).to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
