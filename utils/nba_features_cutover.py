"""Overlay NBA slate L5/L10 from the one-pass features parquet (cutover).

Default OFF (`PROPORACLE_NBA_FEATURES_CUTOVER=0`). When enabled, only overlays
rows the features join fully fills (join_via id|name and l5_n>0). Combo /
Double-Double / Triple-Double / unmapped props stay on the old step4–8 chain.

Pts+Rebs / Pts+Asts / Pts+Rebs+Asts / Rebs+Asts already map via box columns
(pr/pa/pra/ra) — those are not the `no_prop` gap. The gap is two-player
`* (Combo)` faces and multi-cat props.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]


def features_path(date: str, repo: Path | None = None) -> Path:
    root = repo or _REPO
    d = str(date or "").strip()[:10]
    return root / "outputs" / d / "nba" / f"features_nba_{d}.parquet"


def cutover_enabled() -> bool:
    raw = (os.environ.get("PROPORACLE_NBA_FEATURES_CUTOVER") or "0").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _proj_series(df: pd.DataFrame) -> pd.Series:
    for c in ("projection_id", "pp_projection_id", "proj_id"):
        if c in df.columns:
            return (
                df[c]
                .astype(str)
                .str.replace(r"\.0$", "", regex=True)
                .str.strip()
            )
    return pd.Series([""] * len(df), index=df.index)


def _is_overlay_eligible(feat: pd.DataFrame) -> pd.Series:
    via = feat["join_via"].astype(str) if "join_via" in feat.columns else pd.Series("", index=feat.index)
    l5n = pd.to_numeric(feat.get("l5_n"), errors="coerce").fillna(0)
    return via.isin({"id", "name"}) & l5n.gt(0)


def overlay_nba_features(df: pd.DataFrame, date: str, *, repo: Path | None = None) -> pd.DataFrame:
    """Patch step8-like NBA frame with features L5/L10 when cutover is ON.

    Rows without a filled features join (combos / DD / TD / no_prop) keep the
    old-chain values — option 2 for first-night cutover.
    """
    if df is None or df.empty or not cutover_enabled():
        return df
    path = features_path(date, repo=repo)
    if not path.is_file():
        return df
    feat = pd.read_parquet(path)
    if feat is None or feat.empty:
        return df

    out = df.copy()
    out["_proj"] = _proj_series(out)
    feat = feat.copy()
    feat["_proj"] = _proj_series(feat)
    feat = feat.loc[_is_overlay_eligible(feat)].copy()
    if feat.empty:
        return df

    side_col = next((c for c in ("recommendation", "side", "Side") if c in out.columns), None)
    if side_col:
        out["_side"] = out[side_col].astype(str).str.strip().str.upper()
        out.loc[~out["_side"].isin({"OVER", "UNDER", "MORE", "LESS"}), "_side"] = "OVER"
        out["_side"] = out["_side"].replace({"MORE": "OVER", "LESS": "UNDER"})
    else:
        out["_side"] = "OVER"
    feat["_side"] = feat["side"].astype(str).str.strip().str.upper()

    keep = [
        c
        for c in (
            "_proj",
            "_side",
            "l5_hits",
            "l5_n",
            "l5_avg",
            "l10_hits",
            "l10_n",
            "l10_avg",
            "minutes_l5",
            "opp_def_rank",
            "opp_def_tier",
            "join_via",
        )
        if c in feat.columns or c in ("_proj", "_side")
    ]
    f2 = feat[keep].drop_duplicates(["_proj", "_side"], keep="last")
    merged = out.merge(f2, on=["_proj", "_side"], how="left", suffixes=("", "_feat"))

    overlaid = pd.to_numeric(merged.get("l5_n"), errors="coerce").fillna(0).gt(0)
    if "l5_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        for dst, use_over in (
            ("last5_over", True),
            ("line_hits_over_5", True),
            ("l5_over", True),
            ("last5_under", False),
            ("line_hits_under_5", False),
            ("l5_under", False),
        ):
            if dst not in merged.columns:
                continue
            m = overlaid & (over if use_over else ~over)
            merged.loc[m, dst] = pd.to_numeric(merged.loc[m, "l5_hits"], errors="coerce")
    if "l10_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        for dst, use_over in (
            ("l10_over", True),
            ("line_hits_over_10", True),
            ("l10_under", False),
            ("line_hits_under_10", False),
        ):
            if dst not in merged.columns:
                continue
            m = overlaid & (over if use_over else ~over)
            merged.loc[m, dst] = pd.to_numeric(merged.loc[m, "l10_hits"], errors="coerce")
    if "l5_avg" in merged.columns and "stat_last5_avg" in merged.columns:
        merged.loc[overlaid, "stat_last5_avg"] = pd.to_numeric(
            merged.loc[overlaid, "l5_avg"], errors="coerce"
        )
    if "l10_avg" in merged.columns and "stat_last10_avg" in merged.columns:
        merged.loc[overlaid, "stat_last10_avg"] = pd.to_numeric(
            merged.loc[overlaid, "l10_avg"], errors="coerce"
        )
    if "l5_n" in merged.columns:
        for c in ("line_games_played_5", "l5_games", "L5_Games"):
            if c in merged.columns:
                merged.loc[overlaid, c] = pd.to_numeric(merged.loc[overlaid, "l5_n"], errors="coerce")
    if "l10_n" in merged.columns:
        for c in ("line_games_played_10", "l10_games", "L10_Games", "l10_games_played"):
            if c in merged.columns:
                merged.loc[overlaid, c] = pd.to_numeric(merged.loc[overlaid, "l10_n"], errors="coerce")
    if "minutes_l5" in merged.columns and "min_last5_avg" in merged.columns:
        merged.loc[overlaid, "min_last5_avg"] = pd.to_numeric(
            merged.loc[overlaid, "minutes_l5"], errors="coerce"
        )
    if "opp_def_rank" in merged.columns and "OVERALL_DEF_RANK" in merged.columns:
        merged.loc[overlaid, "OVERALL_DEF_RANK"] = pd.to_numeric(
            merged.loc[overlaid, "opp_def_rank"], errors="coerce"
        )
    if "opp_def_tier" in merged.columns and "DEF_TIER" in merged.columns:
        merged.loc[overlaid, "DEF_TIER"] = merged.loc[overlaid, "opp_def_tier"]

    n_over = int(overlaid.sum())
    n_kept_old = int((~overlaid).sum())
    merged["nba_features_cutover"] = overlaid.astype(int)
    merged["nba_features_cutover_kept_old"] = (~overlaid).astype(int)
    merged = merged.drop(columns=[c for c in ("_proj", "_side") if c in merged.columns], errors="ignore")
    print(
        f"  [nba-features] cutover overlay from {path.name}: "
        f"overlaid={n_over}/{len(merged)} kept_old_chain={n_kept_old} "
        f"(combos/DD/TD/no_prop stay on step4–8)"
    )
    return merged
