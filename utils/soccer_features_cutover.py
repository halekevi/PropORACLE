"""Overlay soccer slate L5/L10 from the one-pass features parquet (cutover).

Ranker + tickets keep reading step8 paths, but when
`outputs/<date>/soccer/features_soccer_<date>.parquet` exists the directional
window columns are taken from the features join (parity ≥99% vs step5).
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]


def features_path(date: str, repo: Path | None = None) -> Path:
    root = repo or _REPO
    d = str(date or "").strip()[:10]
    return root / "outputs" / d / "soccer" / f"features_soccer_{d}.parquet"


def cutover_enabled() -> bool:
    raw = (os.environ.get("PROPORACLE_SOCCER_FEATURES_CUTOVER") or "1").strip().lower()
    return raw not in {"0", "false", "no", "off"}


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


def overlay_soccer_features(df: pd.DataFrame, date: str, *, repo: Path | None = None) -> pd.DataFrame:
    """Patch step8-like soccer frame with features L5/L10 when parquet exists."""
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
    # Prefer OVER side for Goblin/Demon; match side when step8 has recommendation.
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
        )
        if c in feat.columns or c in ("_proj", "_side")
    ]
    f2 = feat[keep].drop_duplicates(["_proj", "_side"], keep="last")
    merged = out.merge(f2, on=["_proj", "_side"], how="left", suffixes=("", "_feat"))
    # Fill directional hit columns used by gates / ranker / tickets.
    if "l5_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        if "last5_over" in merged.columns:
            merged.loc[over, "last5_over"] = pd.to_numeric(merged.loc[over, "l5_hits"], errors="coerce")
        if "last5_under" in merged.columns:
            merged.loc[~over, "last5_under"] = pd.to_numeric(merged.loc[~over, "l5_hits"], errors="coerce")
        if "line_hits_over_5" in merged.columns:
            merged.loc[over, "line_hits_over_5"] = pd.to_numeric(merged.loc[over, "l5_hits"], errors="coerce")
        if "line_hits_under_5" in merged.columns:
            merged.loc[~over, "line_hits_under_5"] = pd.to_numeric(merged.loc[~over, "l5_hits"], errors="coerce")
        if "l5_over" in merged.columns:
            merged.loc[over, "l5_over"] = pd.to_numeric(merged.loc[over, "l5_hits"], errors="coerce")
        if "l5_under" in merged.columns:
            merged.loc[~over, "l5_under"] = pd.to_numeric(merged.loc[~over, "l5_hits"], errors="coerce")
    if "l10_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        if "l10_over" in merged.columns:
            merged.loc[over, "l10_over"] = pd.to_numeric(merged.loc[over, "l10_hits"], errors="coerce")
        if "l10_under" in merged.columns:
            merged.loc[~over, "l10_under"] = pd.to_numeric(merged.loc[~over, "l10_hits"], errors="coerce")
        if "line_hits_over_10" in merged.columns:
            merged.loc[over, "line_hits_over_10"] = pd.to_numeric(merged.loc[over, "l10_hits"], errors="coerce")
        if "line_hits_under_10" in merged.columns:
            merged.loc[~over, "line_hits_under_10"] = pd.to_numeric(merged.loc[~over, "l10_hits"], errors="coerce")
    if "l5_avg" in merged.columns and "stat_last5_avg" in merged.columns:
        merged["stat_last5_avg"] = pd.to_numeric(merged["l5_avg"], errors="coerce").combine_first(
            pd.to_numeric(merged["stat_last5_avg"], errors="coerce")
        )
    if "l10_avg" in merged.columns and "stat_last10_avg" in merged.columns:
        merged["stat_last10_avg"] = pd.to_numeric(merged["l10_avg"], errors="coerce").combine_first(
            pd.to_numeric(merged["stat_last10_avg"], errors="coerce")
        )
    if "l5_n" in merged.columns:
        for c in ("line_games_played_5", "l5_games", "L5_Games"):
            if c in merged.columns:
                merged[c] = pd.to_numeric(merged["l5_n"], errors="coerce").combine_first(
                    pd.to_numeric(merged[c], errors="coerce")
                )
    if "l10_n" in merged.columns:
        for c in ("line_games_played_10", "l10_games", "L10_Games", "l10_games_played"):
            if c in merged.columns:
                merged[c] = pd.to_numeric(merged["l10_n"], errors="coerce").combine_first(
                    pd.to_numeric(merged[c], errors="coerce")
                )
    filled = int(pd.to_numeric(merged.get("l5_n"), errors="coerce").fillna(0).gt(0).sum())
    merged["soccer_features_cutover"] = 1
    merged = merged.drop(columns=[c for c in ("_proj", "_side") if c in merged.columns], errors="ignore")
    print(f"  [soccer-features] cutover overlay from {path.name}: l5_n>0 on {filled}/{len(merged)} rows")
    return merged
