"""Generic features cutover overlay (default OFF).

Env: PROPORACLE_{SPORT}_FEATURES_CUTOVER=1 to enable (e.g. NHL, CBB, CFB).
Overlays only join_via id|name with l5_n>0, minus KEEP_OLD_PROPS.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]

KEEP_OLD_PROPS: dict[str, frozenset[str]] = {
    "NFL": frozenset(
        {"pass attempts", "pass_attempts", "pass completions", "pass_completions", "completions"}
    ),
    "NHL": frozenset({"hits"}),
    "WCBB": frozenset({"points"}),
}


def features_path(sport: str, date: str, repo: Path | None = None) -> Path:
    root = repo or _REPO
    return root / "outputs" / str(date)[:10] / sport.lower() / f"features_{sport.lower()}_{str(date)[:10]}.parquet"


def cutover_enabled(sport: str) -> bool:
    key = f"PROPORACLE_{sport.upper()}_FEATURES_CUTOVER"
    raw = (os.environ.get(key) or "0").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _fold_prop(p: object) -> str:
    s = str(p or "").strip().lower().replace("+", " ").replace("-", " ")
    return " ".join(s.split())


def _proj(df: pd.DataFrame) -> pd.Series:
    for c in ("projection_id", "pp_projection_id", "proj_id"):
        if c in df.columns:
            return df[c].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    return pd.Series([""] * len(df), index=df.index)


def _eligible(feat: pd.DataFrame, sport: str) -> pd.Series:
    via = feat["join_via"].astype(str) if "join_via" in feat.columns else pd.Series("", index=feat.index)
    l5n = pd.to_numeric(feat.get("l5_n"), errors="coerce").fillna(0)
    keep = KEEP_OLD_PROPS.get(sport.upper(), frozenset())
    if "prop" in feat.columns:
        prop = feat["prop"]
    elif "prop_type" in feat.columns:
        prop = feat["prop_type"]
    else:
        prop = pd.Series("", index=feat.index)
    keep_old = prop.map(lambda p: _fold_prop(p) in keep or _fold_prop(p).replace(" ", "_") in keep)
    return via.isin({"id", "name"}) & l5n.gt(0) & ~keep_old


def overlay_sport_features(df: pd.DataFrame, sport: str, date: str, *, repo: Path | None = None) -> pd.DataFrame:
    sport = sport.upper()
    if df is None or df.empty or not cutover_enabled(sport):
        return df
    path = features_path(sport, date, repo=repo)
    if not path.is_file():
        return df
    feat = pd.read_parquet(path)
    if feat is None or feat.empty:
        return df
    out = df.copy()
    out["_proj"] = _proj(out)
    feat = feat.copy()
    feat["_proj"] = _proj(feat)
    feat = feat.loc[_eligible(feat, sport)].copy()
    if feat.empty:
        return df
    side_col = next((c for c in ("recommendation", "side", "Side", "Direction") if c in out.columns), None)
    if side_col:
        out["_side"] = out[side_col].astype(str).str.strip().str.upper()
        out.loc[~out["_side"].isin({"OVER", "UNDER", "MORE", "LESS"}), "_side"] = "OVER"
        out["_side"] = out["_side"].replace({"MORE": "OVER", "LESS": "UNDER"})
    else:
        out["_side"] = "OVER"
    feat["_side"] = feat["side"].astype(str).str.strip().str.upper()
    keep = [c for c in ("_proj", "_side", "l5_hits", "l5_n", "l5_avg", "l10_hits", "l10_n", "l10_avg", "minutes_l5", "opp_def_rank", "opp_def_tier", "join_via") if c in feat.columns or c in ("_proj", "_side")]
    f2 = feat[keep].drop_duplicates(["_proj", "_side"], keep="last")
    merged = out.merge(f2, on=["_proj", "_side"], how="left", suffixes=("", "_feat"))
    overlaid = pd.to_numeric(merged.get("l5_n"), errors="coerce").fillna(0).gt(0)
    if "l5_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        for dst, use_over in (("last5_over", True), ("l5_over", True), ("l5_under", False), ("last5_under", False)):
            if dst in merged.columns:
                m = overlaid & (over if use_over else ~over)
                merged.loc[m, dst] = pd.to_numeric(merged.loc[m, "l5_hits"], errors="coerce")
    if "l10_hits" in merged.columns:
        over = merged["_side"].eq("OVER")
        for dst, use_over in (("l10_over", True), ("l10_under", False)):
            if dst in merged.columns:
                m = overlaid & (over if use_over else ~over)
                merged.loc[m, dst] = pd.to_numeric(merged.loc[m, "l10_hits"], errors="coerce")
    if "stat_last5_avg" in merged.columns and "l5_avg" in merged.columns:
        merged.loc[overlaid, "stat_last5_avg"] = pd.to_numeric(merged.loc[overlaid, "l5_avg"], errors="coerce")
    if "OVERALL_DEF_RANK" in merged.columns and "opp_def_rank" in merged.columns:
        merged.loc[overlaid, "OVERALL_DEF_RANK"] = pd.to_numeric(merged.loc[overlaid, "opp_def_rank"], errors="coerce")
    tag = f"{sport.lower()}_features_cutover"
    merged[tag] = overlaid.astype(int)
    merged[f"{tag}_kept_old"] = (~overlaid).astype(int)
    n_over = int(overlaid.sum())
    n_kept = int((~overlaid).sum())
    merged = merged.drop(columns=[c for c in ("_proj", "_side") if c in merged.columns], errors="ignore")
    print(f"  [{sport.lower()}-features] overlay {path.name}: overlaid={n_over}/{len(merged)} kept_old={n_kept}")
    return merged


def dry_run(sport: str, date: str, old_df: pd.DataFrame) -> dict:
    os.environ[f"PROPORACLE_{sport.upper()}_FEATURES_CUTOVER"] = "1"
    out = overlay_sport_features(old_df, sport, date)
    tag = f"{sport.lower()}_features_cutover"
    if tag not in out.columns:
        return {"overlaid": 0, "kept_old": int(len(old_df)), "total": int(len(old_df))}
    return {
        "overlaid": int(out[tag].sum()),
        "kept_old": int(out[f"{tag}_kept_old"].sum()),
        "total": int(len(out)),
    }
