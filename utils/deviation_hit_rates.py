"""Deviation-level (Goblin -N / Demon +N) hit-rate analysis for every sport.

PrizePicks alt faces are ranked per player×prop:
  Goblin -1 = closest to Standard (smallest discount)
  Goblin -3 = deepest discount on that ladder
  Demon +1 / +2 / +3 = juiced overs (harder)

Graders and grade analysis should report hit rates by these steps, not only
by pick_type / tier. Use ``ensure_deviation_levels`` before aggregating so
rows missing ``deviation_level`` get a sibling-rank backfill.
"""
from __future__ import annotations

from typing import Any

import pandas as pd

from utils.pick_line_standard import attach_standard_line_and_deviation

__all__ = [
    "deviation_label",
    "ensure_deviation_levels",
    "summarize_deviation_hit_rates",
    "deviation_hit_rates_frame",
]


def _norm_pick(v: object) -> str:
    s = str(v or "").strip().lower()
    if "goblin" in s:
        return "Goblin"
    if "demon" in s:
        return "Demon"
    if "standard" in s:
        return "Standard"
    return ""


def deviation_label(pick_type: object, level: object) -> str:
    """Human label: ``Goblin -2``, ``Demon +1``, or empty."""
    pt = _norm_pick(pick_type)
    try:
        n = int(float(level))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return ""
    if n <= 0:
        return ""
    if pt == "Goblin":
        return f"Goblin -{n}"
    if pt == "Demon":
        return f"Demon +{n}"
    return ""


def ensure_deviation_levels(
    df: pd.DataFrame,
    *,
    sport: str = "default",
    player_col: str = "player",
    prop_col: str = "prop",
    line_col: str = "line",
    pick_type_col: str = "pick_type",
) -> pd.DataFrame:
    """Return a copy with ``deviation_level`` filled for Goblin/Demon rows.

    Prefer existing positive levels. Otherwise run sibling ranking via
    ``attach_standard_line_and_deviation`` on the faces present in ``df``.
    """
    if df is None or df.empty:
        return df
    out = df.copy()

    # Resolve columns
    if player_col not in out.columns:
        for alt in ("Player", "player_name"):
            if alt in out.columns:
                player_col = alt
                break
    if pick_type_col not in out.columns:
        for alt in ("Pick Type", "pick type"):
            if alt in out.columns:
                pick_type_col = alt
                break
    if line_col not in out.columns:
        for alt in ("Line", "line_num"):
            if alt in out.columns:
                line_col = alt
                break
    if prop_col not in out.columns:
        for alt in ("prop_type", "prop_type_norm", "Prop", "prop_norm", "stat_norm"):
            if alt in out.columns:
                prop_col = alt
                break

    if pick_type_col not in out.columns or line_col not in out.columns:
        if "deviation_level" not in out.columns:
            out["deviation_level"] = 0
        return out

    existing = (
        pd.to_numeric(out["deviation_level"], errors="coerce")
        if "deviation_level" in out.columns
        else pd.Series(0, index=out.index)
    )
    pick = out[pick_type_col].map(_norm_pick)
    need = pick.isin(["Goblin", "Demon"]) & (existing.isna() | (existing <= 0))
    if not need.any():
        out["deviation_level"] = existing.fillna(0).astype(int)
        return out

    # Work on a normalized frame for ranking
    work = out.copy()
    work["_pick_norm"] = pick
    work.loc[work["_pick_norm"] == "", "_pick_norm"] = "Standard"
    work["_prop_norm"] = work[prop_col].astype(str) if prop_col in work.columns else ""
    filled = attach_standard_line_and_deviation(
        work,
        sport=str(sport or "default").lower(),
        player_col=player_col if player_col in work.columns else "player",
        prop_norm_col="_prop_norm",
        line_col=line_col,
        pick_type_col="_pick_norm",
        backfill_goblin=True,
        preserve_existing_standard_line=("standard_line" in work.columns),
        normalize_pick_type=False,
    )
    new_dev = pd.to_numeric(filled.get("deviation_level"), errors="coerce")
    merged = existing.copy()
    merged.loc[need] = new_dev.loc[need].where(new_dev.loc[need].fillna(0) > 0, 1)
    # Default Goblin/Demon with still-missing → 1 (Goblin -1 / Demon +1)
    still = pick.isin(["Goblin", "Demon"]) & (merged.isna() | (merged <= 0))
    merged.loc[still] = 1
    out["deviation_level"] = merged.fillna(0).astype(int)
    if "standard_line" in filled.columns and "standard_line" not in out.columns:
        out["standard_line"] = filled["standard_line"]
    elif "standard_line" in filled.columns:
        out["standard_line"] = pd.to_numeric(out.get("standard_line"), errors="coerce")
        out["standard_line"] = out["standard_line"].where(
            out["standard_line"].notna(), filled["standard_line"]
        )
    return out


def _result_hit(series: pd.Series) -> pd.Series:
    s = series.astype(str).str.strip().str.upper()
    return s.map({"HIT": 1, "MISS": 0, "TRUE": 1, "FALSE": 0, "1": 1, "0": 0})


def summarize_deviation_hit_rates(
    df: pd.DataFrame,
    *,
    sport: str | None = None,
    min_n: int = 1,
    include_prop: bool = False,
) -> list[dict[str, Any]]:
    """Aggregate decided HIT/MISS by pick_type × deviation_level (+ optional prop).

    Only Goblin/Demon rows with a positive deviation_level are included.
    """
    if df is None or df.empty:
        return []
    work = ensure_deviation_levels(df, sport=sport or "default")
    pick_col = "pick_type" if "pick_type" in work.columns else (
        "Pick Type" if "Pick Type" in work.columns else None
    )
    if pick_col is None:
        return []
    result_col = "result" if "result" in work.columns else None
    if result_col is None and "hit" in work.columns:
        work = work.copy()
        work["result"] = work["hit"].map(lambda v: "HIT" if v in (1, True, "1", "HIT") else (
            "MISS" if v in (0, False, "0", "MISS") else ""
        ))
        result_col = "result"
    if result_col is None:
        return []

    work = work.copy()
    work["_pick"] = work[pick_col].map(_norm_pick)
    work["_dev"] = pd.to_numeric(work["deviation_level"], errors="coerce").fillna(0).astype(int)
    work["_hit"] = _result_hit(work[result_col])
    decided = work[work["_hit"].isin([0, 1]) & work["_pick"].isin(["Goblin", "Demon"]) & (work["_dev"] >= 1)]
    if decided.empty:
        return []

    keys = ["_pick", "_dev"]
    prop_col = None
    if include_prop:
        for c in ("prop", "prop_type", "prop_type_norm", "Prop"):
            if c in decided.columns:
                prop_col = c
                break
        if prop_col:
            keys = [prop_col] + keys

    rows: list[dict[str, Any]] = []
    for key, g in decided.groupby(keys, dropna=False):
        if not isinstance(key, tuple):
            key = (key,)
        if prop_col:
            prop, pt, dev = key[0], key[1], int(key[2])
        else:
            prop, pt, dev = None, key[0], int(key[1])
        n = len(g)
        if n < min_n:
            continue
        hits = int(g["_hit"].sum())
        rows.append(
            {
                "sport": str(sport or "").upper(),
                "prop": str(prop) if prop is not None else "",
                "pick_type": pt,
                "deviation_level": dev,
                "label": deviation_label(pt, dev),
                "decided": n,
                "hits": hits,
                "misses": n - hits,
                "hit_rate": hits / n if n else None,
            }
        )
    rows.sort(
        key=lambda r: (
            r.get("prop") or "",
            0 if r["pick_type"] == "Goblin" else 1,
            r["deviation_level"],
        )
    )
    return rows


def deviation_hit_rates_frame(
    df: pd.DataFrame,
    *,
    sport: str | None = None,
    min_n: int = 1,
    include_prop: bool = False,
) -> pd.DataFrame:
    return pd.DataFrame(
        summarize_deviation_hit_rates(
            df, sport=sport, min_n=min_n, include_prop=include_prop
        )
    )
