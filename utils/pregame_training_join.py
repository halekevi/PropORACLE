"""Join graded results to the pregame step8 board so model features are known before the game.

Graded workbooks carry outcome fields (``edge`` / ``margin`` = actual - line, ``actual``,
``pct_of_line``, ``clv_delta``). Training on them teaches the model the answer (NHL/soccer
test AUC 1.0). Trainers keep only the label + identity from the graded file and take every
feature from that date's step8 board.
"""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np
import pandas as pd

GRADED_KEEP = (
    "result",
    "outcome",
    "grade",
    "player",
    "team",
    "opponent",
    "prop_type",
    "line",
    "pick_type",
    "Pick Type",
    "direction",
    "bet_direction",
    "_source_file",
    "_source_date",
    "_synthetic",
    "_weight",
)


def step8_path(outputs_root: Path, folder: str, date: str) -> Path | None:
    d = Path(outputs_root) / date
    for p in (
        d / folder / f"step8_{folder}_direction_clean.csv",
        d / folder / f"step8_{folder}_direction.csv",
        d / folder / f"step8_{folder}_direction_clean.xlsx",
        d / f"step8_{folder}_direction_clean_{date}.xlsx",
    ):
        if p.is_file():
            return p
    return None


def read_step8(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".csv":
        return pd.read_csv(path, low_memory=False)
    return pd.read_excel(path)


def _norm_player(v) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(v or "").lower())


def _norm_prop(sport: str, v) -> str:
    try:
        from utils.prop_norm import canon_prop

        c = canon_prop(sport, v)
        if c:
            return str(c).lower()
    except Exception:
        pass
    return re.sub(r"[^a-z0-9]+", "", str(v or "").lower())


def _norm_pick(v) -> str:
    s = str(v or "").strip().lower()
    if s.startswith("gob"):
        return "goblin"
    if s.startswith("dem"):
        return "demon"
    return "standard"


def _keys(df: pd.DataFrame, sport: str) -> pd.DataFrame:
    def col(*names):
        for n in names:
            if n in df.columns:
                return df[n]
        return pd.Series([None] * len(df), index=df.index)

    return pd.DataFrame(
        {
            "_k_player": col("player", "Player").map(_norm_player),
            "_k_prop": col("prop_type", "prop_norm", "Prop", "stat_norm").map(lambda p: _norm_prop(sport, p)),
            "_k_line": pd.to_numeric(col("line", "Line"), errors="coerce").round(2),
            "_k_pick": col("pick_type", "Pick Type").map(_norm_pick),
        },
        index=df.index,
    )


def attach_pregame(graded: pd.DataFrame, step8: pd.DataFrame, *, sport: str) -> pd.DataFrame:
    """Graded label + identity, every other column from the matching pregame step8 row.

    Unmatched graded rows are dropped (no pregame features means no training row).
    """
    if graded is None or graded.empty or step8 is None or step8.empty:
        return graded.iloc[0:0].copy() if graded is not None else pd.DataFrame()
    keep = [c for c in GRADED_KEEP if c in graded.columns]
    g = pd.concat([graded[keep].reset_index(drop=True), _keys(graded, sport).reset_index(drop=True)], axis=1)
    s8 = pd.concat([step8.reset_index(drop=True), _keys(step8, sport).reset_index(drop=True)], axis=1)
    key = ["_k_player", "_k_prop", "_k_line", "_k_pick"]
    s8 = s8.dropna(subset=["_k_line"]).drop_duplicates(key, keep="first")
    s8 = s8.drop(columns=[c for c in s8.columns if c in keep], errors="ignore")
    out = g.merge(s8, on=key, how="inner")
    return out.drop(columns=key).replace({np.inf: np.nan, -np.inf: np.nan})
