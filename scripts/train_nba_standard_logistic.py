#!/usr/bin/env python3
"""Train calibrated logistic for NBA Standard list Model column.

Features (Claude 2026-10-31):
  base rate by category × side, k5, k10, line-vs-average gap, z-score, minutes flags.
Card-window L5/L10 (REGULAR+PLAYIN+PLAYOFF, played only) — same as list builder.
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.calibration import CalibratedClassifierCV
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

REPO = Path(__file__).resolve().parents[1]
LOG_PATH = REPO / "data" / "game_logs" / "nba_player_games.parquet"
TEMPLATES = REPO / "ui_runner" / "templates"
MODEL_DIR = REPO / "models"
OUT = MODEL_DIR / "nba_standard_logistic.pkl"
META = MODEL_DIR / "nba_standard_logistic_meta.json"
CARD = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})

PROP_COL = {
    "points": "pts",
    "pts": "pts",
    "rebounds": "reb",
    "reb": "reb",
    "assists": "ast",
    "ast": "ast",
    "steals": "stl",
    "blocks": "blk",
    "blockedshots": "blk",
    "turnovers": "tov",
    "tov": "tov",
    "3ptmade": "fg3m",
    "3-ptmade": "fg3m",
    "threes": "fg3m",
    "3ptattempted": "fg3a",
    "3-ptattempted": "fg3a",
    "fgmade": "fgm",
    "fgattempted": "fga",
    "twopointersmade": "fg2m",
    "2ptmade": "fg2m",
    "twopointersattempted": "fg2a",
    "2ptattempted": "fg2a",
    "freethrowsmade": "ftm",
    "freethrowsattempted": "fta",
    "fta": "fta",
    "offensiverebounds": "oreb",
    "defensiverebounds": "dreb",
    "personalfouls": "pf",
    "pts+rebs+asts": "pra",
    "pts-rebs-asts": "pra",
    "pra": "pra",
    "pts+rebs": "pr",
    "pts+asts": "pa",
    "rebs+asts": "ra",
    "blks+stls": "bs",
    "fantasyscore": "fantasy_score",
}


def norm_player(s: object) -> str:
    s = str(s or "").strip().lower()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"[^a-z0-9\s]+", "", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_prop(p: str) -> str:
    s = str(p or "").strip().lower().replace("(combo)", "").strip()
    s = re.sub(r"[\s_]+", "", s)
    return s.replace("–", "-").replace("—", "-")


def prop_category(prop: str) -> str:
    col = PROP_COL.get(norm_prop(prop), "")
    if col in {"pts", "pra", "pr", "pa", "fantasy_score"}:
        return "scoring"
    if col in {"reb", "oreb", "dreb", "ra"}:
        return "rebounds"
    if col in {"ast"}:
        return "assists"
    if col in {"fta", "ftm", "fga", "fgm", "fg2a", "fg2m", "fg3a", "fg3m"}:
        return "volume"
    if col in {"tov", "pf", "stl", "blk", "bs"}:
        return "ancillary"
    return "other"


def load_log() -> pd.DataFrame:
    df = pd.read_parquet(LOG_PATH)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["minutes"] = pd.to_numeric(df["minutes"], errors="coerce")
    df["played"] = df["minutes"].fillna(0) > 0
    if "player_key" not in df.columns:
        df["player_key"] = df["player"].map(norm_player)
    else:
        df["player_key"] = df["player_key"].map(norm_player)
    for c in ("pts", "reb", "ast", "stl", "blk", "tov", "fta", "ftm", "fga", "fgm", "fg3m", "fg3a", "pf", "oreb", "dreb"):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    if "pra" not in df.columns and {"pts", "reb", "ast"} <= set(df.columns):
        df["pra"] = df["pts"] + df["reb"] + df["ast"]
    if "pr" not in df.columns and {"pts", "reb"} <= set(df.columns):
        df["pr"] = df["pts"] + df["reb"]
    if "pa" not in df.columns and {"pts", "ast"} <= set(df.columns):
        df["pa"] = df["pts"] + df["ast"]
    if "ra" not in df.columns and {"reb", "ast"} <= set(df.columns):
        df["ra"] = df["reb"] + df["ast"]
    if "bs" not in df.columns and {"blk", "stl"} <= set(df.columns):
        df["bs"] = df["blk"] + df["stl"]
    if "fantasy_score" not in df.columns and {"pts", "reb", "ast"} <= set(df.columns):
        # rough PP fantasy if missing
        df["fantasy_score"] = (
            df["pts"]
            + 1.2 * df["reb"]
            + 1.5 * df["ast"]
            + 3 * df.get("stl", 0)
            + 3 * df.get("blk", 0)
            - df.get("tov", 0)
        )
    return df


def card_window(log: pd.DataFrame, player_key: str, asof: str, n: int) -> pd.DataFrame:
    g = log[
        (log["player_key"] == player_key)
        & (log["phase"].isin(CARD))
        & (log["game_date"] < asof)
        & (log["played"])
    ].sort_values(["game_date", "event_id"])
    return g.tail(n)


def minutes_flag(avg: float | None) -> str:
    if avg is None or (isinstance(avg, float) and math.isnan(avg)):
        return "UNK"
    if avg >= 28:
        return "HIGH"
    if avg >= 18:
        return "MED"
    if avg > 0:
        return "LOW"
    return "UNK"


def window_feats(vals: list[float], mins: list[float], line: float, side: str) -> dict:
    n = len(vals)
    if n < 5:
        return {}
    arr = np.asarray(vals, dtype=float)
    k5 = int((arr[-5:] > line).sum() if side == "OVER" else (arr[-5:] < line).sum())
    k10 = None
    gap = float(arr.mean() - line)
    z = 0.0
    if n >= 2 and arr.std(ddof=0) > 1e-6:
        z = float((line - arr.mean()) / arr.std(ddof=0))
    if n >= 10:
        a10 = arr[-10:]
        k10 = int((a10 > line).sum() if side == "OVER" else (a10 < line).sum())
        gap = float(a10.mean() - line)
        if a10.std(ddof=0) > 1e-6:
            z = float((line - a10.mean()) / a10.std(ddof=0))
    # directional gap: positive = favors the side
    gap_side = gap if side == "OVER" else -gap
    mflag = minutes_flag(float(np.mean(mins[-10:] if len(mins) >= 10 else mins)))
    return {
        "k5": k5,
        "k10": k10 if k10 is not None else k5,
        "k10_n": min(10, n),
        "gap_side": gap_side,
        "z_score": z if side == "UNDER" else -z,  # higher => more support for side
        "minutes_flag": mflag,
        "l10_mean": float(arr[-10:].mean()) if n >= 10 else float(arr.mean()),
    }


FEATURE_COLS = [
    "base_rate",
    "k5",
    "k10",
    "gap_side",
    "z_score",
    "min_HIGH",
    "min_MED",
    "min_LOW",
]


def vectorize(row: dict) -> list[float]:
    mf = row["minutes_flag"]
    return [
        float(row["base_rate"]),
        float(row["k5"]),
        float(row["k10"]),
        float(row["gap_side"]),
        float(row["z_score"]),
        1.0 if mf == "HIGH" else 0.0,
        1.0 if mf == "MED" else 0.0,
        1.0 if mf == "LOW" else 0.0,
    ]


def load_faces() -> pd.DataFrame:
    rows = []
    for f in sorted(TEMPLATES.glob("graded_props_*.json")):
        m = re.search(r"graded_props_(\d{4}-\d{2}-\d{2})", f.name)
        file_date = m.group(1) if m else ""
        try:
            d = json.loads(f.read_text(encoding="utf-8"))
        except Exception:
            continue
        for r in d.get("props") or []:
            if str(r.get("sport") or "").upper() != "NBA":
                continue
            if str(r.get("pick_type") or "").strip().lower() != "standard":
                continue
            player = str(r.get("player") or "").strip()
            if not player or "+" in player:
                continue
            prop = str(r.get("prop") or r.get("prop_type") or "")
            col = PROP_COL.get(norm_prop(prop))
            if not col:
                continue
            direction = str(r.get("direction") or r.get("over_under") or "").strip().upper()
            if direction not in {"OVER", "UNDER"}:
                continue
            result = str(r.get("result") or "").strip().upper()
            if result not in {"HIT", "MISS"}:
                continue
            st = str(r.get("start_time") or "")[:10]
            board_date = st if re.match(r"\d{4}-\d{2}-\d{2}", st) else file_date
            try:
                line = float(r.get("line"))
            except (TypeError, ValueError):
                continue
            rows.append(
                {
                    "player": player,
                    "player_key": norm_player(player),
                    "board_date": board_date,
                    "prop": prop,
                    "stat_col": col,
                    "category": prop_category(prop),
                    "direction": direction,
                    "line": line,
                    "hit": 1 if result == "HIT" else 0,
                }
            )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    return df.drop_duplicates(
        ["player_key", "board_date", "prop", "line", "direction"], keep="last"
    )


def build_matrix(faces: pd.DataFrame, log: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray]:
    # first pass base rates on faces that have L10
    records = []
    for r in faces.itertuples(index=False):
        w = card_window(log, r.player_key, str(r.board_date)[:10], 10)
        if len(w) < 10:
            continue
        col = r.stat_col
        if col not in w.columns:
            continue
        vals = [float(x) for x in pd.to_numeric(w[col], errors="coerce").tolist()]
        mins = [float(x) for x in pd.to_numeric(w["minutes"], errors="coerce").fillna(0).tolist()]
        if any(math.isnan(v) for v in vals):
            continue
        feat = window_feats(vals, mins, float(r.line), str(r.direction))
        if not feat:
            continue
        records.append(
            {
                **feat,
                "category": r.category,
                "direction": r.direction,
                "hit": int(r.hit),
                "night": str(r.board_date)[:10],
            }
        )
    raw = pd.DataFrame(records)
    if raw.empty:
        return raw, np.array([])
    base = (
        raw.groupby(["category", "direction"])["hit"]
        .mean()
        .rename("base_rate")
        .reset_index()
    )
    global_rate = float(raw["hit"].mean())
    raw = raw.merge(base, on=["category", "direction"], how="left")
    raw["base_rate"] = raw["base_rate"].fillna(global_rate)
    X = pd.DataFrame([vectorize(r) for r in raw.to_dict(orient="records")], columns=FEATURE_COLS)
    y = raw["hit"].to_numpy(dtype=int)
    return pd.concat([X, raw[["category", "direction", "night", "hit"]]], axis=1), y


def main() -> int:
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    log = load_log()
    faces = load_faces()
    print(f"faces={len(faces)}")
    mat, y = build_matrix(faces, log)
    if mat.empty or len(y) < 200:
        raise SystemExit(f"too few training rows: {len(y)}")
    X = mat[FEATURE_COLS]
    # night-aware holdout: last 20% of nights
    nights = sorted(mat["night"].unique())
    cut = max(1, int(len(nights) * 0.8))
    train_nights = set(nights[:cut])
    test_nights = set(nights[cut:])
    tr = mat["night"].isin(train_nights)
    te = mat["night"].isin(test_nights)
    Xtr, ytr = X.loc[tr], y[tr.to_numpy()]
    Xte, yte = X.loc[te], y[te.to_numpy()]
    if len(Xte) < 50:
        Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

    base = LogisticRegression(max_iter=2000, C=1.0, solver="lbfgs")
    pipe = Pipeline([("scaler", StandardScaler()), ("lr", base)])
    # isotonic calibration on train via CV
    clf = CalibratedClassifierCV(pipe, method="isotonic", cv=3)
    clf.fit(Xtr, ytr)
    proba = clf.predict_proba(Xte)[:, 1]
    auc = float(roc_auc_score(yte, proba)) if len(set(yte)) > 1 else float("nan")
    # base rates table for inference
    base_rates = (
        mat.loc[tr]
        .groupby(["category", "direction"])["hit"]
        .mean()
        .to_dict()
        if tr.any()
        else mat.groupby(["category", "direction"])["hit"].mean().to_dict()
    )
    # keys as tuples -> stringify
    base_rates_s = {f"{a}|{b}": float(v) for (a, b), v in base_rates.items()}
    global_rate = float(ytr.mean())

    blob = {
        "model": clf,
        "feature_cols": FEATURE_COLS,
        "base_rates": base_rates_s,
        "global_rate": global_rate,
        "prop_col": PROP_COL,
    }
    joblib.dump(blob, OUT)
    meta = {
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "n_train": int(len(Xtr)),
        "n_test": int(len(Xte)),
        "auc_test": None if math.isnan(auc) else round(auc, 4),
        "global_rate": round(global_rate, 4),
        "features": FEATURE_COLS,
        "note": (
            "Calibrated logistic for NBA Standard list Model. "
            "Features: base_rate(category×side), k5, k10, gap_side, z_score, minutes flags."
        ),
        "path": str(OUT),
    }
    META.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))
    print(f"Saved {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
