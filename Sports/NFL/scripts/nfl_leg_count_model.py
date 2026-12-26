#!/usr/bin/env python3
"""Walk-forward count models (Poisson) for NFL chip props.

Models the *stat* (actual), then converts to P(hit) at the posted line.
Props: sacks, receptions, tackles_ast, fg_made.

Train weeks 1..N, score week N+1. Decision slice W4+.
Compare ticketed HR / AUC vs logistic p_hat (if present) and prop×side baseline.

  py -3 Sports/NFL/scripts/nfl_leg_count_model.py
"""
from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import poisson
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import PoissonRegressor
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

_REPO = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(_REPO)]

TRAIN = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_training_rows.csv"
OOS_LOGIT = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_model_oos.csv"
OOS_OUT = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_count_model_oos.csv"
REPORT = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_count_model_report.md"

# Count-friendly chip props (Kevin #4).
COUNT_PROPS = frozenset({"sacks", "receptions", "tackles_ast", "fg_made"})
NUM_FEATURES = [
    "l5_hits",
    "l10_hits",
    "min_m_pct",
    "cover_pct",
    "snap_l3",
    "not_elite_off",
    "line",
]
CAT_FEATURES = ["opp_d_tier", "pace_tier", "pick_type", "prop_norm"]
P_TICKET = 0.75
SCORE_FROM_WEEK = 4


def _safe_auc(y: np.ndarray, p: np.ndarray) -> float | None:
    y = np.asarray(y, dtype=int)
    p = np.asarray(p, dtype=float)
    if len(y) < 20 or len(np.unique(y)) < 2:
        return None
    try:
        return float(roc_auc_score(y, p))
    except ValueError:
        return None


def _make_poisson() -> Pipeline:
    num = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )
    cat = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            ("onehot", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
        ]
    )
    pre = ColumnTransformer(
        transformers=[
            ("num", num, NUM_FEATURES),
            ("cat", cat, CAT_FEATURES),
        ]
    )
    # alpha>0 keeps early-week fits stable on thin families.
    clf = PoissonRegressor(alpha=1.0, max_iter=500)
    return Pipeline(steps=[("pre", pre), ("clf", clf)])


def _p_hit_from_mu(mu: np.ndarray, line: np.ndarray, side: np.ndarray) -> np.ndarray:
    """Discrete Poisson: OVER = P(Y > line), UNDER = P(Y < line). Push mass ignored."""
    out = np.zeros(len(mu), dtype=float)
    for i, (m, ln, sd) in enumerate(zip(mu, line, side)):
        m = max(float(m), 1e-6)
        # half-lines: floor(line) is the last miss for OVER
        k = int(math.floor(float(ln)))
        if str(sd).upper() == "OVER":
            # P(Y >= k+1) = 1 - cdf(k)
            out[i] = float(1.0 - poisson.cdf(k, m))
        else:
            # P(Y <= k) for UNDER on x.5 is P(Y <= floor(line)) = cdf(k)
            # but UNDER hits when Y < line → Y <= k for .5 lines
            out[i] = float(poisson.cdf(k, m))
    return out


def _prepare(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["prop_norm"] = out.get("prop_norm", out.get("prop")).astype(str)
    out = out[out["prop_norm"].isin(COUNT_PROPS)].copy()
    out["pick_type"] = out["pick_type"].astype(str)
    out["side"] = out["side"].astype(str).str.upper()
    out["opp_d_tier"] = out["opp_d_tier"].fillna("").astype(str).replace({"": "UNK"})
    out["pace_tier"] = out["pace_tier"].fillna("").astype(str).replace({"": "UNK"})
    for c in NUM_FEATURES:
        out[c] = pd.to_numeric(out[c], errors="coerce")
    # snap 0 / wrong-family already nulled upstream; keep NaN
    out.loc[out["snap_l3"] == 0.0, "snap_l3"] = np.nan
    out["actual"] = pd.to_numeric(out["actual"], errors="coerce")
    out = out[out["actual"].notna() & (out["actual"] >= 0)].copy()
    # Poisson needs non-negative; sacks can be 0.5 — round to nearest 0.5 then *2 as count units?
    # Keep raw actual as continuous rate target via round to int for PoissonRegressor
    # (half-sacks: model 2*actual as count of half-sacks).
    out["y_count"] = out.apply(
        lambda r: int(round(float(r["actual"]) * 2))
        if r["prop_norm"] == "sacks"
        else int(round(float(r["actual"]))),
        axis=1,
    )
    out["line_count"] = out.apply(
        lambda r: float(r["line"]) * 2 if r["prop_norm"] == "sacks" else float(r["line"]),
        axis=1,
    )
    out["hit"] = pd.to_numeric(out["hit"], errors="coerce").astype(int)
    out["week"] = pd.to_numeric(out["week"], errors="coerce").astype(int)
    out["gate70"] = pd.to_numeric(out.get("gate70"), errors="coerce").fillna(0).astype(int)
    out["prop_side"] = out["prop_norm"] + "|" + out["side"]
    return out


def walk_forward(df: pd.DataFrame) -> pd.DataFrame:
    weeks = sorted(int(w) for w in df["week"].dropna().unique())
    feats = NUM_FEATURES + CAT_FEATURES
    parts: list[pd.DataFrame] = []
    for n in weeks:
        test_week = n + 1
        if test_week not in weeks:
            continue
        train = df[df["week"] <= n]
        test = df[df["week"] == test_week]
        if len(train) < 40 or len(test) < 5:
            print(f"skip ..W{n}->W{test_week} train={len(train)} test={len(test)}")
            continue
        if train["y_count"].sum() <= 0:
            continue
        model = _make_poisson()
        model.fit(train[feats], train["y_count"])
        mu = np.asarray(model.predict(test[feats]), dtype=float)
        # Convert half-sack units back for probability at line_count scale.
        p_hit = _p_hit_from_mu(mu, test["line_count"].to_numpy(), test["side"].to_numpy())
        # prop×side baseline from train
        rates = train.groupby("prop_side")["hit"].mean()
        gmean = float(train["hit"].mean())
        base = test["prop_side"].map(rates).fillna(gmean).to_numpy(dtype=float)
        scored = test.copy()
        scored["mu_hat"] = mu
        scored["p_count"] = p_hit
        scored["p_prop_side"] = base
        scored["train_through_week"] = n
        scored["test_week"] = test_week
        parts.append(scored)
        print(
            f"train W1..W{n} n={len(train)} -> W{test_week} n={len(test)} "
            f"mean_mu={mu.mean():.2f} mean_p={p_hit.mean():.3f} actual={test['hit'].mean():.3f}"
        )
    if not parts:
        raise SystemExit("No count-model OOS folds")
    return pd.concat(parts, ignore_index=True)


def _hr(df: pd.DataFrame) -> dict[str, Any]:
    n = len(df)
    h = int(df["hit"].sum()) if n else 0
    return {"hits": h, "n": n, "hr": (h / n if n else None)}


def write_report(oos: pd.DataFrame, logit_oos: pd.DataFrame | None) -> str:
    score = oos[oos["test_week"] >= SCORE_FROM_WEEK].copy()
    lines: list[str] = []
    lines.append("# NFL count model (Poisson) — chip props")
    lines.append("")
    lines.append(
        f"Props: {', '.join(sorted(COUNT_PROPS))}. "
        "Models actual count, then P(hit) at the posted line. "
        f"Decision slice W{SCORE_FROM_WEEK}+."
    )
    lines.append("")
    lines.append("Sacks use half-sack units (actual×2) so 0.5 lines stay integer.")
    lines.append("")

    ticket = score[score["p_count"] >= P_TICKET - 1e-12]
    gate = score[score["gate70"] == 1]
    lines.append("## W4+ headline")
    lines.append("")
    lines.append("| Rule | hits | n | HR |")
    lines.append("|---|---:|---:|---:|")
    for label, block in (
        ("Gate L5=5+L10≥8", gate),
        (f"Count p≥{P_TICKET}", ticket),
        ("All count-prop legs", score),
    ):
        b = _hr(block)
        hr = f"{100*b['hr']:.1f}%" if b["hr"] is not None else "n/a"
        lines.append(f"| {label} | {b['hits']} | {b['n']} | {hr} |")
    auc_c = _safe_auc(score["hit"].to_numpy(), score["p_count"].to_numpy())
    auc_b = _safe_auc(score["hit"].to_numpy(), score["p_prop_side"].to_numpy())
    lines.append("")
    lines.append(
        f"AUC count: **{auc_c:.3f}**" if auc_c is not None else "AUC count: n/a"
    )
    lines.append(
        f"AUC prop×side: **{auc_b:.3f}**" if auc_b is not None else "AUC prop×side: n/a"
    )
    if auc_c is not None and auc_b is not None:
        lines.append(
            f"Beat prop×side: **{'PASS' if auc_c > auc_b else 'FAIL'}**"
        )

    # ticketed calibration
    if len(ticket):
        mp = float(ticket["p_count"].mean())
        ah = float(ticket["hit"].mean())
        gap = abs(mp - ah) * 100
        lines.append(
            f"Ticketed cal: mean p **{mp:.3f}** vs actual **{ah:.3f}** "
            f"(gap **{gap:.1f}** pp)."
        )
    lines.append("")

    if logit_oos is not None and not logit_oos.empty:
        # join on slate/player/prop/side/pick for same legs
        keys = ["slate_date", "player", "prop_norm", "side", "pick_type", "test_week"]
        lo = logit_oos.copy()
        for c in keys:
            if c not in lo.columns:
                lo = None
                break
        if lo is not None:
            lo = lo[lo["prop_norm"].isin(COUNT_PROPS)]
            lo = lo[lo["test_week"] >= SCORE_FROM_WEEK]
            both = score.merge(
                lo[keys + ["p_hat"]],
                on=keys,
                how="inner",
                suffixes=("", "_logit"),
            )
            if len(both) >= 30 and "p_hat" in both.columns:
                auc_l = _safe_auc(both["hit"].to_numpy(), both["p_hat"].to_numpy())
                auc_c2 = _safe_auc(both["hit"].to_numpy(), both["p_count"].to_numpy())
                lines.append("## vs logistic (same chip legs, W4+)")
                lines.append("")
                lines.append(f"Joined n={len(both)}")
                if auc_c2 is not None:
                    lines.append(f"AUC count: **{auc_c2:.3f}**")
                if auc_l is not None:
                    lines.append(f"AUC logistic: **{auc_l:.3f}**")
                if auc_c2 is not None and auc_l is not None:
                    lines.append(
                        f"Count beats logistic: **{'YES' if auc_c2 > auc_l else 'NO'}**"
                    )
                lines.append("")

    lines.append("## By prop (W4+)")
    lines.append("")
    lines.append("| Prop | n | Count p≥0.75 HR | Gate HR | AUC count |")
    lines.append("|---|---:|---|---|---:|")
    for prop, g in score.groupby("prop_norm"):
        t = g[g["p_count"] >= P_TICKET - 1e-12]
        gt = g[g["gate70"] == 1]
        auc = _safe_auc(g["hit"].to_numpy(), g["p_count"].to_numpy())
        t_s = (
            f"{int(t['hit'].sum())}/{len(t)} = {100*t['hit'].mean():.1f}%"
            if len(t)
            else "0/0"
        )
        g_s = (
            f"{int(gt['hit'].sum())}/{len(gt)} = {100*gt['hit'].mean():.1f}%"
            if len(gt)
            else "0/0"
        )
        a_s = f"{auc:.3f}" if auc is not None else "n/a"
        lines.append(f"| {prop} | {len(g)} | {t_s} | {g_s} | {a_s} |")
    lines.append("")
    lines.append("## Notes")
    lines.append("")
    lines.append(
        "- Observe-only until W9+ and until this clears the same bars as the logistic "
        "(ticketed cal, beat gate+volume, beat prop×side AUC)."
    )
    lines.append(
        "- Snaps / targets / pace / D are still thin — this pass uses the training "
        "file features already present. Re-run after injury/snap joins improve."
    )
    lines.append("")
    text = "\n".join(lines) + "\n"
    REPORT.write_text(text, encoding="utf-8")
    print(f"WROTE {REPORT}")
    return text


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--train", type=Path, default=TRAIN)
    ap.add_argument("--oos-out", type=Path, default=OOS_OUT)
    args = ap.parse_args()
    df = _prepare(pd.read_csv(args.train))
    print(
        f"count props rows={len(df)} by prop:\n"
        f"{df.groupby('prop_norm').size().to_string()}"
    )
    oos = walk_forward(df)
    args.oos_out.parent.mkdir(parents=True, exist_ok=True)
    oos.to_csv(args.oos_out, index=False)
    print(f"WROTE {args.oos_out} rows={len(oos)}")
    logit = None
    if OOS_LOGIT.exists():
        logit = pd.read_csv(OOS_LOGIT)
    text = write_report(oos, logit)
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
