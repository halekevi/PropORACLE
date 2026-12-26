#!/usr/bin/env python3
"""Walk-forward logistic regression on nfl_leg_training_rows.csv.

Train weeks 1..N, score week N+1. Never score training rows.
Writes Sports/NFL/data/nfl_leg_model_oos.csv and nfl_leg_model_report.md.

Decision bars (post Kevin review):
- Score / decide on W4+ OOS only (W2-3 is early-week noise).
- Calibration on the ticketed set (p>=0.75), not the 70-80 bin alone.
- Must beat gate HR (at >=70% volume) AND beat prop×side baseline AUC.
- If bars still fail by W10, shelve the model.
"""
from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

_REPO = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(_REPO)]

TRAIN = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_training_rows.csv"
OOS_OUT = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_model_oos.csv"
REPORT = _REPO / "Sports" / "NFL" / "data" / "nfl_leg_model_report.md"

NUM_FEATURES = [
    "l5_hits",
    "l10_hits",
    "min_m_pct",
    "cover_pct",
    "snap_l3",
    "not_elite_off",
]
# prop_side carries the interaction an additive prop+side one-hot cannot
# (sacks UNDER ~94% vs sacks OVER ~14%). Keep side as a light main effect.
CAT_FEATURES = [
    "opp_d_tier",
    "pace_tier",
    "pick_type",
    "prop_side",
    "side",
]
P_TICKET = 0.75
SCORE_FROM_WEEK = 4  # W4+ only for decision bars
CONFIRM_FROM_WEEK = 9  # W4+ slice is provisional until W9+ confirms
SHELVE_BY_WEEK = 10
CAL_GAP_PP = 5.0


def _bin_label(p: float) -> str:
    if p < 0.50:
        return "<50"
    if p < 0.60:
        return "50-60"
    if p < 0.70:
        return "60-70"
    if p < 0.80:
        return "70-80"
    return "80+"


def _make_model() -> Pipeline:
    num = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )
    cat = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            (
                "onehot",
                OneHotEncoder(handle_unknown="ignore", sparse_output=False),
            ),
        ]
    )
    pre = ColumnTransformer(
        transformers=[
            ("num", num, NUM_FEATURES),
            ("cat", cat, CAT_FEATURES),
        ]
    )
    clf = LogisticRegression(
        max_iter=2000,
        class_weight=None,
        solver="lbfgs",
    )
    return Pipeline(steps=[("pre", pre), ("clf", clf)])


def _prepare(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["prop_norm"] = out.get("prop_norm", out.get("prop")).astype(str)
    out["pick_type"] = out["pick_type"].astype(str)
    out["side"] = out["side"].astype(str).str.upper()
    out["prop_side"] = out["prop_norm"].astype(str) + "|" + out["side"].astype(str)
    out["opp_d_tier"] = out["opp_d_tier"].fillna("").astype(str).replace({"": "UNK"})
    out["pace_tier"] = out["pace_tier"].fillna("").astype(str).replace({"": "UNK"})
    # Fake zeros → null (builder should already null these; belt-and-suspenders).
    for c in ("cover_pct", "snap_l3", "min_m_pct"):
        out[c] = pd.to_numeric(out[c], errors="coerce")
    # snap 0.0 on tackles/sacks was cache noise
    fam = out.get("prop_family", pd.Series([""] * len(out))).astype(str)
    snap_bad = fam.isin({"tackles", "sacks", "kicking", "special_teams"}) | (out["snap_l3"] == 0.0)
    out.loc[snap_bad, "snap_l3"] = np.nan
    for c in NUM_FEATURES:
        out[c] = pd.to_numeric(out[c], errors="coerce")
    out["hit"] = pd.to_numeric(out["hit"], errors="coerce").astype(int)
    out["week"] = pd.to_numeric(out["week"], errors="coerce").astype(int)
    out["gate70"] = pd.to_numeric(out.get("gate70"), errors="coerce").fillna(0).astype(int)
    if "prop_family" not in out.columns:
        out["prop_family"] = "other"
    return out


def _prop_side_baseline_p(train: pd.DataFrame, test: pd.DataFrame) -> np.ndarray:
    """Lookup: each prop×side's past hit rate (global train mean as fallback)."""
    rates = train.groupby("prop_side")["hit"].mean()
    global_mean = float(train["hit"].mean()) if len(train) else 0.5
    return test["prop_side"].map(rates).fillna(global_mean).to_numpy(dtype=float)


def _safe_auc(y: np.ndarray, p: np.ndarray) -> float | None:
    y = np.asarray(y, dtype=int)
    p = np.asarray(p, dtype=float)
    if len(y) < 20 or len(np.unique(y)) < 2:
        return None
    try:
        return float(roc_auc_score(y, p))
    except ValueError:
        return None


def walk_forward(df: pd.DataFrame) -> pd.DataFrame:
    weeks = sorted(int(w) for w in df["week"].dropna().unique())
    feats = NUM_FEATURES + CAT_FEATURES
    oos_parts: list[pd.DataFrame] = []
    for n in weeks:
        test_week = n + 1
        if test_week not in weeks:
            continue
        train = df[df["week"] <= n]
        test = df[df["week"] == test_week]
        if len(train) < 50 or len(test) < 10:
            print(f"skip train..W{n} -> W{test_week}: train={len(train)} test={len(test)}")
            continue
        if train["hit"].nunique() < 2:
            print(f"skip W{n}: single class in train")
            continue
        model = _make_model()
        model.fit(train[feats], train["hit"])
        proba = model.predict_proba(test[feats])[:, 1]
        base_p = _prop_side_baseline_p(train, test)
        scored = test.copy()
        scored["p_hat"] = proba
        scored["p_prop_side"] = base_p
        scored["train_through_week"] = n
        scored["test_week"] = test_week
        oos_parts.append(scored)
        print(
            f"train W1..W{n} (n={len(train)}) -> score W{test_week} "
            f"(n={len(test)}) mean_p={proba.mean():.3f} actual={test['hit'].mean():.3f} "
            f"base_mean={base_p.mean():.3f}"
        )
    if not oos_parts:
        raise SystemExit("No OOS folds produced")
    return pd.concat(oos_parts, ignore_index=True)


def direction_accuracy(oos: pd.DataFrame) -> dict[str, Any]:
    """Among player-game-prop-pick pairs with both sides, did higher p match the hit side?"""
    keys = ["slate_date", "player", "prop_norm", "pick_type", "train_through_week"]
    have = oos.copy()
    counts = have.groupby(keys)["side"].nunique()
    both = counts[counts >= 2].index
    if len(both) == 0:
        return {"n_pairs": 0, "correct": 0, "accuracy": None, "thin": True}
    sub = have.set_index(keys).loc[both].reset_index()
    correct = 0
    n = 0
    for _, g in sub.groupby(keys):
        if set(g["side"].astype(str).str.upper()) < {"OVER", "UNDER"}:
            continue
        idx = g["p_hat"].idxmax()
        chosen = g.loc[idx]
        hits = g[g["hit"] == 1]
        if len(hits) != 1:
            continue
        n += 1
        if str(chosen["side"]).upper() == str(hits.iloc[0]["side"]).upper():
            correct += 1
    acc = (correct / n) if n else None
    return {"n_pairs": n, "correct": correct, "accuracy": acc, "thin": n < 30}


def calibration_table(oos: pd.DataFrame) -> pd.DataFrame:
    rows = []
    oos = oos.copy()
    oos["bin"] = oos["p_hat"].map(_bin_label)
    order = ["50-60", "60-70", "70-80", "80+"]
    for b in order:
        g = oos[oos["bin"] == b]
        n = len(g)
        if n == 0:
            rows.append(
                {
                    "bin": b,
                    "n": 0,
                    "mean_predicted": None,
                    "actual_hr": None,
                    "gap_pp": None,
                    "flag": "thin",
                }
            )
            continue
        mp = float(g["p_hat"].mean())
        ah = float(g["hit"].mean())
        gap = abs(mp - ah) * 100
        flag = "thin" if n < 30 else "ok"
        rows.append(
            {
                "bin": b,
                "n": n,
                "mean_predicted": round(mp, 4),
                "actual_hr": round(ah, 4),
                "gap_pp": round(gap, 2),
                "flag": flag,
            }
        )
    return pd.DataFrame(rows)


def ticketed_calibration(oos: pd.DataFrame) -> dict[str, Any]:
    """Calibration on the ticketed set (p>=0.75) — the bar that matters."""
    model = oos[oos["p_hat"] >= P_TICKET - 1e-12]
    n = len(model)
    if n == 0:
        return {
            "n": 0,
            "mean_predicted": None,
            "actual_hr": None,
            "gap_pp": None,
            "ok": False,
            "thin": True,
        }
    mp = float(model["p_hat"].mean())
    ah = float(model["hit"].mean())
    gap = abs(mp - ah) * 100
    thin = n < 30
    ok = (not thin) and gap <= CAL_GAP_PP + 1e-9
    return {
        "n": n,
        "hits": int(model["hit"].sum()),
        "mean_predicted": round(mp, 4),
        "actual_hr": round(ah, 4),
        "gap_pp": round(gap, 2),
        "ok": ok,
        "thin": thin,
    }


def benchmark(oos: pd.DataFrame) -> dict[str, Any]:
    gate = oos[oos["gate70"] == 1]
    model = oos[oos["p_hat"] >= P_TICKET - 1e-12]

    def _hr(df: pd.DataFrame) -> dict[str, Any]:
        n = len(df)
        h = int(df["hit"].sum()) if n else 0
        return {"hits": h, "n": n, "hr": (h / n if n else None), "thin": n < 30}

    out: dict[str, Any] = {
        "gate": _hr(gate),
        "model_p075": _hr(model),
    }
    g_n = out["gate"]["n"]
    m_n = out["model_p075"]["n"]
    out["volume_ratio"] = (m_n / g_n) if g_n else None
    g_hr = out["gate"]["hr"]
    m_hr = out["model_p075"]["hr"]
    hr_vol_ok = False
    if g_hr is not None and m_hr is not None and out["volume_ratio"] is not None:
        hr_vol_ok = (m_hr >= g_hr - 1e-12) and (out["volume_ratio"] >= 0.70)
    out["hr_vol_ok"] = hr_vol_ok

    y = oos["hit"].to_numpy(dtype=int)
    auc_model = _safe_auc(y, oos["p_hat"].to_numpy(dtype=float))
    auc_base = _safe_auc(y, oos["p_prop_side"].to_numpy(dtype=float))
    out["auc_model"] = auc_model
    out["auc_prop_side"] = auc_base
    beat_auc = (
        auc_model is not None
        and auc_base is not None
        and auc_model > auc_base + 1e-12
    )
    out["beat_prop_side_auc"] = beat_auc

    out["replace_gate"] = False
    fam: dict[str, Any] = {}
    for f, g in oos.groupby("prop_family"):
        fam[str(f)] = {
            "gate": _hr(g[g["gate70"] == 1]),
            "model_p075": _hr(g[g["p_hat"] >= P_TICKET - 1e-12]),
            "all_hr": _hr(g),
        }
    out["by_family"] = fam
    return out


def fold_split_table(oos: pd.DataFrame) -> pd.DataFrame:
    """Early (W2-3) vs W4+ — diagnostic only; decisions use W4+."""
    rows = []
    for label, mask in (
        ("W2-3", oos["test_week"] <= 3),
        ("W4+", oos["test_week"] >= SCORE_FROM_WEEK),
        ("all", pd.Series([True] * len(oos), index=oos.index)),
    ):
        g = oos[mask]
        if g.empty:
            continue
        ticket = g[g["p_hat"] >= P_TICKET - 1e-12]
        gate = g[g["gate70"] == 1]
        rows.append(
            {
                "slice": label,
                "n": len(g),
                "model_p075": (
                    f"{int(ticket['hit'].sum())}/{len(ticket)} = "
                    f"{100*ticket['hit'].mean():.1f}%"
                    if len(ticket)
                    else "0/0"
                ),
                "mean_p_ticketed": (
                    round(float(ticket["p_hat"].mean()), 4) if len(ticket) else None
                ),
                "gate": (
                    f"{int(gate['hit'].sum())}/{len(gate)} = "
                    f"{100*gate['hit'].mean():.1f}%"
                    if len(gate)
                    else "0/0"
                ),
                "auc_model": _safe_auc(
                    g["hit"].to_numpy(dtype=int), g["p_hat"].to_numpy(dtype=float)
                ),
                "auc_prop_side": _safe_auc(
                    g["hit"].to_numpy(dtype=int),
                    g["p_prop_side"].to_numpy(dtype=float),
                ),
            }
        )
    return pd.DataFrame(rows)


def write_report(
    oos_all: pd.DataFrame,
    oos_score: pd.DataFrame,
    cal: pd.DataFrame,
    ticket_cal: dict[str, Any],
    bench: dict[str, Any],
    direction: dict[str, Any],
    splits: pd.DataFrame,
    max_test_week: int,
) -> str:
    lines: list[str] = []
    lines.append("# NFL leg probability model - walk-forward report")
    lines.append("")
    lines.append("Model: logistic regression with `prop_side` interaction.")
    lines.append("Train weeks 1..N, score week N+1 only.")
    lines.append(f"Ticket threshold: p >= {P_TICKET}. Demons excluded from training.")
    lines.append("")
    lines.append("## Decision rules (fixed before results)")
    lines.append("")
    lines.append(f"- Score / decide on **W{SCORE_FROM_WEEK}+** OOS only (W2-3 is early-week noise).")
    lines.append(
        f"- Calibration on the **ticketed set** (p>={P_TICKET}): "
        f"|mean p − actual HR| ≤ {CAL_GAP_PP:g}pp, n≥30."
    )
    lines.append("- Replace gate only if OOS hit rate ≥ gate **and** volume ≥ 70% of gate.")
    lines.append("- Must beat prop×side baseline AUC on the same W4+ OOS.")
    lines.append(
        f"- W{SCORE_FROM_WEEK}+ clear is **provisional** until W{CONFIRM_FROM_WEEK}+ "
        "confirms (do not act on a post-hoc early split alone)."
    )
    lines.append(f"- If bars still fail by W{SHELVE_BY_WEEK}, **shelve** the model.")
    lines.append("- Bins with n < 30 flagged thin (diagnostic only).")
    lines.append("")
    lines.append("## Early vs W4+ (diagnostic)")
    lines.append("")
    lines.append(
        "| Slice | n | Model p≥0.75 | Mean p (ticketed) | Gate | AUC model | AUC prop×side |"
    )
    lines.append("|---|---:|---|---:|---|---:|---:|")
    for _, r in splits.iterrows():
        am = f"{r['auc_model']:.3f}" if r["auc_model"] is not None else "n/a"
        ab = f"{r['auc_prop_side']:.3f}" if r["auc_prop_side"] is not None else "n/a"
        mp = r["mean_p_ticketed"] if r["mean_p_ticketed"] is not None else "n/a"
        lines.append(
            f"| {r['slice']} | {r['n']} | {r['model_p075']} | {mp} | "
            f"{r['gate']} | {am} | {ab} |"
        )
    lines.append("")
    lines.append(
        f"## Decision slice: W{SCORE_FROM_WEEK}+ "
        f"(n={len(oos_score)}, max test week={max_test_week})"
    )
    lines.append("")
    lines.append("### Ticketed calibration (p≥0.75)")
    lines.append("")
    if ticket_cal["n"] == 0:
        lines.append("No ticketed rows.")
        cal_ok = False
    else:
        lines.append(
            f"n={ticket_cal['n']}: mean predicted **{ticket_cal['mean_predicted']}** "
            f"vs actual **{ticket_cal['actual_hr']}** "
            f"(gap **{ticket_cal['gap_pp']}** pp). "
            f"**{'PASS' if ticket_cal['ok'] else 'FAIL'}**"
            + (" (thin)" if ticket_cal["thin"] else "")
        )
        cal_ok = bool(ticket_cal["ok"])
    lines.append("")
    lines.append("### Bin calibration (diagnostic)")
    lines.append("")
    lines.append("| Bin | n | Mean predicted | Actual HR | gap pp | Flag |")
    lines.append("|---|---:|---:|---:|---:|---|")
    for _, r in cal.iterrows():
        lines.append(
            f"| {r['bin']} | {r['n']} | {r['mean_predicted']} | {r['actual_hr']} | "
            f"{r['gap_pp']} | {r['flag']} |"
        )
    lines.append("")
    lines.append("### Model vs gate vs prop×side")
    lines.append("")
    g, m = bench["gate"], bench["model_p075"]
    lines.append("| Rule | hits | n | HR |")
    lines.append("|---|---:|---:|---:|")
    lines.append(
        f"| Gate (L5=5 + L10≥8) | {g['hits']} | {g['n']} | "
        f"{(100*g['hr']):.1f}%{' (thin)' if g['thin'] else ''} |"
        if g["hr"] is not None
        else f"| Gate (L5=5 + L10≥8) | {g['hits']} | {g['n']} | n/a |"
    )
    lines.append(
        f"| Model p≥0.75 | {m['hits']} | {m['n']} | "
        f"{(100*m['hr']):.1f}%{' (thin)' if m['thin'] else ''} |"
        if m["hr"] is not None
        else f"| Model p≥0.75 | {m['hits']} | {m['n']} | n/a |"
    )
    vr = bench.get("volume_ratio")
    lines.append("")
    lines.append(
        f"Volume ratio (model/gate): **{(100*vr):.1f}%**"
        if vr is not None
        else "Volume ratio: n/a"
    )
    lines.append(
        f"HR+volume bar: **{'PASS' if bench.get('hr_vol_ok') else 'FAIL'}**"
    )
    am = bench.get("auc_model")
    ab = bench.get("auc_prop_side")
    lines.append(
        f"AUC model: **{am:.3f}**" if am is not None else "AUC model: n/a"
    )
    lines.append(
        f"AUC prop×side baseline: **{ab:.3f}**" if ab is not None else "AUC prop×side: n/a"
    )
    lines.append(
        f"Beat prop×side AUC: **{'PASS' if bench.get('beat_prop_side_auc') else 'FAIL'}**"
    )
    bars_ok = bool(bench.get("hr_vol_ok")) and cal_ok and bool(bench.get("beat_prop_side_auc"))
    confirmed = max_test_week >= CONFIRM_FROM_WEEK
    replace_ok = bars_ok and confirmed
    bench["replace_gate"] = replace_ok
    shelve = (not bars_ok) and max_test_week >= SHELVE_BY_WEEK
    if replace_ok:
        verdict = "YES — W9+ confirmed; clear to replace gate"
    elif bars_ok and not confirmed:
        verdict = (
            f"PROVISIONAL PASS on W{SCORE_FROM_WEEK}+ — keep gate; "
            f"do not act until W{CONFIRM_FROM_WEEK}+ confirms "
            f"(max test week={max_test_week})"
        )
    elif shelve:
        verdict = f"SHELVE — failed bars through W{max_test_week}"
    else:
        verdict = (
            f"NO — keep gate; packing tiebreaker only "
            f"(re-check through W{SHELVE_BY_WEEK})"
        )
    lines.append(f"Replace gate?: **{verdict}**")
    lines.append(f"Bars clear (cal + HR/vol + AUC): **{'PASS' if bars_ok else 'FAIL'}**")
    lines.append("")
    lines.append("## By prop family (W4+)")
    lines.append("")
    lines.append("| Family | All hits/n (HR) | Gate hits/n (HR) | Model p≥0.75 hits/n (HR) |")
    lines.append("|---|---|---|---|")
    fam_order = (
        "pass",
        "rush",
        "receiving",
        "sacks",
        "tds",
        "tackles",
        "kicking",
        "fantasy",
        "turnovers",
        "special_teams",
        "other",
    )
    seen = set()

    def _fmt(b: dict[str, Any]) -> str:
        if not b["n"]:
            return "0/0"
        hr = f"{100*b['hr']:.1f}%" if b["hr"] is not None else "n/a"
        thin = " thin" if b["thin"] else ""
        return f"{b['hits']}/{b['n']} ({hr}{thin})"

    for fam in fam_order:
        block = (bench.get("by_family") or {}).get(fam)
        if not block:
            continue
        seen.add(fam)
        lines.append(
            f"| {fam} | {_fmt(block['all_hr'])} | {_fmt(block['gate'])} | "
            f"{_fmt(block['model_p075'])} |"
        )
    for fam, block in sorted((bench.get("by_family") or {}).items()):
        if fam in seen:
            continue
        lines.append(
            f"| {fam} | {_fmt(block['all_hr'])} | {_fmt(block['gate'])} | "
            f"{_fmt(block['model_p075'])} |"
        )
    lines.append("")
    lines.append("## Direction accuracy (W4+)")
    lines.append("")
    if direction.get("accuracy") is None:
        lines.append("Too few two-sided pairs to tell.")
    else:
        thin = " (thin)" if direction.get("thin") else ""
        lines.append(
            f"Higher-p side matched the unique hitting side on "
            f"**{direction['correct']}/{direction['n_pairs']}** = "
            f"**{100*direction['accuracy']:.1f}%**{thin}."
        )
    lines.append("")
    lines.append("## Fold sizes (all OOS)")
    lines.append("")
    fold = oos_all.groupby("test_week").size().reset_index(name="n")
    lines.append("| Test week | n |")
    lines.append("|---:|---:|")
    for _, r in fold.iterrows():
        lines.append(f"| {int(r['test_week'])} | {int(r['n'])} |")
    lines.append("")
    lines.append("## Feature notes")
    lines.append("")
    lines.append(
        "- `cover_pct` / `min_m_pct` from as-of L5 box window only — no projection "
        "fallback (fake 0.0 covers removed)."
    )
    lines.append(
        "- `snap_l3` null for tackles/sacks/kicking and for cache zeros."
    )
    lines.append(
        "- `prop_family` is explicit (sacks / tds / receiving / …) — no pass fallthrough."
    )
    lines.append("- `prop_side` one-hot is the interaction term.")
    lines.append("- No implied totals / Odds API features yet.")
    lines.append("- Gate proxy: directional L5=5 + L10≥8.")
    lines.append("")
    text = "\n".join(lines) + "\n"
    REPORT.write_text(text, encoding="utf-8")
    print(f"WROTE {REPORT}")
    return text


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--train", type=Path, default=TRAIN)
    ap.add_argument("--oos-out", type=Path, default=OOS_OUT)
    ap.add_argument("--score-from-week", type=int, default=SCORE_FROM_WEEK)
    args = ap.parse_args()
    if not args.train.exists():
        raise SystemExit(
            f"Missing training file {args.train} — run build_nfl_leg_training_rows.py first"
        )
    df = _prepare(pd.read_csv(args.train))
    print(
        f"loaded {args.train} rows={len(df)} weeks={sorted(df['week'].unique().tolist())}"
    )
    print(
        f"null rates: cover={df['cover_pct'].isna().mean():.1%} "
        f"snap={df['snap_l3'].isna().mean():.1%} "
        f"min_m={df['min_m_pct'].isna().mean():.1%}"
    )
    oos = walk_forward(df)
    args.oos_out.parent.mkdir(parents=True, exist_ok=True)
    oos.to_csv(args.oos_out, index=False)
    print(f"WROTE {args.oos_out} rows={len(oos)}")

    splits = fold_split_table(oos)
    score_from = int(args.score_from_week)
    oos_score = oos[oos["test_week"] >= score_from].copy()
    if oos_score.empty:
        raise SystemExit(f"No OOS rows with test_week>={score_from}")
    max_test_week = int(oos["test_week"].max())
    cal = calibration_table(oos_score)
    ticket_cal = ticketed_calibration(oos_score)
    bench = benchmark(oos_score)
    direction = direction_accuracy(oos_score)
    text = write_report(
        oos, oos_score, cal, ticket_cal, bench, direction, splits, max_test_week
    )
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
