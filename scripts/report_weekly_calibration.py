#!/usr/bin/env python3
"""
Weekly calibration report for graded legs (read-only).

Scores the model probability of the picked side (``ml_prob``) against HIT/MISS:
Brier score, log-loss, and predicted vs actual hit rate by probability band, separately for
Std OVER / Std UNDER / Goblin / Demon. Rows in ``utils.grade_cell_exclusions`` (faceoffs,
tennis serve, pass attempts) are dropped. Never read by any ticket builder.

  py -3.14 scripts/report_weekly_calibration.py                    # last 7 days through yesterday
  py -3.14 scripts/report_weekly_calibration.py --end 2026-12-20 --days 28
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

_SCRIPT_DIR = Path(__file__).resolve().parent
_ROOT = _SCRIPT_DIR.parent
sys.path.insert(0, str(_ROOT))

from utils.grade_cell_exclusions import row_reason  # noqa: E402

GROUPS = ("Std OVER", "Std UNDER", "Goblin", "Demon")
BANDS = (
    ("<50", 0.0, 0.50),
    ("50-55", 0.50, 0.55),
    ("55-60", 0.55, 0.60),
    ("60-65", 0.60, 0.65),
    ("65-70", 0.65, 0.70),
    ("70-75", 0.70, 0.75),
    ("75-80", 0.75, 0.80),
    ("80+", 0.80, 1.0001),
)
_EPS = 1e-4


def pick_group(pick_type: object, direction: object) -> str:
    p = str(pick_type or "").strip().lower()
    d = str(direction or "").strip().upper()
    if p.startswith("gob"):
        return "Goblin"
    if p.startswith("dem"):
        return "Demon"
    if p.startswith("std") or p.startswith("stand"):
        if d == "UNDER":
            return "Std UNDER"
        if d == "OVER":
            return "Std OVER"
    return ""


def band_of(p: float) -> str:
    for name, lo, hi in BANDS:
        if lo <= p < hi:
            return name
    return ""


def scores(p: pd.Series, y: pd.Series) -> dict:
    p = p.astype(float).clip(_EPS, 1 - _EPS)
    y = y.astype(float)
    n = int(len(p))
    if not n:
        return {"n": 0}
    return {
        "n": n,
        "brier": round(float(((p - y) ** 2).mean()), 4),
        "log_loss": round(float(-(y * np.log(p) + (1 - y) * np.log(1 - p)).mean()), 4),
        "mean_pred": round(float(p.mean()) * 100, 1),
        "actual_hr": round(float(y.mean()) * 100, 1),
        "gap_pp": round(float(y.mean() - p.mean()) * 100, 1),
    }


def calibration(df: pd.DataFrame) -> dict:
    """{group: {overall, bands: [...]}} for rows with columns group, p, hit."""
    out = {}
    for g in GROUPS:
        sub = df[df["group"] == g]
        bands = []
        for name, _, _ in BANDS:
            part = sub[sub["band"] == name]
            if len(part):
                bands.append({"band": name, **scores(part["p"], part["hit"])})
        out[g] = {"overall": scores(sub["p"], sub["hit"]), "bands": bands}
    return out


def load_legs(root: Path, days: list[str]) -> tuple[pd.DataFrame, dict]:
    rows, dropped = [], {"excluded": 0, "no_prob": 0, "not_graded": 0}
    for d in days:
        path = root / "ui_runner" / "templates" / f"graded_props_{d}.json"
        if not path.is_file():
            path = root / "mobile" / "www" / f"graded_props_{d}.json"
        if not path.is_file():
            continue
        try:
            props = json.loads(path.read_text(encoding="utf-8")).get("props") or []
        except (OSError, json.JSONDecodeError):
            continue
        for r in props:
            if not isinstance(r, dict):
                continue
            res = str(r.get("result") or "").upper()
            if res not in ("HIT", "MISS"):
                dropped["not_graded"] += 1
                continue
            if row_reason(r, date=d):
                dropped["excluded"] += 1
                continue
            grp = pick_group(r.get("pick_type"), r.get("direction"))
            p = pd.to_numeric(r.get("ml_prob"), errors="coerce")
            if not grp or pd.isna(p) or not 0 <= float(p) <= 1:
                dropped["no_prob"] += 1
                continue
            rows.append(
                {
                    "date": d,
                    "sport": str(r.get("sport") or "").upper(),
                    "group": grp,
                    "p": float(p),
                    "hit": 1 if res == "HIT" else 0,
                    "on_ticket": bool(r.get("on_ticket")),
                }
            )
    df = pd.DataFrame(rows, columns=["date", "sport", "group", "p", "hit", "on_ticket"])
    if not df.empty:
        df["band"] = df["p"].map(band_of)
    return df, dropped


def main() -> None:
    ap = argparse.ArgumentParser(description="Weekly Brier / log-loss / band calibration (report only)")
    ap.add_argument("--end", default="", help="Last slate date (default: yesterday)")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--repo-root", default=str(_ROOT))
    ap.add_argument("--out-json", default="")
    args = ap.parse_args()

    root = Path(args.repo_root)
    end = date.fromisoformat(args.end) if args.end else date.today() - timedelta(days=1)
    days = [(end - timedelta(days=i)).isoformat() for i in range(args.days - 1, -1, -1)]
    df, dropped = load_legs(root, days)

    by_sport = {}
    if not df.empty:
        for (sport, g), part in df.groupby(["sport", "group"]):
            by_sport.setdefault(sport, {})[g] = scores(part["p"], part["hit"])
    report = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"start": days[0], "end": days[-1], "days": len(days)},
        "prob_field": "ml_prob (probability the picked side hits)",
        "rows_scored": int(len(df)),
        "rows_dropped": dropped,
        "by_group": calibration(df) if not df.empty else {},
        "by_group_on_ticket": calibration(df[df["on_ticket"]]) if not df.empty else {},
        "by_sport_group": by_sport,
        "note": "Report only. gap_pp = actual hit rate - mean predicted (negative = overconfident).",
    }
    if args.out_json:
        out = Path(args.out_json)
    else:
        out = root / "data" / "reports" / "calibration" / f"calibration_{days[-1]}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if not args.out_json:
        (out.parent / "calibration_latest.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"[calibration] {days[0]}..{days[-1]} scored={len(df)} dropped={dropped} -> {out}")
    for g, block in report["by_group"].items():
        o = block["overall"]
        if not o.get("n"):
            print(f"  {g:<10} no rows")
            continue
        print(f"  {g:<10} n={o['n']:>6} brier={o['brier']:.4f} logloss={o['log_loss']:.4f} "
              f"pred={o['mean_pred']:.1f}% actual={o['actual_hr']:.1f}%")
        for b in block["bands"]:
            print(f"      {b['band']:>6} n={b['n']:>6} pred={b['mean_pred']:5.1f}% actual={b['actual_hr']:5.1f}% gap={b['gap_pp']:+.1f}")


if __name__ == "__main__":
    main()
