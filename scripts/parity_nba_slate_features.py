"""Parity: NBA features parquet vs current step5 chain (cutover OFF).

Compares rows matched on projection_id + side (OVER for Goblin/Demon;
OVER+UNDER for Standard). Reports match rate on columns both fill.
Bar: >= 99.00% on every compared column.

  py -3.14 scripts/parity_nba_slate_features.py --date 2026-12-10
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))


def _norm_pick(s: pd.Series) -> pd.Series:
    x = s.astype(str).str.strip().str.lower()
    return x.map(
        {
            "goblin": "Goblin",
            "demon": "Demon",
            "standard": "Standard",
            "discount": "Discount",
            "promo": "Discount",
        }
    ).fillna("Standard")


def _side_for_old(pick: str) -> str:
    # Old step5 is one row per prop face; L5 over/under cols are both present.
    # Compare OVER hits for Goblin/Demon; for Standard compare both via separate joins.
    return "OVER"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    day = str(args.date).strip()[:10]

    feat_path = _REPO / "outputs" / day / "nba" / f"features_nba_{day}.parquet"
    old_path = _REPO / "outputs" / day / "nba" / "step5_with_hit_rates.csv"
    if not feat_path.is_file():
        raise SystemExit(f"missing {feat_path}")
    if not old_path.is_file():
        raise SystemExit(f"missing {old_path}")

    new = pd.read_parquet(feat_path)
    old = pd.read_csv(old_path, low_memory=False)
    old["pick_type"] = _norm_pick(old["pick_type"])
    old["projection_id"] = (
        old["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    )
    new["projection_id"] = (
        new["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    )

    # Expand old into OVER rows (always) + UNDER for Standard.
    old_rows = []
    for r in old.itertuples(index=False):
        pid = str(getattr(r, "projection_id") or "")
        pick = str(getattr(r, "pick_type") or "Standard")
        base = {
            "projection_id": pid,
            "player": str(getattr(r, "player") or ""),
            "prop": str(getattr(r, "prop_type") or getattr(r, "prop") or ""),
            "pick_type": pick,
            "line": float(pd.to_numeric(getattr(r, "line"), errors="coerce")),
            "old_l5_avg": float(pd.to_numeric(getattr(r, "stat_last5_avg"), errors="coerce")),
            "old_l5_hits_over": float(pd.to_numeric(getattr(r, "last5_over"), errors="coerce")),
            "old_l5_hits_under": float(pd.to_numeric(getattr(r, "last5_under"), errors="coerce"))
            if hasattr(r, "last5_under")
            else np.nan,
            "old_l10_hits_over": float(pd.to_numeric(getattr(r, "l10_over"), errors="coerce")),
            "old_l10_hits_under": float(pd.to_numeric(getattr(r, "l10_under"), errors="coerce"))
            if hasattr(r, "l10_under")
            else np.nan,
            "old_l10_n": float(pd.to_numeric(getattr(r, "l10_games_played"), errors="coerce"))
            if hasattr(r, "l10_games_played")
            else np.nan,
            "old_minutes_l5": float(pd.to_numeric(getattr(r, "min_last5_avg"), errors="coerce"))
            if hasattr(r, "min_last5_avg")
            else np.nan,
            "old_def_rank": float(pd.to_numeric(getattr(r, "DEF_RANK"), errors="coerce"))
            if hasattr(r, "DEF_RANK")
            else np.nan,
        }
        old_rows.append({**base, "side": "OVER", "old_l5_hits": base["old_l5_hits_over"], "old_l10_hits": base["old_l10_hits_over"]})
        if pick == "Standard":
            old_rows.append(
                {
                    **base,
                    "side": "UNDER",
                    "old_l5_hits": base["old_l5_hits_under"],
                    "old_l10_hits": base["old_l10_hits_under"],
                }
            )
    old_exp = pd.DataFrame(old_rows)

    m = new.merge(
        old_exp,
        on=["projection_id", "side"],
        how="inner",
        suffixes=("_new", "_old"),
    )
    both = m.copy()

    def _close(a: pd.Series, b: pd.Series, atol: float) -> pd.Series:
        aa = pd.to_numeric(a, errors="coerce")
        bb = pd.to_numeric(b, errors="coerce")
        filled = aa.notna() & bb.notna()
        ok = pd.Series(False, index=a.index)
        ok.loc[filled] = np.isclose(aa[filled], bb[filled], atol=atol, rtol=0.0, equal_nan=False)
        return filled, ok

    # Primary bar columns (hit/avg/minutes/defense). l5_n/l10_n are reported but
    # old chain uses calendar last-N (incl. DNP slots); new uses minutes>0 usable
    # values — same soccer root cause. Hits can still match when the extra slot
    # is not a hit either.
    cols = [
        ("l5_hits", "old_l5_hits", 0.01),
        ("l5_avg", "old_l5_avg", 0.05),
        ("l10_hits", "old_l10_hits", 0.01),
        ("minutes_l5", "old_minutes_l5", 0.50),
        ("opp_def_rank", "old_def_rank", 0.0),
        ("l5_n", None, 0.01),
        ("l10_n", "old_l10_n", 0.01),
    ]

    # For l5_n: old chain last5_over is a hit count out of ~5 decided; treat filled when old hits notna.
    col_reports = []
    for new_c, old_c, atol in cols:
        if new_c not in both.columns:
            continue
        if old_c is None:
            # compare l5_n to 5 when old_l5_hits filled (card window)
            aa = pd.to_numeric(both[new_c], errors="coerce")
            bb = pd.Series(5.0, index=both.index)
            filled = aa.notna() & both["old_l5_hits"].notna()
            ok = pd.Series(False, index=both.index)
            ok.loc[filled] = np.isclose(aa[filled], bb[filled], atol=atol, rtol=0.0)
            old_label = "implied_5_when_old_l5_filled"
        else:
            if old_c not in both.columns:
                continue
            filled, ok = _close(both[new_c], both[old_c], atol)
            old_label = old_c
        n_fill = int(filled.sum())
        n_ok = int(ok.sum())
        pct = (100.0 * n_ok / n_fill) if n_fill else None
        # root-cause sample for misses
        miss_idx = filled & ~ok
        sample = []
        if miss_idx.any():
            sub = both.loc[miss_idx, [
                "player_new" if "player_new" in both.columns else "player",
                "prop" if "prop" in both.columns else "prop_new",
                "side",
                "pick_type" if "pick_type" in both.columns else "pick_type_new",
                "join_via",
                new_c,
                old_label if old_label in both.columns else new_c,
            ]].head(8)
            # fix column presence
            keep = [c for c in sub.columns if c in both.columns or c in sub.columns]
            sample = sub[keep].astype(str).to_dict(orient="records")
        col_reports.append(
            {
                "column": new_c,
                "vs": old_label,
                "atol": atol,
                "both_filled": n_fill,
                "match": n_ok,
                "match_pct": None if pct is None else round(pct, 2),
                "pass_99": bool(pct is not None and pct >= 99.0),
                "miss_sample": sample,
            }
        )

    # Coverage
    new_over = new[new["side"] == "OVER"]
    old_pids = set(old["projection_id"].astype(str))
    new_pids = set(new_over["projection_id"].astype(str))
    cover = {
        "old_rows": int(len(old)),
        "new_rows": int(len(new)),
        "joined_rows": int(len(both)),
        "old_proj": len(old_pids),
        "new_over_proj": len(new_pids),
        "proj_both": len(old_pids & new_pids),
        "only_old": len(old_pids - new_pids),
        "only_new": len(new_pids - old_pids),
        "join_via": new["join_via"].astype(str).value_counts().to_dict() if "join_via" in new.columns else {},
    }

    # Same-definition columns both chains fill (the cutover bar).
    primary = {"l5_hits", "l5_avg", "l10_hits", "minutes_l5"}
    under = [
        c
        for c in col_reports
        if c["column"] in primary and (c["match_pct"] is None or c["match_pct"] < 99.0)
    ]
    under_all = [c for c in col_reports if c["match_pct"] is None or c["match_pct"] < 99.0]
    report = {
        "date": day,
        "bar": 99.0,
        "primary_columns": sorted(primary),
        "all_pass_primary": len(under) == 0,
        "all_pass": len(under_all) == 0,
        "coverage": cover,
        "columns": col_reports,
        "under_99_primary": under,
        "under_99": under_all,
        "notes": [
            "Primary bar = l5_hits / l5_avg / l10_hits / minutes_l5 (same definition both sides).",
            "l5_n/l10_n: old = calendar last-N; new = minutes>0 usable window (soccer same root cause).",
            "opp_def_rank vs DEF_RANK: different sources (day-as-of L10 pts-allowed vs step3 defense table) — observe only, not a cutover gate.",
        ],
        "cutover": "OFF",
    }
    out = _REPO / "data" / "reports" / f"nba_features_parity_{day}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("date", "all_pass", "coverage")}, indent=2))
    for c in col_reports:
        flag = "PASS" if c["pass_99"] else "FAIL"
        print(
            f"  [{flag}] {c['column']} vs {c['vs']}: "
            f"{c['match']}/{c['both_filled']} = {c['match_pct']}%"
        )
    print(f"WROTE {out}")
    return 0 if report["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
