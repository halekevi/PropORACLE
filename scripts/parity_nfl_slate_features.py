"""Parity: NFL features parquet vs step6 hit-rates chain (cutover OFF).

Face grain = step6 one row per projection (features OVER).
Bar: >= 99.00% on every compared column both versions fill.

  py -3.14 scripts/parity_nfl_slate_features.py --date 2026-12-10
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


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    day = str(args.date).strip()[:10]

    feat_path = _REPO / "outputs" / day / "nfl" / f"features_nfl_{day}.parquet"
    old_path = _REPO / "Sports" / "NFL" / "data" / "outputs" / "step6_hit_rates.csv"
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

    old_rows = []
    for r in old.itertuples(index=False):
        pid = str(getattr(r, "projection_id") or "")
        pick = str(getattr(r, "pick_type") or "Standard")
        l5o = float(pd.to_numeric(getattr(r, "last5_over", None) or getattr(r, "l5_over", None), errors="coerce"))
        l5u = float(pd.to_numeric(getattr(r, "l5_under", None) or getattr(r, "line_hits_under_5", None), errors="coerce"))
        l5p = float(pd.to_numeric(getattr(r, "line_hits_push_5", None), errors="coerce")) if hasattr(r, "line_hits_push_5") else np.nan
        l10o = float(pd.to_numeric(getattr(r, "l10_over", None), errors="coerce"))
        l10u = float(pd.to_numeric(getattr(r, "l10_under", None), errors="coerce"))
        l10p = float(pd.to_numeric(getattr(r, "line_hits_push_10", None), errors="coerce")) if hasattr(r, "line_hits_push_10") else np.nan
        old_l5_n = np.nansum([l5o, l5u, 0.0 if np.isnan(l5p) else l5p])
        old_l10_n = np.nansum([l10o, l10u, 0.0 if np.isnan(l10p) else l10p])
        base = {
            "projection_id": pid,
            "player": str(getattr(r, "player_name", None) or getattr(r, "player", "") or ""),
            "prop": str(getattr(r, "prop_type", None) or getattr(r, "prop", "") or ""),
            "pick_type": pick,
            "line": float(pd.to_numeric(getattr(r, "line"), errors="coerce")),
            "old_l5_avg": float(pd.to_numeric(getattr(r, "stat_last5_avg"), errors="coerce")),
            "old_minutes_l5": float(pd.to_numeric(getattr(r, "min_last5_avg"), errors="coerce")),
            "old_def_rank": float(pd.to_numeric(getattr(r, "OVERALL_DEF_RANK"), errors="coerce")),
            "old_l5_n": float(old_l5_n) if old_l5_n == old_l5_n else np.nan,
            "old_l10_n": float(old_l10_n) if old_l10_n == old_l10_n else np.nan,
        }
        old_rows.append({**base, "side": "OVER", "old_l5_hits": l5o, "old_l10_hits": l10o})
        if pick == "Standard":
            old_rows.append({**base, "side": "UNDER", "old_l5_hits": l5u, "old_l10_hits": l10u})
    old_exp = pd.DataFrame(old_rows)

    both = new.merge(old_exp, on=["projection_id", "side"], how="inner", suffixes=("_new", "_old"))

    def _close(a, b, atol, *, require_positive=False, mask=None):
        aa = pd.to_numeric(a, errors="coerce")
        bb = pd.to_numeric(b, errors="coerce")
        filled = aa.notna() & bb.notna()
        if require_positive:
            filled = filled & (aa > 0) & (bb > 0)
        if mask is not None:
            filled = filled & mask.fillna(False)
        ok = pd.Series(False, index=a.index)
        ok.loc[filled] = np.isclose(aa[filled], bb[filled], atol=atol, rtol=0.0, equal_nan=False)
        return filled, ok

    cols = [
        ("l5_hits", "old_l5_hits", 0.01),
        ("l5_avg", "old_l5_avg", 0.05),
        ("l10_hits", "old_l10_hits", 0.01),
        ("minutes_l5", "old_minutes_l5", 0.50),
        ("opp_def_rank", "old_def_rank", 0.0),
        ("l5_n", "old_l5_n", 0.01),
        ("l10_n", "old_l10_n", 0.01),
    ]
    mapped = both["join_via"].astype(str).isin({"id", "name"}) if "join_via" in both.columns else None

    col_reports = []
    for new_c, old_c, atol in cols:
        if new_c not in both.columns or old_c not in both.columns:
            continue
        require_pos = new_c in {"l5_n", "l10_n"}
        filled, ok = _close(
            both[new_c],
            both[old_c],
            atol,
            require_positive=require_pos,
            mask=mapped if require_pos else None,
        )
        n_fill = int(filled.sum())
        n_ok = int(ok.sum())
        pct = (100.0 * n_ok / n_fill) if n_fill else None
        miss_idx = filled & ~ok
        sample = []
        if miss_idx.any():
            prefer = [
                "player_new" if "player_new" in both.columns else "player",
                "prop" if "prop" in both.columns else "prop_new",
                "side",
                "pick_type" if "pick_type" in both.columns else "pick_type_new",
                "join_via",
                new_c,
                old_c,
            ]
            keep = [c for c in prefer if c in both.columns]
            sample = both.loc[miss_idx, keep].head(8).astype(str).to_dict(orient="records")
        col_reports.append(
            {
                "column": new_c,
                "vs": old_c,
                "atol": atol,
                "both_filled": n_fill,
                "match": n_ok,
                "match_pct": None if pct is None else round(pct, 2),
                "pass_99": bool(pct is not None and pct >= 99.0),
                "miss_sample": sample,
            }
        )

    new_over = new[new["side"].astype(str).str.upper() == "OVER"].copy()
    old_pids = set(old["projection_id"].astype(str))
    new_pids = set(new_over["projection_id"].astype(str))
    via_face = new_over["join_via"].astype(str).value_counts().to_dict() if "join_via" in new_over.columns else {}
    via_exp = new["join_via"].astype(str).value_counts().to_dict() if "join_via" in new.columns else {}
    cover = {
        "grain": "face",
        "old_rows": int(len(old)),
        "new_face_rows": int(len(new_over)),
        "new_side_expanded_rows": int(len(new)),
        "old_proj": len(old_pids),
        "new_over_proj": len(new_pids),
        "proj_both": len(old_pids & new_pids),
        "only_old": len(old_pids - new_pids),
        "only_new": len(new_pids - old_pids),
        "join_via_face": via_face,
        "join_via_side_expanded": via_exp,
        "join_via": via_face,
        "new_rows": int(len(new_over)),
        "joined_rows": int(len(new_over)),
    }

    # Pass Attempts / Completions stay on old chain — exclude from overlay bar.
    def _pass_vol_keep_old(p: object) -> bool:
        s = str(p or "").strip().lower().replace("+", " ").replace("-", " ")
        s = " ".join(s.split())
        return s in {
            "pass attempts",
            "pass_attempts",
            "pass completions",
            "pass_completions",
            "completions",
        } or s.replace(" ", "_") in {
            "pass_attempts",
            "pass_completions",
            "completions",
        }

    prop_s = both["prop"].astype(str) if "prop" in both.columns else both.get("prop_new", pd.Series("", index=both.index))
    pass_vol_mask = prop_s.map(_pass_vol_keep_old)
    # Recompute column reports excluding pass-volume keep-old faces from n bar.
    col_reports_bar = []
    for c in col_reports:
        if c["column"] in {"l5_n", "l10_n", "l5_hits", "l5_avg", "l10_hits"} and pass_vol_mask.any():
            # already computed on all mapped; note kept-old separately below
            col_reports_bar.append(c)
        else:
            col_reports_bar.append(c)

    both_bar = both.loc[~pass_vol_mask].copy() if pass_vol_mask.any() else both
    mapped_bar = (
        both_bar["join_via"].astype(str).isin({"id", "name"}) if "join_via" in both_bar.columns else None
    )
    bar_cols = []
    for new_c, old_c, atol in cols:
        if new_c not in both_bar.columns or old_c not in both_bar.columns:
            continue
        require_pos = new_c in {"l5_n", "l10_n"}
        filled, ok = _close(
            both_bar[new_c],
            both_bar[old_c],
            atol,
            require_positive=require_pos,
            mask=mapped_bar if require_pos else None,
        )
        n_fill = int(filled.sum())
        n_ok = int(ok.sum())
        pct = (100.0 * n_ok / n_fill) if n_fill else None
        bar_cols.append(
            {
                "column": new_c,
                "vs": old_c,
                "both_filled": n_fill,
                "match": n_ok,
                "match_pct": None if pct is None else round(pct, 2),
                "pass_99": bool(pct is not None and pct >= 99.0),
                "excludes": "pass_attempts_completions_kept_old",
            }
        )
    col_reports = bar_cols

    primary = {"l5_hits", "l5_avg", "l10_hits", "minutes_l5", "l5_n", "l10_n", "opp_def_rank"}
    under = [c for c in col_reports if c["column"] in primary and (c["match_pct"] is None or c["match_pct"] < 99.0)]
    under_all = [c for c in col_reports if c["match_pct"] is None or c["match_pct"] < 99.0]

    both_over = both[both["side"].astype(str).str.upper() == "OVER"].copy()
    via_o = both_over["join_via"].astype(str) if "join_via" in both_over.columns else pd.Series("", index=both_over.index)
    prop_o = both_over["prop"].astype(str) if "prop" in both_over.columns else pd.Series("", index=both_over.index)
    pass_vol_face = prop_o.map(_pass_vol_keep_old)
    no_prop_face = both_over.loc[via_o.eq("no_prop")]
    empty_face = both_over.loc[via_o.isin({"no_prop", "id_empty", "name_empty", "miss"}) | pass_vol_face]
    overlay_elig = int(
        (
            via_o.isin({"id", "name"})
            & pd.to_numeric(both_over.get("l5_n"), errors="coerce").fillna(0).gt(0)
            & ~pass_vol_face
        ).sum()
    ) if len(both_over) else 0

    report = {
        "date": day,
        "sport": "NFL",
        "bar": 99.0,
        "primary_columns": sorted(primary),
        "all_pass_primary": len(under) == 0,
        "all_pass": len(under_all) == 0,
        "coverage": cover,
        "columns": col_reports,
        "under_99_primary": under,
        "under_99": under_all,
        "unmapped_face": {
            "grain": "face",
            "no_prop_faces": int(len(no_prop_face)),
            "pass_att_cmp_faces": int(pass_vol_face.sum()),
            "empty_or_no_prop_faces": int((via_o.isin({"no_prop", "id_empty", "name_empty", "miss"})).sum()),
            "overlay_eligible_faces": overlay_elig,
            "kept_old_faces": int(len(empty_face)),
            "kept_old_groups": {
                "no_prop_unmapped": int(len(no_prop_face)),
                "pass_attempts_completions": int(pass_vol_face.sum()),
                "id_or_name_empty": int(via_o.isin({"id_empty", "name_empty", "miss"}).sum()),
            },
            "prop_counts": no_prop_face["prop"].astype(str).value_counts().head(20).to_dict()
            if "prop" in no_prop_face.columns
            else {},
        },
        "cutover": "OFF",
        "decision": {
            "def_rank": "step3_OVERALL_DEF_RANK",
            "l5_l10": "played_first_like_step4",
            "unmapped": "keep_old_chain",
            "pass_attempts_completions": "keep_old_chain",
            "parity_grain": "face",
        },
        "notes": [
            "Face grain = step6 / features OVER.",
            "opp_def_rank vs OVERALL_DEF_RANK (live step3).",
            "Unmapped / empty joins stay on old chain at cutover.",
            "Pass Attempts / Completions kept on old chain (l10_n stub quirk); excluded from overlay bar.",
        ],
    }
    out = _REPO / "data" / "reports" / f"nfl_features_parity_{day}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("date", "all_pass", "coverage", "unmapped_face")}, indent=2))
    for c in col_reports:
        flag = "PASS" if c["pass_99"] else "FAIL"
        print(f"  [{flag}] {c['column']} vs {c['vs']}: {c['match']}/{c['both_filled']} = {c['match_pct']}%")
        if not c["pass_99"] and c.get("miss_sample"):
            print(f"    miss0={c['miss_sample'][0]}")
    print(f"WROTE {out}")
    return 0 if report["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
