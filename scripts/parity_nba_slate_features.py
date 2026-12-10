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
            "old_l5_n": float(pd.to_numeric(getattr(r, "line_games_played_5"), errors="coerce"))
            if hasattr(r, "line_games_played_5")
            else np.nan,
            "old_l10_n": float(
                pd.to_numeric(
                    getattr(r, "line_games_played_10", None)
                    if hasattr(r, "line_games_played_10")
                    else getattr(r, "l10_games_played", None),
                    errors="coerce",
                )
            ),
            "old_minutes_l5": float(pd.to_numeric(getattr(r, "min_last5_avg"), errors="coerce"))
            if hasattr(r, "min_last5_avg")
            else np.nan,
            # Live ranker/tickets use OVERALL_DEF_RANK (step3), not DEF_RANK.
            "old_def_rank": float(
                pd.to_numeric(getattr(r, "OVERALL_DEF_RANK"), errors="coerce")
            )
            if hasattr(r, "OVERALL_DEF_RANK")
            else (
                float(pd.to_numeric(getattr(r, "DEF_RANK"), errors="coerce"))
                if hasattr(r, "DEF_RANK")
                else np.nan
            ),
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

    def _close(
        a: pd.Series,
        b: pd.Series,
        atol: float,
        *,
        require_positive: bool = False,
        mask: pd.Series | None = None,
    ):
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

    # Cutover bar: same definitions as ranker/tickets (step4 played-first L5/L10 +
    # step3 OVERALL_DEF_RANK).
    cols = [
        ("l5_hits", "old_l5_hits", 0.01),
        ("l5_avg", "old_l5_avg", 0.05),
        ("l10_hits", "old_l10_hits", 0.01),
        ("minutes_l5", "old_minutes_l5", 0.50),
        ("opp_def_rank", "old_def_rank", 0.0),
        ("l5_n", "old_l5_n", 0.01),
        ("l10_n", "old_l10_n", 0.01),
    ]

    # Combo / unmapped props stay join_via=no_prop with l5_n=0 — exclude from n bar.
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
        old_label = old_c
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
                old_label,
            ]
            keep = [c for c in prefer if c in both.columns]
            sample = both.loc[miss_idx, keep].head(8).astype(str).to_dict(orient="records")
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

    # Coverage — primary grain = step5 face (one row per projection_id = features OVER).
    # Features also store Standard UNDER (+1,649 on this slate); that is side_expanded only.
    new_over = new[new["side"].astype(str).str.upper() == "OVER"].copy()
    old_pids = set(old["projection_id"].astype(str))
    new_pids = set(new_over["projection_id"].astype(str))
    via_face = (
        new_over["join_via"].astype(str).value_counts().to_dict()
        if "join_via" in new_over.columns
        else {}
    )
    via_expanded = (
        new["join_via"].astype(str).value_counts().to_dict() if "join_via" in new.columns else {}
    )
    cover = {
        "grain": "face",
        "grain_note": (
            "face = step5 / features OVER (one row per projection_id). "
            "side_expanded = features OVER+UNDER (Standard Unders add rows)."
        ),
        "old_rows": int(len(old)),
        "new_face_rows": int(len(new_over)),
        "new_side_expanded_rows": int(len(new)),
        "joined_side_expanded_rows": int(len(both)),
        "old_proj": len(old_pids),
        "new_over_proj": len(new_pids),
        "proj_both": len(old_pids & new_pids),
        "only_old": len(old_pids - new_pids),
        "only_new": len(new_pids - old_pids),
        "join_via_face": via_face,
        "join_via_side_expanded": via_expanded,
        # Back-compat aliases (face grain) so tomorrow's readers don't mix 401 vs 667.
        "join_via": via_face,
        "new_rows": int(len(new_over)),
        "joined_rows": int(len(new_over)),
    }

    # Cutover bar = ranker/ticket definitions (incl. n + OVERALL_DEF_RANK).
    primary = {
        "l5_hits",
        "l5_avg",
        "l10_hits",
        "minutes_l5",
        "l5_n",
        "l10_n",
        "opp_def_rank",
    }
    under = [
        c
        for c in col_reports
        if c["column"] in primary and (c["match_pct"] is None or c["match_pct"] < 99.0)
    ]
    under_all = [c for c in col_reports if c["match_pct"] is None or c["match_pct"] < 99.0]

    # --- Combo / no_prop slice (face grain = cutover kept_old) ---
    prop_col = "prop_new" if "prop_new" in both.columns else "prop"
    both_over = both[both["side"].astype(str).str.upper() == "OVER"].copy()
    via_over = (
        both_over["join_via"].astype(str)
        if "join_via" in both_over.columns
        else pd.Series("", index=both_over.index)
    )
    combo_face = both_over.loc[via_over.eq("no_prop")].copy()
    # Expanded count kept only as a footnote (Standard Unders on the same faces).
    via_all = both["join_via"].astype(str) if "join_via" in both.columns else pd.Series("", index=both.index)
    combo_expanded_n = int(via_all.eq("no_prop").sum())

    points_group = {"Pts+Rebs", "Pts+Asts", "Pts+Rebs+Asts", "Rebs+Asts", "Points"}
    pg = (
        both_over[both_over[prop_col].astype(str).isin(points_group)]
        if prop_col in both_over.columns
        else both_over.iloc[0:0]
    )

    def _slice_col(frame: pd.DataFrame, new_c: str, old_c: str, atol: float) -> dict:
        if frame.empty or new_c not in frame.columns or old_c not in frame.columns:
            return {
                "column": new_c,
                "vs": old_c,
                "both_filled": 0,
                "match": 0,
                "match_pct": None,
                "pass_99": False,
            }
        filled, ok = _close(frame[new_c], frame[old_c], atol)
        n_fill = int(filled.sum())
        n_ok = int(ok.sum())
        pct = (100.0 * n_ok / n_fill) if n_fill else None
        return {
            "column": new_c,
            "vs": old_c,
            "both_filled": n_fill,
            "match": n_ok,
            "match_pct": None if pct is None else round(pct, 2),
            "pass_99": bool(pct is not None and pct >= 99.0),
        }

    combo_prop_counts = (
        combo_face[prop_col].astype(str).value_counts().to_dict()
        if prop_col in combo_face.columns
        else {}
    )
    # Features leave L-windows empty on no_prop; defense still attaches via opp.
    combo_cols = []
    for new_c, old_c, atol in cols:
        if new_c == "opp_def_rank":
            combo_cols.append(_slice_col(combo_face, new_c, old_c, atol))
        else:
            aa = (
                pd.to_numeric(combo_face[new_c], errors="coerce")
                if new_c in combo_face.columns
                else pd.Series(dtype=float)
            )
            bb = (
                pd.to_numeric(combo_face[old_c], errors="coerce")
                if old_c in combo_face.columns
                else pd.Series(dtype=float)
            )
            old_fill = int(bb.notna().sum())
            new_fill = int((aa.notna() & aa.gt(0)).sum()) if len(aa) else 0
            both_pos = int((aa.notna() & aa.gt(0) & bb.notna()).sum()) if len(aa) else 0
            match = 0
            if both_pos:
                filled, ok = _close(aa, bb, atol, require_positive=True)
                match = int(ok.sum())
            pct = (100.0 * match / both_pos) if both_pos else None
            combo_cols.append(
                {
                    "column": new_c,
                    "vs": old_c,
                    "old_filled": old_fill,
                    "new_filled_gt0": new_fill,
                    "both_filled_gt0": both_pos,
                    "match": match,
                    "match_pct": None if pct is None else round(pct, 2),
                    "pass_99": bool(pct is not None and pct >= 99.0),
                    "note": "features join leaves these empty (no box prop map)",
                }
            )

    pg_via = (
        pg["join_via"].astype(str).value_counts().to_dict()
        if "join_via" in pg.columns and len(pg)
        else {}
    )
    face_total = int(len(both_over)) if len(both_over) else int(len(old))
    overlay_eligible_face = int(via_over.isin({"id", "name"}).sum()) if len(via_over) else 0
    # Match cutover dry-run: filled features rows among faces.
    if "l5_n" in both_over.columns and len(both_over):
        overlay_eligible_face = int(
            (
                via_over.isin({"id", "name"})
                & pd.to_numeric(both_over["l5_n"], errors="coerce").fillna(0).gt(0)
            ).sum()
        )
    combo_report = {
        "grain": "face",
        "faces": int(len(combo_face)),
        "share_of_faces_pct": round(100.0 * len(combo_face) / face_total, 2) if face_total else None,
        "side_expanded_rows_footnote": combo_expanded_n,
        "side_expanded_note": (
            f"{combo_expanded_n} = same {len(combo_face)} faces with Standard UNDER copies; "
            "do not add to faces."
        ),
        "prop_counts_face": combo_prop_counts,
        "clarification": (
            "no_prop is two-player * (Combo) faces plus Double-Double / Triple-Double — "
            "NOT Pts+Rebs / Pts+Asts / Pts+Rebs+Asts (those already map to pr/pa/pra). "
            "Primary count is face grain (matches cutover kept_old)."
        ),
        "cutover_face_math": {
            "slate_faces": face_total,
            "overlay_eligible_faces": overlay_eligible_face,
            "kept_old_faces": int(len(combo_face)),
            "check": (
                f"{overlay_eligible_face}+{len(combo_face)}={overlay_eligible_face + len(combo_face)} "
                f"(expect {face_total})"
            ),
        },
        "points_group_mapped": {
            "grain": "face",
            "props": sorted(points_group),
            "faces": int(len(pg)),
            "join_via": pg_via,
            "l5_n_gt0_pct": round(
                100.0
                * float(pd.to_numeric(pg.get("l5_n"), errors="coerce").fillna(0).gt(0).mean()),
                2,
            )
            if len(pg)
            else None,
        },
        "columns": combo_cols,
        "cutover_plan": "option_2_keep_old_chain",
        "cutover_helper": "utils/nba_features_cutover.py (default OFF; overlays only id|name + l5_n>0)",
    }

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
        "combo_no_prop_parity": combo_report,
        "notes": [
            "Cutover bar = step4 played-first L5/L10 (skip DNP-zero) + step3 OVERALL_DEF_RANK.",
            "l5_n/l10_n vs line_games_played_5/10 (played games incl. pushes).",
            "opp_def_rank vs OVERALL_DEF_RANK from defense_team_summary.csv (not DEF_RANK, not L10 pts-allowed).",
            "Day-as-of L10 pts-allowed kept on features as opp_pts_def_rank_l10 for research only.",
            "Mapped-row bar excludes join_via=no_prop; combo parity is reported separately on face grain.",
            "Coverage + combo counts use face grain (step5 / OVER); side_expanded is footnote only.",
            "First-night cutover plan: option 2 — overlay only filled features rows; combos stay on old chain.",
        ],
        "cutover": "OFF",
        "decision": {
            "l5_l10_n": "played_first_like_step4",
            "def_rank": "step3_OVERALL_DEF_RANK",
            "combo_rows": "keep_old_chain_option_2",
            "parity_grain": "face",
        },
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
    cm = combo_report["cutover_face_math"]
    print(
        f"  [COMBO face] faces={combo_report['faces']} "
        f"({combo_report['share_of_faces_pct']}%) props={combo_prop_counts} "
        f"| overlay+kept={cm['check']} "
        f"| side_expanded_footnote={combo_report['side_expanded_rows_footnote']}"
    )
    print(
        f"  [COMBO face] Points-group mapped faces={combo_report['points_group_mapped']['faces']} "
        f"l5_fill={combo_report['points_group_mapped']['l5_n_gt0_pct']}% "
        f"via={combo_report['points_group_mapped']['join_via']}"
    )
    for c in combo_cols:
        if "new_filled_gt0" in c:
            print(
                f"  [COMBO face] {c['column']}: old_filled={c['old_filled']} "
                f"new_gt0={c['new_filled_gt0']} both_gt0={c['both_filled_gt0']} "
                f"match_pct={c['match_pct']}"
            )
        else:
            print(
                f"  [COMBO face] {c['column']}: {c['match']}/{c['both_filled']} = {c['match_pct']}%"
            )
    print(f"WROTE {out}")
    return 0 if report["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
