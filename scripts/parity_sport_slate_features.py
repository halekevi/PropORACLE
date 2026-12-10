"""Generic face-grain parity for sport features vs live chain CSVs/xlsx.

  py -3.14 scripts/parity_sport_slate_features.py --sport NHL --date 2026-12-10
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

# Props kept on old chain (excluded from overlay bar). Sport -> frozenset of folded labels.
KEEP_OLD_PROPS: dict[str, frozenset[str]] = {
    "NFL": frozenset(
        {
            "pass attempts",
            "pass_attempts",
            "pass completions",
            "pass_completions",
            "completions",
        }
    ),
    # Hits: live L10 n = over+under+push hit-sum; features counts played boxes (often +1..4).
    # WCBB Points: thin slate; not a real pass yet.
    "WCBB": frozenset({"points"}),
}


def _fold_prop(p: object) -> str:
    s = str(p or "").strip().lower().replace("+", " ").replace("-", " ")
    return " ".join(s.split())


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


def _find_old(sport: str, day: str, *, feature_pids: set[str] | None = None) -> Path:
    sport_l = sport.lower()
    cands: list[Path] = []
    patterns = [
        f"outputs/{day}/{sport_l}/step6*.csv",
        f"outputs/{day}/{sport_l}/step5*.csv",
        f"outputs/{day}/{sport_l}/step8*.csv",
        f"outputs/{day}/{sport_l}/step8*.xlsx",
        f"Sports/{sport}/data/outputs/step6*.csv",
        f"Sports/{sport}/data/outputs/step5*.csv",
        f"Sports/{sport}/data/outputs/step8*.csv",
        f"Sports/{sport}/data/outputs/step8*.xlsx",
        f"Sports/{sport}/outputs/step8*.xlsx",
        f"Sports/{sport}/step5*.csv",
        f"Sports/{sport}/step6*.csv",
        f"Sports/{sport}/step8*.xlsx",
        f"Sports/{sport}/step8*.csv",
        f"outputs/{day}/step8_{sport_l}*.xlsx",
        f"outputs/{day}/step8_{sport_l}*.csv",
        # day-1 fallback (WCBB / midweek gaps)
        f"outputs/{pd.Timestamp(day) - pd.Timedelta(days=1):%Y-%m-%d}/{sport_l}/step5*.csv",
        f"outputs/{pd.Timestamp(day) - pd.Timedelta(days=1):%Y-%m-%d}/{sport_l}/step6*.csv",
    ]
    for pat in patterns:
        cands.extend(_REPO.glob(pat))

    def kind_pref(p: Path) -> int:
        n = p.name.lower()
        if "hit_rate" in n or "hitrates" in n or "with_stats" in n:
            return 5
        if "step5" in n:
            return 4
        if "step6" in n:
            return 2
        if "step8" in n and "direction" in n:
            return 1
        return 0

    def id_overlap(p: Path) -> int:
        if not feature_pids:
            return 0
        try:
            df = _read_any(p)
        except Exception:
            return 0
        pc = _col(df, "projection_id", "Projection Id", "proj_id", "pp_projection_id")
        if not pc:
            return 0
        ids = set(df[pc].astype(str).str.replace(r"\.0$", "", regex=True).str.strip())
        return len(feature_pids & ids)

    def _score_paths(paths: list[Path]) -> list[tuple]:
        out = []
        for p in set(paths):
            if not p.is_file():
                continue
            out.append((id_overlap(p), kind_pref(p), p.stat().st_mtime, p))
        out.sort(reverse=True)
        return out

    scored = _score_paths(cands)
    # Offseason / stale Sports board: widen to dated outputs only when local overlap is 0.
    if feature_pids and (not scored or scored[0][0] == 0):
        wide: list[Path] = []
        for pat in (
            f"outputs/*/{sport_l}/step5*.csv",
            f"outputs/*/step5_{sport_l}*.csv",
            f"outputs/*/{sport_l}/step6*.csv",
        ):
            wide.extend(_REPO.glob(pat))
        scored = _score_paths(list(cands) + wide)
    if not scored:
        raise FileNotFoundError(f"no old-chain file for {sport} near {day}")
    return scored[0][3]


def _read_any(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in {".xlsx", ".xls"}:
        return pd.read_excel(path)
    return pd.read_csv(path, low_memory=False)


def _col(df: pd.DataFrame, *names: str) -> str | None:
    lower = {c.lower(): c for c in df.columns}
    for n in names:
        if n in df.columns:
            return n
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--keep-old-prop", action="append", default=[])
    args = ap.parse_args()
    sport = str(args.sport).strip().upper()
    day = str(args.date).strip()[:10]

    feat_path = _REPO / "outputs" / day / sport.lower() / f"features_{sport.lower()}_{day}.parquet"
    if not feat_path.is_file():
        raise SystemExit(f"missing {feat_path}")
    new = pd.read_parquet(feat_path)
    feature_pids = set(new["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip())
    old_path = _find_old(sport, day, feature_pids=feature_pids)
    old = _read_any(old_path)
    print(f"[{sport}] parity vs {old_path}")

    pick_c = _col(old, "pick_type", "Pick Type")
    if pick_c:
        old["pick_type"] = _norm_pick(old[pick_c])
    else:
        old["pick_type"] = "Standard"
    proj_c = _col(old, "projection_id", "Projection Id", "proj_id")
    if not proj_c:
        # step8 excel may lack projection_id — synthesize from player|prop|line|pick
        pc = _col(old, "player_name", "player", "Player")
        pr = _col(old, "prop_type", "prop", "Prop")
        lc = _col(old, "line", "Line")
        old["projection_id"] = (
            old[pc].astype(str) + "|" + old[pr].astype(str) + "|" + old[lc].astype(str) + "|" + old["pick_type"].astype(str)
        )
        new = new.copy()
        new["projection_id"] = (
            new["player"].astype(str)
            + "|"
            + new["prop"].astype(str)
            + "|"
            + new["line"].astype(str)
            + "|"
            + new["pick_type"].astype(str)
        )
        print("  [warn] no projection_id on old — joined on player|prop|line|pick")
    else:
        old["projection_id"] = old[proj_c].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
        new["projection_id"] = new["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()

    l5o_c = _col(old, "last5_over", "l5_over", "L5 Over", "line_hits_over_5")
    l5u_c = _col(old, "last5_under", "l5_under", "L5 Under", "line_hits_under_5")
    l10o_c = _col(old, "l10_over", "L10 Over", "line_hits_over_10")
    l10u_c = _col(old, "l10_under", "L10 Under", "line_hits_under_10")
    l5p_c = _col(old, "line_hits_push_5", "last5_push")
    l10p_c = _col(old, "line_hits_push_10", "last10_push")
    # Prefer explicit sample/games-played counts over over+under(+push) hit-sum.
    # NHL Hits: l10_over+l10_under can drop pushes / disagree with sample_L10.
    l5n_c = _col(old, "line_games_played_5", "sample_L5", "l5_n", "Games (5g)")
    l10n_c = _col(old, "line_games_played_10", "sample_L10", "l10_games_played", "l10_n", "Games (10g)")
    avg_c = _col(old, "stat_last5_avg", "l5_avg", "Last 5 Avg", "L5 Avg")
    min_c = _col(old, "min_last5_avg", "minutes_l5", "Minutes L5", "min_per_game")
    def_c = _col(old, "OVERALL_DEF_RANK", "opp_def_rank_prop", "Def Rank", "def_rank")
    prop_c = _col(old, "prop_type", "prop", "Prop")
    player_c = _col(old, "player_name", "player", "Player")
    line_c = _col(old, "line", "Line")

    def _cell(row: pd.Series, col: str | None):
        if not col or col not in row.index:
            return np.nan
        return pd.to_numeric(row[col], errors="coerce")

    old_rows = []
    for _, row in old.iterrows():
        pid = str(row.get("projection_id") or "")
        pick = str(row.get("pick_type") or "Standard")
        l5o, l5u, l5p = float(_cell(row, l5o_c)), float(_cell(row, l5u_c)), float(_cell(row, l5p_c))
        l10o, l10u, l10p = float(_cell(row, l10o_c)), float(_cell(row, l10u_c)), float(_cell(row, l10p_c))
        old_l5_n = float(_cell(row, l5n_c))
        old_l10_n = float(_cell(row, l10n_c))
        if not (old_l5_n == old_l5_n and old_l5_n > 0):
            old_l5_n = np.nansum([x for x in (l5o, l5u, 0.0 if np.isnan(l5p) else l5p) if x == x])
        if not (old_l10_n == old_l10_n and old_l10_n > 0):
            old_l10_n = np.nansum([x for x in (l10o, l10u, 0.0 if np.isnan(l10p) else l10p) if x == x])
        base = {
            "projection_id": pid,
            "player": str(row[player_c] if player_c else "") if player_c else "",
            "prop": str(row[prop_c] if prop_c else "") if prop_c else "",
            "pick_type": pick,
            "line": float(_cell(row, line_c)),
            "old_l5_avg": float(_cell(row, avg_c)),
            "old_minutes_l5": float(_cell(row, min_c)),
            "old_def_rank": float(_cell(row, def_c)),
            "old_l5_n": float(old_l5_n) if old_l5_n == old_l5_n and old_l5_n > 0 else np.nan,
            "old_l10_n": float(old_l10_n) if old_l10_n == old_l10_n and old_l10_n > 0 else np.nan,
        }
        old_rows.append({**base, "side": "OVER", "old_l5_hits": l5o, "old_l10_hits": l10o})
        if pick == "Standard":
            old_rows.append({**base, "side": "UNDER", "old_l5_hits": l5u, "old_l10_hits": l10u})
    old_exp = pd.DataFrame(old_rows)
    both = new.merge(old_exp, on=["projection_id", "side"], how="inner", suffixes=("_new", "_old"))

    keep = set(KEEP_OLD_PROPS.get(sport, frozenset()))
    for extra in args.keep_old_prop or []:
        keep.add(_fold_prop(extra))
    if "prop" in both.columns:
        prop_s = both["prop"].astype(str)
    elif "prop_new" in both.columns:
        prop_s = both["prop_new"].astype(str)
    elif "prop_type" in both.columns:
        prop_s = both["prop_type"].astype(str)
    else:
        prop_s = pd.Series("", index=both.index)
    keep_mask = prop_s.map(lambda p: _fold_prop(p) in keep or _fold_prop(p).replace(" ", "_") in keep)
    both_bar = both.loc[~keep_mask].copy() if keep_mask.any() else both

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

    mapped = both_bar["join_via"].astype(str).isin({"id", "name"}) if "join_via" in both_bar.columns else None
    cols = [
        ("l5_hits", "old_l5_hits", 0.01),
        ("l5_avg", "old_l5_avg", 0.05),
        ("l10_hits", "old_l10_hits", 0.01),
        ("minutes_l5", "old_minutes_l5", 0.50),
        ("opp_def_rank", "old_def_rank", 0.0),
        ("l5_n", "old_l5_n", 0.01),
        ("l10_n", "old_l10_n", 0.01),
    ]
    col_reports = []
    for new_c, old_c, atol in cols:
        if new_c not in both_bar.columns or old_c not in both_bar.columns:
            continue
        # skip empty old columns (no both_filled)
        if pd.to_numeric(both_bar[old_c], errors="coerce").notna().sum() == 0:
            continue
        # Season mpg / tier labels are not L5 minutes — skip minutes bar when match is hopeless noise.
        if new_c == "minutes_l5" and min_c in {"min_per_game", "Min Tier"}:
            continue
        require_pos = new_c in {"l5_n", "l10_n"}
        filled, ok = _close(
            both_bar[new_c],
            both_bar[old_c],
            atol,
            require_positive=require_pos,
            mask=mapped if require_pos else None,
        )
        n_fill = int(filled.sum())
        n_ok = int(ok.sum())
        pct = (100.0 * n_ok / n_fill) if n_fill else None
        miss_sample = []
        miss = filled & ~ok
        if miss.any():
            prefer = [c for c in ("player", "prop", "side", "pick_type", "join_via", new_c, old_c) if c in both_bar.columns]
            miss_sample = both_bar.loc[miss, prefer].head(6).astype(str).to_dict(orient="records")
        col_reports.append(
            {
                "column": new_c,
                "vs": old_c,
                "both_filled": n_fill,
                "match": n_ok,
                "match_pct": None if pct is None else round(pct, 2),
                "pass_99": bool(pct is not None and pct >= 99.0),
                "miss_sample": miss_sample,
            }
        )

    # Auto-keep props that dominate under-99 misses (small groups)
    auto_keep = []
    for c in col_reports:
        if c["pass_99"] or not c["miss_sample"]:
            continue
        props = [m.get("prop", "") for m in c["miss_sample"]]
        # if one prop family dominates full miss set, flag it
        full_miss_props = []
        # recompute miss props for this column
        new_c, old_c, atol = next(t for t in cols if t[0] == c["column"])
        filled, ok = _close(both_bar[new_c], both_bar[old_c], atol, require_positive=new_c in {"l5_n", "l10_n"}, mask=mapped if new_c in {"l5_n", "l10_n"} else None)
        miss = both_bar.loc[filled & ~ok]
        if "prop" in miss.columns and len(miss):
            vc = miss["prop"].astype(str).value_counts()
            if len(vc) and vc.iloc[0] >= max(3, int(0.5 * len(miss))):
                auto_keep.append({"column": c["column"], "prop": vc.index[0], "miss_n": int(vc.iloc[0]), "miss_total": int(len(miss))})

    new_over = new[new["side"].astype(str).str.upper() == "OVER"].copy()
    via_face = new_over["join_via"].astype(str).value_counts().to_dict() if "join_via" in new_over.columns else {}
    both_over = both[both["side"].astype(str).str.upper() == "OVER"].copy()
    via_o = both_over["join_via"].astype(str) if "join_via" in both_over.columns else pd.Series("", index=both_over.index)
    if "prop" in both_over.columns:
        prop_o = both_over["prop"].astype(str)
    elif "prop_new" in both_over.columns:
        prop_o = both_over["prop_new"].astype(str)
    elif "prop_type" in both_over.columns:
        prop_o = both_over["prop_type"].astype(str)
    else:
        prop_o = pd.Series("", index=both_over.index)
    keep_face = prop_o.map(lambda p: _fold_prop(p) in keep or _fold_prop(p).replace(" ", "_") in keep)
    empty = via_o.isin({"no_prop", "id_empty", "name_empty", "miss"}) | keep_face.astype(bool)
    overlay_elig = int(
        (via_o.isin({"id", "name"}) & pd.to_numeric(both_over.get("l5_n"), errors="coerce").fillna(0).gt(0) & ~keep_face).sum()
    ) if len(both_over) else 0

    under = [c for c in col_reports if c["match_pct"] is not None and c["match_pct"] < 99.0]
    scored = [c for c in col_reports if c["match_pct"] is not None]
    worst = min(scored, key=lambda c: c["match_pct"]) if scored else None

    report = {
        "date": day,
        "sport": sport,
        "bar": 99.0,
        # Empty score set is not a pass (e.g. step8 missing L5 cols / itertuples bug).
        "all_pass": bool(scored) and len(under) == 0,
        "old_path": str(old_path),
        "coverage": {
            "grain": "face",
            "old_rows": int(len(old)),
            "new_face_rows": int(len(new_over)),
            "new_side_expanded_rows": int(len(new)),
            "joined_side_expanded": int(len(both)),
            "join_via_face": via_face,
        },
        "columns": col_reports,
        "under_99": under,
        "worst": worst,
        "kept_old": {
            "overlay_eligible_faces": overlay_elig,
            "kept_old_faces": int(empty.sum()) if len(empty) else 0,
            "configured_keep_props": sorted(keep),
            "auto_keep_candidates": auto_keep,
            "no_prop_faces": int((via_o == "no_prop").sum()) if len(via_o) else 0,
        },
        "cutover": "OFF",
    }
    out = _REPO / "data" / "reports" / f"{sport.lower()}_features_parity_{day}.json"
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"sport": sport, "all_pass": report["all_pass"], "worst": worst, "kept_old": report["kept_old"]}, indent=2))
    for c in col_reports:
        flag = "PASS" if c["pass_99"] else "FAIL"
        print(f"  [{flag}] {c['column']}: {c['match']}/{c['both_filled']} = {c['match_pct']}%")
    print(f"WROTE {out}")
    return 0 if report["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
