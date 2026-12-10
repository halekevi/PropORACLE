"""One-pass features joins for remaining sports (side work, cutover OFF).

  py -3.14 scripts/run_features_join_pass.py --date 2026-12-10
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts.build_sport_slate_features import build_one  # noqa: E402
from scripts.parity_sport_slate_features import _find_old, _read_any  # noqa: E402
from utils.sport_features_cutover import dry_run  # noqa: E402

SPORTS = ["NHL", "CBB", "WCBB", "CFB", "TENNIS", "GOLF", "WNBA", "MLB"]


def _py(*args: str) -> int:
    return subprocess.call([sys.executable, *args], cwd=str(_REPO))


def _golf_id_ok() -> bool:
    from utils.pp_player_ids import load_sport_map

    m = load_sport_map("GOLF")
    return any(str(k).isdigit() or str(getattr(v, "log_player_id", "")).isdigit() for k, v in list(m.items())[:50])


def _summarize_parity(sport: str, day: str) -> dict:
    path = _REPO / "data" / "reports" / f"{sport.lower()}_features_parity_{day}.json"
    if not path.is_file():
        return {"sport": sport, "status": "no_parity_file"}
    r = json.loads(path.read_text(encoding="utf-8"))
    worst = r.get("worst") or {}
    kept = r.get("kept_old") or {}
    rt = _REPO / "data" / "reports" / f"{sport.lower()}_slate_features_runtime_{day}.json"
    elapsed = None
    rows = None
    if rt.is_file():
        rr = json.loads(rt.read_text(encoding="utf-8"))
        elapsed = rr.get("elapsed_sec")
        rows = rr.get("rows")
    return {
        "sport": sport,
        "all_pass": r.get("all_pass"),
        "rows": rows,
        "overlay_eligible": kept.get("overlay_eligible_faces"),
        "kept_old_faces": kept.get("kept_old_faces"),
        "kept_old_groups": {
            "configured_keep_props": kept.get("configured_keep_props"),
            "no_prop_faces": kept.get("no_prop_faces"),
            "auto_keep_candidates": kept.get("auto_keep_candidates"),
        },
        "worst_column": worst.get("column"),
        "worst_pct": worst.get("match_pct"),
        "runtime_sec": elapsed,
        "under_99": [c.get("column") for c in (r.get("under_99") or [])],
    }


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", default="2026-12-10")
    ap.add_argument("--skip-nfl-close", action="store_true")
    args = ap.parse_args()
    day = str(args.date)[:10]
    summary = []

    # --- NFL close-out ---
    if not args.skip_nfl_close:
        print("=== NFL close-out: Pass Att/Cmp keep-old + re-parity ===")
        _py("scripts/parity_nfl_slate_features.py", "--date", day)
        os.environ["PROPORACLE_NFL_FEATURES_CUTOVER"] = "1"
        from utils.nfl_features_cutover import overlay_nfl_features

        old = pd.read_csv(_REPO / "Sports/NFL/data/outputs/step6_hit_rates.csv", low_memory=False)
        out = overlay_nfl_features(old, day)
        nfl_parity = json.loads(
            (_REPO / "data/reports" / f"nfl_features_parity_{day}.json").read_text(encoding="utf-8")
        )
        stub_path = _REPO / "data/reports" / f"nfl_pass_att_stub_qb_report_{day}.json"
        stub = json.loads(stub_path.read_text(encoding="utf-8")) if stub_path.is_file() else {}
        rt = json.loads(
            (_REPO / "data/reports" / f"nfl_slate_features_runtime_{day}.json").read_text(encoding="utf-8")
        )
        worst = None
        under = nfl_parity.get("under_99_primary") or nfl_parity.get("under_99") or []
        # columns list
        cols = nfl_parity.get("columns") or []
        scored = [c for c in cols if c.get("match_pct") is not None]
        if scored:
            worst = min(scored, key=lambda c: c["match_pct"])
        summary.append(
            {
                "sport": "NFL",
                "all_pass": nfl_parity.get("all_pass"),
                "rows": rt.get("rows"),
                "overlaid": int(out.get("nfl_features_cutover", pd.Series(dtype=int)).sum())
                if "nfl_features_cutover" in out.columns
                else None,
                "kept_old": int(out.get("nfl_features_cutover_kept_old", pd.Series(dtype=int)).sum())
                if "nfl_features_cutover_kept_old" in out.columns
                else nfl_parity.get("unmapped_face", {}).get("kept_old_faces"),
                "worst_column": (worst or {}).get("column"),
                "worst_pct": (worst or {}).get("match_pct"),
                "runtime_sec": rt.get("elapsed_sec"),
                "kept_old_why": "no_prop/unmapped + Pass Attempts/Completions (l10_n stub quirk)",
                "stub_qb_report": {
                    "n_qbs_avg_moves": stub.get("n_qbs_avg_moves"),
                    "median_l5_delta": stub.get("median_l5_delta"),
                    "median_l10_delta": stub.get("median_l10_delta"),
                },
            }
        )
        print("NFL dry-run", summary[-1])

    for sport in SPORTS:
        print(f"\n=== {sport} ===")
        if sport == "GOLF" and not _golf_id_ok():
            summary.append(
                {
                    "sport": "GOLF",
                    "all_pass": None,
                    "rows": 0,
                    "overlaid": 0,
                    "kept_old": None,
                    "worst_column": None,
                    "worst_pct": None,
                    "runtime_sec": None,
                    "kept_old_why": "skipped — PP→ESPN ID map empty / 0% board match",
                    "status": "skipped_no_id_map",
                }
            )
            print("SKIP golf — no ID map")
            continue
        try:
            build_one(sport, day)
        except FileNotFoundError as exc:
            summary.append(
                {
                    "sport": sport,
                    "status": "blocked_no_step1",
                    "error": str(exc),
                    "kept_old_why": "no step1 board in outputs",
                }
            )
            print(f"BLOCKED {sport}: {exc}")
            continue
        except Exception as exc:
            summary.append({"sport": sport, "status": "build_error", "error": str(exc)})
            print(f"BUILD ERROR {sport}: {exc}")
            continue

        rc = _py("scripts/parity_sport_slate_features.py", "--sport", sport, "--date", day)
        # If under 99 on a dominant prop, re-run with --keep-old-prop
        path = _REPO / "data/reports" / f"{sport.lower()}_features_parity_{day}.json"
        if path.is_file():
            r = json.loads(path.read_text(encoding="utf-8"))
            for cand in (r.get("kept_old") or {}).get("auto_keep_candidates") or []:
                prop = cand.get("prop")
                if not prop:
                    continue
                print(f"  [auto-keep] {sport} prop={prop!r} for {cand.get('column')}")
                _py(
                    "scripts/parity_sport_slate_features.py",
                    "--sport",
                    sport,
                    "--date",
                    day,
                    "--keep-old-prop",
                    str(prop),
                )
                # also register in KEEP for cutover dry-run
                from utils import sport_features_cutover as sfc

                cur = set(sfc.KEEP_OLD_PROPS.get(sport, frozenset()))
                cur.add(" ".join(str(prop).lower().replace("+", " ").replace("-", " ").split()))
                sfc.KEEP_OLD_PROPS[sport] = frozenset(cur)

        # dry-run cutover
        try:
            old_path = _find_old(sport, day)
            old_df = _read_any(old_path)
            dry = dry_run(sport, day, old_df)
        except Exception as exc:
            dry = {"overlaid": None, "kept_old": None, "error": str(exc)}
        row = _summarize_parity(sport, day)
        row["overlaid"] = dry.get("overlaid")
        row["kept_old"] = dry.get("kept_old")
        row["kept_old_why"] = row.get("kept_old_groups")
        row["parity_exit"] = rc
        summary.append(row)
        print("ROW", {k: row.get(k) for k in ("sport", "all_pass", "worst_column", "worst_pct", "overlaid", "kept_old", "runtime_sec")})

    out = _REPO / "data/reports" / f"features_join_pass_summary_{day}.json"
    out.write_text(json.dumps({"date": day, "sports": summary}, indent=2, default=str), encoding="utf-8")
    # markdown table
    lines = [
        f"# Features join pass {day}",
        "",
        "| Sport | Rows | Overlaid / kept-old | Worst parity | Runtime (s) | Kept-old why |",
        "|---|---:|---:|---|---:|---|",
    ]
    for r in summary:
        worst = r.get("worst_column")
        wp = r.get("worst_pct")
        worst_s = f"{worst} {wp}%" if worst is not None else (r.get("status") or "")
        lines.append(
            f"| {r.get('sport')} | {r.get('rows')} | {r.get('overlaid')} / {r.get('kept_old')} | "
            f"{worst_s} | {r.get('runtime_sec')} | {str(r.get('kept_old_why') or r.get('status') or '')[:80]} |"
        )
    md = _REPO / "data/reports" / f"features_join_pass_summary_{day}.md"
    md.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nWROTE {out}\nWROTE {md}")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
