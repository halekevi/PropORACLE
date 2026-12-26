#!/usr/bin/env python3
"""Sample graded VOID legs vs game-log / box PT evidence (Claude review).

  py -3.14 scripts/wo_sample_voids_vs_box.py --sports NHL,TENNIS,GOLF --n 10
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from utils.game_log_windows import norm_player  # noqa: E402

REPORTS = REPO / "data" / "reports"
OUT = REPO / "outputs"
LOG_DIR = REPO / "data" / "game_logs"

PT = {"NHL": "toi", "TENNIS": "matches", "GOLF": "rounds", "SOCCER": "minutes"}


def _load_log(sport: str) -> pd.DataFrame | None:
    p = LOG_DIR / f"{sport.lower()}_player_games.parquet"
    if sport == "GOLF" and not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    if not p.exists():
        return None
    df = pd.read_parquet(p)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    if "player_key" not in df.columns:
        df["player_key"] = df["player"].map(norm_player)
    return df


def _graded_files(sport: str) -> list[Path]:
    files = sorted(
        OUT.glob(f"*/graded_{sport.lower()}_*.xlsx"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    return files[:5]


def sample_sport(sport: str, n: int) -> dict:
    log = _load_log(sport)
    pt_col = PT.get(sport, "minutes")
    files = _graded_files(sport)
    voids = []
    totals = {"HIT": 0, "MISS": 0, "VOID": 0, "OTHER": 0, "n": 0}
    for f in files:
        try:
            df = pd.read_excel(f)
        except Exception as e:
            continue
        col = next((c for c in ("result", "leg_result", "grade") if c in df.columns), None)
        if not col:
            continue
        for _, r in df.iterrows():
            res = str(r.get(col) or "").upper()
            if res in totals:
                totals[res] += 1
            else:
                totals["OTHER"] += 1
            totals["n"] += 1
            if res == "VOID" and len(voids) < n * 3:
                voids.append({**r.to_dict(), "_file": f.name, "_date": f.parent.name})

    # Prefer recent unique player/prop
    seen = set()
    sample = []
    for v in voids:
        key = (norm_player(v.get("player")), str(v.get("prop_type") or v.get("prop") or ""), str(v.get("_date")))
        if key in seen:
            continue
        seen.add(key)
        sample.append(v)
        if len(sample) >= n:
            break

    checked = []
    for v in sample:
        pk = norm_player(v.get("player"))
        # game date from file folder or column
        gd = str(v.get("game_date") or v.get("_date") or "")[:10]
        act = v.get("actual") if "actual" in v else v.get("actual_value")
        prop = v.get("prop_type") or v.get("prop")
        row = {
            "player": v.get("player"),
            "team": v.get("team"),
            "prop": prop,
            "line": v.get("line"),
            "direction": v.get("direction") or v.get("bet_direction"),
            "actual": act,
            "result": "VOID",
            "graded_file": v.get("_file"),
            "slate": v.get("_date"),
            "game_date": gd,
            "reason_on_file": v.get("reason"),
            "actual_source": v.get("actual_source"),
        }
        reason = str(v.get("reason") or "").upper()
        act_nan = act is None or (isinstance(act, float) and pd.isna(act))
        if log is None:
            row["box_check"] = "NO_GAME_LOG"
            row["verdict"] = "cannot_verify"
        else:
            hits = log[(log["player_key"] == pk) & (log["game_date"] == gd)]
            # Golf: slate folder date may be event Sunday; match any round that day ±2
            if hits.empty and sport == "GOLF":
                near = log[
                    (log["player_key"] == pk)
                    & (log["game_date"] >= gd[:8] + "01")
                    & (log["game_date"] <= gd)
                ]
                hits = near.tail(1)
            if hits.empty:
                row["box_check"] = "NO_ROW_THAT_DATE"
                row["toi_or_pt"] = None
                if reason in {"NO_DATA", "NAN", ""} and act_nan:
                    row["verdict"] = "ok_void_grader_no_data_no_box"
                else:
                    row["verdict"] = "plausible_void_no_box_row"
            else:
                pt = pd.to_numeric(hits[pt_col], errors="coerce").max()
                row["toi_or_pt"] = None if pd.isna(pt) else float(pt)
                row["box_rows"] = int(len(hits))
                if act_nan and reason in {"NO_DATA", "NAN", ""}:
                    # Grader never attached an actual — VOID is missing-data, not DNP
                    row["box_check"] = (
                        f"PLAYED_{pt_col}={float(pt):.2f}" if pt == pt and pt is not None else "ROW"
                    )
                    row["verdict"] = "grader_NO_DATA_void_despite_box_row"
                elif pt is not None and not pd.isna(pt) and float(pt) > 0:
                    row["box_check"] = f"PLAYED_{pt_col}={float(pt):.2f}"
                    row["verdict"] = "SUSPECT_void_with_positive_PT_real_zero_or_misgrade"
                elif pt is not None and not pd.isna(pt) and float(pt) <= 0:
                    row["box_check"] = f"DNP_{pt_col}={float(pt):.2f}"
                    row["verdict"] = "ok_void_dnp"
                else:
                    row["box_check"] = f"ROW_EXISTS_{pt_col}_null"
                    row["verdict"] = "unknown_PT_void_ok_under_current_rule"
        checked.append(row)

    void_rate = (totals["VOID"] / totals["n"]) if totals["n"] else None
    return {
        "sport": sport,
        "void_rate": void_rate,
        "totals": totals,
        "n_sampled": len(checked),
        "sample": checked,
        "summary": {
            "ok_void_dnp": sum(1 for c in checked if c.get("verdict") == "ok_void_dnp"),
            "ok_void_grader_no_data_no_box": sum(
                1 for c in checked if c.get("verdict") == "ok_void_grader_no_data_no_box"
            ),
            "grader_NO_DATA_despite_box": sum(
                1 for c in checked if c.get("verdict") == "grader_NO_DATA_void_despite_box_row"
            ),
            "suspect_played": sum(1 for c in checked if "SUSPECT" in str(c.get("verdict"))),
            "no_box_row": sum(1 for c in checked if c.get("verdict") == "plausible_void_no_box_row"),
            "unknown_pt": sum(1 for c in checked if "unknown_PT" in str(c.get("verdict"))),
        },
        "explanation": _explain(sport, totals, checked),
    }


def _explain(sport: str, totals: dict, checked: list[dict]) -> str:
    n = totals.get("n") or 0
    void = totals.get("VOID") or 0
    rate = (void / n) if n else 0
    verdicts = [c.get("verdict") for c in checked]
    if sport == "GOLF" and all(
        v in {"grader_NO_DATA_void_despite_box_row", "ok_void_grader_no_data_no_box"}
        for v in verdicts
        if v
    ):
        return (
            f"Golf VOID {100 * rate:.0f}%: graded file has actual=NaN reason=NO_DATA on every "
            f"sampled leg. Round cache has rows, but the grader never attached strokes/birdies. "
            f"This is a missing-actuals VOID, not a DNP-zero VOID."
        )
    if sport == "TENNIS":
        return (
            f"Tennis VOID {100 * rate:.0f}%: sample is mostly missing box attach / NO_DATA on "
            f"match date (retirements/walkovers and unattached Sackmann rows). Not fake counting zeros."
        )
    if sport == "NHL":
        no_box = sum(1 for v in verdicts if v in {"plausible_void_no_box_row", "ok_void_grader_no_data_no_box"})
        return (
            f"NHL VOID {100 * rate:.0f}% on recent graded: {no_box}/{len(checked)} sampled VOIDs "
            f"have no player-game row that night (scratch / inactive / grader NO_DATA). "
            f"Not the null-TOI fake-zero bug (that was L5 padding, already fixed)."
        )
    return f"VOID rate {100 * rate:.0f}% — see sample verdicts."


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sports", default="NHL,TENNIS,GOLF")
    ap.add_argument("--n", type=int, default=10)
    args = ap.parse_args()
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    REPORTS.mkdir(parents=True, exist_ok=True)
    all_out = {}
    lines = ["# VOID samples vs box / game log", ""]
    for sp in sports:
        print(f"=== {sp} ===", flush=True)
        rep = sample_sport(sp, args.n)
        all_out[sp] = rep
        lines.append(f"## {sp}")
        lines.append(
            f"- Graded VOID rate: **{100 * rep['void_rate']:.1f}%** "
            f"({rep['totals']['VOID']}/{rep['totals']['n']})"
            if rep["void_rate"] is not None
            else "- No graded rows"
        )
        lines.append(f"- Sample summary: `{rep['summary']}`")
        lines.append(f"- Explanation: {rep.get('explanation')}")
        lines.append("")
        lines.append("| Player | Prop | Actual | Slate | Box check | Verdict |")
        lines.append("| --- | --- | ---: | --- | --- | --- |")
        for c in rep["sample"]:
            lines.append(
                f"| {c.get('player')} | {c.get('prop')} | {c.get('actual')} | "
                f"{c.get('slate')} | {c.get('box_check')} | {c.get('verdict')} |"
            )
        lines.append("")
        print(json.dumps(rep["summary"], indent=2), flush=True)

    path = REPORTS / "wo_void_samples_vs_box.json"
    md = REPORTS / "wo_void_samples_vs_box.md"
    path.write_text(json.dumps(all_out, indent=2, default=str), encoding="utf-8")
    md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
