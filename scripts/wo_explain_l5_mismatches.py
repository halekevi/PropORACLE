#!/usr/bin/env python3
"""Explain PRE-PATCH board-vs-log L5 mismatches with box windows + cause tags.

Does NOT patch the board. Claude 2026-10-31.

  py -3.14 scripts/wo_explain_l5_mismatches.py --date 2026-10-31 --per-sport 20
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from utils.game_log_windows import norm_player  # noqa: E402
from wo_fix_readiness_gates import PROP_TO_LOG, PT_COL, REPORTS  # noqa: E402
from wo_rebuild_ranked_lists import _load_log  # noqa: E402

OUT = REPO / "outputs"


def _read_board(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in {".xlsx", ".xls"}:
        try:
            return pd.read_excel(path)
        except Exception:
            return pd.read_csv(path)
    return pd.read_csv(path)


def _norm_cols(df: pd.DataFrame) -> pd.DataFrame:
    out = df.rename(columns={c: str(c).strip().lower().replace(" ", "_") for c in df.columns})
    if out.columns.duplicated().any():
        out = out.loc[:, ~out.columns.duplicated()].copy()
    return out


def _cause(
    *,
    board_h: int,
    log_h: int,
    log_vals: list[float],
    line: float,
    side: str,
    n_log_played: int,
    board_vals_hint: object,
) -> str:
    """Heuristic cause tag — PrizePicks card is the ground truth later."""
    under = str(side).upper().startswith("U")
    zeros = sum(1 for v in log_vals if float(v) == 0.0)
    # Board claims more hits than log → board may be padding easy hits (fake zeros on overs
    # or wrong window). Board fewer hits → log may be missing soft games or board used
    # different face/window.
    if n_log_played < 5:
        return "log_thin_lt5_played"
    if zeros >= 2 and not under and board_h > log_h:
        return "suspect_board_padded_or_log_missing_easy_overs"
    if zeros >= 2 and under and board_h > log_h:
        return "suspect_log_includes_zero_games_board_excludes"
    if board_h > log_h + 1:
        return "board_hotter_than_log_window_or_missing_log_games"
    if log_h > board_h + 1:
        return "log_hotter_than_board_or_board_stale_line"
    if abs(board_h - log_h) == 1:
        return "one_game_disagreement_window_or_value"
    return "value_or_window_mismatch"


def explain_sport(sport: str, slate: str, board_path: Path, limit: int) -> dict:
    log = _load_log(sport)
    if log is None or not board_path.exists():
        return {"sport": sport, "ok": False, "reason": "missing log or board"}
    df = _norm_cols(_read_board(board_path))
    if "pick_type" in df.columns:
        df = df[df["pick_type"].astype(str).str.upper().eq("STANDARD")].copy()
    side_c = next((c for c in ("direction", "bet_direction", "side") if c in df.columns), None)
    prop_c = next((c for c in ("prop_type", "prop", "prop_norm") if c in df.columns), None)
    player_c = next((c for c in ("player", "player_name") if c in df.columns), None)
    if not prop_c or not player_c:
        return {"sport": sport, "ok": False, "reason": "missing cols"}

    pmap = PROP_TO_LOG.get(sport, {})
    pt_col = PT_COL.get(sport, "minutes")
    log = log.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    if "player_key" not in log.columns:
        log["player_key"] = log["player"].map(norm_player)
    if sport == "NHL" and "source" in log.columns and (log["source"] == "espn_ref").any():
        log = log[log["source"] == "espn_ref"].copy()
    by = {k: g for k, g in log.groupby("player_key", sort=False)}

    mismatches = []
    causes: Counter[str] = Counter()
    n_compared = n_mismatch = 0

    for _, r in df.iterrows():
        prop = str(r.get(prop_c) or "").lower().strip()
        stat = pmap.get(prop) or pmap.get(prop.replace(" ", "_"))
        if not stat or stat not in log.columns:
            continue
        side = str(r.get(side_c) or "OVER").upper()
        line = pd.to_numeric(r.get("line"), errors="coerce")
        board_h = r.get("l5_under") if side.startswith("U") else r.get("l5_over")
        try:
            board_h = int(float(board_h)) if pd.notna(board_h) else None
        except Exception:
            board_h = None
        pk = norm_player(r.get(player_c))
        if board_h is None or pk not in by or pd.isna(line):
            continue
        g = by[pk]
        played = g[
            (g["game_date"] < slate)
            & (pd.to_numeric(g[pt_col], errors="coerce").fillna(0) > 0)
        ]
        if "phase" in played.columns:
            played = played[played["phase"].astype(str).isin(["REGULAR", "PLAYOFF", "PLAYIN"])]
        # tennis: exclude void matches from L5 window for explanation
        if sport == "TENNIS" and "void_match" in played.columns:
            played = played[pd.to_numeric(played["void_match"], errors="coerce").fillna(0) == 0]
        played = played[played[stat].notna()].sort_values("game_date")
        n_played = len(played)
        if n_played < 5:
            continue
        w5 = played.tail(5)
        vals = pd.to_numeric(w5[stat], errors="coerce")
        log_h = (
            int((vals < float(line)).sum())
            if side.startswith("U")
            else int((vals > float(line)).sum())
        )
        n_compared += 1
        if log_h == board_h:
            continue
        n_mismatch += 1
        box = []
        for row in w5.itertuples(index=False):
            rec = {
                "game_date": str(getattr(row, "game_date", ""))[:10],
                "stat": float(pd.to_numeric(getattr(row, stat, None), errors="coerce")),
            }
            for extra in ("toi", "minutes", "matches", "void_match", "score", "opponent", "team", "rounds"):
                if hasattr(row, extra):
                    v = getattr(row, extra)
                    if v is not None and not (isinstance(v, float) and pd.isna(v)):
                        rec[extra] = v if not isinstance(v, float) else float(v)
            box.append(rec)
        cause = _cause(
            board_h=board_h,
            log_h=log_h,
            log_vals=[float(x) for x in vals.tolist()],
            line=float(line),
            side=side,
            n_log_played=n_played,
            board_vals_hint=r.get("g1"),
        )
        causes[cause] += 1
        if len(mismatches) < limit:
            mismatches.append(
                {
                    "player": r.get(player_c),
                    "prop": prop,
                    "side": side,
                    "line": float(line),
                    "board_l5": board_h,
                    "log_l5": log_h,
                    "delta_board_minus_log": board_h - log_h,
                    "log_l5_values": [float(x) for x in vals.tolist()],
                    "log_l5_box": box,
                    "cause_tag": cause,
                    "board_l5_over": r.get("l5_over"),
                    "board_l5_under": r.get("l5_under"),
                }
            )

    rate = (n_mismatch / n_compared) if n_compared else None
    return {
        "sport": sport,
        "board_source": str(board_path),
        "n_compared": n_compared,
        "n_mismatch": n_mismatch,
        "mismatch_rate": rate,
        "cause_counts": dict(causes),
        "samples": mismatches,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--per-sport", type=int, default=20)
    args = ap.parse_args()
    slate = args.date
    REPORTS.mkdir(parents=True, exist_ok=True)

    backups = {
        "NHL": OUT / slate / "nhl" / f"step8_nhl_pre_log_l5_{slate}.xlsx",
        "NFL": OUT / slate / "nfl" / f"step8_nfl_pre_log_l5_{slate}.xlsx",
        "TENNIS": OUT / slate / "tennis" / f"step8_tennis_pre_log_l5_{slate}.xlsx",
        "SOCCER": OUT / slate / "soccer" / f"step8_soccer_pre_log_l5_{slate}.xlsx",
        "GOLF": OUT / slate / "golf" / f"step8_golf_pre_log_l5_{slate}.xlsx",
    }

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "slate": slate,
        "note": (
            "PRE-PATCH board vs game-log L5. Cause tags are hypotheses — "
            "PrizePicks card last-5 is the ground truth. Do not patch board from log."
        ),
        "sports": {},
    }
    lines = [
        f"# L5 mismatch causes (PRE-PATCH) — {slate}",
        "",
        report["note"],
        "",
    ]
    for sp, path in backups.items():
        print(f"=== {sp} ===", flush=True)
        d = explain_sport(sp, slate, path, args.per_sport)
        report["sports"][sp] = d
        rate = d.get("mismatch_rate")
        lines.append(f"## {sp}")
        lines.append(
            f"- Mismatch **{d.get('n_mismatch')}/{d.get('n_compared')}** "
            f"({100 * (rate or 0):.1f}%)"
        )
        lines.append(f"- Cause counts: `{d.get('cause_counts')}`")
        lines.append("")
        for i, s in enumerate(d.get("samples") or [], 1):
            lines.append(
                f"{i}. **{s['player']}** {s['side']} {s['prop']} {s['line']} — "
                f"board L5={s['board_l5']} · log L5={s['log_l5']} · "
                f"tag=`{s['cause_tag']}`"
            )
            lines.append(f"   - log values: {s['log_l5_values']}")
            box_s = "; ".join(
                f"{b['game_date']}={b['stat']}"
                + (f" toi={b['toi']:.1f}" if "toi" in b else "")
                + (f" min={b['minutes']}" if "minutes" in b else "")
                + (f" void={b['void_match']}" if "void_match" in b else "")
                + (f" score={b['score']}" if "score" in b else "")
                for b in s["log_l5_box"]
            )
            lines.append(f"   - box window: {box_s}")
        lines.append("")
        print(f"  {d.get('n_mismatch')}/{d.get('n_compared')} samples={len(d.get('samples') or [])}")

    out_j = REPORTS / f"wo_l5_mismatch_causes_{slate}.json"
    out_md = REPORTS / f"wo_l5_mismatch_causes_{slate}.md"
    out_j.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out_md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
