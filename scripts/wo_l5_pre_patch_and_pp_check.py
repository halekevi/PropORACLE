#!/usr/bin/env python3
"""Report PRE-PATCH L5 mismatches (real check) + scaffold PrizePicks card check.

Patched-board-vs-log is circular and is NOT a pass. Claude 2026-10-31.

  py -3.14 scripts/wo_l5_pre_patch_and_pp_check.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from utils.game_log_windows import norm_player  # noqa: E402
from wo_fix_readiness_gates import (  # noqa: E402
    PROP_TO_LOG,
    PT_COL,
    REPORTS,
    _load_log,
)
from wo_rebuild_ranked_lists import _log_dir_hits  # noqa: E402

OUT = REPO / "outputs"


def _read_board(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in {".xlsx", ".xls"}:
        try:
            return pd.read_excel(path)
        except Exception:
            # misnamed csv (golf backup)
            return pd.read_csv(path)
    return pd.read_csv(path)


def _norm_cols(df: pd.DataFrame) -> pd.DataFrame:
    out = df.rename(columns={c: str(c).strip().lower().replace(" ", "_") for c in df.columns})
    if out.columns.duplicated().any():
        out = out.loc[:, ~out.columns.duplicated()].copy()
    return out


def audit_pre_patch(sport: str, slate: str, board_path: Path) -> dict:
    log = _load_log(sport)
    if log is None:
        return {
            "sport": sport,
            "ok": False,
            "reason": "missing game log",
            "n_compared": 0,
            "n_mismatch": 0,
        }
    if not board_path.exists():
        return {
            "sport": sport,
            "ok": False,
            "reason": f"missing pre-patch board {board_path}",
            "n_compared": 0,
            "n_mismatch": 0,
        }
    df = _norm_cols(_read_board(board_path))
    pt = "pick_type" if "pick_type" in df.columns else None
    if pt:
        df = df[df[pt].astype(str).str.upper().eq("STANDARD")].copy()
    side_c = next(
        (c for c in ("direction", "bet_direction", "side") if c in df.columns),
        None,
    )
    prop_c = next((c for c in ("prop_type", "prop", "prop_norm") if c in df.columns), None)
    player_c = next((c for c in ("player", "player_name") if c in df.columns), None)
    if not prop_c or not player_c:
        return {
            "sport": sport,
            "ok": False,
            "reason": "board missing prop/player",
            "n_compared": 0,
            "n_mismatch": 0,
        }
    pmap = PROP_TO_LOG.get(sport, {})
    pt_col = PT_COL.get(sport, "minutes")
    log = log.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    if "player_key" not in log.columns:
        log["player_key"] = log["player"].map(norm_player)
    if sport == "NHL" and "source" in log.columns and (log["source"] == "espn_ref").any():
        log = log[log["source"] == "espn_ref"].copy()
    by = {k: g for k, g in log.groupby("player_key", sort=False)}
    n_compared = n_mismatch = n_skip = 0
    samples = []
    for _, r in df.iterrows():
        prop = str(r.get(prop_c) or "").lower().strip()
        stat = pmap.get(prop) or pmap.get(prop.replace(" ", "_"))
        if not stat or stat not in log.columns:
            n_skip += 1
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
            n_skip += 1
            continue
        g = by[pk]
        played = g[
            (g["game_date"] < slate)
            & (pd.to_numeric(g[pt_col], errors="coerce").fillna(0) > 0)
        ]
        if "phase" in g.columns:
            played = played[played["phase"].astype(str).isin(["REGULAR", "PLAYOFF", "PLAYIN"])]
        played = played[played[stat].notna()]
        if len(played) < 5:
            n_skip += 1
            continue
        w5 = played.sort_values("game_date").tail(5)
        vals = pd.to_numeric(w5[stat], errors="coerce")
        hits = int((vals < float(line)).sum()) if side.startswith("U") else int((vals > float(line)).sum())
        n_compared += 1
        if hits != board_h:
            n_mismatch += 1
            if len(samples) < 15:
                samples.append(
                    {
                        "player": r.get(player_c),
                        "prop": prop,
                        "side": side,
                        "line": float(line),
                        "board_l5": board_h,
                        "log_l5": hits,
                        "log_values": [float(x) for x in vals.tolist()],
                    }
                )
    rate = (n_mismatch / n_compared) if n_compared else None
    return {
        "sport": sport,
        "audit_kind": "PRE_PATCH_board_vs_game_log",
        "board_source": str(board_path),
        "ok": bool(n_compared > 0 and rate is not None and rate < 0.01),
        "n_compared": n_compared,
        "n_mismatch": n_mismatch,
        "n_skip": n_skip,
        "mismatch_rate": rate,
        "sample_mismatches": samples,
        "note": (
            f"PRE-PATCH L5 mismatch {n_mismatch}/{n_compared} "
            f"({100 * (rate or 0):.1f}%) — this is the real check"
            if n_compared
            else "PRE-PATCH: 0 comparable rows"
        ),
    }


def sample_pp_check_rows(sport: str, slate: str, n: int = 10) -> list[dict]:
    """Pick up to n Standard legs from ranked/board for PrizePicks card verification."""
    ranked = OUT / slate / "ranked" / f"{sport.lower()}_ranked_5of5.csv"
    ranked4 = OUT / slate / "ranked" / f"{sport.lower()}_ranked_4of5.csv"
    frames = []
    for p in (ranked, ranked4):
        if p.exists():
            frames.append(pd.read_csv(p))
    if not frames:
        return []
    df = pd.concat(frames, ignore_index=True).head(n * 3)
    log = _load_log(sport)
    log_by = {}
    if log is not None:
        if "player_key" not in log.columns:
            log = log.copy()
            log["player_key"] = log["player"].map(norm_player)
        log_by = {k: g for k, g in log.groupby("player_key", sort=False)}
    rows = []
    for _, r in df.iterrows():
        if len(rows) >= n:
            break
        h5, h10, n5, n10 = _log_dir_hits(
            log_by,
            player=r.get("player"),
            prop=r.get("prop"),
            side=str(r.get("side") or "OVER"),
            line=r.get("line"),
            asof=slate,
            sport=sport,
        )
        rows.append(
            {
                "sport": sport,
                "player": r.get("player"),
                "team": r.get("team"),
                "side": r.get("side"),
                "prop": r.get("prop"),
                "line": r.get("line"),
                "list_l5": r.get("l5"),
                "log_l5_hits": h5,
                "log_l10_hits": h10,
                "log_n5": n5,
                "log_n10": n10,
                "prizepicks_card_l5": None,
                "prizepicks_card_values": None,
                "match_log_vs_pp": None,
                "screenshot": None,
                "notes": "Awaiting PrizePicks card screenshot / last-5 values",
            }
        )
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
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

    pre = {}
    for sp, path in backups.items():
        print(f"=== PRE-PATCH {sp} ===", flush=True)
        d = audit_pre_patch(sp, slate, path)
        pre[sp] = d
        (REPORTS / f"{sp.lower()}_board_vs_gamelog_l5_PRE_PATCH_{slate}.json").write_text(
            json.dumps(d, indent=2), encoding="utf-8"
        )
        print(
            f"  {d.get('n_mismatch')}/{d.get('n_compared')} "
            f"rate={d.get('mismatch_rate')} ok={d.get('ok')}",
            flush=True,
        )

    # Historical snapshot from readiness before any board patch (tennis 4/5 aces/DF-only map)
    historical = {
        "TENNIS_early_aces_df_only": {
            "source": "data/reports/wo_all_sports_readiness_2026-10-31.md",
            "n_compared": 5,
            "n_mismatch": 4,
            "mismatch_rate": 0.8,
            "note": "Only Aces/Double Faults were mapped; 4/5 failed before games_won existed in the log",
        },
        "NFL_before_espn_db_refresh": {
            "source": "wo_all_sports_readiness_2026-10-31.md",
            "n_compared": 3,
            "n_mismatch": 3,
            "mismatch_rate": 1.0,
            "note": "Game log stuck at 2026-09-18 CSV",
        },
        "GOLF_before_patch": {
            "source": "wo_all_sports_readiness_2026-10-31.md",
            "n_compared": 31,
            "n_mismatch": 24,
            "mismatch_rate": 24 / 31,
        },
        "SOCCER_before_sh_map": {
            "source": "readiness + mid-session audit",
            "n_compared": 0,
            "n_mismatch": 0,
            "note": "0 comparable until ESPN sh→shots mapped; then PRE-PATCH board audit below",
        },
    }

    pp_checks = {}
    for sp in backups:
        pp_checks[sp] = sample_pp_check_rows(sp, slate, n=10)

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "slate": slate,
        "rule": (
            "Do NOT treat post-patch board-vs-log as a pass (circular). "
            "PRE-PATCH counts below are the real mismatch audit. "
            "Independent check = log L5 vs PrizePicks card last-5 (screenshots)."
        ),
        "historical_pre_work": historical,
        "pre_patch_board_vs_log": pre,
        "prizepicks_card_check_pending": pp_checks,
        "tickets": {
            "other_sports": "off until independent PP card check passes",
            "nhl": "only unstarted legs; no pair if filter leaves <2",
        },
    }
    out_j = REPORTS / f"wo_l5_pre_patch_and_pp_check_{slate}.json"
    out_j.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    lines = [
        f"# L5 PRE-PATCH + PrizePicks card check — {slate}",
        "",
        report["rule"],
        "",
        "## PRE-PATCH board vs game log (real check)",
        "",
        "| Sport | Compared | Mismatch | Rate | PASS? |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for sp, d in pre.items():
        rate = d.get("mismatch_rate")
        rate_s = f"{100 * rate:.1f}%" if rate is not None else "n/a"
        lines.append(
            f"| {sp} | {d.get('n_compared')} | {d.get('n_mismatch')} | {rate_s} | "
            f"{'PASS' if d.get('ok') else 'FAIL'} |"
        )
    lines += [
        "",
        "## Historical (before log/board work)",
        "",
        "- Tennis (aces/DF map only): **4/5** mismatch (80%)",
        "- NFL (stale CSV log): **3/3** mismatch",
        "- Golf: **24/31** mismatch",
        "- Soccer: **0** comparable until `sh`→shots mapped",
        "",
        "## Independent check — PrizePicks card last-5 (PENDING)",
        "",
        "For each sport below: fill `prizepicks_card_l5` / values from screenshots, "
        "set `match_log_vs_pp` true/false. Claude/user supplies screenshots.",
        "",
    ]
    for sp, rows in pp_checks.items():
        lines.append(f"### {sp} ({len(rows)} picks)")
        lines.append("")
        for row in rows:
            lines.append(
                f"- {row['player']} | {row['side']} {row['prop']} {row['line']} · "
                f"log L5={row['log_l5_hits']}/5 · PP card L5=**TBD**"
            )
        lines.append("")
    out_md = REPORTS / f"wo_l5_pre_patch_and_pp_check_{slate}.md"
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out_md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
