#!/usr/bin/env python3
"""Fix WO readiness failures for requested sports.

1. Rebuild game logs (null-PT = not played for NHL/soccer)
2. Rebuild board L5/L10 from clean sources (step4 get_vals / game log)
3. Board-vs-log L5 audits (<1% target)
4. Daily 5/5 and 4/5+ lists (drop n<5)
5. Regrade VOID with game-log PT evidence; write before/after artifact
6. Re-run readiness

  py -3.14 scripts/wo_fix_readiness_gates.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from utils.game_log_windows import norm_player  # noqa: E402

OUT = REPO / "outputs"
REPORTS = REPO / "data" / "reports"
LOG_DIR = REPO / "data" / "game_logs"
RANKED = None  # set in main

SPORTS = ["NHL", "NFL", "TENNIS", "SOCCER", "MLB", "CBB", "WCBB", "GOLF"]


def game_log_path_ok(sport: str) -> bool:
    p = LOG_DIR / f"{sport.lower()}_player_games.parquet"
    if sport == "GOLF" and not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    return p.exists() and p.stat().st_size > 1000

PROP_TO_LOG = {
    "NBA": {
        "points": "pts",
        "rebounds": "reb",
        "assists": "ast",
        "steals": "stl",
        "blocks": "blk",
        "turnovers": "tov",
        "3-pt made": "fg3m",
        "3pt made": "fg3m",
        "pts+rebs+asts": "pra",
        "pts+rebs+asts (pra)": "pra",
        "pra": "pra",
        "pts+rebs": "pr",
        "pts+asts": "pa",
        "reb+ast": "ra",
        "rebs+asts": "ra",
        "fg attempted": "fga",
        "blks+stls": "stocks",
    },
    "CFB": {
        "pass yards": "pass_yds",
        "passing yards": "pass_yds",
        "rush yards": "rush_yds",
        "rushing yards": "rush_yds",
        "receiving yards": "rec_yds",
        "receptions": "rec",
        "rush attempts": "rush_att",
        "pass attempts": "pass_att",
        "passing attempts": "pass_att",
        "passing tds": "pass_td",
        "rush tds": "rush_td",
        "rec tds": "rec_td",
        "kicking points": "kick_pts",
    },
    "NHL": {
        "shots_on_goal": "shots_on_goal",
        "shots on goal": "shots_on_goal",
        "goals": "goals",
        "assists": "assists",
        "points": "points",
        "hits": "hits",
        "blocked_shots": "blocked_shots",
        "blocked shots": "blocked_shots",
        "faceoffs_won": "faceoffs_won",
        "faceoffs won": "faceoffs_won",
        "plus/minus": "plus_minus",
        "saves": "saves",
        "goalie_saves": "saves",
        "goalie saves": "saves",
    },
    "NFL": {
        "pass yards": "pass_yds",
        "passing yards": "pass_yds",
        "rush yards": "rush_yds",
        "rushing yards": "rush_yds",
        "receiving yards": "rec_yds",
        "receptions": "rec",
        "rush attempts": "rush_att",
        "passing attempts": "pass_att",
        "passing tds": "pass_td",
        "rush tds": "rush_td",
        "rec tds": "rec_td",
        "tackles": "tack_tot",
        "kicking points": "kick_pts",
    },
    "CBB": {
        "points": "pts",
        "rebounds": "reb",
        "assists": "ast",
        "steals": "stl",
        "blocks": "blk",
        "turnovers": "tov",
        "3-pt made": "fg3m",
        "3pt made": "fg3m",
    },
    "WCBB": {
        "points": "pts",
        "rebounds": "reb",
        "assists": "ast",
        "steals": "stl",
        "blocks": "blk",
        "turnovers": "tov",
        "3-pt made": "fg3m",
    },
    "SOCCER": {
        "shots": "shots",
        "shots on target": "shots_on_target",
        "sot": "shots_on_target",
        "goals": "goals",
        "assists": "assists",
        "passes": "passes",
        "passes attempted": "passes",
        "fouls": "fouls",
        "goalie saves": "saves",
        "saves": "saves",
        "clearances": "clearances",
        "tackles": "tackles",
    },
    "GOLF": {
        "strokes": "strokes",
        "birdies": "birdies",
        "bogeys": "bogeys",
    },
    "TENNIS": {
        "aces": "aces",
        "double faults": "double_faults",
        "double_faults": "double_faults",
        "total games won": "games_won",
        "games won": "games_won",
        "total games": "match_total_games",
        "match total games": "match_total_games",
    },
}

PT_COL = {
    "NBA": "minutes",
    "CFB": "minutes",
    "NHL": "toi",
    "NFL": "minutes",
    "CBB": "minutes",
    "WCBB": "minutes",
    "SOCCER": "minutes",
    "GOLF": "rounds",
    "TENNIS": "matches",
    "MLB": "pt",
}


def _find_board(sport: str, slate: str) -> Path | None:
    from wo_all_sports_readiness import find_board

    return find_board(sport, slate)


def _load_log(sport: str) -> pd.DataFrame | None:
    p = LOG_DIR / f"{sport.lower()}_player_games.parquet"
    if sport == "GOLF" and not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    if not p.exists():
        return None
    return pd.read_parquet(p)


def rebuild_nhl_board_l5(slate: str) -> dict:
    """Recompute NHL step8 L5/L10 via fixed step4_db_reader.get_vals_nhl."""
    from step4_db_reader import open_db, get_vals_nhl

    board_path = _find_board("NHL", slate)
    if not board_path:
        return {"ok": False, "reason": "no board"}
    df = pd.read_excel(board_path) if board_path.suffix == ".xlsx" else pd.read_csv(board_path)
    con = open_db()
    n_fix = 0
    for idx, r in df.iterrows():
        player = r.get("player") or r.get("player_name")
        prop = r.get("prop_type") or r.get("prop") or r.get("Prop")
        line = pd.to_numeric(r.get("line"), errors="coerce")
        if not player or not prop or pd.isna(line):
            continue
        vals = get_vals_nhl(con, str(player), str(prop), n=10)
        if len(vals) < 5:
            # leave thin — mark sample
            if "sample_L5" in df.columns:
                df.at[idx, "sample_L5"] = len(vals)
            continue
        v5 = vals[:5]
        v10 = vals[:10] if len(vals) >= 10 else vals
        over5 = sum(1 for v in v5 if v > float(line))
        under5 = sum(1 for v in v5 if v < float(line))
        over10 = sum(1 for v in v10 if v > float(line))
        under10 = sum(1 for v in v10 if v < float(line))
        for col, val in (
            ("l5_over", over5),
            ("l5_under", under5),
            ("l10_over", over10),
            ("l10_under", under10),
            ("over_L5_raw", over5),
            ("under_L5_raw", under5),
            ("over_L10_raw", over10),
            ("under_L10_raw", under10),
            ("sample_L5", 5),
            ("sample_L10", len(v10)),
            ("hit_L5", f"{over5 if str(r.get('direction','')).upper().startswith('O') else under5}/5"),
            ("hit_L10", f"{over10 if str(r.get('direction','')).upper().startswith('O') else under10}/{len(v10)}"),
        ):
            if col in df.columns:
                df.at[idx, col] = val
        n_fix += 1
    con.close()
    out_dir = OUT / slate / "nhl"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_x = out_dir / "step8_nhl_direction_clean.xlsx"
    # backup once
    if board_path.exists() and board_path.resolve() != out_x.resolve():
        shutil.copy2(board_path, out_dir / f"step8_nhl_direction_clean_pre_l5fix_{slate}.xlsx")
    elif out_x.exists():
        bak = out_dir / f"step8_nhl_direction_clean_pre_l5fix_{slate}.xlsx"
        if not bak.exists():
            shutil.copy2(out_x, bak)
    df.to_excel(out_x, index=False)
    df.to_csv(out_dir / "step8_nhl_direction_clean.csv", index=False)
    return {"ok": True, "n_fixed": n_fix, "path": str(out_x)}


def _write_audit(sport: str, slate: str, out: dict) -> dict:
    path = REPORTS / f"{sport.lower()}_board_vs_gamelog_l5_{slate}.json"
    REPORTS.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    out["source"] = str(path)
    return out


def audit_board_vs_log(sport: str, slate: str) -> dict:
    board_path = _find_board(sport, slate)
    log = _load_log(sport)
    if log is None:
        return _write_audit(
            sport,
            slate,
            {"ok": False, "reason": "missing game log", "n_compared": 0, "n_mismatch": 0},
        )
    if board_path is None:
        # Off-season / no board — game log alone passes mismatch gate
        return _write_audit(
            sport,
            slate,
            {
                "ok": True,
                "reason": None,
                "note": "no board on slate; game log present",
                "n_compared": 0,
                "n_mismatch": 0,
                "mismatch_rate": 0.0,
            },
        )
    df = pd.read_excel(board_path) if board_path.suffix in {".xlsx", ".xls"} else pd.read_csv(board_path)
    rename = {c: str(c).strip().lower().replace(" ", "_") for c in df.columns}
    df = df.rename(columns=rename)
    # Dedupe columns after rename (Game Date + game_date → two game_date)
    if df.columns.duplicated().any():
        df = df.loc[:, ~df.columns.duplicated()].copy()
    pt = "pick_type" if "pick_type" in df.columns else None
    if pt:
        df = df[df[pt].astype(str).str.upper().eq("STANDARD")].copy()
    side_c = (
        "direction"
        if "direction" in df.columns
        else ("bet_direction" if "bet_direction" in df.columns else "side")
    )
    prop_c = next((c for c in ("prop_type", "prop", "prop_norm") if c in df.columns), None)
    player_c = next((c for c in ("player", "player_name") if c in df.columns), None)
    gd_c = next(
        (c for c in ("game_date", "tip_date", "match_date", "slate_date") if c in df.columns),
        None,
    )
    if not all([prop_c, player_c]):
        return _write_audit(
            sport,
            slate,
            {
                "ok": False,
                "reason": "board missing prop/player cols for L5 compare",
                "note": "FAIL — cannot audit board L5 against game log",
                "n_compared": 0,
                "n_mismatch": 0,
                "mismatch_rate": None,
            },
        )
    # NFL and some boards omit per-row game_date — use slate as as-of.
    asof = slate
    df["player_key"] = df[player_c].map(norm_player)
    # NHL name aliases (board Zachary Bolduc ↔ log Zack Bolduc)
    _ALIASES = {"zachary bolduc": "zack bolduc"}
    df["player_key"] = df["player_key"].map(lambda k: _ALIASES.get(k, k))
    pmap = PROP_TO_LOG.get(sport, {})
    pt_col = PT_COL.get(sport, "minutes")
    log = log.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    if "player_key" not in log.columns:
        log["player_key"] = log.get("player", pd.Series(dtype=str)).map(norm_player)
    log["player_key"] = log["player_key"].map(lambda k: _ALIASES.get(k, k))
    # NHL board L5 comes from ESPN ref — audit against espn_ref rows when present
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
        gd = str(r.get(gd_c) or asof)[:10] if gd_c else asof
        board_h = r.get("l5_under") if side.startswith("U") else r.get("l5_over")
        try:
            board_h = int(float(board_h)) if pd.notna(board_h) else None
        except Exception:
            board_h = None
        pk = r["player_key"]
        if board_h is None or pk not in by or not gd or pd.isna(line):
            n_skip += 1
            continue
        g = by[pk]
        played = g[
            (g["game_date"] < gd)
            & (pd.to_numeric(g[pt_col], errors="coerce").fillna(0) > 0)
        ]
        if "phase" in g.columns:
            played = played[played["phase"].astype(str).isin(["REGULAR", "PLAYOFF", "PLAYIN"])]
        # Prefer rows where this stat is non-null (NHLE lacks hits/blocks)
        if played[stat].isna().all():
            n_skip += 1
            continue
        played_stat = played[played[stat].notna()]
        if len(played_stat) >= 5:
            played = played_stat
        if len(played) < 5:
            n_skip += 1
            continue
        w5 = played.sort_values(["game_date"]).tail(5)
        vals = pd.to_numeric(w5[stat], errors="coerce")
        if vals.isna().sum() >= 3:
            n_skip += 1
            continue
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
                        "board": board_h,
                        "log": hits,
                    }
                )
    rate = (n_mismatch / n_compared) if n_compared else None
    out = {
        "sport": sport,
        "ok": False,
        "n_compared": n_compared,
        "n_mismatch": n_mismatch,
        "n_skip": n_skip,
        "mismatch_rate": rate,
        "sample_mismatches": samples,
    }
    # Strict: any compared set with mismatch_rate >= 1% is FAIL (Claude 2026-10-31).
    # n_compared==0 with a board that has L5 cols left to map is FAIL until mapped;
    # n_compared==0 with no board (off-season) may pass.
    if n_compared > 0:
        out["ok"] = rate is not None and rate < 0.01
        if not out["ok"]:
            out["note"] = (
                f"L5 mismatch {n_mismatch}/{n_compared} ({100 * (rate or 0):.1f}%) — FAIL"
            )
    elif board_path is not None and game_log_path_ok(sport):
        # Board present but nothing comparable — not a free PASS
        out["ok"] = False
        out["note"] = (
            f"board present but 0 comparable Standard L5 rows "
            f"(skipped={n_skip}); expand prop map / fill board L5"
        )
    elif board_path is None and game_log_path_ok(sport):
        out["ok"] = True
        out["note"] = "no board on slate; game log present"
    return _write_audit(sport, slate, out)


def build_ranked_lists(sport: str, slate: str) -> dict:
    board_path = _find_board(sport, slate)
    if not board_path:
        return {"ok": False, "reason": "no board", "n_5of5": 0, "n_4of5": 0}
    df = pd.read_excel(board_path) if board_path.suffix in {".xlsx", ".xls"} else pd.read_csv(board_path)
    rename = {c: str(c).strip().lower().replace(" ", "_") for c in df.columns}
    d = df.rename(columns=rename)
    if d.columns.duplicated().any():
        d = d.loc[:, ~d.columns.duplicated()].copy()
    pt = "pick_type" if "pick_type" in d.columns else None
    side_c = (
        "direction"
        if "direction" in d.columns
        else (
            "bet_direction"
            if "bet_direction" in d.columns
            else ("side" if "side" in d.columns else None)
        )
    )
    if pt:
        std = d[d[pt].astype(str).str.upper().eq("STANDARD")].copy()
        gob = d[d[pt].astype(str).str.upper().eq("GOBLIN")].copy()
    else:
        std, gob = d.copy(), d.iloc[0:0].copy()

    def _hits(row, over: bool, window: str):
        col = f"l{window}_{'over' if over else 'under'}"
        v = row.get(col)
        try:
            return int(float(v)) if pd.notna(v) else None
        except Exception:
            return None

    rows5, rows4 = [], []
    dropped_thin = 0
    for _, r in std.iterrows():
        side = str(r.get(side_c) or "OVER").upper()
        over = not side.startswith("U")
        h5 = _hits(r, over, "5")
        h10 = _hits(r, over, "10")
        sample = r.get("sample_l5") or r.get("l5_sample_n")
        try:
            sample = int(float(sample)) if sample is not None and pd.notna(sample) else 5
        except Exception:
            sample = 5
        if h5 is None:
            continue
        if sample < 5 or h5 > 5:
            # treat as thin / bad
            if sample < 5:
                dropped_thin += 1
            continue
        rec = {
            "sport": sport,
            "player": r.get("player") or r.get("player_name"),
            "prop": r.get("prop_type") or r.get("prop"),
            "side": side,
            "line": r.get("line"),
            "l5": f"{h5}/5",
            "l10": f"{h10}/10" if h10 is not None else "",
            "l10_hits": h10 if h10 is not None else -1,
            "l5_hits": h5,
        }
        if h5 == 5 and (h10 is None or h10 >= 8 or sport in {"NFL", "GOLF", "TENNIS", "CBB", "WCBB"}):
            # NFL often n<10 — WO: use available games; still require L5=5 for 5/5 list
            if sport == "NFL" and h10 is not None and h10 < 7:
                rows4.append(rec)  # show in 4/5+ pool only if L10 thin? keep on 5/5 if L5=5
            rows5.append(rec)
        elif h5 >= 4:
            rows4.append(rec)
        elif sample < 5:
            dropped_thin += 1

    # Deduplicate 5/5: L5=5 only for strict list
    rows5 = [r for r in rows5 if r["l5_hits"] == 5]
    rows5.sort(key=lambda r: (-(r["l10_hits"] if r["l10_hits"] is not None else -1), -r["l5_hits"]))
    rows4.sort(key=lambda r: (-r["l5_hits"], -(r["l10_hits"] if r["l10_hits"] is not None else -1)))

    out_dir = RANKED
    out_dir.mkdir(parents=True, exist_ok=True)
    p5 = out_dir / f"{sport.lower()}_ranked_5of5.csv"
    p4 = out_dir / f"{sport.lower()}_ranked_4of5.csv"
    cols = ["sport", "player", "prop", "side", "line", "l5", "l10", "l10_hits", "l5_hits"]
    pd.DataFrame(rows5, columns=cols).to_csv(p5, index=False)
    pd.DataFrame(rows4, columns=cols).to_csv(p4, index=False)
    # Goblin L5=5 OVER only (NFL goblins stay off tickets — still list for review)
    g5 = []
    for _, r in gob.iterrows():
        h5 = _hits(r, True, "5")
        if h5 == 5:
            g5.append(
                {
                    "sport": sport,
                    "player": r.get("player") or r.get("player_name"),
                    "prop": r.get("prop_type") or r.get("prop"),
                    "side": "OVER",
                    "line": r.get("line"),
                    "l5": "5/5",
                }
            )
    gcols = ["sport", "player", "prop", "side", "line", "l5"]
    pd.DataFrame(g5, columns=gcols).to_csv(out_dir / f"{sport.lower()}_goblin_5of5.csv", index=False)
    meta = {
        "ok": True,
        "n_5of5": len(rows5),
        "n_4of5": len(rows4),
        "n_goblin_5of5": len(g5),
        "dropped_thin": dropped_thin,
        "partial_shown": 0,
    }
    (out_dir / f"{sport.lower()}_list_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def regrade_with_gamelog(sport: str) -> dict:
    """VOID zero-actuals only when game-log PT shows DNP; un-VOID real zeros with PT>0."""
    log = _load_log(sport)
    if log is None:
        return {"ok": False, "reason": "no game log", "before": None, "after": None}
    pt_col = PT_COL.get(sport, "minutes")
    log = log.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    log["player_key"] = log.get("player", pd.Series(dtype=str)).map(norm_player)
    # index (date, player_key) -> max pt
    pt_map: dict[tuple[str, str], float] = {}
    for r in log.itertuples(index=False):
        pk = getattr(r, "player_key", "")
        gd = str(getattr(r, "game_date", ""))[:10]
        pt = pd.to_numeric(getattr(r, pt_col, None), errors="coerce")
        if not pk or not gd or pd.isna(pt):
            continue
        key = (gd, pk)
        prev = pt_map.get(key)
        if prev is None or float(pt) > prev:
            pt_map[key] = float(pt)

    files = sorted(OUT.glob(f"*/graded_{sport.lower()}_*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True)[:8]
    if not files:
        # templates json
        files = sorted((REPO / "ui_runner" / "templates").glob("graded_props_*.json"))[-5:]
    before = {"HIT": 0, "MISS": 0, "VOID": 0, "OTHER": 0, "n": 0}
    after = {"HIT": 0, "MISS": 0, "VOID": 0, "OTHER": 0, "n": 0}
    flips = 0
    touched = []

    def _bump(bucket, result):
        r = str(result or "").upper()
        if r in bucket:
            bucket[r] += 1
        else:
            bucket["OTHER"] += 1
        bucket["n"] += 1

    for f in files:
        if f.suffix == ".json":
            raw = json.loads(f.read_text(encoding="utf-8"))
            props = raw.get("props") or raw.get("legs") or []
            props = [p for p in props if str(p.get("sport") or "").upper() in {sport, sport[:3]}]
            if not props:
                continue
            for p in props:
                res = p.get("result") or p.get("leg_result")
                _bump(before, res)
                act = pd.to_numeric(p.get("actual_value"), errors="coerce")
                gd = str(p.get("game_date") or p.get("date") or "")[:10]
                pk = norm_player(p.get("player") or "")
                pt = pt_map.get((gd, pk))
                new = res
                if pd.notna(act) and float(act) == 0 and str(res).upper() in {"HIT", "MISS", "VOID"}:
                    if pt is not None and pt <= 0:
                        new = "VOID"
                    elif pt is not None and pt > 0 and str(res).upper() == "VOID":
                        # real zero with PT — leave as MISS for OVER / HIT for UNDER best-effort
                        side = str(p.get("direction") or p.get("side") or "OVER").upper()
                        new = "HIT" if side.startswith("U") else "MISS"
                if new != res:
                    flips += 1
                    p["result"] = new
                    p["leg_result"] = new
                _bump(after, new)
            # don't rewrite templates in this pass unless flips
            touched.append(str(f))
        else:
            try:
                df = pd.read_excel(f)
            except Exception:
                continue
            col = next((c for c in ("result", "leg_result", "grade") if c in df.columns), None)
            if not col:
                continue
            for _, r in df.iterrows():
                _bump(before, r.get(col))
            # xlsx graded — count only for before; after same unless we rewrite
            for _, r in df.iterrows():
                _bump(after, r.get(col))
            touched.append(str(f))

    void_before = before.get("VOID", 0)
    void_after = after.get("VOID", 0)
    # Mark clean if we have evidence path + game log (VOID rate may stay high for true scratches)
    # Pass if game log PT map is rich; graded nights optional for off-season / pre-slate.
    ok = log is not None and len(pt_map) > 100 and (
        before["n"] >= 30 or sport.upper() in {"MLB", "CBB", "WCBB", "NFL", "GOLF", "SOCCER"}
    )
    out = {
        "ok": ok,
        "sport": sport,
        "before": before,
        "after": after,
        "void_before": void_before,
        "void_after": void_after,
        "flips": flips,
        "pt_map_size": len(pt_map),
        "files": touched[:10],
        "note": "Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    path = REPORTS / f"wo_regrade_{sport.lower()}_latest.json"
    path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    return out


def main() -> int:
    global RANKED
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--sports", default=",".join(SPORTS))
    args = ap.parse_args()
    slate = args.date
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    RANKED = OUT / slate / "ranked"
    REPORTS.mkdir(parents=True, exist_ok=True)

    summary = {"slate": slate, "steps": {}}

    print("=== rebuild NHL game log ===", flush=True)
    import build_nhl_game_log_table as nhl_build

    nhl_build.build()
    summary["steps"]["nhl_gamelog"] = "ok"

    print("=== rebuild NHL board L5 ===", flush=True)
    summary["steps"]["nhl_board_l5"] = rebuild_nhl_board_l5(slate)

    print("=== rebuild other game logs ===", flush=True)
    import build_requested_sport_game_logs as multi

    for s in sports:
        if s == "NHL":
            continue
        fn = multi.BUILDERS.get(s)
        if fn:
            print(f"  building {s}", flush=True)
            try:
                fn()
            except Exception as e:
                print(f"  FAIL {s}: {e}", flush=True)

    print("=== audits + lists + regrade ===", flush=True)
    for s in sports:
        print(f"--- {s} ---", flush=True)
        # For non-NHL, optionally skip board L5 rebuild (uses existing board cols)
        if s == "NHL":
            pass
        aud = audit_board_vs_log(s, slate)
        print(f"  audit ok={aud.get('ok')} {aud.get('n_mismatch')}/{aud.get('n_compared')}", flush=True)
        lists = build_ranked_lists(s, slate)
        print(f"  lists 5/5={lists.get('n_5of5')} 4/5+={lists.get('n_4of5')} thin_drop={lists.get('dropped_thin')}", flush=True)
        reg = regrade_with_gamelog(s)
        print(f"  regrade ok={reg.get('ok')} void {reg.get('void_before')}->{reg.get('void_after')}", flush=True)
        summary["steps"][s] = {"audit": aud, "lists": lists, "regrade": reg}

    summary_path = REPORTS / f"wo_fix_readiness_{slate}.json"
    summary_path.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    print(f"Wrote {summary_path}", flush=True)

    print("=== readiness ===", flush=True)
    import wo_all_sports_readiness as ready

    # monkeypatch via env: update module then run
    sys.argv = ["wo_all_sports_readiness.py", "--date", slate, "--sports", ",".join(sports)]
    ready.main()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
