"""One-shot NHL board vs game-log L5 mismatch audit for readiness."""
from __future__ import annotations
import json, re
from pathlib import Path
import pandas as pd
from utils.game_log_windows import norm_player

REPO = Path(r"H:\PropORACLE")
board = pd.read_excel(REPO / "outputs/2026-10-31/nhl/step8_nhl_direction_clean.xlsx")
log = pd.read_parquet(REPO / "data/game_logs/nhl_player_games.parquet")
# Standard only
pt = "pick_type" if "pick_type" in board.columns else "Pick Type"
side_c = "direction" if "direction" in board.columns else "Direction"
std = board[board[pt].astype(str).str.upper().eq("STANDARD")].copy()
std["player_key"] = std["player"].map(norm_player) if "player" in std.columns else std.get("Player", pd.Series()).map(norm_player)
# game date on board
gd_c = next((c for c in std.columns if str(c).lower() in ("game_date","gamedate","tip_date")), None)
prop_c = next((c for c in std.columns if str(c).lower() in ("prop_type","prop","stat")), None)

# Map prop -> log stat
PROP_MAP = {
    "SHOTS_ON_GOAL": "shots_on_goal",
    "SHOTS ON GOAL": "shots_on_goal",
    "GOALS": "goals",
    "ASSISTS": "assists",
    "POINTS": "points",
    "HITS": "hits",
    "BLOCKED_SHOTS": "blocked_shots",
    "BLOCKED SHOTS": "blocked_shots",
}

n_compared = n_mismatch = n_skip = 0
mismatches = []
log = log.sort_values(["player_key","game_date","event_id"])
by = {k: g for k, g in log.groupby("player_key", sort=False)}

for _, r in std.iterrows():
    pk = r.get("player_key")
    prop = str(r.get(prop_c) or "").upper().replace(" ","_")
    side = str(r.get(side_c) or "OVER").upper()
    line = pd.to_numeric(r.get("line"), errors="coerce")
    gd = str(r.get(gd_c) or "")[:10] if gd_c else ""
    # board L5
    if side.startswith("U"):
        board_h = r.get("l5_under")
    else:
        board_h = r.get("l5_over")
    try:
        board_h = int(float(board_h)) if pd.notna(board_h) else None
    except Exception:
        board_h = None
    if board_h is None or pk not in by or not gd or pd.isna(line):
        n_skip += 1
        continue
    stat = PROP_MAP.get(prop)
    if not stat or stat not in by[pk].columns:
        n_skip += 1
        continue
    g = by[pk]
    prior = g[(g["game_date"] < gd) & (pd.to_numeric(g["toi"], errors="coerce").fillna(0) > 0) & (g["phase"].isin(["REGULAR","PLAYOFF","PLAYIN"]))]
    if len(prior) < 5:
        n_skip += 1
        continue
    w5 = prior.tail(5)
    vals = pd.to_numeric(w5[stat], errors="coerce")
    if side.startswith("U"):
        hits = int((vals < float(line)).sum())
    else:
        hits = int((vals > float(line)).sum())
    n_compared += 1
    if hits != board_h:
        n_mismatch += 1
        if len(mismatches) < 20:
            mismatches.append({"player": r.get("player"), "prop": prop, "side": side, "line": float(line), "board_l5": board_h, "log_l5": hits, "gd": gd})

rate = (n_mismatch / n_compared) if n_compared else None
out = {
    "sport": "NHL",
    "n_compared": n_compared,
    "n_mismatch": n_mismatch,
    "n_skip": n_skip,
    "mismatch_rate": rate,
    "ok": rate is not None and rate < 0.01,
    "sample_mismatches": mismatches,
}
path = REPO / "data/reports/nhl_board_vs_gamelog_l5_2026-10-31.json"
path.write_text(json.dumps(out, indent=2), encoding="utf-8")
print(json.dumps(out, indent=2))
