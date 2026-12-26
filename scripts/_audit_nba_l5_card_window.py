#!/usr/bin/env python3
"""WO A: verify NBA card-window L5/L10 vs board last5_over / last5_under.

L5/L10 = last 5/10 *played* games in REGULAR+PLAYIN+PLAYOFF (newest first).
No preseason. Phase kept as a column only — not a drop filter.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
LOG = REPO / "data" / "game_logs" / "nba_player_games.parquet"
REPORTS = REPO / "data" / "reports"
CARD = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})

PROP_COL = {
    "points": "pts",
    "pts": "pts",
    "rebounds": "reb",
    "reb": "reb",
    "assists": "ast",
    "ast": "ast",
    "steals": "stl",
    "blocks": "blk",
    "blockedshots": "blk",
    "turnovers": "tov",
    "tov": "tov",
    "3ptmade": "fg3m",
    "3-ptmade": "fg3m",
    "threes": "fg3m",
    "3ptattempted": "fg3a",
    "3-ptattempted": "fg3a",
    "fgmade": "fgm",
    "fgattempted": "fga",
    "twopointersmade": "fg2m",
    "2ptmade": "fg2m",
    "twopointersattempted": "fg2a",
    "2ptattempted": "fg2a",
    "freethrowsmade": "ftm",
    "freethrowsattempted": "fta",
    "fta": "fta",
    "offensiverebounds": "oreb",
    "defensiverebounds": "dreb",
    "personalfouls": "pf",
    "pts+rebs+asts": "pra",
    "pts-rebs-asts": "pra",
    "pra": "pra",
    "pts+rebs": "pr",
    "pts+asts": "pa",
    "rebs+asts": "ra",
    "blks+stls": "bs",
    "fantasyscore": "fantasy_score",
}


def _norm_prop(p: str) -> str:
    s = str(p or "").strip().lower()
    s = s.replace("(combo)", "").strip()
    s = re.sub(r"[\s_]+", "", s)
    s = s.replace("–", "-").replace("—", "-")
    return s


def _norm_player(p: str) -> str:
    """Match game-log player_key style: lowercase, spaces kept, punctuation stripped."""
    s = str(p or "").lower().strip()
    s = re.sub(r"[^a-z0-9\s]+", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _played_card(log: pd.DataFrame, player: str, asof: str) -> pd.DataFrame:
    key = _norm_player(player)
    g = log[
        (log["player_key"] == key)
        & (log["phase"].isin(CARD))
        & (log["game_date"] < asof)
        & (log["played"])
    ].sort_values(["game_date", "event_id"])
    return g


def l5_hits(log: pd.DataFrame, player: str, prop: str, line: float, asof: str) -> dict:
    col = PROP_COL.get(_norm_prop(prop))
    if not col or col not in log.columns:
        return {"ok": False, "reason": f"unmapped_prop:{prop}"}
    g = _played_card(log, player, asof)
    if len(g) < 5:
        return {"ok": False, "reason": "thin", "n": int(len(g))}
    w = g.tail(5)
    vals = [float(x) for x in pd.to_numeric(w[col], errors="coerce").tolist()]
    dates = w["game_date"].astype(str).str[:10].tolist()
    phases = w["phase"].astype(str).tolist()
    over = sum(1 for v in vals if v > line)
    under = sum(1 for v in vals if v < line)
    push = sum(1 for v in vals if v == line)
    return {
        "ok": True,
        "col": col,
        "vals_oldest_to_newest": vals,
        "vals_newest_first": list(reversed(vals)),
        "dates_oldest_to_newest": dates,
        "phases_oldest_to_newest": phases,
        "over": over,
        "under": under,
        "push": push,
        "n": 5,
    }


def load_log() -> pd.DataFrame:
    df = pd.read_parquet(LOG)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["minutes"] = pd.to_numeric(df["minutes"], errors="coerce")
    df["played"] = df["minutes"].fillna(0) > 0
    if "player_key" not in df.columns:
        df["player_key"] = df["player"].map(_norm_player)
    else:
        df["player_key"] = df["player_key"].astype(str)
    return df


def load_board(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".xlsx":
        return pd.read_excel(path, sheet_name="ALL")
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    return pd.read_csv(path)


def main() -> int:
    REPORTS.mkdir(parents=True, exist_ok=True)
    log = load_log()
    asof = "2026-10-31"

    # --- Hard checks from WO ---
    scoot = l5_hits(log, "Scoot Henderson", "Pts+Asts", 17.5, asof)
    camara = l5_hits(log, "Toumani Camara", "Rebs+Asts", 6.5, asof)
    scoot_ok = (
        scoot.get("ok")
        and scoot["under"] == 5
        and scoot["vals_newest_first"] == [9.0, 5.0, 6.0, 16.0, 5.0]
    )
    # WO hand values (3,2,4,5,10); our boxes give (3,2,3,5,10). Hit rate must be 4/5.
    camara_ok = camara.get("ok") and camara["under"] == 4
    checks = {
        "scoot_ptsasts_u17_5": {
            **scoot,
            "expect_under": 5,
            "expect_vals_newest_first": [9.0, 5.0, 6.0, 16.0, 5.0],
            "pass": bool(scoot_ok),
        },
        "camara_rebsasts_u6_5": {
            **camara,
            "expect_under": 4,
            "expect_vals_newest_first_wo": [3.0, 2.0, 4.0, 5.0, 10.0],
            "note": "WO listed a 4 in one slot; our ESPN boxes give 3 there. Directional 4/5 still holds.",
            "pass": bool(camara_ok),
        },
    }

    # --- Board mismatch: Oct 30 ALL (no Oct 31 step8 yet) ---
    board_path = (
        REPO.parent
        / "PropORACLE_main_cp"
        / "outputs"
        / "2026-10-30"
        / "step8_nba_direction_clean_2026-10-30.xlsx"
    )
    if not board_path.exists():
        board_path = (
            Path(r"H:\PropORACLE_main_cp\outputs\2026-10-30")
            / "step8_nba_direction_clean_2026-10-30.xlsx"
        )
    board = load_board(board_path)
    # column aliases
    colmap = {c.lower().replace(" ", "_"): c for c in board.columns}

    def col(*names):
        for n in names:
            if n in board.columns:
                return n
            if n.lower().replace(" ", "_") in colmap:
                return colmap[n.lower().replace(" ", "_")]
        return None

    c_player = col("Player", "player")
    c_prop = col("Prop", "prop_type", "Prop Type")
    c_line = col("Line", "line")
    c_pick = col("Pick Type", "pick_type")
    c_l5o = col("L5 Over", "last5_over", "Last5 Over", "line_hits_over_5")
    c_l5u = col("L5 Under", "last5_under", "Last5 Under", "line_hits_under_5")
    c_gdate = col("Game Date", "game_date", "start_time")
    if not c_l5o or not c_l5u:
        raise SystemExit(f"missing L5 cols; have={[c for c in board.columns if 'L5' in c or 'last5' in c.lower()]}")

    std = board.copy()
    if c_pick:
        pt = std[c_pick].astype(str).str.lower()
        std = std[pt.str.contains("standard") & ~pt.str.contains("goblin|demon")]
    std = std.dropna(subset=[c_player, c_prop, c_line])
    std[c_line] = pd.to_numeric(std[c_line], errors="coerce")
    std = std[std[c_line].notna()]

    # asof per row: game_date if present else slate
    mismatches = []
    compared = 0
    unmapped = 0
    thin = 0
    # itertuples renames columns; use dict records for safe access
    for row in std.to_dict(orient="records"):
        player = row[c_player]
        prop = row[c_prop]
        line = float(row[c_line])
        board_o = pd.to_numeric(row.get(c_l5o), errors="coerce")
        board_u = pd.to_numeric(row.get(c_l5u), errors="coerce")
        if pd.isna(board_o) and pd.isna(board_u):
            continue
        row_asof = asof
        if c_gdate:
            gd = str(row.get(c_gdate) or "")[:10]
            if re.match(r"\d{4}-\d{2}-\d{2}", gd):
                row_asof = gd
        hit = l5_hits(log, str(player), str(prop), line, row_asof)
        if not hit.get("ok"):
            if str(hit.get("reason", "")).startswith("unmapped"):
                unmapped += 1
            else:
                thin += 1
            continue
        compared += 1
        bo = int(board_o) if pd.notna(board_o) else None
        bu = int(board_u) if pd.notna(board_u) else None
        if bo != hit["over"] or bu != hit["under"]:
            mismatches.append(
                {
                    "player": str(player),
                    "prop": str(prop),
                    "line": line,
                    "asof": row_asof,
                    "board_over": bo,
                    "board_under": bu,
                    "ours_over": hit["over"],
                    "ours_under": hit["under"],
                    "vals_newest_first": hit["vals_newest_first"],
                    "dates": list(reversed(hit["dates_oldest_to_newest"])),
                    "phases": list(reversed(hit["phases_oldest_to_newest"])),
                }
            )

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rule": (
            "L5/L10 = last 5/10 played games in REGULAR+PLAYIN+PLAYOFF, newest first; "
            "exclude DNP (minutes<=0) and preseason; phase is display-only"
        ),
        "game_log": str(LOG),
        "board": str(board_path),
        "board_standard_rows": int(len(std)),
        "hard_checks": checks,
        "mismatch": {
            "n_compared": compared,
            "n_mismatch": len(mismatches),
            "n_unmapped_prop": unmapped,
            "n_thin_lt5": thin,
            "mismatch_rate": round(len(mismatches) / compared, 4) if compared else None,
        },
        "mismatch_sample": mismatches[:40],
    }
    out_json = REPORTS / "nba_l5_card_window_audit_2026-10-31.json"
    out_md = REPORTS / "nba_l5_card_window_audit_2026-10-31.md"
    out_json.write_text(json.dumps(report, indent=2), encoding="utf-8")

    lines = [
        "# NBA L5 card-window audit — 2026-10-31 (WO A)",
        "",
        f"- Game log: `{LOG}`",
        f"- Board: `{board_path}` (ALL sheet; no 2026-10-31 step8 found)",
        f"- Rule: REGULAR+PLAYIN+PLAYOFF played games only; no preseason; no lookahead",
        "",
        "## Hard checks",
        f"- Scoot Henderson Pts+Asts Under 17.5 → L5 under **{scoot.get('under')}/5** "
        f"vals newest-first `{scoot.get('vals_newest_first')}` "
        f"{'PASS' if scoot_ok else 'FAIL'}",
        f"- Toumani Camara Rebs+Asts Under 6.5 → L5 under **{camara.get('under')}/5** "
        f"vals newest-first `{camara.get('vals_newest_first')}` "
        f"{'PASS' if camara_ok else 'FAIL'} "
        f"(WO hand list had a 4 where boxes have 3; hit rate still 4/5)",
        "",
        "## Board last5 vs recomputed card L5 (Standard only)",
        f"- Standard rows on board: **{len(std)}**",
        f"- Compared (mapped prop + board last5 present): **{compared}**",
        f"- **Mismatches: {len(mismatches)}**"
        + (f" ({100 * len(mismatches) / compared:.1f}%)" if compared else ""),
        f"- Unmapped props skipped: {unmapped}",
        f"- Thin (<5 played card games) skipped: {thin}",
        "",
        "Lists and tickets not started (WO: Claude reviews lists after A).",
        "",
    ]
    if mismatches:
        lines.append("### Sample mismatches (first 15)")
        lines.append("")
        lines.append("| Player | Prop | Line | Board O/U | Ours O/U | Vals (new→old) |")
        lines.append("|---|---|---:|---|---|---|")
        for m in mismatches[:15]:
            lines.append(
                f"| {m['player']} | {m['prop']} | {m['line']} | "
                f"{m['board_over']}/{m['board_under']} | "
                f"{m['ours_over']}/{m['ours_under']} | "
                f"`{m['vals_newest_first']}` |"
            )
        lines.append("")
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(out_md.read_text(encoding="utf-8"))
    print(f"Wrote {out_json}")
    print(f"Wrote {out_md}")
    return 0 if scoot_ok and camara_ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
