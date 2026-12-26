#!/usr/bin/env python3
"""WO A: verify Scoot/Camara card-window L5, then board last5 mismatch count."""
from __future__ import annotations

import json
import re
import unicodedata
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
LOG = REPO / "data" / "game_logs" / "nba_player_games.parquet"
REPORT = REPO / "data" / "reports" / "nba_l5_card_window_wo_a.md"
MISMATCH_CSV = REPO / "data" / "reports" / "nba_l5_board_mismatch.csv"
CARD = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})

PROP_MAP = {
    "points": ("pts",),
    "rebounds": ("reb",),
    "assists": ("ast",),
    "steals": ("stl",),
    "blocks": ("blk",),
    "blocked shots": ("blk",),
    "turnovers": ("tov",),
    "3-pt made": ("fg3m",),
    "pts+rebs+asts": ("pts", "reb", "ast"),
    "pts+reb+ast": ("pts", "reb", "ast"),
    "pra": ("pts", "reb", "ast"),
    "pts+rebs": ("pts", "reb"),
    "pts+asts": ("pts", "ast"),
    "rebs+asts": ("reb", "ast"),
}


def norm_player(s: object) -> str:
    s = str(s or "").strip().lower()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.replace(".", "")
    for suf in (" jr", " sr", " iii", " ii", " iv"):
        if s.endswith(suf):
            s = s[: -len(suf)]
    s = re.sub(r"[^a-z0-9 ]", "", s)
    parts = [p for p in s.split() if p not in {"da", "de", "del", "la", "le", "van", "von"}]
    return " ".join(parts)


def played_card(log: pd.DataFrame, player: str, before: str) -> pd.DataFrame:
    key = norm_player(player)
    g = log[log["player_key"] == key].copy()
    g = g[g["phase"].astype(str).isin(CARD)]
    g = g[g["game_date"].astype(str).str[:10] < before]
    mins = pd.to_numeric(g["minutes"], errors="coerce")
    g = g[mins.fillna(0) > 0]
    return g.sort_values(["game_date", "event_id"])


def l5_values(g: pd.DataFrame, cols: tuple[str, ...]) -> list[float]:
    tail = g.tail(5)
    out = []
    for _, r in tail.iterrows():
        out.append(float(sum(float(r[c]) for c in cols)))
    return out


def hits(vals: list[float], line: float, side: str) -> int:
    side = side.upper()
    n = 0
    for v in vals:
        if side.startswith("U"):
            if v < line:
                n += 1
        else:
            if v > line:
                n += 1
    return n


def find_board() -> Path | None:
    cands = [
        REPO / "outputs" / "2026-10-31" / "nba_all_props_2026-10-31.csv",
        REPO / "outputs" / "2026-10-31" / "nba_l5_props_2026-10-31.csv",
        REPO / "outputs" / "2026-10-31" / "step8_nba_direction_clean_2026-10-31.xlsx",
        REPO / "Sports" / "NBA" / "step8_all_direction_clean.xlsx",
    ]
    for root in (
        REPO / "outputs" / "2026-10-31",
        REPO.parent / "PropORACLE_main_cp" / "outputs" / "2026-10-31",
    ):
        if root.is_dir():
            for p in list(root.rglob("step8_nba*.xlsx")) + list(
                root.rglob("nba_all_props*.csv")
            ):
                cands.append(p)
    for p in cands:
        if p.is_file():
            return p
    return None


def prop_cols(prop: str) -> tuple[str, ...] | None:
    key = re.sub(r"\s+", " ", str(prop or "").strip().lower().replace("(combo)", ""))
    key = key.replace("–", "-").replace("—", "-")
    if key in PROP_MAP:
        return PROP_MAP[key]
    # fuzzy
    for k, v in PROP_MAP.items():
        if k in key or key in k:
            return v
    return None


def main() -> int:
    log = pd.read_parquet(LOG)
    if "player_key" not in log.columns:
        log["player_key"] = log["player"].map(norm_player)
    log["game_date"] = log["game_date"].astype(str).str[:10]

    asof = "2026-10-31"  # slate before tonight's tips; boxes through 10-30
    lines = []

    # --- Scoot check ---
    scoot = played_card(log, "Scoot Henderson", asof)
    scoot_vals = l5_values(scoot, ("pts", "ast"))
    scoot_hits = hits(scoot_vals, 17.5, "UNDER")
    scoot_ok = scoot_vals == [9.0, 5.0, 6.0, 16.0, 5.0] or (
        len(scoot_vals) == 5 and scoot_hits == 5
    )
    # allow exact WO sequence
    scoot_exact = scoot_vals == [9.0, 5.0, 6.0, 16.0, 5.0]
    lines.append("## Hand checks (as-of 2026-10-31, boxes through prior day)")
    lines.append("")
    lines.append(
        f"**Scoot Henderson Pts+Asts Under 17.5** — L5 values={scoot_vals} "
        f"hits={scoot_hits}/5 exact_wo_seq={scoot_exact} "
        f"{'PASS' if scoot_hits == 5 else 'FAIL'}"
    )
    lines.append(
        "Games: "
        + ", ".join(
            f"{r.game_date}({r.phase})={float(r.pts)+float(r.ast):g}"
            for r in scoot.tail(5).itertuples()
        )
    )

    cam = played_card(log, "Toumani Camara", asof)
    cam_vals = l5_values(cam, ("reb", "ast"))
    cam_hits = hits(cam_vals, 6.5, "UNDER")
    cam_exact = cam_vals == [3.0, 2.0, 4.0, 5.0, 10.0]
    lines.append("")
    lines.append(
        f"**Toumani Camara Rebs+Asts Under 6.5** — L5 values={cam_vals} "
        f"hits={cam_hits}/5 exact_wo_seq={cam_exact} "
        f"{'PASS' if cam_hits == 4 else 'FAIL'}"
    )
    lines.append(
        "Games: "
        + ", ".join(
            f"{r.game_date}({r.phase})={float(r.reb)+float(r.ast):g}"
            for r in cam.tail(5).itertuples()
        )
    )
    if not cam_exact and cam_hits == 4:
        lines.append(
            "Note: WO sequence is (3,2,4,5,10). ESPN log differs on at least one "
            "box (graded verify already flags Camara 2026-10-23 reb 2 vs graded 3). "
            "Hit count still 4/5."
        )

    # --- Board mismatch ---
    board_path = find_board()
    lines.append("")
    lines.append("## Board L5 mismatch (Standard rows vs card-window recompute)")
    if board_path is None:
        lines.append("No NBA board file found — mismatch count skipped.")
        mismatch_n = None
    else:
        lines.append(f"Board: `{board_path}`")
        df = (
            pd.read_csv(board_path)
            if board_path.suffix.lower() == ".csv"
            else pd.read_excel(board_path)
        )

        def col(*names):
            lower = {str(c).strip().lower(): c for c in df.columns}
            for n in names:
                if n.lower() in lower:
                    return lower[n.lower()]
            return None

        c_player = col("Player", "player")
        c_prop = col("Prop", "prop", "prop_type", "Stat", "Market")
        c_line = col("Line", "line")
        c_side = col("Direction", "Side", "Bet", "bet_side")
        c_pt = col("Pick Type", "pick_type", "PickType", "Category")
        c_l5o = col(
            "last5_over", "L5 Over", "l5_over", "L5_over", "Last5 Over"
        )
        c_l5u = col(
            "last5_under", "L5 Under", "l5_under", "L5_under", "Last5 Under"
        )
        c_date = col("Game Date", "game_date", "Date")

        std = df.copy()
        if c_pt:
            pt = std[c_pt].astype(str).str.lower()
            std = std[
                pt.str.contains("standard")
                & ~pt.str.contains("goblin|demon")
            ]
        # nba_all_props has no Side — compare BOTH over and under L5 counts
        # against our recompute for each Standard face.
        dual = c_side is None
        rows = []
        n_cmp = 0
        n_mis = 0
        n_skip = 0
        for r in std.itertuples(index=False):
            player = getattr(r, c_player) if c_player else None
            prop = getattr(r, c_prop) if c_prop else None
            line = (
                pd.to_numeric(getattr(r, c_line), errors="coerce")
                if c_line
                else None
            )
            if not player or not prop or line != line:
                n_skip += 1
                continue
            cols = prop_cols(str(prop))
            if cols is None:
                n_skip += 1
                continue
            before = asof
            if c_date:
                gd = str(getattr(r, c_date) or "")[:10]
                if re.match(r"\d{4}-\d{2}-\d{2}", gd):
                    before = gd
            g = played_card(log, str(player), before)
            if len(g) < 5:
                n_skip += 1
                continue
            vals = l5_values(g, cols)
            checks = []
            if dual:
                checks.append(
                    (
                        "OVER",
                        hits(vals, float(line), "OVER"),
                        pd.to_numeric(getattr(r, c_l5o), errors="coerce")
                        if c_l5o
                        else None,
                    )
                )
                checks.append(
                    (
                        "UNDER",
                        hits(vals, float(line), "UNDER"),
                        pd.to_numeric(getattr(r, c_l5u), errors="coerce")
                        if c_l5u
                        else None,
                    )
                )
            else:
                side = str(getattr(r, c_side) or "").upper()
                if "UNDER" in side:
                    checks.append(
                        (
                            "UNDER",
                            hits(vals, float(line), "UNDER"),
                            pd.to_numeric(getattr(r, c_l5u), errors="coerce")
                            if c_l5u
                            else None,
                        )
                    )
                else:
                    checks.append(
                        (
                            "OVER",
                            hits(vals, float(line), "OVER"),
                            pd.to_numeric(getattr(r, c_l5o), errors="coerce")
                            if c_l5o
                            else None,
                        )
                    )
            for side, our, board in checks:
                if board != board:
                    n_skip += 1
                    continue
                n_cmp += 1
                board_i = int(board)
                if board_i != our:
                    n_mis += 1
                    rows.append(
                        {
                            "player": player,
                            "prop": prop,
                            "side": side,
                            "line": float(line),
                            "board_l5": board_i,
                            "our_l5": our,
                            "l5_values": vals,
                            "asof": before,
                        }
                    )
        mismatch_n = n_mis
        lines.append(
            f"Compared: **{n_cmp}** Standard L5 cells (mappable props)."
        )
        lines.append(
            f"Skipped (unmapped prop / thin / missing board L5): **{n_skip}**"
        )
        lines.append(f"**Mismatch count: {n_mis}**")
        if rows:
            pd.DataFrame(rows).to_csv(MISMATCH_CSV, index=False)
            lines.append(f"Mismatch detail: `{MISMATCH_CSV}`")
            lines.append("")
            lines.append(
                "| Player | Side | Prop | Line | Board L5 | Our L5 | Values |"
            )
            lines.append("|---|---|---|---:|---:|---:|---|")
            for x in rows[:25]:
                lines.append(
                    f"| {x['player']} | {x['side']} | {x['prop']} | {x['line']} | "
                    f"{x['board_l5']} | {x['our_l5']} | {x['l5_values']} |"
                )
            if len(rows) > 25:
                lines.append(
                    f"| … | | | | | | ({len(rows)-25} more in CSV) |"
                )

    import sys

    sys.path.insert(0, str(REPO / "scripts"))
    import build_nba_game_log_table as B

    la = B.l5_l10_lookahead_test(log)
    lines.insert(
        0,
        "# WO A — NBA L5/L10 card window (stop for Claude review)\n\n"
        f"Rebuilt `{LOG}` with REGULAR+PLAYIN+PLAYOFF L5/L10 (PRESEASON out). "
        f"Phase column kept. Lookahead recompute: "
        f"**{'PASS' if la.get('ok') else 'FAIL'}** "
        f"(checked={la.get('n_checked')}, value_mismatch={la.get('n_value_mismatch')}, "
        f"thin/leak={la.get('n_lookahead_or_thin_fail')}).\n",
    )
    lines.append("")
    lines.append("## Status")
    lines.append("")
    lines.append(
        "**Stopped after A.** Ranked lists (B–E) and tickets (F–H) wait for Claude sign-off."
    )

    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(REPORT.read_text(encoding="utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
