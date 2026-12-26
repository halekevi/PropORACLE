#!/usr/bin/env python3
"""Append recent ESPN ATP/WTA scoreboard matches onto tennis_player_games.parquet.

Fixes freshness when Sackmann dump lags. Does not overwrite older Sackmann rows.

  py -3.14 scripts/wo_append_tennis_espn_to_gamelog.py --through 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))
sys.path.insert(0, str(REPO / "Sports" / "Tennis" / "scripts"))

from tennis_shared import iter_scoreboard_matches  # noqa: E402
from utils.game_log_windows import (  # noqa: E402
    add_card_l5_l10,
    add_rest_b2b,
    l5_lookahead_check,
    norm_player,
)

LOG = REPO / "data" / "game_logs" / "tennis_player_games.parquet"
META = REPO / "data" / "game_logs" / "tennis_player_games_meta.json"
CHK = REPO / "data" / "game_logs" / "tennis_gamelog_checks.json"


def _parse_score_games(score: str, *, winner: bool) -> tuple[float | None, float | None]:
    s = str(score or "").strip()
    if not s:
        return None, None
    upper = s.upper()
    if any(x in upper for x in ("RET", "W/O", "WO", "DEF", "WALKOVER")):
        return None, None
    won = lost = 0
    for tok in s.replace(",", " ").split():
        tok = tok.strip()
        if "(" in tok:
            tok = tok.split("(", 1)[0]
        if "-" not in tok:
            continue
        a_s, b_s = tok.split("-", 1)
        try:
            a, b = int(a_s), int(b_s)
        except ValueError:
            continue
        if winner:
            won += a
            lost += b
        else:
            won += b
            lost += a
    total = won + lost
    if total <= 0:
        return None, None
    return float(won), float(total)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--through", default=date.today().isoformat())
    ap.add_argument("--from-date", default="", help="default = day after log max")
    args = ap.parse_args()
    through = date.fromisoformat(str(args.through)[:10])

    if not LOG.exists():
        raise SystemExit(f"missing {LOG}")
    base = pd.read_parquet(LOG)
    base["game_date"] = base["game_date"].astype(str).str[:10]
    mx = date.fromisoformat(str(base["game_date"].max())[:10])
    start = date.fromisoformat(args.from_date) if args.from_date else mx + timedelta(days=1)
    if start > through:
        print(f"log already through {mx}; nothing to append")
        return 0

    rows = []
    d = start
    while d <= through:
        ymd = d.isoformat()
        for tour in ("ATP", "WTA"):
            try:
                matches = list(iter_scoreboard_matches(tour, ymd))
            except Exception as e:
                print(f"  skip {tour} {ymd}: {e}", flush=True)
                continue
            for m in matches:
                pl = str(m.get("player") or "").strip()
                if not pl:
                    continue
                score = str(m.get("score") or m.get("match_score") or "")
                voidish = any(x in score.upper() for x in ("RET", "W/O", "WO", "DEF", "WALKOVER"))
                # ESPN match dict may already have games_won / match_total_games
                gw = m.get("games_won")
                mt = m.get("match_total_games")
                role = str(m.get("result_role") or m.get("winner_loser") or "")
                if gw is None or mt is None:
                    # infer winner from result_role if present
                    is_w = role.lower().startswith("w")
                    gw2, mt2 = _parse_score_games(score, winner=is_w)
                    if gw is None:
                        gw = gw2
                    if mt is None:
                        mt = mt2
                try:
                    gw_f = float(gw) if gw is not None and gw == gw else None
                except (TypeError, ValueError):
                    gw_f = None
                try:
                    mt_f = float(mt) if mt is not None and mt == mt else None
                except (TypeError, ValueError):
                    mt_f = None
                ac = m.get("aces")
                dfault = m.get("double_faults")
                rows.append(
                    {
                        "game_date": str(m.get("match_date_utc") or m.get("slate_date_et") or ymd)[:10],
                        "event_id": str(m.get("competition_id") or m.get("event_id") or f"espn|{tour}|{ymd}|{pl}"),
                        "player": pl,
                        "player_key": norm_player(pl),
                        "opponent": str(m.get("opponent") or ""),
                        "team": "",
                        "home_team": "",
                        "away_team": "",
                        "home_away": "",
                        "tour": tour,
                        "surface": m.get("surface"),
                        "best_of": m.get("best_of"),
                        "result_role": role or "",
                        "aces": pd.to_numeric(ac, errors="coerce"),
                        "double_faults": pd.to_numeric(dfault, errors="coerce"),
                        "service_games": pd.NA,
                        "games_won": gw_f,
                        "match_total_games": mt_f,
                        "matches": 0.0 if voidish else 1.0,
                        "void_match": int(voidish),
                        "phase": "REGULAR",
                        "score": score,
                        "source": "espn_scoreboard",
                    }
                )
        print(f"  {ymd}: cumulative_rows={len(rows)}", flush=True)
        d += timedelta(days=1)

    if not rows:
        print("no ESPN rows fetched")
        return 0

    add = pd.DataFrame(rows)
    # prefer slate ET date when available length-10
    add["game_date"] = add["game_date"].astype(str).str[:10]
    # drop bad dates
    add = add[add["game_date"].str.len() >= 10].copy()

    # merge: keep base, append new event_id+player_key not already present
    base_keys = set(
        zip(base.get("event_id", pd.Series(dtype=str)).astype(str), base["player_key"].astype(str))
    )
    add["_k"] = list(zip(add["event_id"].astype(str), add["player_key"].astype(str)))
    add = add[~add["_k"].isin(base_keys)].drop(columns=["_k"])
    add = add.drop_duplicates(["event_id", "player_key"], keep="first")
    print(f"appending {len(add)} new rows onto {len(base)}", flush=True)
    merged = pd.concat([base, add], ignore_index=True, sort=False)

    # recompute windows
    stats = (
        "aces",
        "double_faults",
        "service_games",
        "games_won",
        "match_total_games",
        "matches",
    )
    for c in stats:
        if c not in merged.columns:
            merged[c] = pd.NA
    # drop old window cols then rebuild
    drop_cols = [c for c in merged.columns if c.startswith("l5_") or c.startswith("l10_") or c in {"rest_days", "back_to_back", "is_dnp", "in_card_window", "dnp_last10"}]
    merged = merged.drop(columns=drop_cols, errors="ignore")
    merged = add_rest_b2b(merged)
    merged = add_card_l5_l10(merged, pt_col="matches", stat_cols=stats)

    merged.to_parquet(LOG, index=False)
    merged.to_csv(LOG.with_suffix(".csv"), index=False)
    meta = {
        "sport": "TENNIS",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "n_rows": int(len(merged)),
        "date_min": str(merged["game_date"].min()),
        "date_max": str(merged["game_date"].max()),
        "espn_appended": int(len(add)),
        "note": "Sackmann base + ESPN scoreboard append for freshness",
    }
    META.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    chk = {"lookahead": l5_lookahead_check(merged, probe_col="aces", pt_col="matches"), "ok": True}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    CHK.write_text(json.dumps(chk, indent=2) + "\n", encoding="utf-8")
    print(f"OK tennis log {meta['date_min']} → {meta['date_max']} n={meta['n_rows']} appended={meta['espn_appended']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
