#!/usr/bin/env python3
"""Freeze a pre-tip board (ALL faces) into data/ledger/pre_tip/.

Matches the existing freeze parquet schema used by NBA/NFL freezes.
Keeps every row whose fetched_at is strictly before tip (or tip unknown
treated as keep when --allow-missing-tip).

  py -3.14 scripts/freeze_pre_tip_board.py --sport CFB --date 2026-10-31 \\
      --source outputs/2026-10-31/cfb/step5b_cfb.csv
  py -3.14 scripts/freeze_pre_tip_board.py --sport NFL --date 2026-10-29 \\
      --source outputs/2026-10-29/nfl/step8_nfl_direction_clean_2026-10-29_ALL.parquet
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
PRE_TIP_ROOT = REPO / "data" / "ledger" / "pre_tip"

KEEP_COLS = [
    "sport",
    "slate_date",
    "player",
    "team",
    "opp_team",
    "prop",
    "prop_type",
    "line",
    "direction",
    "pick_type",
    "l5_over",
    "l5_under",
    "l5_dir",
    "l5_v1",
    "l5_v2",
    "l5_v3",
    "l5_v4",
    "l5_v5",
    "l5_d1",
    "l5_d2",
    "l5_d3",
    "l5_d4",
    "l5_d5",
    "window_mix",
    "cushion",
    "cover",
    # Pre-tip market context — freeze at scrape time; never backfill after tip.
    "spread",
    "game_total",
    "open_line",
    "line_movement",
    # Team / matchup ranks frozen with the board (1 = best).
    "own_off_rank_nat",
    "own_off_rank_conf",
    "opp_def_rank_nat",
    "opp_def_rank_conf",
    "pts_off_rank_nat",
    "pts_off_rank_conf",
    "pts_def_rank_nat",
    "pts_def_rank_conf",
    "player_team_rank",
    "player_conf_rank",
    "player_nat_rank",
    "matchup_support",
    "matchup_both",
    "own_off_ypg",
    "opp_def_ypg_allowed",
    "nat_avg_off_ypg",
    "nat_avg_def_ypg_allowed",
    "own_off_ypg_vs_nat",
    "opp_def_ypg_vs_nat",
    "rank_as_of",
    "rank_games",
    "rank_nat_size",
    "conference_size",
    "rank_note",
    "l5_avg",
    "l10_avg",
    "season_avg",
    "gap_l5",
    "gap_l10",
    "gap_season",
    "line_vs_mean",
    "line_vs_median",
    "fetched_at",
    "tip_utc",
    "game_date",
    "pp_projection_id",
    "projection_id",
    "frozen_at",
    "source_path",
    "pre_tip",
    "content_sha256",
]


def _blank(v: Any) -> bool:
    if v is None:
        return True
    if isinstance(v, float) and math.isnan(v):
        return True
    return str(v).strip().lower() in {"", "nan", "none", "nat"}


def _col(df: pd.DataFrame, *names: str) -> str | None:
    lower = {str(c).strip().lower(): c for c in df.columns}
    for n in names:
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def _parse_ts(v: Any) -> datetime | None:
    if _blank(v):
        return None
    try:
        ts = pd.to_datetime(v, utc=True, errors="coerce")
        if pd.isna(ts):
            return None
        dt = ts.to_pydatetime()
        if dt.year < 2000:
            return None
        return dt
    except Exception:
        return None


def _f(v: Any) -> float | None:
    try:
        x = float(v)
        if math.isnan(x):
            return None
        return x
    except (TypeError, ValueError):
        return None


def _load(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    if path.suffix.lower() in {".xlsx", ".xls"}:
        return pd.read_excel(path)
    return pd.read_csv(path, low_memory=False)


def _l5_vals(row: pd.Series) -> list[float | None]:
    out: list[float | None] = []
    for i in range(1, 6):
        v = None
        for name in (f"stat_g{i}", f"Stat G{i}", f"l5_v{i}", f"G{i}"):
            if name in row.index and not _blank(row.get(name)):
                v = _f(row.get(name))
                break
        out.append(v)
    return out


def freeze_frame(
    df: pd.DataFrame,
    *,
    sport: str,
    slate_date: str,
    source_path: Path,
    allow_missing_tip: bool = True,
) -> pd.DataFrame:
    sport_u = sport.strip().upper()
    player_c = _col(df, "player", "Player", "player_name")
    prop_c = _col(df, "prop_type", "Prop", "prop", "stat_type")
    line_c = _col(df, "line", "Line", "line_score")
    pick_c = _col(df, "pick_type", "Pick Type", "odds_type")
    side_c = _col(df, "final_bet_direction", "Direction", "direction", "bet_direction", "side")
    tip_c = _col(df, "start_time", "Game Time", "game_time", "tip_utc")
    fetch_c = _col(df, "fetched_at", "pp_updated_at")
    team_c = _col(df, "team_abbr", "team", "Team")
    opp_c = _col(df, "opp_team_abbr", "opp_team", "Opp", "pp_opp_team")
    l5o_c = _col(df, "l5_over", "L5 Over", "last5_over")
    l5u_c = _col(df, "l5_under", "L5 Under", "last5_under")
    pid_c = _col(df, "pp_projection_id", "projection_id")
    spread_c = _col(df, "spread", "Spread", "game_spread")
    total_c = _col(df, "game_total", "Game Total", "total")
    open_c = _col(df, "open_line", "Open Line")
    move_c = _col(df, "line_movement", "Line Movement")
    frozen_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    rows: list[dict[str, Any]] = []
    for _, r in df.iterrows():
        tip_raw = r.get(tip_c) if tip_c else None
        tip_dt = _parse_ts(tip_raw)
        fetch_raw = r.get(fetch_c) if fetch_c else None
        fetch_dt = _parse_ts(fetch_raw)
        if tip_dt is None and not allow_missing_tip:
            continue
        if tip_dt is not None and fetch_dt is not None and not (fetch_dt < tip_dt):
            continue  # post-tip / live — drop
        pre_tip = True if tip_dt is None else (fetch_dt is None or fetch_dt < tip_dt)

        player = str(r.get(player_c) or "").strip() if player_c else ""
        prop = str(r.get(prop_c) or "").strip() if prop_c else ""
        if not player or not prop:
            continue
        line = _f(r.get(line_c)) if line_c else None
        if line is None:
            continue
        pick = str(r.get(pick_c) or "").strip() if pick_c else ""
        side = str(r.get(side_c) or "").strip().upper() if side_c else ""
        if side in {"O", "MORE"}:
            side = "OVER"
        if side in {"U", "LESS"}:
            side = "UNDER"
        if not side:
            side = "OVER" if pick.lower() in {"goblin", "demon"} else ""

        l5o = _f(r.get(l5o_c)) if l5o_c else None
        l5u = _f(r.get(l5u_c)) if l5u_c else None
        l5_dir = l5o if side == "OVER" else l5u if side == "UNDER" else None
        vals = _l5_vals(r)
        finite = [v for v in vals if v is not None]
        avg = sum(finite) / len(finite) if len(finite) >= 5 else None
        cushion = None
        if avg is not None and side == "OVER":
            cushion = avg - line
        elif avg is not None and side == "UNDER":
            cushion = line - avg

        tip_utc = tip_dt.isoformat() if tip_dt else ""
        game_date = tip_utc[:10] if tip_utc else slate_date

        def _rank_cell(name: str) -> Any:
            c = _col(df, name)
            if not c:
                return None
            v = r.get(c)
            return None if _blank(v) else v

        rows.append(
            {
                "sport": sport_u,
                "slate_date": slate_date,
                "player": player,
                "team": str(r.get(team_c) or "") if team_c else "",
                "opp_team": str(r.get(opp_c) or "") if opp_c else "",
                "prop": prop,
                "prop_type": prop,
                "line": line,
                "direction": side,
                "pick_type": pick,
                "l5_over": l5o,
                "l5_under": l5u,
                "l5_dir": l5_dir,
                "l5_v1": vals[0],
                "l5_v2": vals[1],
                "l5_v3": vals[2],
                "l5_v4": vals[3],
                "l5_v5": vals[4],
                "l5_d1": "",
                "l5_d2": "",
                "l5_d3": "",
                "l5_d4": "",
                "l5_d5": "",
                "window_mix": str(r.get("season_l5_flag") or r.get("l5_source_counts") or ""),
                "cushion": cushion,
                "cover": cushion,
                "spread": _f(r.get(spread_c)) if spread_c else None,
                "game_total": _f(r.get(total_c)) if total_c else None,
                "open_line": _f(r.get(open_c)) if open_c else None,
                "line_movement": _f(r.get(move_c)) if move_c else None,
                "own_off_rank_nat": _rank_cell("own_off_rank_nat"),
                "own_off_rank_conf": _rank_cell("own_off_rank_conf"),
                "opp_def_rank_nat": _rank_cell("opp_def_rank_nat"),
                "opp_def_rank_conf": _rank_cell("opp_def_rank_conf"),
                "pts_off_rank_nat": _rank_cell("pts_off_rank_nat"),
                "pts_off_rank_conf": _rank_cell("pts_off_rank_conf"),
                "pts_def_rank_nat": _rank_cell("pts_def_rank_nat"),
                "pts_def_rank_conf": _rank_cell("pts_def_rank_conf"),
                "player_team_rank": _rank_cell("player_team_rank"),
                "player_conf_rank": _rank_cell("player_conf_rank"),
                "player_nat_rank": _rank_cell("player_nat_rank"),
                "matchup_support": _rank_cell("matchup_support"),
                "matchup_both": _rank_cell("matchup_both"),
                "own_off_ypg": _f(r.get(_col(df, "own_off_ypg") or "")) if _col(df, "own_off_ypg") else None,
                "opp_def_ypg_allowed": _f(r.get(_col(df, "opp_def_ypg_allowed") or ""))
                if _col(df, "opp_def_ypg_allowed")
                else None,
                "nat_avg_off_ypg": _f(r.get(_col(df, "nat_avg_off_ypg") or ""))
                if _col(df, "nat_avg_off_ypg")
                else None,
                "nat_avg_def_ypg_allowed": _f(r.get(_col(df, "nat_avg_def_ypg_allowed") or ""))
                if _col(df, "nat_avg_def_ypg_allowed")
                else None,
                "own_off_ypg_vs_nat": _f(r.get(_col(df, "own_off_ypg_vs_nat") or ""))
                if _col(df, "own_off_ypg_vs_nat")
                else None,
                "opp_def_ypg_vs_nat": _f(r.get(_col(df, "opp_def_ypg_vs_nat") or ""))
                if _col(df, "opp_def_ypg_vs_nat")
                else None,
                "rank_as_of": _rank_cell("rank_as_of"),
                "rank_games": _rank_cell("rank_games"),
                "rank_nat_size": _rank_cell("rank_nat_size"),
                "conference_size": _rank_cell("conference_size"),
                "rank_note": _rank_cell("rank_note"),
                "l5_avg": _f(r.get(_col(df, "l5_avg") or "")) if _col(df, "l5_avg") else None,
                "l10_avg": _f(r.get(_col(df, "l10_avg") or "")) if _col(df, "l10_avg") else None,
                "season_avg": _f(r.get(_col(df, "season_avg") or "")) if _col(df, "season_avg") else None,
                "gap_l5": _f(r.get(_col(df, "gap_l5") or "")) if _col(df, "gap_l5") else None,
                "gap_l10": _f(r.get(_col(df, "gap_l10") or "")) if _col(df, "gap_l10") else None,
                "gap_season": _f(r.get(_col(df, "gap_season") or "")) if _col(df, "gap_season") else None,
                "line_vs_mean": _f(r.get(_col(df, "line_vs_mean") or "")) if _col(df, "line_vs_mean") else None,
                "line_vs_median": _f(r.get(_col(df, "line_vs_median") or "")) if _col(df, "line_vs_median") else None,
                "fetched_at": str(fetch_raw) if not _blank(fetch_raw) else "",
                "tip_utc": tip_utc,
                "game_date": game_date,
                "pp_projection_id": str(r.get(pid_c) or "") if pid_c else "",
                "projection_id": str(r.get(pid_c) or "") if pid_c else "",
                "frozen_at": frozen_at,
                "source_path": str(source_path),
                "pre_tip": bool(pre_tip),
            }
        )

    out = pd.DataFrame(rows)
    if out.empty:
        return out
    # content hash excludes frozen_at / content_sha256
    hashable = out.drop(columns=[c for c in ("frozen_at", "content_sha256") if c in out.columns])
    payload = hashable.to_csv(index=False).encode("utf-8")
    sha = hashlib.sha256(payload).hexdigest()
    out["content_sha256"] = sha
    for c in KEEP_COLS:
        if c not in out.columns:
            out[c] = None
    return out[KEEP_COLS]


def write_freeze(df: pd.DataFrame, sport: str, slate_date: str) -> dict[str, Any]:
    if df.empty:
        raise SystemExit(f"no rows to freeze for {sport} {slate_date}")
    sha = str(df["content_sha256"].iloc[0])
    short = sha[:16]
    base = PRE_TIP_ROOT / f"slate_date={slate_date}" / f"sport={sport.upper()}"
    base.mkdir(parents=True, exist_ok=True)
    path = base / f"sha={short}.parquet"
    sidecar = base / f"sha={short}.sha256"
    df.to_parquet(path, index=False)
    sidecar.write_text(sha + "\n", encoding="utf-8")

    man = base / "manifest.jsonl"
    n_l5 = int((pd.to_numeric(df["l5_dir"], errors="coerce") == 5).sum())
    n_five = int(
        df[["l5_v1", "l5_v2", "l5_v3", "l5_v4", "l5_v5"]].notna().all(axis=1).sum()
    )
    rec = {
        "frozen_at": str(df["frozen_at"].iloc[0]),
        "sha256": sha,
        "path": path.name,
        "n_pre_tip": int(len(df)),
        "n_in": int(len(df)),
        "n_dropped": 0,
        "source_path": str(df["source_path"].iloc[0]),
        "l5eq5": n_l5,
        "n_with_five_values": n_five,
        "all_faces": True,
    }
    with man.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\n")

    cur_path = base / "current.json"
    prior_sha = None
    if cur_path.is_file():
        try:
            prior_sha = json.loads(cur_path.read_text(encoding="utf-8")).get("sha256")
        except Exception:
            prior_sha = None
    if prior_sha and prior_sha != sha:
        with man.open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "event": "supersedes",
                        "sha256": sha,
                        "supersedes": str(prior_sha)[:16],
                        "reason": "board_refresh_all_faces",
                        "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    }
                )
                + "\n"
            )
        cur = {
            "sha256": sha,
            "supersedes": str(prior_sha)[:16],
            "reason": "board_refresh_all_faces",
        }
    else:
        cur = {"sha256": sha, "supersedes": None, "reason": "initial_all_faces"}
    cur_path.write_text(json.dumps(cur, indent=2) + "\n", encoding="utf-8")
    return {"path": str(path), "sha256": sha, **rec, "current": cur}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", required=True, help="Slate folder date YYYY-MM-DD")
    ap.add_argument("--source", required=True, help="Board CSV/parquet/xlsx")
    ap.add_argument(
        "--tip-date",
        default="",
        help="Optional filter: keep only tips starting with this YYYY-MM-DD",
    )
    ap.add_argument("--allow-missing-tip", action="store_true", default=True)
    args = ap.parse_args()
    src = Path(args.source)
    if not src.is_file():
        raise SystemExit(f"missing source {src}")
    raw = _load(src)
    tip_c = _col(raw, "start_time", "Game Time", "game_time", "tip_utc")
    if args.tip_date and tip_c:
        raw = raw[raw[tip_c].astype(str).str.startswith(args.tip_date)].copy()
    frozen = freeze_frame(
        raw,
        sport=args.sport,
        slate_date=args.date,
        source_path=src.resolve(),
        allow_missing_tip=args.allow_missing_tip,
    )
    meta = write_freeze(frozen, args.sport, args.date)
    print(json.dumps(meta, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
