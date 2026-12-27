"""NFL snap share and target share from nflverse releases.

Reads the same nflverse-data files that nflreadpy loads. Only games played before
the slate date are used. Snap share is 0-100; target share is 0-1.
"""
from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from utils.nfl_player_names import norm_nfl_player_name

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "Sports" / "NFL" / "data" / "cache" / "nflverse"
BASE = "https://github.com/nflverse/nflverse-data/releases/download"
MAX_AGE_SEC = 6 * 3600

OFFENSE = frozenset({"QB", "RB", "HB", "FB", "WR", "TE"})
DEFENSE = frozenset({"LB", "OLB", "ILB", "MLB", "S", "SAF", "SS", "FS", "CB", "DB", "DL", "DE", "DT", "NT", "EDGE"})
RECEIVERS = frozenset({"RB", "HB", "FB", "WR", "TE"})
TEAM_ALIAS = {"JAC": "JAX", "LAR": "LA", "WSH": "WAS", "OAK": "LV", "SD": "LAC", "STL": "LA"}

COLS = ("snap_pct_L3", "snap_pct_season", "target_share_L3", "target_share_season")


def _team(v: object) -> str:
    t = str(v or "").strip().upper()
    return TEAM_ALIAS.get(t, t)


def _id(v: object) -> str:
    s = str(v if v is not None else "").strip()
    if s.endswith(".0"):
        s = s[:-2]
    return s if s.isdigit() else ""


def season_for(slate: date) -> int:
    return slate.year - 1 if slate.month <= 7 else slate.year


def _load(rel: str, cache: Path = CACHE) -> pd.DataFrame:
    path = cache / rel.replace("/", "_")
    fresh = path.is_file() and time.time() - path.stat().st_mtime < MAX_AGE_SEC
    if not fresh:
        try:
            r = requests.get(f"{BASE}/{rel}", timeout=30)
            r.raise_for_status()
            cache.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
            tmp.write_bytes(r.content)
            pd.read_parquet(tmp)
            tmp.replace(path)
        except Exception as exc:
            if not path.is_file():
                raise
            print(f"  [nflverse] refresh failed for {rel} ({exc}); using cached copy")
    return pd.read_parquet(path)


def build_participation(
    snaps: pd.DataFrame, stats: pd.DataFrame, players: pd.DataFrame, slate: date
) -> pd.DataFrame:
    """One row per player with L3 and season snap and target share before ``slate``."""
    s = snaps.copy()
    s["gameday"] = pd.to_datetime(s["pfr_game_id"].astype(str).str[:8], format="%Y%m%d", errors="coerce")
    s = s[s["gameday"].notna() & (s["gameday"] < pd.Timestamp(slate))]
    if s.empty:
        return pd.DataFrame()
    pos = s["position"].astype(str).str.upper()
    s = s[pos.isin(OFFENSE | DEFENSE)].copy()
    pos = s["position"].astype(str).str.upper()
    off = pd.to_numeric(s["offense_pct"], errors="coerce").fillna(0.0)
    dfn = pd.to_numeric(s["defense_pct"], errors="coerce").fillna(0.0)
    s["snap"] = np.where(pos.isin(OFFENSE), off, dfn) * 100.0

    ids = players[["pfr_id", "gsis_id", "espn_id"]].dropna(subset=["pfr_id"]).drop_duplicates("pfr_id")
    s = s.merge(ids, left_on="pfr_player_id", right_on="pfr_id", how="left")

    st = stats[["player_id", "game_id", "team", "targets"]].copy()
    st["targets"] = pd.to_numeric(st["targets"], errors="coerce").fillna(0.0)
    team_t = st.groupby(["game_id", "team"], as_index=False)["targets"].sum().rename(columns={"targets": "team_targets"})
    s = s.merge(st[["player_id", "game_id", "targets"]], left_on=["gsis_id", "game_id"],
                right_on=["player_id", "game_id"], how="left")
    s = s.merge(team_t, on=["game_id", "team"], how="left")
    s["targets"] = s["targets"].fillna(0.0)
    s = s.sort_values(["pfr_player_id", "gameday"])

    def share(g: pd.DataFrame) -> float:
        g = g[g["team_targets"].fillna(0) > 0]
        tot = float(g["team_targets"].sum())
        return round(float(g["targets"].sum()) / tot, 3) if tot > 0 else np.nan

    out = []
    for pfr, g in s.groupby("pfr_player_id", sort=False):
        last = g.iloc[-1]
        l3 = g.tail(3)
        rec = str(last["position"]).upper() in RECEIVERS and pd.notna(last["gsis_id"])
        out.append({
            "player": last["player"],
            "player_norm": norm_nfl_player_name(last["player"]),
            "pfr_id": pfr,
            "gsis_id": last["gsis_id"],
            "espn_id": _id(last["espn_id"]),
            "team": _team(last["team"]),
            "position": last["position"],
            "games": len(g),
            "last_game": last["gameday"].strftime("%Y-%m-%d"),
            "snap_pct_L3": round(float(l3["snap"].mean()), 1),
            "snap_pct_season": round(float(g["snap"].mean()), 1),
            "target_share_L3": share(l3) if rec else np.nan,
            "target_share_season": share(g) if rec else np.nan,
        })
    return pd.DataFrame(out)


def load_participation(slate: date, cache: Path = CACHE) -> pd.DataFrame:
    season = season_for(slate)
    snaps = _load(f"snap_counts/snap_counts_{season}.parquet", cache)
    stats = _load(f"stats_player/stats_player_week_{season}.parquet", cache)
    players = _load("players/players.parquet", cache)
    return build_participation(snaps, stats, players, slate)


def attach_nflverse_participation(df: pd.DataFrame, part: pd.DataFrame) -> pd.DataFrame:
    """Fill snap and target share on NFL rows. ESPN id first, then a unique name on that team."""
    out = df.copy()
    for c in COLS:
        if c not in out.columns:
            out[c] = np.nan
    if out.empty or part is None or part.empty:
        return out

    by_id = {r["espn_id"]: r for r in part.to_dict("records") if r["espn_id"]}
    by_name: dict[tuple[str, str], list[dict]] = {}
    for r in part.to_dict("records"):
        by_name.setdefault((r["team"], r["player_norm"]), []).append(r)

    pcol = "player_name" if "player_name" in out.columns else "player"
    ids = out["espn_athlete_id"] if "espn_athlete_id" in out.columns else pd.Series("", index=out.index)
    teams = out["team"] if "team" in out.columns else pd.Series("", index=out.index)
    leagues = out["league"] if "league" in out.columns else pd.Series("NFL", index=out.index)

    found: list[dict | None] = []
    for name, aid, team, lg in zip(out[pcol], ids, teams, leagues):
        name = str(name or "")
        if "+" in name or str(lg or "").strip().upper() in {"NFLP", "NFL PRESEASON"}:
            found.append(None)
            continue
        hit = by_id.get(_id(aid))
        if hit is None:
            cands = by_name.get((_team(team), norm_nfl_player_name(name)), [])
            hit = cands[0] if len(cands) == 1 else None
        found.append(hit)
    for c in COLS:
        vals = pd.Series([h[c] if h else np.nan for h in found], index=out.index, dtype=float)
        out[c] = pd.to_numeric(out[c], errors="coerce").combine_first(vals)
    return out


def slate_date_of(df: pd.DataFrame) -> date:
    for c in ("game_date", "start_time"):
        if c in df.columns:
            d = pd.to_datetime(df[c].astype(str).str[:10], errors="coerce").dropna()
            if not d.empty:
                return d.min().date()
    return date.today()
