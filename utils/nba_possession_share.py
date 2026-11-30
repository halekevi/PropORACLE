"""NBA team possession / shot-mix → player attempt & make projections (observe-only).

Builds from regular-season boxes (``load_nba_box_frame``):

1. Team FG possessions ≈ FGA (2pt / 3pt possessions ≈ FG2A / FG3A).
2. Each player's share of those team attempts over the same L10 team window.
3. Tonight's projected team volume from blended pace (own + opp) × team FGA/poss.
4. Player projected attempts = team volume × share; makes = attempts × own FG%.

Columns are additive context — not a ticket gate until a graded cell clears.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pandas as pd

from utils.nba_minutes_role import load_nba_box_frame, _norm_name, _norm_team

LOOKBACK_GAMES = 10
MIN_PLAYER_GAMES = 3
MIN_TEAM_GAMES = 3
FTA_POSS = 0.44

# Observe-only board columns (step4b / step8 carry).
SHARE_COLS = (
    "team_poss_l10",
    "team_fga_l10",
    "team_fg2a_l10",
    "team_fg3a_l10",
    "team_fga_per_poss",
    "proj_team_poss",
    "proj_team_fga",
    "proj_team_fg2a",
    "proj_team_fg3a",
    "player_fga_share",
    "player_fg2a_share",
    "player_fg3a_share",
    "player_3par",
    "player_fg_pct",
    "player_fg2_pct",
    "player_fg3_pct",
    "proj_player_fga",
    "proj_player_fg2a",
    "proj_player_fg3a",
    "proj_player_fgm",
    "proj_player_fg2m",
    "proj_player_fg3m",
    "poss_share_n",
    "poss_share_source",
)


def _as_date(raw: object) -> date | None:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    s = str(raw).strip()[:10]
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except ValueError:
        return None


def _poss_row(r: pd.Series) -> float:
    fga = float(r.get("fga") or 0)
    fta = float(r.get("fta") or 0)
    oreb = float(r.get("oreb") or 0)
    tov = float(r.get("tov") or 0)
    return fga + FTA_POSS * fta - oreb + tov


def _safe_div(num: float, den: float) -> float | None:
    if den is None or den <= 0:
        return None
    return float(num) / float(den)


@dataclass
class TeamShotMix:
    n: int
    poss: float
    fga: float
    fg2a: float
    fg3a: float
    fgm: float
    fg2m: float
    fg3m: float

    @property
    def fga_per_poss(self) -> float | None:
        return _safe_div(self.fga, self.poss)

    @property
    def fg2_share(self) -> float | None:
        return _safe_div(self.fg2a, self.fga)

    @property
    def fg3_share(self) -> float | None:
        return _safe_div(self.fg3a, self.fga)


@dataclass
class PlayerShotMix:
    n: int
    fga: float
    fg2a: float
    fg3a: float
    fgm: float
    fg2m: float
    fg3m: float
    minutes: float

    @property
    def three_par(self) -> float | None:
        return _safe_div(self.fg3a, self.fga)

    @property
    def fg_pct(self) -> float | None:
        return _safe_div(self.fgm, self.fga)

    @property
    def fg2_pct(self) -> float | None:
        return _safe_div(self.fg2m, self.fg2a)

    @property
    def fg3_pct(self) -> float | None:
        return _safe_div(self.fg3m, self.fg3a)


def _team_game_totals(boxes: pd.DataFrame, team: str, before: date) -> pd.DataFrame:
    b = boxes[(boxes["team"] == team) & (boxes["game_date"].dt.date < before)].copy()
    if b.empty:
        return b
    if "window" in b.columns:
        b = b[b["window"].astype(str).str.lower().ne("preseason")]
    g = (
        b.groupby("game_date", as_index=False)
        .agg(
            fga=("fga", "sum"),
            fg2a=("fg2a", "sum"),
            fg3a=("fg3a", "sum"),
            fgm=("fgm", "sum"),
            fg2m=("fg2m", "sum"),
            fg3m=("fg3m", "sum"),
            fta=("fta", "sum"),
            oreb=("oreb", "sum"),
            tov=("tov", "sum"),
        )
        .sort_values("game_date", ascending=False)
    )
    g["poss"] = g.apply(_poss_row, axis=1)
    return g.head(LOOKBACK_GAMES)


def team_shot_mix(boxes: pd.DataFrame, team: str, before: date) -> TeamShotMix | None:
    g = _team_game_totals(boxes, team, before)
    if len(g) < MIN_TEAM_GAMES:
        return None
    return TeamShotMix(
        n=len(g),
        poss=float(g["poss"].sum()) / len(g),
        fga=float(g["fga"].sum()) / len(g),
        fg2a=float(g["fg2a"].sum()) / len(g),
        fg3a=float(g["fg3a"].sum()) / len(g),
        fgm=float(g["fgm"].sum()) / len(g),
        fg2m=float(g["fg2m"].sum()) / len(g),
        fg3m=float(g["fg3m"].sum()) / len(g),
    )


def player_shot_mix(
    boxes: pd.DataFrame, player_norm: str, team: str, before: date
) -> PlayerShotMix | None:
    b = boxes[
        (boxes["_pn"] == player_norm)
        & (boxes["team"] == team)
        & (boxes["game_date"].dt.date < before)
    ].copy()
    if b.empty:
        return None
    if "window" in b.columns:
        b = b[b["window"].astype(str).str.lower().ne("preseason")]
    b = b[pd.to_numeric(b["minutes"], errors="coerce").fillna(0) > 0]
    b = b.sort_values("game_date", ascending=False).head(LOOKBACK_GAMES)
    if len(b) < MIN_PLAYER_GAMES:
        return None
    return PlayerShotMix(
        n=len(b),
        fga=float(b["fga"].sum()),
        fg2a=float(b["fg2a"].sum()),
        fg3a=float(b["fg3a"].sum()),
        fgm=float(b["fgm"].sum()),
        fg2m=float(b["fg2m"].sum()),
        fg3m=float(b["fg3m"].sum()),
        minutes=float(b["minutes"].sum()),
    )


def project_player_attempts(
    *,
    team: TeamShotMix,
    player: PlayerShotMix,
    team_pace: float | None = None,
    opp_pace: float | None = None,
) -> dict[str, Any]:
    """Allocate tonight's projected team FG volume by the player's L10 shares."""
    # Team totals over the same L10 player window (player sums vs per-game team means × n).
    team_fga_window = team.fga * player.n
    team_fg2_window = team.fg2a * player.n
    team_fg3_window = team.fg3a * player.n
    fga_share = _safe_div(player.fga, team_fga_window)
    fg2_share = _safe_div(player.fg2a, team_fg2_window)
    fg3_share = _safe_div(player.fg3a, team_fg3_window)

    if team_pace is not None and opp_pace is not None:
        proj_poss = (float(team_pace) + float(opp_pace)) / 2.0
        source = "pace_blend"
    elif team_pace is not None:
        proj_poss = float(team_pace)
        source = "team_pace"
    else:
        proj_poss = team.poss
        source = "team_poss_l10"

    fga_pp = team.fga_per_poss
    proj_team_fga = proj_poss * fga_pp if fga_pp is not None else team.fga
    fg2_team_share = team.fg2_share or 0.0
    fg3_team_share = team.fg3_share or 0.0
    # Prefer observed 2/3 split; fall back to residual if one side thin.
    if fg2_team_share + fg3_team_share <= 0:
        fg2_team_share, fg3_team_share = 0.6, 0.4
    else:
        s = fg2_team_share + fg3_team_share
        fg2_team_share /= s
        fg3_team_share /= s
    proj_team_fg2a = proj_team_fga * fg2_team_share
    proj_team_fg3a = proj_team_fga * fg3_team_share

    proj_fga = proj_team_fga * fga_share if fga_share is not None else None
    proj_fg2a = proj_team_fg2a * fg2_share if fg2_share is not None else None
    proj_fg3a = proj_team_fg3a * fg3_share if fg3_share is not None else None
    if proj_fg2a is None and proj_fga is not None and player.three_par is not None:
        proj_fg3a = proj_fga * player.three_par
        proj_fg2a = proj_fga - proj_fg3a

    def _make(att: float | None, pct: float | None) -> float | None:
        if att is None or pct is None:
            return None
        return round(att * pct, 2)

    return {
        "team_poss_l10": round(team.poss, 2),
        "team_fga_l10": round(team.fga, 2),
        "team_fg2a_l10": round(team.fg2a, 2),
        "team_fg3a_l10": round(team.fg3a, 2),
        "team_fga_per_poss": round(fga_pp, 4) if fga_pp is not None else None,
        "proj_team_poss": round(proj_poss, 2),
        "proj_team_fga": round(proj_team_fga, 2),
        "proj_team_fg2a": round(proj_team_fg2a, 2),
        "proj_team_fg3a": round(proj_team_fg3a, 2),
        "player_fga_share": round(fga_share, 4) if fga_share is not None else None,
        "player_fg2a_share": round(fg2_share, 4) if fg2_share is not None else None,
        "player_fg3a_share": round(fg3_share, 4) if fg3_share is not None else None,
        "player_3par": round(player.three_par, 4) if player.three_par is not None else None,
        "player_fg_pct": round(player.fg_pct, 4) if player.fg_pct is not None else None,
        "player_fg2_pct": round(player.fg2_pct, 4) if player.fg2_pct is not None else None,
        "player_fg3_pct": round(player.fg3_pct, 4) if player.fg3_pct is not None else None,
        "proj_player_fga": round(proj_fga, 2) if proj_fga is not None else None,
        "proj_player_fg2a": round(proj_fg2a, 2) if proj_fg2a is not None else None,
        "proj_player_fg3a": round(proj_fg3a, 2) if proj_fg3a is not None else None,
        "proj_player_fgm": _make(proj_fga, player.fg_pct),
        "proj_player_fg2m": _make(proj_fg2a, player.fg2_pct),
        "proj_player_fg3m": _make(proj_fg3a, player.fg3_pct),
        "poss_share_n": int(player.n),
        "poss_share_source": source,
    }


def attach_possession_share_columns(
    df: pd.DataFrame,
    *,
    slate_date: str | date | None = None,
    boxes: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Add observe-only possession-share projections onto an NBA step4/step8 frame."""
    out = df.copy()
    for c in SHARE_COLS:
        if c not in out.columns:
            out[c] = pd.NA

    before = _as_date(slate_date) or date.today()
    try:
        box = boxes if boxes is not None else load_nba_box_frame(require_fresh=False)
    except Exception:
        return out
    if box is None or box.empty:
        return out

    cache: dict[tuple[str, str], dict[str, Any] | None] = {}
    hit = 0
    for idx, row in out.iterrows():
        pname = ""
        for c in ("player_name", "player", "Player"):
            v = str(row.get(c, "") or "").strip()
            if v and v.lower() != "nan":
                pname = v
                break
        team = _norm_team(row.get("team") or row.get("Team") or "")
        pn = _norm_name(pname)
        if not pn or not team:
            continue
        key = (pn, team)
        if key not in cache:
            tm = team_shot_mix(box, team, before)
            pm = player_shot_mix(box, pn, team, before)
            if tm is None or pm is None:
                cache[key] = None
            else:
                tp = row.get("team_pace")
                op = row.get("opp_pace")
                try:
                    tp_f = float(tp) if tp is not None and str(tp) not in ("", "nan") else None
                except (TypeError, ValueError):
                    tp_f = None
                try:
                    op_f = float(op) if op is not None and str(op) not in ("", "nan") else None
                except (TypeError, ValueError):
                    op_f = None
                cache[key] = project_player_attempts(
                    team=tm, player=pm, team_pace=tp_f, opp_pace=op_f
                )
        rec = cache[key]
        if not rec:
            continue
        hit += 1
        for k, v in rec.items():
            out.at[idx, k] = v
    out.attrs["poss_share_hit"] = hit
    return out
