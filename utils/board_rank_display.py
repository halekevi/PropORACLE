"""Attach board-facing rank + consistency columns (1 = best).

Used by step8 / L5=5 exports and pre-tip freeze. Rank files must be refreshed
before attach (see scripts/refresh_rankings.py, max age 3 days for CFB).
"""
from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Any

import pandas as pd

REPO = Path(__file__).resolve().parents[1]

RANK_NOTE = "1=best (offense: most production; defense allowed: fewest)"

# Written matchup rule (testable): band = floor(0.40 * n). 1 = best.
# OVER:  FOR if opp_def_rank > n - band (bottom 40% = weak D);
#        AGAINST if opp_def_rank <= band (top 40% = elite D); else MIXED.
# UNDER: FOR if opp_def_rank <= band; AGAINST if opp_def_rank > n - band; else MIXED.
# Own-offense rank is NOT used in the label (kept as display only).
MATCHUP_BAND_FRAC = 0.40

# Combo rule (testable): if the row is a combo (team has '/', prop contains
# 'combo', or player contains ' + '), own_off / opp_def / pts / matchup_support
# stay blank. There is no single team offense or single opponent defense for a
# two-player slip. Combos stay off tickets.

# Prop family → rank column keys on CFB rankings CSV
_CFB_PROP_OFF = {
    "pass": "off_pass_rank",
    "pass_td": "off_pass_td_rank",
    "rush": "off_rush_rank",
    "rush_td": "off_rush_td_rank",
    "rec": "off_rec_rank",
    "rec_td": "off_rec_td_rank",
    "points": "off_points_rank",
    "kick": "off_kick_pts_rank",
    "td": "off_td_rank",
}
_CFB_PROP_DEF = {
    "pass": "def_pass_rank",
    "pass_td": "def_pass_td_rank",
    "rush": "def_rush_rank",
    "rush_td": "def_rush_td_rank",
    "rec": "def_pass_rank",  # receiving volume vs pass D
    "rec_td": "def_rec_td_rank",
    "points": "def_points_rank",
    "kick": "def_kick_pts_rank",
    "td": "def_td_rank",
}


def _norm_prop(raw: object) -> str:
    s = str(raw or "").strip().lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


def _is_combo_row(row: dict[str, Any] | pd.Series, *, team_col: str | None, prop_col: str | None, player_col: str | None = None) -> bool:
    team = str(row.get(team_col) if team_col else "") if hasattr(row, "get") else ""
    prop = str(row.get(prop_col) if prop_col else "") if hasattr(row, "get") else ""
    player = ""
    if player_col:
        player = str(row.get(player_col) or "")
    if "/" in team:
        return True
    if "combo" in prop.lower():
        return True
    if " + " in player:
        return True
    return False


def _cfb_axis(prop: object) -> str:
    p = _norm_prop(prop)
    if "kick" in p or "fg" in p or "pat" in p or "xp" in p:
        return "kick"
    # TD subtypes before generic pass/rush/rec
    if "pass" in p and "td" in p:
        return "pass_td"
    if "rush" in p and "td" in p:
        return "rush_td"
    if ("rec" in p or "reception" in p) and "td" in p:
        return "rec_td"
    if "rush" in p and "rec" not in p and "pass" not in p:
        return "rush"
    if "rec" in p or "reception" in p or "target" in p:
        return "rec"
    if "pass" in p:
        return "pass"
    if "td" in p or "touchdown" in p:
        return "td"
    return "points"


def _nfl_axis(prop: object) -> str:
    p = _norm_prop(prop)
    if "rush" in p and "rec" not in p:
        return "rush"
    if "rec" in p or "reception" in p or "target" in p or "receiving" in p:
        return "pass"
    if "pass" in p or "complet" in p:
        return "pass"
    if "tack" in p:
        return "rush"  # opp rush OFF context elsewhere; display uses rush D for volume
    return "points"


def _fmt_rank(rank: object, size: object) -> str:
    try:
        r = int(float(rank))
        n = int(float(size))
        if r <= 0 or n <= 0:
            return ""
        return f"{r}/{n}"
    except (TypeError, ValueError):
        return ""


def _matchup_band(n: int) -> int:
    """Top/bottom band size: floor(0.40 * n), at least 1 when n >= 1."""
    if n <= 0:
        return 0
    return max(1, int(n * MATCHUP_BAND_FRAC))


def _matchup_support(
    direction: str,
    opp_def_rank: object,
    nat_size: object,
    *,
    own_off_rank: object | None = None,  # unused; kept for call-site compat
) -> str:
    """FOR / AGAINST / MIXED from opp defense rank only. 1 = best.

    Band = floor(0.40 * n). See MATCHUP_BAND_FRAC module note.
    """
    del own_off_rank  # not part of the written rule
    try:
        d = int(float(opp_def_rank))
        n = int(float(nat_size)) if nat_size not in (None, "") else 0
    except (TypeError, ValueError):
        return "MIXED"
    if n <= 0:
        return "MIXED"
    band = _matchup_band(n)
    direction = str(direction or "").strip().upper()
    elite = d <= band  # top 40%
    weak = d > n - band  # bottom 40%
    if direction == "OVER":
        if weak:
            return "FOR"
        if elite:
            return "AGAINST"
        return "MIXED"
    if direction == "UNDER":
        if elite:
            return "FOR"
        if weak:
            return "AGAINST"
        return "MIXED"
    return "MIXED"


def _band_side(rank: object, nat_size: object) -> str:
    """Return 'elite' / 'weak' / 'mid' for a 1=best rank."""
    try:
        r = int(float(rank))
        n = int(float(nat_size)) if nat_size not in (None, "") else 0
    except (TypeError, ValueError):
        return "mid"
    if n <= 0:
        return "mid"
    band = _matchup_band(n)
    if r <= band:
        return "elite"
    if r > n - band:
        return "weak"
    return "mid"


def _matchup_both(
    direction: str,
    own_off_rank: object,
    opp_def_rank: object,
    nat_size: object,
) -> str:
    """Second flag: own offense + opp defense, still FOR/AGAINST/MIXED only.

    Band = floor(0.40 * n). Score each side +1 / 0 / -1 for the pick direction,
    then FOR if sum >= 1, AGAINST if sum <= -1, else MIXED.

    OVER:  own elite = +1, own weak = -1; opp weak D = +1, opp elite D = -1.
    UNDER: own weak = +1, own elite = -1; opp elite D = +1, opp weak D = -1.
    """
    direction = str(direction or "").strip().upper()
    if direction not in {"OVER", "UNDER"}:
        return "MIXED"
    own = _band_side(own_off_rank, nat_size)
    opp = _band_side(opp_def_rank, nat_size)
    score = 0
    if direction == "OVER":
        score += 1 if own == "elite" else (-1 if own == "weak" else 0)
        score += 1 if opp == "weak" else (-1 if opp == "elite" else 0)
    else:
        score += 1 if own == "weak" else (-1 if own == "elite" else 0)
        score += 1 if opp == "elite" else (-1 if opp == "weak" else 0)
    if score >= 1:
        return "FOR"
    if score <= -1:
        return "AGAINST"
    return "MIXED"


# Axis → (own offense ypg/pg col, opp defense allowed ypg/pg col) on CFB rank CSV
_CFB_YPG = {
    "pass": ("off_pass_ypg", "def_pass_ypg_allowed"),
    "pass_td": ("off_pass_td_pg", "def_pass_td_pg_allowed"),
    "rush": ("off_rush_ypg", "def_rush_ypg_allowed"),
    "rush_td": ("off_rush_td_pg", "def_rush_td_pg_allowed"),
    "rec": ("off_rec_ypg", "def_pass_ypg_allowed"),
    "rec_td": ("off_rec_td_pg", "def_rec_td_pg_allowed"),
    "points": ("off_points_pg", "def_points_allowed_pg"),
    "kick": ("off_kick_pts_pg", "def_kick_pts_pg_allowed"),
    "td": ("off_td_pg", "def_td_pg_allowed"),
}


def _num(v: object) -> float | None:
    try:
        x = float(v)
        if math.isnan(x):
            return None
        return x
    except (TypeError, ValueError):
        return None


def _gap_cols(row: dict[str, Any], line: float | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if line is None:
        return {
            "l5_avg": None,
            "l10_avg": None,
            "season_avg": None,
            "gap_l5": None,
            "gap_l10": None,
            "gap_season": None,
            "line_vs_mean": None,
            "line_vs_median": None,
        }
    # Prefer existing board columns when present
    l5 = _num(row.get("l5_avg") or row.get("last5_avg") or row.get("avg_l5"))
    l10 = _num(row.get("l10_avg") or row.get("last10_avg") or row.get("avg_l10"))
    season = _num(
        row.get("season_avg")
        or row.get("avg")
        or row.get("player_avg")
        or row.get("stat_avg")
    )
    med = _num(row.get("season_median") or row.get("median") or row.get("stat_median"))
    # Derive from hit windows if averages missing — leave blank rather than invent
    out["l5_avg"] = l5
    out["l10_avg"] = l10
    out["season_avg"] = season
    out["gap_l5"] = (l5 - line) if l5 is not None else None
    out["gap_l10"] = (l10 - line) if l10 is not None else None
    out["gap_season"] = (season - line) if season is not None else None
    out["line_vs_mean"] = (line - season) if season is not None else None
    out["line_vs_median"] = (line - med) if med is not None else None
    return out


# Board abbr → rankings CSV abbr (PP / ESPN drift).
_CFB_ABBR_ALIASES = {
    "NW": "NU",
    "MIZZ": "MIZ",
    "MO": "MIZ",
    "MISSST": "MSST",
    "HAW": "HAWAII",
    "HAWAI'I": "HAWAII",
    "UIW": "IW",  # FCS — absent from FBS file; opp_def stays blank
    "IND": "IU",
    "BSU": "BOIS",
    "BOISE": "BOIS",
}


def _cfb_abbr(raw: object, norm_fn) -> str:
    a = norm_fn(raw)
    return _CFB_ABBR_ALIASES.get(a, a)


def enrich_cfb_board(df: pd.DataFrame, repo: Path | None = None) -> pd.DataFrame:
    root = repo or REPO
    path = root / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv"
    out = df.copy()
    unmatched: list[str] = []
    if not path.is_file():
        out["rank_note"] = RANK_NOTE
        return out
    ranks = pd.read_csv(path, encoding="utf-8-sig").copy()
    from utils.cfb_playoff_metadata import norm_cfb_team_abbr

    ranks["_abbr"] = ranks["team_abbr"].map(lambda x: _cfb_abbr(x, norm_cfb_team_abbr))
    nat_size = int(len(ranks)) if len(ranks) else 137
    rmap = ranks.set_index("_abbr", drop=False)
    team_col = next(
        (
            c
            for c in ("team", "Team", "team_abbr", "pp_team", "player_team")
            if c in out.columns
        ),
        None,
    )
    opp_col = next(
        (
            c
            for c in (
                "opp_team",
                "opp_team_abbr",
                "pp_opp_team",
                "Opp",
                "opponent",
                "opp",
                "Opponent",
            )
            if c in out.columns
        ),
        None,
    )
    prop_col = next(
        (c for c in ("prop_type", "prop", "Prop", "stat_type") if c in out.columns), None
    )
    side_col = next(
        (
            c
            for c in (
                "final_bet_direction",
                "direction",
                "Direction",
                "bet_direction",
                "side",
                "model_dir_5",
                "recommended_side",
            )
            if c in out.columns
        ),
        None,
    )
    line_col = next((c for c in ("line", "Line", "line_score") if c in out.columns), None)
    player_col = next((c for c in ("player", "Player", "player_name") if c in out.columns), None)

    # National averages for steadier rate context (by axis ypg col)
    nat_avg: dict[str, float] = {}
    for axis_key, (off_ypg, def_ypg) in _CFB_YPG.items():
        if off_ypg in ranks.columns:
            nat_avg[off_ypg] = float(pd.to_numeric(ranks[off_ypg], errors="coerce").mean())
        if def_ypg in ranks.columns:
            nat_avg[def_ypg] = float(pd.to_numeric(ranks[def_ypg], errors="coerce").mean())

    rows_own_off = []
    rows_own_off_conf = []
    rows_opp_def = []
    rows_opp_def_conf = []
    rows_pts_off = []
    rows_pts_off_conf = []
    rows_pts_def = []
    rows_pts_def_conf = []
    rows_match = []
    rows_match_both = []
    rows_asof = []
    rows_gp = []
    rows_conf_size = []
    rows_own_ypg = []
    rows_opp_ypg = []
    rows_nat_off = []
    rows_nat_def = []
    rows_own_vs = []
    rows_opp_vs = []
    miss_teams: set[str] = set()

    for _, r in out.iterrows():
        if _is_combo_row(r, team_col=team_col, prop_col=prop_col, player_col=player_col):
            rows_own_off.append("")
            rows_own_off_conf.append("")
            rows_opp_def.append("")
            rows_opp_def_conf.append("")
            rows_pts_off.append("")
            rows_pts_off_conf.append("")
            rows_pts_def.append("")
            rows_pts_def_conf.append("")
            rows_match.append("")
            rows_match_both.append("")
            rows_asof.append("")
            rows_gp.append(None)
            rows_conf_size.append("")
            rows_own_ypg.append(None)
            rows_opp_ypg.append(None)
            rows_nat_off.append(None)
            rows_nat_def.append(None)
            rows_own_vs.append(None)
            rows_opp_vs.append(None)
            continue
        axis = _cfb_axis(r.get(prop_col) if prop_col else "")
        off_k = _CFB_PROP_OFF.get(axis, "off_points_rank")
        def_k = _CFB_PROP_DEF.get(axis, "def_points_rank")
        team = _cfb_abbr(r.get(team_col) if team_col else "", norm_cfb_team_abbr)
        opp = _cfb_abbr(r.get(opp_col) if opp_col else "", norm_cfb_team_abbr)
        tr = rmap.loc[team] if team in rmap.index else None
        or_ = rmap.loc[opp] if opp in rmap.index else None
        if team and tr is None:
            miss_teams.add(str(r.get(team_col)))
        if opp and or_ is None:
            miss_teams.add(str(r.get(opp_col)))

        def _get(row, col):
            if row is None:
                return None
            if isinstance(row, pd.DataFrame):
                row = row.iloc[0]
            return row.get(col) if hasattr(row, "get") else row[col] if col in row.index else None

        conf_sz = _get(tr, "conference_size") or _get(or_, "conference_size") or ""
        own_off = _get(tr, off_k)
        own_off_c = _get(tr, f"{off_k}_conf")
        opp_def = _get(or_, def_k)
        opp_def_c = _get(or_, f"{def_k}_conf")
        rows_own_off.append(_fmt_rank(own_off, nat_size))
        rows_own_off_conf.append(_fmt_rank(own_off_c, conf_sz))
        rows_opp_def.append(_fmt_rank(opp_def, nat_size))
        rows_opp_def_conf.append(_fmt_rank(opp_def_c, conf_sz))
        rows_pts_off.append(_fmt_rank(_get(tr, "off_points_rank"), nat_size))
        rows_pts_off_conf.append(_fmt_rank(_get(tr, "off_points_rank_conf"), conf_sz))
        rows_pts_def.append(_fmt_rank(_get(or_, "def_points_rank"), nat_size))
        rows_pts_def_conf.append(_fmt_rank(_get(or_, "def_points_rank_conf"), conf_sz))
        direction = str(r.get(side_col) or "").upper() if side_col else ""
        rows_match.append(_matchup_support(direction, opp_def, nat_size))
        rows_match_both.append(_matchup_both(direction, own_off, opp_def, nat_size))
        rows_asof.append(str(_get(tr, "updated_at") or _get(or_, "updated_at") or "")[:10])
        rows_gp.append(_get(tr, "games") or _get(or_, "games"))
        rows_conf_size.append(conf_sz)

        off_ypg_c, def_ypg_c = _CFB_YPG.get(axis, _CFB_YPG["points"])
        own_ypg = _num(_get(tr, off_ypg_c))
        opp_ypg = _num(_get(or_, def_ypg_c))
        n_off = nat_avg.get(off_ypg_c)
        n_def = nat_avg.get(def_ypg_c)
        rows_own_ypg.append(own_ypg)
        rows_opp_ypg.append(opp_ypg)
        rows_nat_off.append(round(n_off, 2) if n_off is not None else None)
        rows_nat_def.append(round(n_def, 2) if n_def is not None else None)
        rows_own_vs.append(
            round(own_ypg - n_off, 2) if own_ypg is not None and n_off is not None else None
        )
        # Positive opp_def_ypg_vs_nat = allows more than average (softer for OVER)
        rows_opp_vs.append(
            round(opp_ypg - n_def, 2) if opp_ypg is not None and n_def is not None else None
        )

    out["own_off_rank_nat"] = rows_own_off
    out["own_off_rank_conf"] = rows_own_off_conf
    out["opp_def_rank_nat"] = rows_opp_def
    out["opp_def_rank_conf"] = rows_opp_def_conf
    out["pts_off_rank_nat"] = rows_pts_off
    out["pts_off_rank_conf"] = rows_pts_off_conf
    out["pts_def_rank_nat"] = rows_pts_def
    out["pts_def_rank_conf"] = rows_pts_def_conf
    out["matchup_support"] = rows_match
    out["matchup_both"] = rows_match_both
    out["rank_as_of"] = rows_asof
    out["rank_games"] = rows_gp
    out["conference_size"] = rows_conf_size
    out["rank_nat_size"] = nat_size
    out["rank_note"] = RANK_NOTE
    out["own_off_ypg"] = rows_own_ypg
    out["opp_def_ypg_allowed"] = rows_opp_ypg
    out["nat_avg_off_ypg"] = rows_nat_off
    out["nat_avg_def_ypg_allowed"] = rows_nat_def
    out["own_off_ypg_vs_nat"] = rows_own_vs
    out["opp_def_ypg_vs_nat"] = rows_opp_vs
    out.attrs["unmatched_abbrevs"] = sorted(miss_teams)

    # Consistency gaps
    gaps = []
    for _, r in out.iterrows():
        line = _num(r.get(line_col)) if line_col else None
        gaps.append(_gap_cols(r.to_dict(), line))
    gdf = pd.DataFrame(gaps)
    for c in gdf.columns:
        out[c] = gdf[c].values

    out = _attach_cfb_player_ranks(out, root, ranks_df=ranks)
    return out


def _attach_cfb_player_ranks(
    df: pd.DataFrame, repo: Path, *, ranks_df: pd.DataFrame | None = None
) -> pd.DataFrame:
    """Fill player_team/conf/nat ranks from cfb_player_volume.csv shares."""
    out = df.copy()
    n = len(out)
    team_r = [""] * n
    conf_r = [""] * n
    nat_r = [""] * n

    vol_path = repo / "Sports" / "CFB" / "data" / "reference" / "cfb_player_volume.csv"
    if not vol_path.is_file():
        out["player_team_rank"] = team_r
        out["player_conf_rank"] = conf_r
        out["player_nat_rank"] = nat_r
        return out

    vol = pd.read_csv(vol_path, encoding="utf-8-sig")
    need = {"player_norm", "team_abbr"}
    if not need.issubset(vol.columns):
        out["player_team_rank"] = team_r
        out["player_conf_rank"] = conf_r
        out["player_nat_rank"] = nat_r
        return out

    # Conference map from unit ranks
    conf_by_team: dict[str, str] = {}
    if ranks_df is not None and "team_abbr" in ranks_df.columns:
        conf_col = (
            "conference_name"
            if "conference_name" in ranks_df.columns
            else ("conference" if "conference" in ranks_df.columns else None)
        )
        if conf_col:
            for _, rr in ranks_df.iterrows():
                conf_by_team[str(rr["team_abbr"]).strip().upper()] = str(rr[conf_col] or "")

    # Share column by prop axis
    def _share_col(prop: object) -> str | None:
        axis = _cfb_axis(prop)
        if axis in {"rush", "rush_td"}:
            return "rush_att_share"
        if axis in {"pass", "pass_td"}:
            return "pass_att_share"
        if axis in {"rec", "rec_td"}:
            return "rec_tgt_share"
        return None

    vol = vol.copy()
    vol["_pn"] = vol["player_norm"].astype(str).str.strip().str.lower()
    vol["_tm"] = vol["team_abbr"].astype(str).str.strip().str.upper()
    vol["_conf"] = vol["_tm"].map(lambda t: conf_by_team.get(t, ""))

    # Precompute ranks per (team, share_col) and (conf, share_col) and national share_col
    team_rank_maps: dict[str, dict[tuple[str, str], str]] = {}
    conf_rank_maps: dict[str, dict[tuple[str, str], str]] = {}
    nat_rank_maps: dict[str, dict[str, str]] = {}
    for share_c in ("rush_att_share", "pass_att_share", "rec_tgt_share"):
        if share_c not in vol.columns:
            continue
        sub = vol.dropna(subset=[share_c]).copy()
        sub["_share"] = pd.to_numeric(sub[share_c], errors="coerce")
        sub = sub.dropna(subset=["_share"])
        tmap: dict[tuple[str, str], str] = {}
        for tm, g in sub.groupby("_tm"):
            g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
            for i, (_, row) in enumerate(g2.iterrows(), start=1):
                tmap[(row["_pn"], str(tm))] = f"{i}/{len(g2)}"
        team_rank_maps[share_c] = tmap
        cmap: dict[tuple[str, str], str] = {}
        for conf, g in sub.groupby("_conf"):
            if not conf:
                continue
            g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
            for i, (_, row) in enumerate(g2.iterrows(), start=1):
                cmap[(row["_pn"], str(conf))] = f"{i}/{len(g2)}"
        conf_rank_maps[share_c] = cmap
        # National ranks only among rows that have a real team (no cross-team
        # transfer leakage into conf/nat without a board-team hit).
        nmap: dict[tuple[str, str], str] = {}
        g2 = sub.sort_values("_share", ascending=False).drop_duplicates(["_pn", "_tm"])
        # rank nationally by player+team season row
        for i, (_, row) in enumerate(
            sub.sort_values("_share", ascending=False)
            .drop_duplicates(["_pn", "_tm"])
            .iterrows(),
            start=1,
        ):
            nmap[(row["_pn"], row["_tm"])] = f"{i}/{len(g2)}"
        nat_rank_maps[share_c] = nmap  # type: ignore[assignment]

    team_col = next(
        (c for c in ("team", "Team", "team_abbr", "pp_team") if c in out.columns), None
    )
    prop_col = next(
        (c for c in ("prop_type", "prop", "Prop") if c in out.columns), None
    )
    player_col = next(
        (c for c in ("player", "Player", "player_name") if c in out.columns), None
    )
    from utils.cfb_playoff_metadata import norm_cfb_team_abbr

    for pos, (_, r) in enumerate(out.iterrows()):
        if player_col and team_col and prop_col and _is_combo_row(
            r, team_col=team_col, prop_col=prop_col, player_col=player_col
        ):
            continue
        share_c = _share_col(r.get(prop_col) if prop_col else "")
        if not share_c:
            continue
        pn = str(r.get(player_col) or "").strip().lower() if player_col else ""
        tm = _cfb_abbr(r.get(team_col) if team_col else "", norm_cfb_team_abbr)
        conf = conf_by_team.get(tm, "")
        # Require board team to match volume team (transfers stay blank until volume updates).
        if (pn, tm) not in team_rank_maps.get(share_c, {}):
            continue
        team_r[pos] = team_rank_maps[share_c][(pn, tm)]
        if (pn, conf) in conf_rank_maps.get(share_c, {}):
            conf_r[pos] = conf_rank_maps[share_c][(pn, conf)]
        if (pn, tm) in nat_rank_maps.get(share_c, {}):
            nat_r[pos] = nat_rank_maps[share_c][(pn, tm)]  # type: ignore[index]

    out["player_team_rank"] = team_r
    out["player_conf_rank"] = conf_r
    out["player_nat_rank"] = nat_r
    return out


def enrich_nfl_board(df: pd.DataFrame, repo: Path | None = None) -> pd.DataFrame:
    root = repo or REPO
    path = root / "Sports" / "NFL" / "data" / "nfl_team_unit_ranks.csv"
    out = df.copy()
    if not path.is_file():
        out["rank_note"] = RANK_NOTE
        return out
    from utils.nfl_espn_context import canon_nfl_abbr

    ranks = pd.read_csv(path, encoding="utf-8-sig")
    ranks["team"] = ranks["team"].map(canon_nfl_abbr)
    rmap = ranks.drop_duplicates("team").set_index("team")
    nat_size = int(rmap.attrs.get("nat_size") or rmap["nat_size"].iloc[0] if "nat_size" in rmap.columns else 32)
    if "nat_size" in ranks.columns:
        nat_size = int(pd.to_numeric(ranks["nat_size"], errors="coerce").dropna().iloc[0])

    team_col = next((c for c in ("team", "team_abbr", "Team") if c in out.columns), None)
    opp_col = next(
        (c for c in ("opp_team", "opponent", "Opp", "opp", "Opponent") if c in out.columns),
        None,
    )
    prop_col = next(
        (c for c in ("prop_type", "prop", "Prop", "stat_type") if c in out.columns), None
    )
    side_col = next(
        (
            c
            for c in (
                "final_bet_direction",
                "direction",
                "Direction",
                "bet_direction",
                "side",
            )
            if c in out.columns
        ),
        None,
    )
    line_col = next((c for c in ("line", "Line", "line_score") if c in out.columns), None)
    player_col = next((c for c in ("player", "Player", "player_name") if c in out.columns), None)

    miss: set[str] = set()
    own_off, own_off_c, opp_def, opp_def_c = [], [], [], []
    pts_off, pts_off_c, pts_def, pts_def_c = [], [], [], []
    match, match_both, asof, gp, conf_sz = [], [], [], [], []
    own_ypg_l, opp_ypg_l, nat_off_l, nat_def_l, own_vs_l, opp_vs_l = [], [], [], [], [], []

    off_map = {"pass": "pass_off_rank", "rush": "rush_off_rank", "points": "score_off_rank"}
    def_map = {"pass": "pass_def_rank", "rush": "rush_def_rank", "points": "score_def_rank"}
    conf_off = {"pass": "conf_pass_off_rank", "rush": "conf_rush_off_rank", "points": "conf_score_off_rank"}
    conf_def = {"pass": "conf_pass_def_rank", "rush": "conf_rush_def_rank", "points": "conf_score_def_rank"}
    ypg_off = {"pass": "pass_off_ypg", "rush": "rush_off_ypg", "points": "pf_pg"}
    ypg_def = {"pass": "opp_pass_ypg", "rush": "opp_rush_ypg", "points": "pa_pg"}
    # Fallbacks if defense ypg cols absent
    nat_off_avg = {
        k: float(pd.to_numeric(ranks[c], errors="coerce").mean())
        for k, c in ypg_off.items()
        if c in ranks.columns
    }
    nat_def_avg = {
        k: float(pd.to_numeric(ranks[c], errors="coerce").mean())
        for k, c in ypg_def.items()
        if c in ranks.columns
    }
    if "pa_pg" in ranks.columns and "points" not in nat_def_avg:
        nat_def_avg["points"] = float(pd.to_numeric(ranks["pa_pg"], errors="coerce").mean())

    for _, r in out.iterrows():
        if _is_combo_row(r, team_col=team_col, prop_col=prop_col, player_col=player_col):
            own_off.append("")
            own_off_c.append("")
            opp_def.append("")
            opp_def_c.append("")
            pts_off.append("")
            pts_off_c.append("")
            pts_def.append("")
            pts_def_c.append("")
            match.append("")
            match_both.append("")
            asof.append("")
            gp.append(None)
            conf_sz.append("")
            own_ypg_l.append(None)
            opp_ypg_l.append(None)
            nat_off_l.append(None)
            nat_def_l.append(None)
            own_vs_l.append(None)
            opp_vs_l.append(None)
            continue
        axis = _nfl_axis(r.get(prop_col) if prop_col else "")
        raw_team = str(r.get(team_col) or "") if team_col else ""
        raw_opp = str(r.get(opp_col) or "") if opp_col else ""
        if raw_team.strip().lower() in {"", "nan", "none", "nat"}:
            raw_team = ""
        if raw_opp.strip().lower() in {"", "nan", "none", "nat"}:
            raw_opp = ""
        t = canon_nfl_abbr(raw_team)
        o = canon_nfl_abbr(raw_opp)
        tr = rmap.loc[t] if t in rmap.index else None
        or_ = rmap.loc[o] if o in rmap.index else None
        if t and tr is None:
            miss.add(str(r.get(team_col)))
        if o and or_ is None:
            miss.add(str(r.get(opp_col)))

        def _g(row, col):
            if row is None or col not in row.index:
                return None
            return row[col]

        csz = _g(tr, "conf_size") or _g(or_, "conf_size") or 16
        oo = _g(tr, off_map.get(axis, "score_off_rank"))
        ooc = _g(tr, conf_off.get(axis, "conf_score_off_rank"))
        od = _g(or_, def_map.get(axis, "score_def_rank"))
        # pass_def_rank may live on defense csv merge — fall back score_def
        if od is None or (isinstance(od, float) and math.isnan(od)):
            od = _g(or_, "score_def_rank")
        odc = _g(or_, conf_def.get(axis, "conf_score_def_rank"))
        own_off.append(_fmt_rank(oo, nat_size))
        own_off_c.append(_fmt_rank(ooc, csz))
        opp_def.append(_fmt_rank(od, nat_size))
        opp_def_c.append(_fmt_rank(odc, csz))
        pts_off.append(_fmt_rank(_g(tr, "score_off_rank"), nat_size))
        pts_off_c.append(_fmt_rank(_g(tr, "conf_score_off_rank"), csz))
        pts_def.append(_fmt_rank(_g(or_, "score_def_rank"), nat_size))
        pts_def_c.append(_fmt_rank(_g(or_, "conf_score_def_rank"), csz))
        direction = str(r.get(side_col) or "").upper() if side_col else ""
        match.append(_matchup_support(direction, od, nat_size))
        match_both.append(_matchup_both(direction, oo, od, nat_size))
        asof.append(str(_g(tr, "rank_as_of") or _g(tr, "updated_at") or "")[:10])
        gp.append(_g(tr, "games") or _g(or_, "games"))
        conf_sz.append(csz)

        oy = _num(_g(tr, ypg_off.get(axis, "pf_pg")))
        dy = _num(_g(or_, ypg_def.get(axis, "pa_pg")))
        if dy is None:
            dy = _num(_g(or_, "pa_pg"))
        no = nat_off_avg.get(axis)
        nd = nat_def_avg.get(axis) or nat_def_avg.get("points")
        own_ypg_l.append(oy)
        opp_ypg_l.append(dy)
        nat_off_l.append(round(no, 2) if no is not None else None)
        nat_def_l.append(round(nd, 2) if nd is not None else None)
        own_vs_l.append(round(oy - no, 2) if oy is not None and no is not None else None)
        opp_vs_l.append(round(dy - nd, 2) if dy is not None and nd is not None else None)

    out["own_off_rank_nat"] = own_off
    out["own_off_rank_conf"] = own_off_c
    out["opp_def_rank_nat"] = opp_def
    out["opp_def_rank_conf"] = opp_def_c
    out["pts_off_rank_nat"] = pts_off
    out["pts_off_rank_conf"] = pts_off_c
    out["pts_def_rank_nat"] = pts_def
    out["pts_def_rank_conf"] = pts_def_c
    out["matchup_support"] = match
    out["matchup_both"] = match_both
    out["rank_as_of"] = asof
    out["rank_games"] = gp
    out["conference_size"] = conf_sz
    out["rank_nat_size"] = nat_size
    out["rank_note"] = RANK_NOTE
    out["own_off_ypg"] = own_ypg_l
    out["opp_def_ypg_allowed"] = opp_ypg_l
    out["nat_avg_off_ypg"] = nat_off_l
    out["nat_avg_def_ypg_allowed"] = nat_def_l
    out["own_off_ypg_vs_nat"] = own_vs_l
    out["opp_def_ypg_vs_nat"] = opp_vs_l
    out.attrs["unmatched_abbrevs"] = sorted(miss)

    gaps = []
    for _, r in out.iterrows():
        line = _num(r.get(line_col)) if line_col else None
        gaps.append(_gap_cols(r.to_dict(), line))
    gdf = pd.DataFrame(gaps)
    for c in gdf.columns:
        out[c] = gdf[c].values

    out = _attach_nfl_player_ranks(out, root)
    return out


def _attach_nfl_player_ranks(df: pd.DataFrame, repo: Path) -> pd.DataFrame:
    """Fill player_team_rank / player_conf_rank / player_nat_rank.

    Prefer step8 Team Rank + League Rank. Else rank by Prop Share % within
    team (and conference when team conference is known from unit ranks).
    For thin L5=5 exports, join Sports/NFL/data/nfl_player_prop_share.csv.
    """
    out = df.copy()
    n = len(out)
    team_r = [""] * n
    conf_r = [""] * n
    nat_r = [""] * n

    # Direct from step8 columns when present
    tr_col = next((c for c in ("Team Rank", "team_stat_rank", "team_rank") if c in out.columns), None)
    lr_col = next((c for c in ("League Rank", "league_stat_rank", "league_rank") if c in out.columns), None)
    share_col = next(
        (
            c
            for c in (
                "Prop Share %",
                "prop_share_pct",
                "Tgt Share L3",
                "Rush Att Share",
                "Rec Tgt Share",
            )
            if c in out.columns
        ),
        None,
    )
    team_col = next((c for c in ("Team", "team") if c in out.columns), None)
    prop_col = next((c for c in ("Prop", "prop", "prop_type") if c in out.columns), None)
    player_col = next((c for c in ("Player", "player") if c in out.columns), None)

    # Conference lookup from unit ranks
    conf_by_team: dict[str, str] = {}
    unit = repo / "Sports" / "NFL" / "data" / "nfl_team_unit_ranks.csv"
    if unit.is_file():
        from utils.nfl_espn_context import canon_nfl_abbr

        u = pd.read_csv(unit, encoding="utf-8-sig")
        if "team" in u.columns and "conference" in u.columns:
            for _, rr in u.iterrows():
                conf_by_team[canon_nfl_abbr(rr["team"])] = str(rr["conference"])

    # Share prop labels → board prop_type keys (and reverse aliases).
    _SHARE_PROP_ALIASES = {
        "pass_yards": "passing_yards",
        "passing_yards": "passing_yards",
        "pass_tds": "passing_tds",
        "passing_tds": "passing_tds",
        "pass_attempts": "pass_attempts",
        "rush_yards": "rushing_yards",
        "rushing_yards": "rushing_yards",
        "rush_attempts": "rush_attempts",
        "rush_tds": "rushing_tds",
        "receiving_yards": "receiving_yards",
        "receptions": "receptions",
        "rec_targets": "rec_targets",
        "receiving_tds": "receiving_tds",
        "kick_pts": "kicking_points",
        "kicking_points": "kicking_points",
        "kick_fg": "fg_made",
        "fg_made": "fg_made",
    }

    def _norm_share_prop(p: object) -> str:
        s = str(p or "").strip().lower().replace(" ", "_")
        return _SHARE_PROP_ALIASES.get(s, s)

    # Share-based ranks from full season share table (not just this board)
    share_team_rank: dict[tuple[str, str, str], str] = {}
    share_conf_rank: dict[tuple[str, str, str], str] = {}
    share_nat_rank: dict[tuple[str, str, str], str] = {}
    share_path = repo / "Sports" / "NFL" / "data" / "nfl_player_prop_share.csv"
    if share_path.is_file():
        sh = pd.read_csv(share_path, encoding="utf-8-sig")
        if {"player_norm", "team", "prop", "share_pct"}.issubset(sh.columns):
            sh = sh.copy()
            sh["_pn"] = sh["player_norm"].astype(str).str.strip().str.lower()
            sh["_tm"] = sh["team"].astype(str).str.strip().str.upper()
            sh["_pr"] = sh["prop"].map(_norm_share_prop)
            sh["_share"] = pd.to_numeric(sh["share_pct"], errors="coerce")
            sh["_conf"] = sh["_tm"].map(lambda t: conf_by_team.get(t, ""))
            sh = sh.dropna(subset=["_share"])
            for (tm, pr), g in sh.groupby(["_tm", "_pr"]):
                g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
                for i, (_, row) in enumerate(g2.iterrows(), start=1):
                    share_team_rank[(row["_pn"], tm, pr)] = f"{i}/{len(g2)}"
            for (conf, pr), g in sh.groupby(["_conf", "_pr"]):
                if not conf:
                    continue
                g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
                for i, (_, row) in enumerate(g2.iterrows(), start=1):
                    share_conf_rank[(row["_pn"], conf, pr)] = f"{i}/{len(g2)}"
            for pr, g in sh.groupby("_pr"):
                g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
                for i, (_, row) in enumerate(g2.iterrows(), start=1):
                    share_nat_rank[(row["_pn"], pr)] = f"{i}/{len(g2)}"

    # Also rank within this board by Prop Share % when present (fills gaps)
    if share_col and team_col and prop_col and player_col:
        work = out[[player_col, team_col, prop_col, share_col]].copy()
        work["_share"] = pd.to_numeric(work[share_col], errors="coerce")
        work = work.dropna(subset=["_share"])
        work["_pn"] = work[player_col].astype(str).str.strip().str.lower()
        work["_tm"] = work[team_col].astype(str).str.strip().str.upper()
        work["_pr"] = (
            work[prop_col].astype(str).str.strip().str.lower().str.replace(" ", "_", regex=False)
        )
        work["_conf"] = work["_tm"].map(lambda t: conf_by_team.get(t, ""))
        for (tm, pr), g in work.groupby(["_tm", "_pr"]):
            g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
            for i, (_, row) in enumerate(g2.iterrows(), start=1):
                share_team_rank.setdefault((row["_pn"], tm, pr), f"{i}/{len(g2)}")
        for (conf, pr), g in work.groupby(["_conf", "_pr"]):
            if not conf:
                continue
            g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
            for i, (_, row) in enumerate(g2.iterrows(), start=1):
                share_conf_rank.setdefault((row["_pn"], conf, pr), f"{i}/{len(g2)}")
        for pr, g in work.groupby("_pr"):
            g2 = g.sort_values("_share", ascending=False).drop_duplicates("_pn")
            for i, (_, row) in enumerate(g2.iterrows(), start=1):
                share_nat_rank.setdefault((row["_pn"], pr), f"{i}/{len(g2)}")

    for pos, (_, r) in enumerate(out.iterrows()):
        if player_col and team_col and prop_col and _is_combo_row(
            r, team_col=team_col, prop_col=prop_col, player_col=player_col
        ):
            continue
        tr = _num(r.get(tr_col)) if tr_col else None
        lr = _num(r.get(lr_col)) if lr_col else None
        pn = str(r.get(player_col) or "").strip().lower() if player_col else ""
        tm = str(r.get(team_col) or "").strip().upper() if team_col else ""
        pr = _norm_share_prop(r.get(prop_col) if prop_col else "")
        conf = conf_by_team.get(tm, "")

        if (pn, tm, pr) in share_team_rank:
            team_r[pos] = share_team_rank[(pn, tm, pr)]
        elif tr is not None:
            team_r[pos] = str(int(tr))

        if (pn, conf, pr) in share_conf_rank:
            conf_r[pos] = share_conf_rank[(pn, conf, pr)]

        if (pn, pr) in share_nat_rank:
            nat_r[pos] = share_nat_rank[(pn, pr)]
        elif lr is not None:
            nat_r[pos] = f"{int(lr)}/32" if lr <= 32 else str(int(lr))

    out["player_team_rank"] = team_r
    out["player_conf_rank"] = conf_r
    out["player_nat_rank"] = nat_r
    return out


DISPLAY_RANK_COLS = [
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
]


def enrich_generic_board(
    df: pd.DataFrame, sport: str, repo: Path | None = None
) -> pd.DataFrame:
    """NBA/WNBA/NHL/MLB from Sports/<SP>/data/reference/*_team_unit_rankings.csv."""
    root = repo or REPO
    sp = str(sport or "").strip().upper()
    path = root / "Sports" / sp / "data" / "reference" / f"{sp.lower()}_team_unit_rankings.csv"
    out = df.copy()
    for c in DISPLAY_RANK_COLS:
        if c not in out.columns:
            out[c] = "" if c != "rank_note" else RANK_NOTE
    out["rank_note"] = RANK_NOTE
    out.attrs["unmatched_abbrevs"] = []
    if not path.is_file():
        out["rank_note"] = RANK_NOTE + f" | {sp} rank file missing"
        return out
    ranks = pd.read_csv(path, encoding="utf-8-sig")
    if ranks.empty or "team_abbr" not in ranks.columns:
        out["rank_note"] = RANK_NOTE + f" | {sp} rank file empty"
        return out
    ranks["_abbr"] = ranks["team_abbr"].astype(str).str.upper().str.strip()
    rmap = ranks.drop_duplicates("_abbr").set_index("_abbr")
    nat_size = int(rmap["nat_size"].iloc[0]) if "nat_size" in rmap.columns else len(rmap)
    team_col = next((c for c in ("team", "Team", "team_abbr") if c in out.columns), None)
    opp_col = next(
        (c for c in ("opp_team", "Opp", "opponent", "opp", "Opponent") if c in out.columns),
        None,
    )
    side_col = next(
        (
            c
            for c in ("final_bet_direction", "direction", "Direction", "side")
            if c in out.columns
        ),
        None,
    )
    line_col = next((c for c in ("line", "Line", "line_score") if c in out.columns), None)
    miss: set[str] = set()
    own_off, own_off_c, opp_def, opp_def_c = [], [], [], []
    pts_off, pts_off_c, pts_def, pts_def_c = [], [], [], []
    match, asof, gp, conf_sz = [], [], [], []
    for _, r in out.iterrows():
        t = str(r.get(team_col) or "").upper().strip() if team_col else ""
        o = str(r.get(opp_col) or "").upper().strip() if opp_col else ""
        tr = rmap.loc[t] if t in rmap.index else None
        or_ = rmap.loc[o] if o in rmap.index else None
        if t and tr is None:
            miss.add(str(r.get(team_col)))
        if o and or_ is None:
            miss.add(str(r.get(opp_col)))

        def _g(row, col):
            if row is None or col not in row.index:
                return None
            return row[col]

        csz = _g(tr, "conference_size") or _g(or_, "conference_size") or ""
        oo = _g(tr, "off_points_rank")
        ooc = _g(tr, "off_points_rank_conf")
        od = _g(or_, "def_points_rank")
        odc = _g(or_, "def_points_rank_conf")
        own_off.append(_fmt_rank(oo, nat_size))
        own_off_c.append(_fmt_rank(ooc, csz))
        opp_def.append(_fmt_rank(od, nat_size))
        opp_def_c.append(_fmt_rank(odc, csz))
        pts_off.append(_fmt_rank(oo, nat_size))
        pts_off_c.append(_fmt_rank(ooc, csz))
        pts_def.append(_fmt_rank(od, nat_size))
        pts_def_c.append(_fmt_rank(odc, csz))
        direction = str(r.get(side_col) or "").upper() if side_col else ""
        match.append(_matchup_support(direction, od, nat_size, own_off_rank=oo))
        asof.append(str(_g(tr, "rank_as_of") or _g(tr, "updated_at") or "")[:10])
        gp.append(_g(tr, "games") or _g(or_, "games"))
        conf_sz.append(csz)
    out["own_off_rank_nat"] = own_off
    out["own_off_rank_conf"] = own_off_c
    out["opp_def_rank_nat"] = opp_def
    out["opp_def_rank_conf"] = opp_def_c
    out["pts_off_rank_nat"] = pts_off
    out["pts_off_rank_conf"] = pts_off_c
    out["pts_def_rank_nat"] = pts_def
    out["pts_def_rank_conf"] = pts_def_c
    out["matchup_support"] = match
    out["rank_as_of"] = asof
    out["rank_games"] = gp
    out["conference_size"] = conf_sz
    out["rank_nat_size"] = nat_size
    out["rank_note"] = RANK_NOTE
    out.attrs["unmatched_abbrevs"] = sorted(miss)
    gaps = []
    for _, r in out.iterrows():
        line = _num(r.get(line_col)) if line_col else None
        gaps.append(_gap_cols(r.to_dict(), line))
    gdf = pd.DataFrame(gaps)
    for c in gdf.columns:
        out[c] = gdf[c].values
    return out


def enrich_cbb_board(df: pd.DataFrame, repo: Path | None = None) -> pd.DataFrame:
    """CBB: national defense from cbb_def_rankings.csv; offense when unit file exists."""
    root = repo or REPO
    unit = root / "Sports" / "CBB" / "data" / "reference" / "cbb_team_unit_rankings.csv"
    if unit.is_file():
        # Same schema as NBA generic file
        return enrich_generic_board(df, "CBB", repo=root)

    # Fallback: defense-only from legacy overall ranks (1 = best allowed pts)
    path = root / "Sports" / "CBB" / "data" / "reference" / "cbb_def_rankings.csv"
    out = df.copy()
    for c in DISPLAY_RANK_COLS:
        if c not in out.columns:
            out[c] = "" if c != "rank_note" else RANK_NOTE
    out["rank_note"] = RANK_NOTE + " | CBB defense from cbb_def_rankings (offense pending unit file)"
    out.attrs["unmatched_abbrevs"] = []
    if not path.is_file():
        return out
    try:
        from Sports.CBB.scripts.pipeline.step3b_attach_def_rankings import ABBR_TO_SR
    except Exception:
        ABBR_TO_SR = {}
    ranks = pd.read_csv(path, encoding="utf-8-sig")
    nat_size = len(ranks)
    name_to_rank = {
        str(r["sr_name"]).strip().lower(): int(r["overall_rank"])
        for _, r in ranks.iterrows()
        if pd.notna(r.get("overall_rank"))
    }
    team_col = next((c for c in ("team", "Team", "team_abbr") if c in out.columns), None)
    opp_col = next(
        (c for c in ("opp_team", "Opp", "opponent", "opp") if c in out.columns), None
    )
    side_col = next(
        (c for c in ("direction", "Direction", "side", "final_bet_direction") if c in out.columns),
        None,
    )
    miss: set[str] = set()
    opp_defs, matches = [], []
    for _, r in out.iterrows():
        raw_opp = str(r.get(opp_col) or "").strip() if opp_col else ""
        sr = ABBR_TO_SR.get(raw_opp.upper(), raw_opp)
        rk = name_to_rank.get(str(sr).strip().lower())
        if raw_opp and rk is None:
            miss.add(raw_opp)
        opp_defs.append(_fmt_rank(rk, nat_size) if rk is not None else "")
        direction = str(r.get(side_col) or "").upper() if side_col else ""
        matches.append(_matchup_support(direction, rk, nat_size) if rk is not None else "MIXED")
    out["opp_def_rank_nat"] = opp_defs
    out["pts_def_rank_nat"] = opp_defs
    out["matchup_support"] = matches
    out["rank_nat_size"] = nat_size
    out["rank_as_of"] = ""
    out.attrs["unmatched_abbrevs"] = sorted(miss)
    return out


def enrich_board(df: pd.DataFrame, sport: str, repo: Path | None = None) -> pd.DataFrame:
    sp = str(sport or "").strip().upper()
    if sp in {"CFB", "CFB1H"}:
        return enrich_cfb_board(df, repo=repo)
    if sp in {"NFL", "NFLP"}:
        return enrich_nfl_board(df, repo=repo)
    if sp in {"CBB", "WCBB"}:
        return enrich_cbb_board(df, repo=repo)
    if sp in {"NBA"}:
        return enrich_generic_board(df, sp, repo=repo)
    if sp in {"WNBA", "NHL", "MLB"}:
        # Stubs only — do not pretend ranks exist until game-log tables land.
        out = df.copy()
        for c in DISPLAY_RANK_COLS:
            if c not in out.columns:
                out[c] = "" if c != "rank_note" else RANK_NOTE
        out["rank_note"] = (
            RANK_NOTE + f" | {sp} ranks blocked: game-log table missing (stub only)"
        )
        out.attrs["unmatched_abbrevs"] = []
        return out
    out = df.copy()
    for c in DISPLAY_RANK_COLS:
        if c not in out.columns:
            out[c] = "" if c != "rank_note" else RANK_NOTE
    out["rank_note"] = RANK_NOTE + f" | {sp} team ranks not configured"
    out.attrs["unmatched_abbrevs"] = []
    return out


def empty_rank_count(df: pd.DataFrame) -> int:
    """Count rows missing own_off_rank_nat (combo team rows with '/' are excluded)."""
    if "own_off_rank_nat" not in df.columns:
        return len(df)
    s = df["own_off_rank_nat"].astype(str).str.strip()
    empty = (s == "") | (s.str.lower().isin(["nan", "none", "nat"]))
    team_col = next((c for c in ("team", "Team", "team_abbr") if c in df.columns), None)
    if team_col:
        combo = df[team_col].astype(str).str.contains("/", regex=False)
        empty = empty & ~combo
    return int(empty.sum())
