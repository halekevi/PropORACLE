"""CFB Goblin OVER forward freeze. Pre-registered 2026-10-30. Logged only.

Amendment 2026-10-30b: Pass+Rush own-L5; futility checkpoints; 2027 clock.
Amendment 2026-10-30c: team-scoped grading (BSU↔BOIS); Pass+Rush missing
component → 0 when carried; own-L5 current-season only; one-shot futility
evals at first n≥50 and n≥70.
Amendment 2026-10-30d: zero-fill requires player on board team (not name
anywhere); own-L5 name-only path fails when box team_abbr is blank.
See ml/prereg/cfb_goblin_forward_2026-10-30.md.
Amendment 2026-10-30d: Goblin/Demon default side=OVER (step5b has no Direction);
leg team prefers team_abbr so grade_pending never falls back to name-only.
Amendment 2026-10-30e: completeness guard when cover-gated arms log 0 despite
L5=5 candidates; slip ids continue across reruns; legs stamp board_sha;
PropORACLE track_comparison.jsonl is canonical (mirror to main_cp after runs).
Amendment 2026-10-30f: log l5_sample_n + prior_season_fill from the board row
so early-season PRIOR_* pads are separable from current-season face L5=5.

Arms:
  receptions_l5eq5         Receptions Goblin OVER, step8 L5=5
  rush_yds_stack           Rush Yards Goblin OVER, step8 L5=5 + cover + D
  pass_yds_l5_cover        Pass Yards Goblin OVER, step8 L5=5 + cover (skip D)
  pass_rush_own_l5_cover   Pass+Rush Goblin OVER, own-L5=5 + own cover

Receiving Yards is excluded. Nothing here is placed or on /tickets.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from itertools import combinations
from pathlib import Path
from typing import Any

from utils.cfb_keep_gates import cfb_pass_yards_goblin_skip_d
from utils.cfb_playoff_metadata import cfb_abbr_lookup_keys
from utils.comparison_tracks import wilson_band
from utils.prop_norm import canon_prop
from utils.scraped_quote import is_real_scraped_quote, real_scraped_payout_x
from utils.ticket_70_pool import directional_l5

TRACK = "cfb_goblin_forward"
# Manual play cards (exact faces) share team-scoped grading with the forward track.
GRADE_TRACKS = frozenset({TRACK, "cfb_manual_card"})
PREREG_DATE = "2026-10-30"
AMENDMENT = "2026-10-30f"
_PRIOR_FILL_FLAGS = frozenset({"PRIOR_SEASON_FILL", "PRIOR_SEASON_L5"})
FLAT_GOBLIN2_X = 1.40
BREAKEVEN_FLAT = FLAT_GOBLIN2_X**-0.5  # ~0.8452
BAR_DECIDED = 100
FUTILITY_CHECKPOINTS = (50, 70)

# Canonical forward log lives next to the tree that runs goblin70 (this repo).
# Mirror CFB forward rows into PropORACLE_main_cp after edits so weekly reads agree.

# Actuals prop keys used when composing Pass+Rush.
_PASS_KEYS = ("passing_yards", "pass_yds", "pass yards")
_RUSH_KEYS = ("rushing_yards", "rush_yds", "rush yards")

COVER_FLOOR: dict[str, float] = {
    "pass_yds": 15.0,
    "rush_yds": 8.0,
    "rec_yds": 8.0,
    "receptions": 0.8,
    "rec": 0.8,
    "pass_rush_yds": 15.0,
}

ARMS: dict[str, dict[str, Any]] = {
    "receptions_l5eq5": {
        "prop": "rec",
        "l5_source": "step8",
        "need_cover": False,
        "need_d": False,
        "skip_d": False,
        "need_own_l5": False,
    },
    "rush_yds_stack": {
        "prop": "rush_yds",
        "l5_source": "step8",
        "need_cover": True,
        "need_d": True,
        "skip_d": False,
        "need_own_l5": False,
    },
    "pass_yds_l5_cover": {
        "prop": "pass_yds",
        "l5_source": "step8",
        "need_cover": True,
        "need_d": False,
        "skip_d": True,
        "need_own_l5": False,
    },
    "pass_rush_own_l5_cover": {
        "prop": "pass_rush_yds",
        "l5_source": "own_l5",
        "need_cover": False,  # own cover, not step8 edge
        "need_d": False,
        "skip_d": False,
        "need_own_l5": True,
    },
}

_ROOT = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")
_LOG = _ROOT / "data" / "reports" / "track_comparison.jsonl"
_PRE_TIP = _ROOT / "data" / "ledger" / "pre_tip"
_VOID = {
    "void",
    "dnp",
    "no_actual",
    "not_on_game_roster",
    "player_not_found",
    "no_player",
    "name_mismatch",
    "minutes_unknown",
}


def _f(raw: object) -> float | None:
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _fold(s: object) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(s or "").lower())


def _norm_player(s: object) -> str:
    t = str(s or "")
    t = t.casefold().replace("'", "").replace(".", " ").replace("-", " ")
    t = re.sub(r"[^a-z0-9\s]", "", t)
    return re.sub(r"\s+", " ", t).strip()


def _sport(row: dict[str, Any]) -> str:
    return str(row.get("sport") or row.get("league") or "").strip().upper()


def _pick(row: dict[str, Any]) -> str:
    raw = str(row.get("pick_type") or row.get("Pick Type") or "").strip().lower()
    if "goblin" in raw:
        return "Goblin"
    if "demon" in raw:
        return "Demon"
    if "standard" in raw:
        return "Standard"
    return ""


def _side(row: dict[str, Any]) -> str:
    raw = str(
        row.get("side")
        or row.get("direction")
        or row.get("Direction")
        or row.get("final_bet_direction")
        or row.get("bet_direction")
        or ""
    ).strip().upper()
    if raw in {"O", "OVER", "MORE"}:
        return "OVER"
    if raw in {"U", "UNDER", "LESS"}:
        return "UNDER"
    # PrizePicks Goblin/Demon faces are Over-only; step5b often has no Direction col.
    pick = _pick(row)
    if pick in {"Goblin", "Demon"}:
        return "OVER"
    return ""


def _prop(row: dict[str, Any]) -> str:
    return canon_prop("CFB", row.get("prop") or row.get("prop_type") or row.get("Prop"))


def game_date_et(row: dict[str, Any]) -> str:
    for k in (
        "game_date",
        "Game Date",
        "start_date",
        "slate_date",
        "start_time",
        "Game Time",
        "game_time",
    ):
        s = str(row.get(k) or "").strip()
        if not s or s.lower() in {"nan", "none", "nat"}:
            continue
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s[:10]):
            return s[:10]
        if re.fullmatch(r"\d{8}", s):
            return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
        # ISO tip times: 2026-10-31T22:00:00.000-04:00
        if len(s) >= 10 and s[4] == "-" and s[7] == "-":
            return s[:10]
    return ""


def _edge(row: dict[str, Any]) -> float | None:
    for k in ("edge", "Edge", "cover", "gap", "l5_gap"):
        v = _f(row.get(k))
        if v is not None:
            return v
    avg = _f(row.get("avg_l5") or row.get("l5_avg") or row.get("last5_avg"))
    line = _f(row.get("line"))
    if avg is not None and line is not None:
        return avg - line
    return None


def cover_ok(row: dict[str, Any]) -> bool:
    prop = _prop(row)
    floor = COVER_FLOOR.get(prop)
    if floor is None:
        return False
    edge = _edge(row)
    return edge is not None and edge >= floor


def d_pass(row: dict[str, Any]) -> bool:
    if cfb_pass_yards_goblin_skip_d(row):
        return True
    raw = str(row.get("def_tier") or row.get("def") or row.get("d") or "").strip()
    if _side(row) == "OVER":
        return bool(re.search(r"weak|below", raw, re.I))
    if _side(row) == "UNDER":
        return bool(re.search(r"elite|above", raw, re.I))
    return False


def _box_path() -> Path | None:
    for p in (
        _MAIN / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv",
        _ROOT / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv",
    ):
        if p.is_file():
            return p
    return None


def _team_match(board_team: object, actuals_team: object) -> bool:
    """BSU↔BOIS etc. Empty board team → no match (refuse name-only grade)."""
    b = cfb_abbr_lookup_keys(board_team)
    a = cfb_abbr_lookup_keys(actuals_team)
    if not b or not a:
        return False
    return bool(b & a)


def _season_start(game_date: str) -> str:
    """CFB season opens ~Aug 1. Oct 2026 → 2026-08-01; Jan 2027 → 2026-08-01."""
    try:
        y, m, _d = (int(x) for x in game_date[:10].split("-"))
    except ValueError:
        return ""
    if m >= 8:
        return f"{y}-08-01"
    return f"{y - 1}-08-01"


@lru_cache(maxsize=1)
def _team_id_to_abbr() -> dict[str, str]:
    out: dict[str, str] = {}
    for root in (_MAIN, _ROOT):
        p = root / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv"
        if not p.is_file():
            continue
        try:
            import pandas as pd

            df = pd.read_csv(p, usecols=["team_id", "team_abbr"])
        except Exception:
            continue
        for r in df.itertuples(index=False):
            tid = str(getattr(r, "team_id", "") or "").strip()
            abbr = str(getattr(r, "team_abbr", "") or "").strip().upper()
            if tid and abbr:
                out[tid] = abbr
        if out:
            break
    return out


@lru_cache(maxsize=1)
def _pass_rush_history() -> dict[str, list[tuple[str, float, str]]]:
    """player_norm -> [(game_date, pass+rush yards, team_abbr), ...] oldest→newest."""
    path = _box_path()
    out: dict[str, list[tuple[str, float, str]]] = {}
    if path is None:
        return out
    import pandas as pd

    df = pd.read_csv(path, low_memory=False)
    if "player_norm" not in df.columns:
        return out
    id_map = _team_id_to_abbr()
    df["game_date"] = df["game_date"].astype(str).map(
        lambda s: f"{s[:4]}-{s[4:6]}-{s[6:8]}" if re.fullmatch(r"\d{8}", str(s).strip()) else str(s)[:10]
    )
    py = pd.to_numeric(df.get("PASS_YDS"), errors="coerce").fillna(0.0)
    ry = pd.to_numeric(df.get("RUSH_YDS"), errors="coerce").fillna(0.0)
    teams = [
        id_map.get(str(tid).strip(), "")
        for tid in (df["team_id"].tolist() if "team_id" in df.columns else [""] * len(df))
    ]
    df = df.assign(pass_rush=py + ry, pn=df["player_norm"].map(_norm_player), team_abbr=teams)
    for pn, g in df.groupby("pn"):
        if not pn:
            continue
        rows = sorted(
            (
                (str(d)[:10], float(v), str(t or "").upper())
                for d, v, t in zip(
                    g["game_date"].tolist(), g["pass_rush"].tolist(), g["team_abbr"].tolist()
                )
                if str(d)[:10]
            ),
            key=lambda x: x[0],
        )
        out[str(pn)] = rows
    return out


def own_l5_pass_rush(row: dict[str, Any]) -> dict[str, Any]:
    """Own-L5 from current-season box prior-5 for Pass+Rush.

    Amendment 2026-10-30c: season filter (no 2025 pad into 2026), team-scope
    when board team + box team_abbr resolve. Cross-season windows are tagged
    and do not clear the gate.
    """
    line = _f(row.get("line"))
    gd = game_date_et(row)
    pn = _norm_player(row.get("player"))
    board_team = (
        row.get("team_abbr") or row.get("Team") or row.get("team") or row.get("pp_team") or ""
    )
    empty = {
        "own_l5_prior_n": 0,
        "own_l5_eq5": False,
        "own_l5_cover": False,
        "own_l5_worst_gap": None,
        "own_l5_valid": False,
        "own_l5_priors": [],
        "own_l5_cross_season": False,
        "own_l5_team_scoped": False,
        "own_l5_multi_team": False,
        "own_l5_blank_team": False,
        "own_l5_dates": [],
    }
    if line is None or not gd or not pn:
        return empty
    season0 = _season_start(gd)
    hist = _pass_rush_history().get(pn) or []
    all_prior = [r for r in hist if r[0] < gd]
    season_all = [r for r in all_prior if season0 and r[0] >= season0]
    team_season = [
        r for r in season_all if board_team and r[2] and _team_match(board_team, r[2])
    ]
    # Prefer team-scoped current-season. If thin (box team_id often wrong /
    # stale), fall back to name-only current-season and tag it.
    blank_team = False
    if len(team_season) >= 5:
        window_rows = team_season[-5:]
        team_scoped = True
        multi_team = False
    else:
        window_rows = season_all[-5:] if len(season_all) >= 5 else season_all
        team_scoped = False
        teams_in = {t for _d, _v, t in window_rows if t}
        blank_team = any(not t for _d, _v, t in window_rows)
        # Blank team_abbr can't separate namesakes — refuse the name-only path.
        multi_team = len(teams_in) > 1 or blank_team
    cross = bool(all_prior) and (
        not season_all or any(r[0] < season0 for r in all_prior if season0)
    )
    # Prior-season games never enter the gate window.
    window = [v for _d, v, _t in window_rows]
    dates = [d for d, _v, _t in window_rows]
    if len(window) < 5 or multi_team:
        return {
            **empty,
            "own_l5_prior_n": len(window),
            "own_l5_priors": window,
            "own_l5_cross_season": cross and len(window) < 5,
            "own_l5_team_scoped": team_scoped,
            "own_l5_multi_team": multi_team and not blank_team,
            "own_l5_blank_team": blank_team,
            "own_l5_dates": dates,
        }
    gaps = [v - line for v in window]
    worst = min(gaps)
    floor = COVER_FLOOR["pass_rush_yds"]
    return {
        "own_l5_prior_n": 5,
        "own_l5_eq5": all(v > line for v in window),
        "own_l5_cover": worst >= floor,
        "own_l5_worst_gap": round(worst, 2),
        "own_l5_valid": True,
        "own_l5_priors": window,
        "own_l5_cross_season": False,
        "own_l5_team_scoped": team_scoped,
        "own_l5_multi_team": False,
        "own_l5_blank_team": False,
        "own_l5_dates": dates,
    }


def _with_side(row: dict[str, Any]) -> dict[str, Any]:
    if str(row.get("side") or "").strip():
        return row
    side = _side(row)
    if not side:
        return row
    out = dict(row)
    out["side"] = side
    return out


def _read_log(path: Path = _LOG) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.is_file():
        return rows
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(rec, dict):
            rows.append(rec)
    return rows


def _write_log(rows: list[dict[str, Any]], path: Path = _LOG) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows),
        encoding="utf-8",
    )


def _arm_breakeven(rows: list[dict[str, Any]], arm: str) -> tuple[float, float, bool]:
    slips = [
        r
        for r in rows
        if r.get("track") == TRACK
        and r.get("kind") == "slip"
        and r.get("arm") == arm
        and str(r.get("game_date") or "") > PREREG_DATE
    ]
    real_quotes = [
        q
        for s in slips
        if is_real_scraped_quote(s.get("payout_source"), s.get("captured_at"))
        for q in [real_scraped_payout_x(s)]
        if q
    ]
    if real_quotes:
        quote = sorted(real_quotes)[len(real_quotes) // 2]
        return quote, quote**-0.5, True
    return FLAT_GOBLIN2_X, BREAKEVEN_FLAT, False


def _checkpoint_evals(rows: list[dict[str, Any]], arm: str) -> set[int]:
    out: set[int] = set()
    for r in rows:
        if (
            r.get("track") == TRACK
            and r.get("kind") == "futility_checkpoint"
            and r.get("arm") == arm
        ):
            try:
                out.add(int(r.get("checkpoint")))
            except (TypeError, ValueError):
                continue
    return out


def futility_killed_arms(rows: list[dict[str, Any]] | None = None) -> dict[str, dict[str, Any]]:
    """Arms killed only at one-shot n=50 / n=70 checkpoint evals (amendment c)."""
    rows = rows if rows is not None else _read_log()
    killed: dict[str, dict[str, Any]] = {}
    for r in rows:
        if (
            r.get("track") == TRACK
            and r.get("kind") == "arm_status"
            and r.get("futility_kill")
        ):
            arm = str(r.get("arm") or "")
            if arm:
                killed[arm] = {
                    "n": r.get("n_decided"),
                    "hits": r.get("hits"),
                    "wilson_hi": r.get("wilson_hi"),
                    "breakeven": r.get("breakeven"),
                    "checkpoint": r.get("checkpoint"),
                    "at": r.get("as_of"),
                }
    return killed


def evaluate_futility_checkpoints(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Evaluate each arm once when n first reaches 50 and once at 70.

    Does not re-test on later weekly runs. Kill only if Wilson hi < BE at
    that single look.
    """
    now = datetime.now(timezone.utc).isoformat()
    new_rows: list[dict[str, Any]] = []
    killed = futility_killed_arms(rows)
    for arm in ARMS:
        if arm in killed:
            continue
        legs = [
            r
            for r in rows
            if r.get("track") == TRACK
            and r.get("kind") == "leg"
            and r.get("arm") == arm
            and str(r.get("game_date") or "") > PREREG_DATE
            and str(r.get("result") or "").upper() in {"HIT", "MISS"}
        ]
        n = len(legs)
        hits = sum(1 for r in legs if str(r.get("result")).upper() == "HIT")
        done = _checkpoint_evals(rows + new_rows, arm)
        _quote, be, _real = _arm_breakeven(rows, arm)
        for cp in FUTILITY_CHECKPOINTS:
            if cp in done or n < cp:
                continue
            band = wilson_band(hits, n)
            whi = band[1] if band else None
            wlo = band[0] if band else None
            kill = bool(whi is not None and whi < be)
            eval_rec = {
                "track": TRACK,
                "kind": "futility_checkpoint",
                "arm": arm,
                "checkpoint": cp,
                "n_decided": n,
                "hits": hits,
                "rate": None if n == 0 else round(hits / n, 4),
                "wilson_lo": None if wlo is None else round(wlo, 4),
                "wilson_hi": None if whi is None else round(whi, 4),
                "breakeven": round(be, 4),
                "quote": _quote,
                "kill": kill,
                "as_of": now,
                "prereg": PREREG_DATE,
                "amendment": AMENDMENT,
            }
            new_rows.append(eval_rec)
            if kill:
                kill_rec = {
                    "track": TRACK,
                    "kind": "arm_status",
                    "arm": arm,
                    "futility_kill": True,
                    "checkpoint": cp,
                    "n_decided": n,
                    "hits": hits,
                    "wilson_hi": None if whi is None else round(whi, 4),
                    "breakeven": round(be, 4),
                    "rate": None if n == 0 else round(hits / n, 4),
                    "as_of": now,
                    "prereg": PREREG_DATE,
                    "amendment": AMENDMENT,
                }
                new_rows.append(kill_rec)
                killed[arm] = {
                    "n": n,
                    "hits": hits,
                    "wilson_hi": kill_rec["wilson_hi"],
                    "breakeven": kill_rec["breakeven"],
                    "checkpoint": cp,
                    "at": now,
                }
                break  # arm dead; no further checkpoints
    return new_rows, killed


def arm_for(row: dict[str, Any], *, killed: set[str] | None = None) -> tuple[str, str]:
    """Return (arm_id, reject_reason). reject_reason empty when ok."""
    row = _with_side(row)
    if _sport(row) not in {"CFB"}:
        return "", "not_cfb"
    if _pick(row) != "Goblin":
        return "", "not_goblin"
    if _side(row) != "OVER":
        return "", "not_over"
    prop = _prop(row)
    if prop == "rec_yds":
        return "", "rec_yds_excluded"
    if prop == "player_td":
        return "", "player_td_faded"
    gd = game_date_et(row)
    if not gd:
        return "", "no_game_date"
    if gd <= PREREG_DATE:
        return "", "game_before_prereg"

    for arm_id, spec in ARMS.items():
        if prop != spec["prop"]:
            continue
        if killed and arm_id in killed:
            return "", "futility_killed"
        if spec.get("need_own_l5"):
            own = own_l5_pass_rush(row)
            if not own["own_l5_eq5"]:
                return "", "own_l5_lt_5"
            if not own["own_l5_cover"]:
                return "", "own_l5_cover_fail"
            return arm_id, ""
        l5 = directional_l5(row)
        if l5 is None or l5 < 5:
            return "", "l5_lt_5"
        if spec["need_cover"] and not cover_ok(row):
            return "", "cover_fail"
        if spec["need_d"] and not d_pass(row):
            return "", "d_fail"
        return arm_id, ""
    return "", "prop_not_in_freeze"


def _leg_key(row: dict[str, Any], arm: str) -> str:
    return "|".join([arm, _fold(row.get("player")), _prop(row), game_date_et(row)])


def _season_l5_flag(row: dict[str, Any]) -> str:
    raw = (
        row.get("season_l5_flag")
        or row.get("Season L5 Flag")
        or row.get("SEASON_L5_FLAG")
        or ""
    )
    s = str(raw).strip()
    if s.lower() in {"", "nan", "none", "null"}:
        return ""
    return s


def _l5_sample_n(row: dict[str, Any]) -> float | None:
    raw = row.get("l5_sample_n")
    if raw is None:
        raw = row.get("L5 Sample N")
    if raw is None:
        raw = row.get("games_used")
    if raw is None:
        raw = row.get("Games Used")
    v = _f(raw)
    return v


def _prior_season_fill(row: dict[str, Any]) -> bool:
    return _season_l5_flag(row) in _PRIOR_FILL_FLAGS


def _leg_record(
    row: dict[str, Any],
    *,
    slate_date: str,
    arm: str,
    index: int,
    board_sha: str = "",
    board_sha_source: str = "",
    logged_at: str | None = None,
) -> dict[str, Any]:
    row = _with_side(row)
    prop = _prop(row)
    own = own_l5_pass_rush(row) if ARMS[arm].get("need_own_l5") else {}
    season_flag = _season_l5_flag(row)
    return {
        "date": slate_date,
        "game_date": game_date_et(row),
        "id": f"CFBG-{arm}-{slate_date}-{index}",
        "track": TRACK,
        "arm": arm,
        "kind": "leg",
        "board_sha": board_sha,
        "board_sha_source": board_sha_source or None,
        "logged_at": logged_at or datetime.now(timezone.utc).isoformat(),
        "placed": False,
        "ticket_track": "",
        "postseason": 0,
        "composition": "0S+1G",
        "n_legs": 1,
        "n_standard": 0,
        "n_goblin": 1,
        "player": row.get("player"),
        # Prefer abbr — actuals index + _team_match are abbr-keyed (BSU↔BOIS).
        "team": row.get("team_abbr")
        or row.get("Team")
        or row.get("team")
        or row.get("pp_team"),
        "opponent": row.get("opp_team_abbr")
        or row.get("opp_team")
        or row.get("opp")
        or row.get("pp_opp_team"),
        "sport": "CFB",
        "prop": row.get("prop"),
        "prop_canon": prop,
        "pick_type": "Goblin",
        "direction": "OVER",
        "line": _f(row.get("line")),
        "l5_source": ARMS[arm].get("l5_source"),
        "l5": directional_l5(row) if not ARMS[arm].get("need_own_l5") else None,
        # Current-season sample inside the face window (not padded to 5).
        "l5_sample_n": _l5_sample_n(row),
        "season_l5_flag": season_flag or None,
        "prior_season_fill": _prior_season_fill(row),
        "own_l5_prior_n": own.get("own_l5_prior_n"),
        "own_l5_eq5": own.get("own_l5_eq5"),
        "own_l5_cover": own.get("own_l5_cover"),
        "own_l5_worst_gap": own.get("own_l5_worst_gap"),
        "own_l5_cross_season": own.get("own_l5_cross_season"),
        "own_l5_team_scoped": own.get("own_l5_team_scoped"),
        "own_l5_multi_team": own.get("own_l5_multi_team"),
        "own_l5_blank_team": own.get("own_l5_blank_team"),
        "own_l5_dates": own.get("own_l5_dates"),
        "edge": _edge(row),
        "cover_ok": cover_ok(row) if not ARMS[arm].get("need_own_l5") else own.get("own_l5_cover"),
        "d_pass": d_pass(row),
        "d_skipped": bool(ARMS[arm].get("skip_d")),
        "def_tier": row.get("def_tier") or row.get("def"),
        "start_time": row.get("start_time"),
        "p": None,
        "p_source": "unpriced_forward_freeze",
        "quote": None,
        "payout_source": None,
        "captured_at": None,
        "real_quote": False,
        "scraped_payout": None,
        "ev": None,
        "dollar_test": False,
        "ev_label": "shadow",
        "stake": 20,
        "result": None,
        "exclude_from_book": True,
        "exclude_from_forward": False,
        "prereg": PREREG_DATE,
        "amendment": AMENDMENT,
    }


def _slips_for_arm(
    legs: list[dict[str, Any]], arm: str, *, slate_date: str, start_idx: int = 1
) -> list[dict[str, Any]]:
    pool = sorted(
        legs,
        key=lambda l: (
            -(l.get("own_l5_worst_gap") or l.get("l5") or 0),
            -(l.get("edge") or 0),
        ),
    )
    used: set[str] = set()
    out: list[dict[str, Any]] = []
    idx = start_idx
    for a, b in combinations(pool, 2):
        ka, kb = _fold(a["player"]), _fold(b["player"])
        if not ka or not kb or ka == kb or ka in used or kb in used:
            continue
        used.update({ka, kb})
        out.append(
            {
                "date": slate_date,
                "game_date": max(str(a["game_date"]), str(b["game_date"])),
                "id": f"CFBG2-{arm}-{slate_date}-{idx}",
                "track": TRACK,
                "arm": arm,
                "kind": "slip",
                "placed": False,
                "ticket_track": "",
                "postseason": 0,
                "composition": "0S+2G",
                "n_legs": 2,
                "n_standard": 0,
                "n_goblin": 2,
                "p_win": None,
                "quote": FLAT_GOBLIN2_X,
                "payout_source": "goblin_flat",
                "captured_at": None,
                "real_quote": False,
                "scraped_payout": None,
                "ev": None,
                "dollar_test": False,
                "ev_label": "shadow",
                "stake": 20,
                "result": None,
                "sports": ["CFB"],
                "legs": [
                    {
                        "id": l["id"],
                        "player": l["player"],
                        "sport": "CFB",
                        "prop": l["prop"],
                        "prop_canon": l["prop_canon"],
                        "pick_type": "Goblin",
                        "direction": "OVER",
                        "line": l["line"],
                    }
                    for l in (a, b)
                ],
                "exclude_from_book": True,
                "prereg": PREREG_DATE,
                "amendment": AMENDMENT,
            }
        )
        idx += 1
    return out


def _board_has_pick_type(board: list[dict[str, Any]]) -> bool:
    picks = {_pick(r) for r in board if _sport(r) == "CFB"}
    return "Goblin" in picks or "Demon" in picks or "Standard" in picks


def resolve_freeze_board_sha(slate_date: str) -> str | None:
    """Return ``freeze_pre_tip_board`` current ``content_sha256`` for CFB slate."""
    cur = _PRE_TIP / f"slate_date={slate_date}" / "sport=CFB" / "current.json"
    if not cur.is_file():
        return None
    try:
        raw = json.loads(cur.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    sha = str(raw.get("sha256") or "").strip()
    return sha or None


def board_content_sha(board: list[dict[str, Any]]) -> str:
    """Stable sha of CFB faces on the board (freeze-style content stamp).

    Not identical to ``freeze_pre_tip_board``'s full-parquet ``content_sha256``,
    but enough to tell two board snapshots apart when Receptions (or any face
    set) diverge. Prefer ``resolve_freeze_board_sha`` / an explicit freeze sha.
    """
    sports = {_sport(r) for r in board}
    sports.discard("")
    # step8 xlsx often has no Sport/League col — treat as CFB-only slate.
    cfb_only = not sports or sports <= {"CFB"}
    lines: list[str] = []
    for r in board:
        if not cfb_only and _sport(r) != "CFB":
            continue
        line_v = _f(r.get("line") if r.get("line") is not None else r.get("Line"))
        lines.append(
            "|".join(
                [
                    _fold(r.get("player") or r.get("Player")),
                    _prop(r),
                    str(line_v if line_v is not None else ""),
                    _pick(r),
                    _side(_with_side(r)),
                    str(
                        r.get("team_abbr") or r.get("team") or r.get("Team") or ""
                    ).strip().upper(),
                ]
            )
        )
    payload = "\n".join(sorted(lines)).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _next_slip_idx(rows: list[dict[str, Any]], arm: str, slate_date: str) -> int:
    """Continue slip numbering across reruns so ids never collide."""
    pat = re.compile(rf"^CFBG2-{re.escape(arm)}-{re.escape(slate_date)}-(\d+)$")
    top = 0
    for r in rows:
        if r.get("track") == TRACK and r.get("kind") == "slip":
            m = pat.match(str(r.get("id") or ""))
            if m:
                top = max(top, int(m.group(1)))
    return top + 1


def _completeness_check(
    board: list[dict[str, Any]],
    rows: list[dict[str, Any]],
    new_legs: list[dict[str, Any]],
    *,
    date: str,
) -> tuple[list[str], dict[str, Any]]:
    """Warn when an arm logged nothing although the board had candidates, or
    when the cover edge is mostly blank (the 2026-10-31 first-pass failure).
    """
    warnings: list[str] = []
    detail: dict[str, Any] = {}
    gdates: set[str] = set()
    for r in board:
        if _sport(r) == "CFB":
            gd = game_date_et(r)
            if gd and gd > PREREG_DATE:
                gdates.add(gd)
    for arm, spec in ARMS.items():
        cand = []
        for r in board:
            if _sport(r) != "CFB" or _pick(r) != "Goblin" or _side(r) != "OVER":
                continue
            if _prop(r) != spec["prop"]:
                continue
            gd = game_date_et(r)
            if not gd or gd <= PREREG_DATE:
                continue
            if not spec.get("need_own_l5"):
                l5 = directional_l5(_with_side(r))
                if l5 is None or l5 < 5:
                    continue
            cand.append(r)
        n_cand = len(cand)
        blank_edge = sum(1 for r in cand if _edge(r) is None) if spec.get("need_cover") else 0
        logged = sum(
            1
            for r in rows + new_legs
            if r.get("track") == TRACK
            and r.get("kind") == "leg"
            and r.get("arm") == arm
            and str(r.get("game_date") or "") in gdates
        )
        detail[arm] = {"candidates": n_cand, "logged": logged, "blank_edge": blank_edge}
        if n_cand and logged == 0:
            warnings.append(
                f"{arm}: board has {n_cand} Goblin OVER candidates but 0 logged "
                f"({blank_edge} with blank edge)"
            )
        elif spec.get("need_cover") and n_cand and blank_edge * 2 >= n_cand:
            warnings.append(
                f"{arm}: cover edge blank on {blank_edge}/{n_cand} candidates; legs may be under-logged"
            )
    return warnings, detail


def record_cfb_goblin_forward(
    board: list[dict[str, Any]],
    *,
    date: str,
    log_path: Path | None = None,
    board_sha: str | None = None,
) -> dict[str, Any]:
    """Log new CFB forward legs/slips.

    ``board_sha`` may be a ``freeze_pre_tip_board`` ``content_sha256`` when the
    caller has one. Else prefer the slate's current freeze sha; last resort is
    a face-set digest from ``board_content_sha``.
    """
    path = log_path or _LOG
    rows = _read_log(path)
    futility_new, killed_map = evaluate_futility_checkpoints(rows)
    if futility_new:
        rows.extend(futility_new)
    killed = set(killed_map)
    face_ok = _board_has_pick_type(board)
    skipped: dict[str, int] = {}
    by_arm: dict[str, list[dict[str, Any]]] = {a: [] for a in ARMS}
    best: dict[str, dict[str, Any]] = {}

    if not face_ok:
        skipped["no_pick_type_on_cfb_board"] = 1
    else:
        for row in board:
            arm, reason = arm_for(row, killed=killed)
            if not arm:
                skipped[reason or "reject"] = skipped.get(reason or "reject", 0) + 1
                continue
            key = _leg_key(row, arm)
            line = _f(row.get("line"))
            prev = best.get(key)
            if prev is None or (
                line is not None and (prev.get("_line") is None or line < float(prev["_line"]))
            ):
                best[key] = {**row, "_line": line, "_arm": arm}

    existing_keys = {
        (
            str(r.get("arm") or ""),
            _fold(r.get("player")),
            str(r.get("prop_canon") or ""),
            str(r.get("game_date") or ""),
        )
        for r in rows
        if r.get("track") == TRACK and r.get("kind") == "leg"
    }

    caller_sha = (board_sha or "").strip()
    freeze_sha = resolve_freeze_board_sha(date)
    if caller_sha:
        board_sha = caller_sha
        board_sha_source = "caller"
    elif freeze_sha:
        board_sha = freeze_sha
        board_sha_source = "freeze_pre_tip_current"
    else:
        board_sha = board_content_sha(board)
        board_sha_source = "board_content_sha"

    logged_at = datetime.now(timezone.utc).isoformat()
    new_legs: list[dict[str, Any]] = []
    idx = sum(1 for r in rows if r.get("track") == TRACK and r.get("kind") == "leg") + 1
    for _key, row in sorted(best.items(), key=lambda kv: (_fold(kv[1].get("player")), _prop(kv[1]))):
        arm = str(row.get("_arm") or "")
        ek = (arm, _fold(row.get("player")), _prop(row), game_date_et(row))
        if ek in existing_keys:
            skipped["already_logged"] = skipped.get("already_logged", 0) + 1
            continue
        rec = _leg_record(
            row,
            slate_date=date,
            arm=arm,
            index=idx,
            board_sha=board_sha,
            board_sha_source=board_sha_source,
            logged_at=logged_at,
        )
        new_legs.append(rec)
        by_arm[arm].append(rec)
        idx += 1

    new_slips: list[dict[str, Any]] = []
    # Number slips against rows + already-built new_slips so multi-arm packs
    # in one call do not restart at 1.
    slip_rows = list(rows)
    for arm, legs in by_arm.items():
        packed = _slips_for_arm(
            legs, arm, slate_date=date, start_idx=_next_slip_idx(slip_rows, arm, date)
        )
        for s in packed:
            s["board_sha"] = board_sha
            s["board_sha_source"] = board_sha_source
            s["logged_at"] = logged_at
        new_slips.extend(packed)
        slip_rows.extend(packed)

    warnings, check_detail = _completeness_check(board, rows, new_legs, date=date)
    incomplete = bool(warnings) or not face_ok
    if warnings:
        import sys

        for w in warnings:
            print(f"[cfb_goblin_forward] INCOMPLETE: {w}", file=sys.stderr)

    run_check = []
    if warnings:
        run_check.append(
            {
                "track": TRACK,
                "kind": "run_check",
                "date": date,
                "incomplete": True,
                "warnings": warnings,
                "detail": check_detail,
                "board_sha": board_sha,
                "board_sha_source": board_sha_source,
                "as_of": datetime.now(timezone.utc).isoformat(),
                "prereg": PREREG_DATE,
                "amendment": AMENDMENT,
            }
        )

    if new_legs or new_slips or killed_map or run_check:
        rows.extend(new_legs)
        rows.extend(new_slips)
        rows.extend(run_check)
        _write_log(rows, path)
        _mirror_cfb_forward_to_main_cp(rows)

    return {
        "track": TRACK,
        "placed": False,
        "face_verified_board": face_ok,
        "n_legs": len(new_legs),
        "n_slips": len(new_slips),
        "by_arm": {a: sum(1 for l in new_legs if l["arm"] == a) for a in ARMS},
        "futility_killed": sorted(killed),
        "incomplete": incomplete,
        "warnings": warnings,
        "check_detail": check_detail,
        "board_sha": board_sha,
        "board_sha_source": board_sha_source,
        "skipped": skipped,
        "legs": new_legs,
        "slips": new_slips,
    }


def _mirror_cfb_forward_to_main_cp(rows: list[dict[str, Any]]) -> None:
    """Keep main_cp's track_comparison.jsonl CFB-forward slice in sync.

    Canonical writer is this tree's ``_LOG``. main_cp gets a replace of all
    ``cfb_goblin_forward`` rows so weekly reports there see the full set.
    """
    if _ROOT.resolve() == _MAIN.resolve():
        return
    dst = _MAIN / "data" / "reports" / "track_comparison.jsonl"
    if not dst.parent.is_dir():
        return
    other = _read_log(dst) if dst.is_file() else []
    kept = [r for r in other if r.get("track") != TRACK]
    cfb = [r for r in rows if r.get("track") == TRACK]
    _write_log(kept + cfb, dst)


def _grade_from_actual(actual: float | None, line: float | None) -> str | None:
    if actual is None or line is None:
        return None
    if actual > line:
        return "HIT"
    if actual < line:
        return "MISS"
    return "PUSH"


def _load_actuals_night(slate: str) -> dict[str, Any] | None:
    """Team-scoped actuals index for one slate date.

    values: list of (player_fold, prop_canon_or_raw, team, value)
    player_teams: player_fold -> set of teams that player appears on
    props_carried: set of raw/canon prop keys seen that night
    """
    for root in (_ROOT, _MAIN):
        p = root / "outputs" / slate / f"actuals_cfb_{slate}.csv"
        if not p.is_file() or p.stat().st_size <= 0:
            continue
        try:
            import pandas as pd

            df = pd.read_csv(p)
        except Exception:
            continue
        if df.empty:
            continue
        pcol = next((c for c in df.columns if c.lower() in {"prop_type", "prop", "stat"}), None)
        player_col = next((c for c in df.columns if c.lower() in {"player", "player_name"}), None)
        val_col = next(
            (c for c in df.columns if c.lower() in {"actual", "value", "actual_value"}),
            None,
        )
        team_col = next((c for c in df.columns if c.lower() == "team"), None)
        if not pcol or not player_col or val_col is None:
            continue
        values: list[tuple[str, str, str, float]] = []
        player_teams: dict[str, set[str]] = {}
        props_carried: set[str] = set()
        for r in df.itertuples(index=False):
            row = r._asdict() if hasattr(r, "_asdict") else dict(zip(df.columns, r))
            pn = _fold(row[player_col])
            if not pn:
                continue
            raw = str(row[pcol] or "").strip()
            raw_key = raw.lower().replace(" ", "_")
            canon = canon_prop("CFB", raw)
            team = str(row.get(team_col) or "").strip() if team_col else ""
            try:
                val = float(row[val_col])
            except Exception:
                continue
            player_teams.setdefault(pn, set()).add(team)
            props_carried.add(raw_key)
            props_carried.add(canon)
            values.append((pn, canon, team, val))
            values.append((pn, raw_key, team, val))
        return {
            "date": slate,
            "values": values,
            "player_teams": player_teams,
            "players": set(player_teams),
            "props_carried": props_carried,
        }
    return None


def _player_on_board_team(night: dict[str, Any], player_fold: str, board_team: str) -> bool:
    """True when (name, board_team) appears in the night — not name-anywhere."""
    if not board_team:
        return False
    for t in night.get("player_teams", {}).get(player_fold, ()):
        if t and _team_match(board_team, t):
            return True
    return False


def _lookup_prop_team(
    night: dict[str, Any],
    player_fold: str,
    prop_keys: tuple[str, ...],
    board_team: str,
) -> tuple[float | None, str]:
    """Return (value, status). status: ok | ambiguous | missing | no_team."""
    if not board_team:
        return None, "no_team"
    hits: list[float] = []
    keys = {k.lower().replace(" ", "_") for k in prop_keys}
    for pn, pk, team, val in night["values"]:
        if pn != player_fold or pk not in keys:
            continue
        if not _team_match(board_team, team):
            continue
        hits.append(float(val))
    if not hits:
        # Name collision check: same name+prop on another team → ambiguous, not zero.
        other = [
            1
            for pn, pk, team, _val in night["values"]
            if pn == player_fold and pk in keys and not _team_match(board_team, team)
        ]
        if other:
            return None, "ambiguous"
        return None, "missing"
    # Unique team-scoped value (if duplicate rows, require agreement)
    uniq = {round(v, 4) for v in hits}
    if len(uniq) > 1:
        return None, "ambiguous"
    return hits[0], "ok"


def _resolve_leg_actual(
    rec: dict[str, Any], nights: list[dict[str, Any]]
) -> tuple[float | None, str, str]:
    """Return (actual, status, night_date). Leave ungraded on ambiguity."""
    pn = _fold(rec.get("player"))
    prop = str(rec.get("prop_canon") or "")
    team = str(
        rec.get("team_abbr") or rec.get("team") or rec.get("Team") or rec.get("pp_team") or ""
    )
    if not pn or not prop:
        return None, "no_player", ""
    if not team:
        return None, "no_team", ""

    for night in nights:
        if prop == "pass_rush_yds":
            py, st_p = _lookup_prop_team(night, pn, _PASS_KEYS + ("pass_yds",), team)
            ry, st_r = _lookup_prop_team(night, pn, _RUSH_KEYS + ("rush_yds",), team)
            if st_p == "ambiguous" or st_r == "ambiguous":
                return None, "ambiguous", night["date"]
            carried = night["props_carried"]
            pass_carried = any(k in carried for k in (*_PASS_KEYS, "pass_yds"))
            rush_carried = any(k in carried for k in (*_RUSH_KEYS, "rush_yds"))
            # Amendment d: (name, board_team) must appear — not name-anywhere.
            player_on = _player_on_board_team(night, pn, team)
            # Direct pass_rush row
            direct, st_d = _lookup_prop_team(
                night, pn, ("pass_rush_yds", "pass+rush_yds", "pass_rush"), team
            )
            if st_d == "ok" and direct is not None:
                return direct, "ok_direct", night["date"]
            if st_d == "ambiguous":
                return None, "ambiguous", night["date"]
            if py is not None and ry is not None:
                return float(py) + float(ry), "ok_compose", night["date"]
            # Missing component → 0 when carried and player is on the board team
            if player_on and pass_carried and rush_carried:
                if py is None and ry is None:
                    return 0.0, "zero_fill_both", night["date"]
                if py is None and ry is not None:
                    return float(ry), "zero_fill_pass", night["date"]
                if ry is None and py is not None:
                    return float(py), "zero_fill_rush", night["date"]
            if py is not None and rush_carried and player_on and ry is None:
                return float(py), "zero_fill_rush", night["date"]
            if ry is not None and pass_carried and player_on and py is None:
                return float(ry), "zero_fill_pass", night["date"]
            continue

        keys = (prop, prop.replace("_", " "))
        # Also accept common actuals labels
        if prop == "rec":
            keys = ("rec", "receptions", "reception")
        elif prop == "pass_yds":
            keys = _PASS_KEYS + ("pass_yds",)
        elif prop == "rush_yds":
            keys = _RUSH_KEYS + ("rush_yds",)
        val, st = _lookup_prop_team(night, pn, keys, team)
        if st == "ok" and val is not None:
            return val, "ok", night["date"]
        if st == "ambiguous":
            return None, "ambiguous", night["date"]
        # Zero-fill only when (name, board_team) is on the night + prop carried
        if (
            st == "missing"
            and _player_on_board_team(night, pn, team)
            and any(k in night["props_carried"] for k in keys)
        ):
            return 0.0, "zero_fill", night["date"]
    return None, "missing", ""


def grade_pending(*, log_path: Path | None = None) -> int:
    path = log_path or _LOG
    rows = _read_log(path)
    changed = 0
    night_cache: dict[str, dict[str, Any] | None] = {}

    def night(slate: str) -> dict[str, Any] | None:
        if slate not in night_cache:
            night_cache[slate] = _load_actuals_night(slate)
        return night_cache[slate]

    for rec in rows:
        if rec.get("track") not in GRADE_TRACKS or rec.get("kind") != "leg":
            continue
        if rec.get("result") not in (None, "", "PENDING"):
            continue
        slate = str(rec.get("game_date") or rec.get("date") or "")[:10]
        if not slate:
            continue
        try:
            d0 = datetime.strptime(slate, "%Y-%m-%d")
        except ValueError:
            continue
        nights: list[dict[str, Any]] = []
        for delta in (0, -1, 1, 2, 3, 4, 5):
            alt = (d0 + timedelta(days=delta)).strftime("%Y-%m-%d")
            n = night(alt)
            if n:
                nights.append(n)
        actual, status, hit_date = _resolve_leg_actual(rec, nights)
        if status == "ambiguous":
            rec["grade_status"] = "ambiguous_name_team"
            rec["graded_at"] = datetime.now(timezone.utc).isoformat()
            changed += 1
            continue
        if status == "no_team":
            rec["grade_status"] = "no_team"
            continue
        grade = _grade_from_actual(actual, _f(rec.get("line")))
        if grade is None:
            continue
        rec["result"] = grade
        rec["actual_value"] = actual
        rec["grade_status"] = status
        rec["actuals_date"] = hit_date
        rec["graded_at"] = datetime.now(timezone.utc).isoformat()
        changed += 1

    leg_res = {
        r["id"]: r.get("result")
        for r in rows
        if r.get("track") in GRADE_TRACKS and r.get("kind") == "leg"
    }
    for rec in rows:
        if rec.get("track") not in GRADE_TRACKS or rec.get("kind") != "slip":
            continue
        if rec.get("result") not in (None, "", "PENDING"):
            continue
        legs = rec.get("legs") or []
        results = [leg_res.get(l.get("id")) for l in legs]
        if any(x is None or x in {"", "PENDING"} for x in results):
            continue
        if any(str(x).lower() in _VOID or x == "VOID" for x in results):
            rec["result"] = "VOID"
        elif all(x == "HIT" for x in results):
            rec["result"] = "HIT"
        else:
            rec["result"] = "MISS"
        changed += 1

    futility_new, _killed = evaluate_futility_checkpoints(rows)
    if futility_new:
        rows.extend(futility_new)
        changed += len(futility_new)
    if changed:
        _write_log(rows, path)
    return changed


def summarize(*, log_path: Path | None = None) -> dict[str, Any]:
    path = log_path or _LOG
    rows = [r for r in _read_log(path) if r.get("track") == TRACK]
    killed = futility_killed_arms(rows)
    arms_out: dict[str, Any] = {}
    for arm in ARMS:
        legs = [
            r
            for r in rows
            if r.get("kind") == "leg"
            and r.get("arm") == arm
            and str(r.get("game_date") or "") > PREREG_DATE
        ]
        decided = [r for r in legs if str(r.get("result") or "").upper() in {"HIT", "MISS"}]
        hits = sum(1 for r in decided if str(r.get("result")).upper() == "HIT")
        n = len(decided)
        band = wilson_band(hits, n) if n else None
        quote, be, real = _arm_breakeven(rows, arm)
        wlo = band[0] if band else None
        whi = band[1] if band else None
        bar_met = bool(n >= BAR_DECIDED and wlo is not None and wlo >= be and real)
        futility = arm in killed
        evals = {
            int(r["checkpoint"]): r
            for r in rows
            if r.get("kind") == "futility_checkpoint"
            and r.get("arm") == arm
            and r.get("checkpoint") is not None
        }
        checkpoints = {}
        for cp in FUTILITY_CHECKPOINTS:
            if cp in evals:
                er = evals[cp]
                checkpoints[str(cp)] = {
                    "reached": True,
                    "evaluated": True,
                    "n_at_eval": er.get("n_decided"),
                    "wilson_hi": er.get("wilson_hi"),
                    "kill": bool(er.get("kill")),
                }
            elif n >= cp:
                checkpoints[str(cp)] = {
                    "reached": True,
                    "evaluated": False,
                    "note": "pending next grade/weekly pass",
                }
            else:
                checkpoints[str(cp)] = {"reached": False, "need": cp - n}
        if futility:
            needs = "futility_killed"
        elif bar_met:
            needs = None
        elif n >= BAR_DECIDED and wlo is not None and wlo >= be and not real:
            needs = "needs a real scraped quote"
        elif n < BAR_DECIDED:
            needs = f"need {BAR_DECIDED - n} more decided (2026 partial; clock→2027 RS)"
        else:
            needs = "wilson_lo below breakeven"
        arm_row: dict[str, Any] = {
            "n_logged": len(legs),
            "n_decided": n,
            "hits": hits,
            "rate": None if n == 0 else round(hits / n, 4),
            "wilson_lo": None if wlo is None else round(wlo, 4),
            "wilson_hi": None if whi is None else round(whi, 4),
            "quote": quote,
            "breakeven": round(be, 4),
            "real_quote": real,
            "bar_met": bar_met,
            "futility_kill": futility,
            "futility_detail": killed.get(arm),
            "checkpoints": checkpoints,
            "l5_source": ARMS[arm].get("l5_source"),
            "needs": needs,
        }
        if ARMS[arm].get("l5_source") == "own_l5":
            arm_row["own_l5_team_scoped_n"] = sum(
                1 for r in legs if r.get("own_l5_team_scoped") is True
            )
            arm_row["own_l5_unscoped_n"] = sum(
                1 for r in legs if r.get("own_l5_team_scoped") is False
            )
            arm_row["own_l5_blank_team_n"] = sum(
                1 for r in legs if r.get("own_l5_blank_team")
            )
        # Grade-status / ungraded — Sunday morning check after tip.
        grade_status_counts: dict[str, int] = {}
        for r in legs:
            explicit = str(r.get("grade_status") or "").strip()
            result = str(r.get("result") or "").upper()
            if explicit:
                gs = explicit
            elif result in {"HIT", "MISS", "VOID"}:
                gs = "ok"
            else:
                gs = "ungraded"
            grade_status_counts[gs] = grade_status_counts.get(gs, 0) + 1
        ungraded_n = grade_status_counts.get("ungraded", 0)
        stuck = sum(
            grade_status_counts.get(k, 0)
            for k in ("ambiguous_name_team", "no_team")
        )
        arm_row["grade_status"] = dict(sorted(grade_status_counts.items()))
        arm_row["n_ungraded"] = ungraded_n + stuck
        arm_row["ungraded_pending"] = ungraded_n
        arm_row["ambiguous_name_team"] = grade_status_counts.get(
            "ambiguous_name_team", 0
        )
        arm_row["no_team"] = grade_status_counts.get("no_team", 0)
        arm_row["zero_fill"] = grade_status_counts.get("zero_fill", 0)
        arm_row["grade_ok"] = grade_status_counts.get("ok", 0)

        # Face L5 pad signal is l5_sample_n < 5 (current-season games in the
        # window), not prior_season_fill (that flag tracks the 8-game L10 fill).
        # Skip for own_l5 arms — face sample_n is not what gates them.
        if ARMS[arm].get("l5_source") != "own_l5":
            thin = [
                r
                for r in legs
                if (sn := _f(r.get("l5_sample_n"))) is not None and sn < 5
            ]
            full = [
                r
                for r in legs
                if (sn := _f(r.get("l5_sample_n"))) is not None and sn >= 5
            ]
            unknown_n = [r for r in legs if _f(r.get("l5_sample_n")) is None]

            def _hit_split(subset: list[dict[str, Any]]) -> dict[str, Any]:
                dec = [
                    r
                    for r in subset
                    if str(r.get("result") or "").upper() in {"HIT", "MISS"}
                ]
                h = sum(1 for r in dec if str(r.get("result")).upper() == "HIT")
                nn = len(dec)
                b = wilson_band(h, nn) if nn else None
                return {
                    "n_logged": len(subset),
                    "n_decided": nn,
                    "hits": h,
                    "rate": None if nn == 0 else round(h / nn, 4),
                    "wilson_lo": None if not b else round(b[0], 4),
                    "wilson_hi": None if not b else round(b[1], 4),
                }

            arm_row["l5_sample_split"] = {
                "sample_n_lt_5": _hit_split(thin),
                "sample_n_ge_5": _hit_split(full),
                "sample_n_unknown": _hit_split(unknown_n),
                "note": (
                    "Thin face L5 = l5_sample_n < 5. prior_season_fill alone is the "
                    "8-game L10 fill, not proof the L5 window is padded."
                ),
            }
        arms_out[arm] = arm_row
    return {
        "track": TRACK,
        "prereg": PREREG_DATE,
        "amendment": AMENDMENT,
        "bar_decided": BAR_DECIDED,
        "futility_checkpoints": list(FUTILITY_CHECKPOINTS),
        "clock": "2026-10-31 → 2027 RS (bowls out); 2026 is partial only",
        "likely_outcome_at_flat_1_40": "didnt_clear",
        "arms": arms_out,
        "as_of": datetime.now(timezone.utc).isoformat(),
    }
