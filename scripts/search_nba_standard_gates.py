#!/usr/bin/env python3
"""NBA Standard-only gate search (Step 4) — train 60% candidates only.

Joins graded Standard faces to the game log by player + team + opponent
(game identity), allowing board_date ±1 vs ESPN game_date for late tips.
No spread/total gates. Holdout 40% is loaded for the split only — never
scored in this run.

  py -3.14 scripts/search_nba_standard_gates.py
  py -3.14 scripts/search_nba_standard_gates.py --skip-lookahead
"""
from __future__ import annotations

import argparse
import itertools
import json
import math
import re
import subprocess
import sys
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
LOG_PATH = REPO / "data" / "game_logs" / "nba_player_games.parquet"
TEMPLATES = REPO / "ui_runner" / "templates"
RANK_PATH = REPO / "Sports" / "NBA" / "data" / "reference" / "nba_team_unit_rankings.csv"
OUT_DIR = REPO / "data" / "reports"
OUT_DIR.mkdir(parents=True, exist_ok=True)

ROLE_MIN = 28.0
MIN_PICKS = 100
MIN_PLAYER_NIGHTS = 30
MIN_NIGHTS = 15
BE_2 = 0.577  # 2-pick Power ~3x
BE_3 = 0.550  # 3-pick Power ~6x
TRAIN_FRAC = 0.60

# Standards only — singles + combos (no steals/blocks/tov/3pm on this pass).
STAT_MAP = {
    "points": "pts",
    "pts": "pts",
    "rebounds": "reb",
    "reb": "reb",
    "assists": "ast",
    "ast": "ast",
    "pts+rebs+asts": "pra",
    "pra": "pra",
    "pts+rebs": "pr",
    "pr": "pr",
    "pts+asts": "pa",
    "pa": "pa",
    "rebs+asts": "ra",
    "ra": "ra",
}

COMBO_COLS = {
    "pra": ("pts", "reb", "ast"),
    "pr": ("pts", "reb"),
    "pa": ("pts", "ast"),
    "ra": ("reb", "ast"),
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


def norm_team(s: object) -> str:
    t = str(s or "").strip().upper()
    aliases = {
        "NYK": "NY",
        "NOP": "NO",
        "NOR": "NO",
        "SAS": "SA",
        "SAN": "SA",
        "GSW": "GS",
        "GOL": "GS",
        "UTA": "UTAH",
        "UTH": "UTAH",
        "WAS": "WSH",
        "WSH": "WSH",
        "PHX": "PHX",
        "PHO": "PHX",
        "BRK": "BKN",
        "BKN": "BKN",
        "CHO": "CHA",
        "CHA": "CHA",
    }
    return aliases.get(t, t)


def wilson_interval(hits: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return 0.0, 0.0
    p = hits / n
    denom = 1 + z * z / n
    centre = p + z * z / (2 * n)
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    lo = max(0.0, (centre - spread) / denom)
    hi = min(1.0, (centre + spread) / denom)
    return lo, hi


def night_cluster_interval(
    hits_by_night: list[tuple[int, int]], n_boot: int = 800
) -> tuple[float, float]:
    """Bootstrap by night → overall hit-rate 2.5th / 97.5th percentiles."""
    if not hits_by_night:
        return 0.0, 0.0
    rng = np.random.default_rng(42)
    nights = np.array(hits_by_night, dtype=float)
    rates = []
    for _ in range(n_boot):
        idx = rng.integers(0, len(nights), size=len(nights))
        samp = nights[idx]
        h, n = samp[:, 0].sum(), samp[:, 1].sum()
        rates.append(h / n if n else 0.0)
    return float(np.percentile(rates, 2.5)), float(np.percentile(rates, 97.5))


def load_log() -> pd.DataFrame:
    df = pd.read_parquet(LOG_PATH)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["player_key"] = df["player"].map(norm_player)
    df["team_key"] = df["team"].map(norm_team)
    df["opp_key"] = df["opponent"].map(norm_team)
    df = df[df["phase"].isin(["REGULAR", "PLAYOFF", "PLAYIN"])].copy()
    for c in ("pts", "reb", "ast", "minutes"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["pra"] = df["pts"] + df["reb"] + df["ast"]
    df["pr"] = df["pts"] + df["reb"]
    df["pa"] = df["pts"] + df["ast"]
    df["ra"] = df["reb"] + df["ast"]
    is_dnp = df["minutes"].fillna(-1).le(0) & df["minutes"].notna()
    df["is_dnp"] = is_dnp
    df = df.sort_values(["player_key", "game_date", "event_id"])
    return df


def load_opp_ranks() -> dict[str, int]:
    if not RANK_PATH.is_file():
        return {}
    r = pd.read_csv(RANK_PATH)
    out: dict[str, int] = {}
    for row in r.itertuples(index=False):
        ab = norm_team(getattr(row, "team_abbr", ""))
        try:
            out[ab] = int(getattr(row, "def_points_rank"))
        except (TypeError, ValueError):
            continue
    return out


def load_standard_faces() -> pd.DataFrame:
    rows = []
    for f in sorted(TEMPLATES.glob("graded_props_*.json")):
        m = re.search(r"graded_props_(\d{4}-\d{2}-\d{2})", f.name)
        file_date = m.group(1) if m else ""
        d = json.loads(f.read_text(encoding="utf-8"))
        for r in d.get("props") or []:
            if str(r.get("sport") or "").upper() != "NBA":
                continue
            pick = str(r.get("pick_type") or "").strip().lower()
            if pick != "standard":
                continue
            player = str(r.get("player") or "").strip()
            if not player or "+" in player:
                continue
            prop = str(r.get("prop") or "").strip().lower()
            if prop not in STAT_MAP:
                continue
            direction = str(r.get("direction") or r.get("over_under") or "").strip().upper()
            if direction not in {"OVER", "UNDER"}:
                continue
            result = str(r.get("result") or "").strip().upper()
            if result not in {"HIT", "MISS"}:
                continue
            st = str(r.get("start_time") or "")[:10]
            board_date = st if re.match(r"\d{4}-\d{2}-\d{2}", st) else file_date
            try:
                line = float(r.get("line"))
            except (TypeError, ValueError):
                continue
            rows.append(
                {
                    "player": player,
                    "player_key": norm_player(player),
                    "team": norm_team(r.get("team")),
                    "opp_team": norm_team(r.get("opp_team")),
                    "board_date": board_date,
                    "prop": prop,
                    "stat_col": STAT_MAP[prop],
                    "direction": direction,
                    "line": line,
                    "hit": 1 if result == "HIT" else 0,
                    "def_tier": str(r.get("def_tier") or "").strip(),
                }
            )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df = df.drop_duplicates(
        ["player_key", "team", "opp_team", "board_date", "prop", "line", "direction"],
        keep="last",
    )
    return df


def _parse_date(s: str) -> date | None:
    try:
        return date(int(s[:4]), int(s[5:7]), int(s[8:10]))
    except (TypeError, ValueError):
        return None


def match_log_row(face, by_player: dict[str, pd.DataFrame]) -> pd.Series | None:
    """Join by player + team + opponent (game), not calendar date alone."""
    g = by_player.get(face.player_key)
    if g is None or g.empty:
        return None
    team = face.team
    opp = face.opp_team
    cand = g[g["team_key"] == team] if team else g
    if opp:
        with_opp = cand[cand["opp_key"] == opp]
        if not with_opp.empty:
            cand = with_opp
    if cand.empty:
        return None
    bd = _parse_date(str(face.board_date))
    if bd is None:
        return cand.iloc[-1]
    # Prefer exact board_date, else ±1 day (late tip / UTC midnight).
    best_idx = None
    best_dist = 99
    for idx, row in cand.iterrows():
        gd = _parse_date(str(row["game_date"]))
        if gd is None:
            continue
        dist = abs((gd - bd).days)
        if dist <= 1 and dist < best_dist:
            best_idx = idx
            best_dist = dist
            if dist == 0:
                break
    if best_idx is None:
        return None
    return cand.loc[best_idx]


@dataclass
class FaceFeat:
    hit: int
    night: str  # ESPN game_date (sort key for train split)
    event_id: str
    player: str
    prop: str
    direction: str
    line: float
    l5: int | None
    l10: int | None
    l5_n: int
    l10_n: int
    gap_l5: float | None
    gap_l10: float | None
    line_vs_mean: float | None
    line_vs_median: float | None
    line_vs_mode: float | None
    minutes_tier: str
    starter_flag: int | None
    opp_def_rank: int | None
    opp_def_tier: str
    phase: str


def _mode_or_none(vals: pd.Series) -> float | None:
    if vals.empty:
        return None
    rounded = vals.round(0)
    vc = rounded.value_counts()
    if vc.empty:
        return None
    return float(vc.index[0])


def build_features(
    faces: pd.DataFrame, log: pd.DataFrame, opp_ranks: dict[str, int]
) -> list[FaceFeat]:
    by_player: dict[str, pd.DataFrame] = {
        pk: g.sort_values(["game_date", "event_id"]).reset_index(drop=True)
        for pk, g in log.groupby("player_key", sort=False)
    }
    out: list[FaceFeat] = []
    n_matched = 0
    n_date_shift = 0
    for r in faces.itertuples(index=False):
        row = match_log_row(r, by_player)
        if row is None:
            continue
        n_matched += 1
        if str(row.game_date)[:10] != str(r.board_date)[:10]:
            n_date_shift += 1
        phase = str(row.phase)
        g = by_player[r.player_key]
        prior = g[
            (g["game_date"] < row.game_date)
            & (g["phase"] == phase)
            & (~g["is_dnp"].astype(bool))
        ]
        col = r.stat_col
        if col not in prior.columns:
            continue
        vals = pd.to_numeric(prior[col], errors="coerce").dropna()
        l5 = l10 = None
        gap_l5 = gap_l10 = line_vs_mean = line_vs_median = line_vs_mode = None
        l5_n = int(min(5, len(vals)))
        l10_n = int(min(10, len(vals)))
        if len(vals) >= 5:
            w5 = vals.iloc[-5:]
            if r.direction == "OVER":
                l5 = int((w5 > r.line).sum())
            else:
                l5 = int((w5 < r.line).sum())
            gap_l5 = float(w5.mean() - r.line)
        if len(vals) >= 10:
            w10 = vals.iloc[-10:]
            if r.direction == "OVER":
                l10 = int((w10 > r.line).sum())
            else:
                l10 = int((w10 < r.line).sum())
            gap_l10 = float(w10.mean() - r.line)
            l10_n = 10
            mean_v = float(vals.mean())
            med_v = float(vals.median())
            mode_v = _mode_or_none(vals)
            line_vs_mean = float(r.line - mean_v)
            line_vs_median = float(r.line - med_v)
            line_vs_mode = float(r.line - mode_v) if mode_v is not None else None
        # Prefer table starter_flag / minutes_tier when present on the matched row
        sf = row["starter_flag"] if "starter_flag" in row.index else None
        try:
            starter = (
                int(sf) if sf is not None and not pd.isna(sf) and sf == sf else None
            )
        except (TypeError, ValueError):
            starter = None
        mt = str(row["minutes_tier"] if "minutes_tier" in row.index else "UNKNOWN")
        opp = str(row["opp_key"] if "opp_key" in row.index else r.opp_team)
        opp_rank = opp_ranks.get(opp)
        out.append(
            FaceFeat(
                hit=int(r.hit),
                night=str(row.game_date)[:10],
                event_id=str(getattr(row, "event_id", "")),
                player=str(r.player_key),
                prop=str(r.prop),
                direction=str(r.direction),
                line=float(r.line),
                l5=l5,
                l10=l10,
                l5_n=l5_n,
                l10_n=l10_n,
                gap_l5=gap_l5,
                gap_l10=gap_l10,
                line_vs_mean=line_vs_mean,
                line_vs_median=line_vs_median,
                line_vs_mode=line_vs_mode,
                minutes_tier=mt,
                starter_flag=starter,
                opp_def_rank=opp_rank,
                opp_def_tier=str(r.def_tier or ""),
                phase=phase,
            )
        )
    print(
        f"[join] matched {n_matched}/{len(faces)} faces; "
        f"board_date≠ESPN game_date (≤1d): {n_date_shift}"
    )
    return out


def split_train_holdout(
    feats: list[FaceFeat],
) -> tuple[list[FaceFeat], list[FaceFeat], list[str], list[str]]:
    nights = sorted({f.night for f in feats})
    cut = max(1, int(len(nights) * TRAIN_FRAC))
    train_nights = set(nights[:cut])
    hold_nights = set(nights[cut:])
    train = [f for f in feats if f.night in train_nights]
    hold = [f for f in feats if f.night in hold_nights]
    return train, hold, sorted(train_nights), sorted(hold_nights)


def eval_mask(feats: list[FaceFeat], pred) -> dict:
    sel = [f for f in feats if pred(f)]
    if not sel:
        return {"n": 0}
    hits = sum(f.hit for f in sel)
    n = len(sel)
    by_night: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    players = set()
    for f in sel:
        by_night[f.night][0] += f.hit
        by_night[f.night][1] += 1
        players.add((f.player, f.night))
    night_pairs = [(h, nn) for h, nn in by_night.values()]
    rate = hits / n
    w_lo, w_hi = wilson_interval(hits, n)
    n_lo, n_hi = night_cluster_interval(night_pairs)
    return {
        "n": n,
        "hits": hits,
        "rate": rate,
        "wilson_lo": w_lo,
        "wilson_hi": w_hi,
        "night_lo": n_lo,
        "night_hi": n_hi,
        "nights": len(by_night),
        "player_nights": len(players),
        "regular_n": sum(1 for f in sel if f.phase == "REGULAR"),
        "playoff_n": sum(1 for f in sel if f.phase in {"PLAYOFF", "PLAYIN"}),
    }


def gate_library():
    """1-condition atoms from the approved family (no spread/total)."""
    gates = {}
    for k in (5, 4):
        gates[f"L5>={k}"] = lambda f, k=k: f.l5 is not None and f.l5 >= k
    for k in (10, 8, 7):
        gates[f"L10>={k}"] = lambda f, k=k: f.l10 is not None and f.l10 >= k
    gates["gap_l5>0"] = lambda f: f.gap_l5 is not None and f.gap_l5 > 0
    gates["gap_l5>1"] = lambda f: f.gap_l5 is not None and f.gap_l5 > 1
    gates["gap_l5>2"] = lambda f: f.gap_l5 is not None and f.gap_l5 > 2
    gates["gap_l10>0"] = lambda f: f.gap_l10 is not None and f.gap_l10 > 0
    gates["gap_l10>1"] = lambda f: f.gap_l10 is not None and f.gap_l10 > 1
    gates["line_below_mean"] = lambda f: f.line_vs_mean is not None and f.line_vs_mean < 0
    gates["line_above_mean"] = lambda f: f.line_vs_mean is not None and f.line_vs_mean > 0
    gates["line_below_median"] = (
        lambda f: f.line_vs_median is not None and f.line_vs_median < 0
    )
    gates["line_above_median"] = (
        lambda f: f.line_vs_median is not None and f.line_vs_median > 0
    )
    gates["line_below_mode"] = (
        lambda f: f.line_vs_mode is not None and f.line_vs_mode < 0
    )
    gates["line_above_mode"] = (
        lambda f: f.line_vs_mode is not None and f.line_vs_mode > 0
    )
    gates["minutes_HIGH"] = lambda f: f.minutes_tier == "HIGH"
    gates["minutes_MEDIUM"] = lambda f: f.minutes_tier == "MEDIUM"
    gates["minutes_LOW"] = lambda f: f.minutes_tier == "LOW"
    gates["starter"] = lambda f: f.starter_flag == 1
    gates["bench"] = lambda f: f.starter_flag == 0
    gates["opp_def_top10"] = (
        lambda f: f.opp_def_rank is not None and 1 <= f.opp_def_rank <= 10
    )
    gates["opp_def_bottom10"] = (
        lambda f: f.opp_def_rank is not None and f.opp_def_rank >= 23
    )
    gates["opp_tier_WeakBelow"] = lambda f: f.opp_def_tier in {
        "Weak",
        "Below Avg",
        "Below",
    }
    gates["opp_tier_EliteAbove"] = lambda f: f.opp_def_tier in {
        "Elite",
        "Above Avg",
        "Above",
    }
    gates["phase_regular"] = lambda f: f.phase == "REGULAR"
    gates["phase_playoff"] = lambda f: f.phase in {"PLAYOFF", "PLAYIN"}
    return gates


def combine_pred(preds):
    def pred(f):
        return all(p(f) for p in preds)

    return pred


def run_lookahead_or_die() -> None:
    cmd = [
        sys.executable,
        str(REPO / "scripts" / "build_nba_game_log_table.py"),
        "--checks-only",
    ]
    print("[lookahead] re-running full game-log checks (all L5 rows)…")
    proc = subprocess.run(cmd, cwd=str(REPO), capture_output=True, text=True)
    if proc.returncode != 0:
        print(proc.stdout)
        print(proc.stderr)
        raise SystemExit(f"lookahead checks failed rc={proc.returncode}")
    checks_path = REPO / "data" / "game_logs" / "nba_gamelog_checks.json"
    checks = json.loads(checks_path.read_text(encoding="utf-8"))
    l5 = checks.get("l5_l10_lookahead") or {}
    rest = checks.get("rest_b2b_lookahead") or {}
    print(
        f"[lookahead] L5/L10 ok={l5.get('ok')} checked={l5.get('n_checked')} "
        f"leak={l5.get('n_lookahead_or_thin_fail')} mismatch={l5.get('n_value_mismatch')}"
    )
    print(
        f"[lookahead] rest/B2B ok={rest.get('ok')} checked={rest.get('n_checked')} "
        f"mismatch={rest.get('n_mismatch')}"
    )
    if not l5.get("ok") or not rest.get("ok"):
        raise SystemExit("LOOKAHEAD FAILED — gate search aborted")


def search(*, skip_lookahead: bool = False) -> None:
    if not skip_lookahead:
        run_lookahead_or_die()

    log = load_log()
    faces = load_standard_faces()
    opp_ranks = load_opp_ranks()
    print(
        f"standard faces {len(faces)} board_nights "
        f"{faces.board_date.nunique() if len(faces) else 0}"
    )
    feats = build_features(faces, log, opp_ranks)
    print(f"featured faces (team+game join) {len(feats)}")
    train, hold, train_nights, hold_nights = split_train_holdout(feats)
    print(
        f"train nights {len(train_nights)} faces {len(train)}; "
        f"holdout nights {len(hold_nights)} faces {len(hold)} (UNTOUCHED)"
    )
    # Coverage note for Claude
    train_l10 = sum(1 for f in train if f.l10_n >= 10)
    print(f"train faces with L10 eligible: {train_l10}/{len(train)}")

    lib = gate_library()
    names = list(lib.keys())
    combos: list[tuple[str, ...]] = []
    for n in names:
        combos.append((n,))
    for a, b in itertools.combinations(names, 2):
        combos.append((a, b))
    for a, b, c in itertools.combinations(names, 3):
        combos.append((a, b, c))

    tried: list[dict] = []
    survivors: list[dict] = []

    for combo in combos:
        pred = combine_pred([lib[n] for n in combo])
        name = " & ".join(combo)
        for direction in ("OVER", "UNDER"):
            sub = [f for f in train if f.direction == direction]
            # Also break out by prop family? WO says Standards O/U for pts/reb/ast/combos
            # — pool props within direction for candidate screen; tag prop mix.
            ev = eval_mask(sub, pred)
            props = Counter(f.prop for f in sub if pred(f))
            row = {
                "gate": name,
                "n_conditions": len(combo),
                "direction": direction,
                "split": "train",
                "picks": ev.get("n", 0),
                "hits": ev.get("hits"),
                "player_nights": ev.get("player_nights", 0),
                "nights": ev.get("nights", 0),
                "hit_rate": ev.get("rate"),
                "night_ci_lo": ev.get("night_lo"),
                "night_ci_hi": ev.get("night_hi"),
                "wilson_lo": ev.get("wilson_lo"),
                "wilson_hi": ev.get("wilson_hi"),
                "be_2pick": BE_2,
                "be_3pick": BE_3,
                "clears_be2_night_lo": bool(
                    (ev.get("night_lo") or 0) >= BE_2
                    and (ev.get("n") or 0) >= MIN_PICKS
                ),
                "clears_be3_night_lo": bool(
                    (ev.get("night_lo") or 0) >= BE_3
                    and (ev.get("n") or 0) >= MIN_PICKS
                ),
                "regular_n": ev.get("regular_n"),
                "playoff_n": ev.get("playoff_n"),
                "prop_mix": dict(props),
                "meets_minimums": bool(
                    (ev.get("n") or 0) >= MIN_PICKS
                    and (ev.get("player_nights") or 0) >= MIN_PLAYER_NIGHTS
                    and (ev.get("nights") or 0) >= MIN_NIGHTS
                ),
            }
            tried.append(row)
            if row["meets_minimums"]:
                survivors.append(row)

    n_tried = len(tried)
    n_sized = sum(1 for t in tried if t["meets_minimums"])
    # Bonferroni: family-wise alpha 0.05 across all tried direction×combo tests
    alpha = 0.05
    bonferroni_alpha = alpha / n_tried if n_tried else alpha
    # Rough expected false screens if night_lo≥BE_3 under null ~ coin-ish:
    # use fraction of sized gates that clear BE_3 on train as context, plus 0.05*n_sized.
    n_clear_be3 = sum(1 for t in survivors if t["clears_be3_night_lo"])
    n_clear_be2 = sum(1 for t in survivors if t["clears_be2_night_lo"])
    expected_false_05 = round(0.05 * n_sized, 1)

    # Rank survivors by night_ci_lo desc for the human review table
    survivors_sorted = sorted(
        survivors,
        key=lambda r: (
            -(r.get("night_ci_lo") or 0),
            -(r.get("hit_rate") or 0),
            -(r.get("picks") or 0),
        ),
    )
    # BE_2 (57.7%) is stricter than BE_3 (55%). Candidates = clear BE_3.
    # Near = clear BE_3 but not BE_2 (55% ≤ night_lo < 57.7%).
    candidates = [r for r in survivors_sorted if r["clears_be3_night_lo"]]
    near = [
        r
        for r in survivors_sorted
        if r["clears_be3_night_lo"] and not r["clears_be2_night_lo"]
    ]
    top_sized = survivors_sorted[:25]

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    tried_path = OUT_DIR / f"nba_standard_gates_tried_{stamp}.csv"
    latest_tried = OUT_DIR / "nba_standard_gates_tried_latest.csv"
    cand_path = OUT_DIR / f"nba_standard_gates_train_candidates_{stamp}.csv"
    latest_cand = OUT_DIR / "nba_standard_gates_train_candidates_latest.csv"
    md_path = OUT_DIR / "nba_standard_gates_train_latest.md"
    meta_path = OUT_DIR / "nba_standard_gates_train_meta.json"

    pd.DataFrame(tried).to_csv(tried_path, index=False)
    pd.DataFrame(tried).to_csv(latest_tried, index=False)
    pd.DataFrame(survivors_sorted).to_csv(cand_path, index=False)
    pd.DataFrame(survivors_sorted).to_csv(latest_cand, index=False)

    meta = {
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "scope": "NBA Standard OVER/UNDER — points, rebounds, assists, combos",
        "split": {
            "train_frac": TRAIN_FRAC,
            "train_nights": len(train_nights),
            "train_faces": len(train),
            "holdout_nights": len(hold_nights),
            "holdout_faces": len(hold),
            "holdout": "UNTOUCHED — not scored this run",
            "train_night_min": train_nights[0] if train_nights else None,
            "train_night_max": train_nights[-1] if train_nights else None,
            "hold_night_min": hold_nights[0] if hold_nights else None,
            "hold_night_max": hold_nights[-1] if hold_nights else None,
        },
        "join": "player_key + team + opponent; board_date ±1 vs ESPN game_date",
        "minimums": {
            "picks": MIN_PICKS,
            "player_nights": MIN_PLAYER_NIGHTS,
            "nights": MIN_NIGHTS,
        },
        "break_even": {"2pick": BE_2, "3pick": BE_3},
        "n_gates_tried": n_tried,
        "n_atoms": len(names),
        "n_combos_1_2_3": len(combos),
        "n_meets_minimums": n_sized,
        "n_clears_be3_night_lo": n_clear_be3,
        "n_clears_be2_night_lo": n_clear_be2,
        "multiple_testing": {
            "family_alpha": alpha,
            "bonferroni_alpha_per_test": bonferroni_alpha,
            "expected_false_screens_if_5pct_of_sized": expected_false_05,
            "note": (
                "Bonferroni uses n_gates_tried (direction × 1–3 condition combos). "
                "Night-cluster 95% range is a descriptive interval, not a corrected p-value. "
                "With hundreds of tests, a handful of BE clears are expected by luck — "
                "candidates only until forward tracking."
            ),
        },
        "opp_rank_source": str(RANK_PATH),
        "opp_rank_note": (
            "def_points_rank snapshot (1=stingiest). Also graded def_tier. "
            "Snapshot is not as-of each historical night — treat opp_rank gates cautiously."
        ),
        "spread_total": "deferred — no gates",
        "verdict_policy": "CANDIDATES only; holdout untouched; no CONFIRMED",
    }
    meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")

    def fmt_row(r: dict) -> str:
        return (
            f"| {r['gate']} | {r['direction']} | {r['picks']} | {r['player_nights']} | "
            f"{r['nights']} | {(r.get('hit_rate') or 0):.1%} | "
            f"[{(r.get('night_ci_lo') or 0):.1%}, {(r.get('night_ci_hi') or 0):.1%}] | "
            f"{BE_2:.1%} | {BE_3:.1%} |"
        )

    lines = [
        f"# NBA Standard gate search — TRAIN ONLY ({stamp})",
        "",
        "**Holdout 40% untouched. Candidates only — not CONFIRMED.**",
        "",
        f"- Featured faces (team+game join): **{len(feats)}**",
        f"- Train: **{len(train_nights)}** nights / **{len(train)}** faces "
        f"({train_nights[0] if train_nights else '?'} → {train_nights[-1] if train_nights else '?'})",
        f"- Holdout (not scored): **{len(hold_nights)}** nights / **{len(hold)}** faces",
        f"- Atoms: **{len(names)}** · Combos 1–3: **{len(combos)}** · "
        f"Tried (× OVER/UNDER): **{n_tried}**",
        f"- Meet minimums (≥{MIN_PICKS} picks, ≥{MIN_PLAYER_NIGHTS} player-nights, "
        f"≥{MIN_NIGHTS} nights): **{n_sized}**",
        f"- Night-CI low ≥ BE_3 ({BE_3:.1%}): **{n_clear_be3}** · "
        f"≥ BE_2 ({BE_2:.1%}): **{n_clear_be2}**",
        f"- Bonferroni α/m: **{bonferroni_alpha:.6g}** (family α={alpha}, m={n_tried})",
        f"- Rough expected false screens @5% of sized gates: **{expected_false_05}**",
        f"- Spread/total: **none**",
        "",
        "## Multiple-testing (check this first)",
        "",
        f"| Metric | Value |",
        f"|---|---|",
        f"| Gates tried (direction × combo) | **{n_tried}** |",
        f"| Sized (meet minimums) | **{n_sized}** |",
        f"| Clear BE_3 on night 95% low | **{n_clear_be3}** |",
        f"| Expected false @ 5% of sized | **{expected_false_05}** |",
        f"| Bonferroni per-test α | **{bonferroni_alpha:.6g}** |",
        "",
        "If several hundred gates were tried, a handful of BE clears are expected by luck.",
        "",
        f"## Candidates — night CI low ≥ {BE_3:.1%} (3-pick BE) + minimums",
        "",
        "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|",
    ]
    if not candidates:
        lines.append("| _(none)_ | | | | | | | | |")
    else:
        for r in candidates[:80]:
            lines.append(fmt_row(r))
        if len(candidates) > 80:
            lines.append(f"| … +{len(candidates) - 80} more in CSV | | | | | | | | |")

    lines += [
        "",
        f"## Clear 3-pick BE but not 2-pick BE "
        f"({BE_3:.1%} ≤ night CI low < {BE_2:.1%})",
        "",
        "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|",
    ]
    if not near:
        lines.append("| _(none)_ | | | | | | | | |")
    else:
        for r in near[:40]:
            lines.append(fmt_row(r))

    lines += [
        "",
        "## Top 25 sized gates by night CI low (context; most will be luck)",
        "",
        "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|",
    ]
    for r in top_sized:
        lines.append(fmt_row(r))

    lines += [
        "",
        f"Full tried log: `{latest_tried}`",
        f"Sized gates: `{latest_cand}`",
        f"Meta: `{meta_path}`",
        "",
        "**Stopped. Holdout not run.**",
        "",
    ]
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-lookahead", action="store_true")
    args = ap.parse_args()
    search(skip_lookahead=args.skip_lookahead)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
