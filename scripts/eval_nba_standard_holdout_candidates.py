#!/usr/bin/env python3
"""NBA Standard holdout — two pre-registered candidates only (run once).

Fixes before holdout:
  1. Opponent def rank is as-of each night (prior games only) — no snapshot lookahead.
  2. Under candidate also reported in the non-redundant form:
       line_above_L10_mean & minutes_HIGH
     alongside the search form gap_l10>0 & line_above_mean & minutes_HIGH.
  3. Holdout labeled: train 2026-02-26..04-27; holdout is mostly playoffs
     (late Apr play-in/early round through Finals) plus a thin Oct RS slice.

Pass rule (written before scoring holdout — do not change after):
  Evaluate ONLY:
    A) UNDER: gap_l10>0 & line_above_mean & minutes_HIGH
       (and the simpler twin: line_above_L10_mean & minutes_HIGH)
    B) OVER:  L10>=8 & line_below_mode & opp_def_bottom10_asof
  Pass = night-clustered 95% low end >= 0.55 AND picks >= 60.
  Run once. No tuning after seeing the result.
  Even on Pass: 3-pick Power only, forward-tracking flags
  (neither cleared 2-pick BE 57.7% on train night low).

  py -3.14 scripts/eval_nba_standard_holdout_candidates.py
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))

# Reuse join / feature helpers from the search module.
from search_nba_standard_gates import (  # noqa: E402
    BE_2,
    BE_3,
    FaceFeat,
    build_features,
    load_log,
    load_opp_ranks,
    load_standard_faces,
    night_cluster_interval,
    norm_team,
    split_train_holdout,
    wilson_interval,
)

OUT = REPO / "data" / "reports"
OUT.mkdir(parents=True, exist_ok=True)

PASS_NIGHT_LO = 0.55
PASS_MIN_PICKS = 60

PASS_RULE = {
    "written_before_holdout": True,
    "written_at": None,  # filled at run start
    "gates_evaluated": [
        {
            "id": "UNDER_search",
            "direction": "UNDER",
            "gate": "gap_l10>0 & line_above_mean & minutes_HIGH",
            "note": "search survivor; gap_l10>0 ≈ line_above_mean (redundant)",
        },
        {
            "id": "UNDER_simple",
            "direction": "UNDER",
            "gate": "line_above_L10_mean & minutes_HIGH",
            "note": "non-redundant twin — line above prior same-phase L10 mean + HIGH minutes",
        },
        {
            "id": "OVER_asof",
            "direction": "OVER",
            "gate": "L10>=8 & line_below_mode & opp_def_bottom10_asof",
            "note": "same Over candidate with as-of opp def rank (not snapshot)",
        },
    ],
    "pass": {
        "night_cluster_95_low_min": PASS_NIGHT_LO,
        "min_picks": PASS_MIN_PICKS,
        "formula": "PASS iff night_ci_lo >= 0.55 AND picks >= 60",
    },
    "fail_policy": "no retune; report Fail",
    "even_if_pass": (
        "3-pick Power only; forward-tracking flags — neither cleared "
        "2-pick BE (57.7%) on train night-CI low"
    ),
    "holdout_label": (
        "Train nights 2026-02-26..2026-04-27 (mostly late RS + play-in start). "
        "Holdout = newest 40% of matched nights: almost all playoffs "
        "(late Apr through June Finals) plus a thin 2026-10 regular-season "
        "slice. This test says little about regular-season Standards."
    ),
}


def build_asof_opp_def_ranks(
    log: pd.DataFrame,
) -> dict[tuple[str, str], tuple[int, int]]:
    """For each (opp_team, game_date): (rank, n_ranked) using only games date < night.

    Rank 1 = fewest points allowed per game (stingiest).
    Bottom-10 = rank >= n_ranked - 9.
    """
    tg = (
        log.groupby(["event_id", "game_date", "team"], as_index=False)["pts"]
        .sum()
        .rename(columns={"pts": "pts_for", "team": "team_raw"})
    )
    tg["team"] = tg["team_raw"].map(norm_team)
    left = tg.rename(columns={"team": "team", "pts_for": "pf"})
    right = tg.rename(columns={"team": "opp", "pts_for": "opp_pf"})
    games = left.merge(right, on=["event_id", "game_date"])
    games = games[games["team"] != games["opp"]].copy()
    games["pa"] = games["opp_pf"]
    games = games.sort_values(["game_date", "event_id", "team"]).reset_index(drop=True)

    dates = sorted(games["game_date"].astype(str).str[:10].unique())
    cum_pa: dict[str, float] = defaultdict(float)
    cum_gp: dict[str, int] = defaultdict(int)
    rank_asof: dict[tuple[str, str], tuple[int, int]] = {}
    by_date_games: dict[str, pd.DataFrame] = {
        d: g
        for d, g in games.groupby(games["game_date"].astype(str).str[:10], sort=False)
    }

    for d in dates:
        rows = []
        for t, gp in cum_gp.items():
            if gp <= 0:
                continue
            rows.append((t, cum_pa[t] / gp))
        rows.sort(key=lambda x: x[1])
        n_ranked = len(rows)
        for i, (t, _) in enumerate(rows, start=1):
            rank_asof[(t, d)] = (i, n_ranked)
        day = by_date_games.get(d)
        if day is None:
            continue
        for r in day.itertuples(index=False):
            t = str(r.team)
            cum_pa[t] += float(r.pa)
            cum_gp[t] += 1
    return rank_asof


def attach_asof_ranks(
    feats: list[FaceFeat],
    log: pd.DataFrame,
    rank_asof: dict[tuple[str, str], tuple[int, int]],
) -> tuple[list[FaceFeat], dict[tuple[str, str], bool]]:
    """Replace opp_def_rank with as-of rank; also return bottom10 flags."""
    by_event_player = {}
    for r in log.itertuples(index=False):
        by_event_player[(str(r.event_id), str(r.player_key))] = norm_team(r.opponent)

    out = []
    bottom10: dict[tuple[str, str], bool] = {}
    for f in feats:
        opp = by_event_player.get((f.event_id, f.player))
        hit = rank_asof.get((opp, f.night)) if opp else None
        asof_rank = hit[0] if hit else None
        n_ranked = hit[1] if hit else 0
        is_bot = bool(
            asof_rank is not None and n_ranked >= 10 and asof_rank >= n_ranked - 9
        )
        bottom10[(f.event_id, f.player, f.night)] = is_bot
        out.append(
            FaceFeat(
                hit=f.hit,
                night=f.night,
                event_id=f.event_id,
                player=f.player,
                prop=f.prop,
                direction=f.direction,
                line=f.line,
                l5=f.l5,
                l10=f.l10,
                l5_n=f.l5_n,
                l10_n=f.l10_n,
                gap_l5=f.gap_l5,
                gap_l10=f.gap_l10,
                line_vs_mean=f.line_vs_mean,
                line_vs_median=f.line_vs_median,
                line_vs_mode=f.line_vs_mode,
                minutes_tier=f.minutes_tier,
                starter_flag=f.starter_flag,
                opp_def_rank=asof_rank,
                opp_def_tier=f.opp_def_tier,
                phase=f.phase,
            )
        )
    return out, bottom10


def eval_gate(feats: list[FaceFeat], pred) -> dict:
    sel = [f for f in feats if pred(f)]
    if not sel:
        return {
            "picks": 0,
            "hits": 0,
            "hit_rate": None,
            "player_nights": 0,
            "nights": 0,
            "night_ci_lo": None,
            "night_ci_hi": None,
            "wilson_lo": None,
            "wilson_hi": None,
            "phase_mix": {},
        }
    hits = sum(f.hit for f in sel)
    n = len(sel)
    by_night: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    players = set()
    phases: dict[str, int] = defaultdict(int)
    for f in sel:
        by_night[f.night][0] += f.hit
        by_night[f.night][1] += 1
        players.add((f.player, f.night))
        phases[f.phase] += 1
    n_lo, n_hi = night_cluster_interval([(h, nn) for h, nn in by_night.values()])
    w_lo, w_hi = wilson_interval(hits, n)
    return {
        "picks": n,
        "hits": hits,
        "hit_rate": hits / n,
        "player_nights": len(players),
        "nights": len(by_night),
        "night_ci_lo": n_lo,
        "night_ci_hi": n_hi,
        "wilson_lo": w_lo,
        "wilson_hi": w_hi,
        "phase_mix": dict(phases),
        "night_min": min(by_night),
        "night_max": max(by_night),
    }


def pred_under_search(f: FaceFeat) -> bool:
    return (
        f.gap_l10 is not None
        and f.gap_l10 > 0
        and f.line_vs_mean is not None
        and f.line_vs_mean > 0
        and f.minutes_tier == "HIGH"
    )


def pred_under_simple(f: FaceFeat) -> bool:
    """Line above L10 average + HIGH minutes. gap_l10 = L10_mean - line."""
    return f.gap_l10 is not None and f.gap_l10 < 0 and f.minutes_tier == "HIGH"


# Set in main after attach_asof_ranks.
_BOTTOM10: dict[tuple[str, str, str], bool] = {}


def pred_over_asof(f: FaceFeat) -> bool:
    bot = _BOTTOM10.get((f.event_id, f.player, f.night), False)
    return (
        f.l10 is not None
        and f.l10 >= 8
        and f.line_vs_mode is not None
        and f.line_vs_mode < 0
        and bot
    )


def verdict(ev: dict) -> str:
    n = ev.get("picks") or 0
    lo = ev.get("night_ci_lo")
    if n < PASS_MIN_PICKS or lo is None:
        return "FAIL"
    if lo >= PASS_NIGHT_LO:
        return "PASS"
    return "FAIL"


def describe_split(train: list[FaceFeat], hold: list[FaceFeat]) -> dict:
    def phase_counts(xs: list[FaceFeat]) -> dict:
        c: dict[str, int] = defaultdict(int)
        for f in xs:
            c[f.phase] += 1
        return dict(c)

    def night_span(xs: list[FaceFeat]) -> tuple[str | None, str | None]:
        if not xs:
            return None, None
        nights = sorted({f.night for f in xs})
        return nights[0], nights[-1]

    t0, t1 = night_span(train)
    h0, h1 = night_span(hold)
    return {
        "train_nights": len({f.night for f in train}),
        "train_faces": len(train),
        "train_span": [t0, t1],
        "train_phase_faces": phase_counts(train),
        "holdout_nights": len({f.night for f in hold}),
        "holdout_faces": len(hold),
        "holdout_span": [h0, h1],
        "holdout_phase_faces": phase_counts(hold),
        "holdout_label": PASS_RULE["holdout_label"],
    }


def main() -> int:
    # --- write pass rule BEFORE any holdout scoring ---
    rule = dict(PASS_RULE)
    rule["written_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rule_path = OUT / "nba_standard_holdout_pass_rule.json"
    rule_path.write_text(json.dumps(rule, indent=2) + "\n", encoding="utf-8")
    print(f"[pass-rule] written {rule_path} (before holdout scoring)")

    log = load_log()
    faces = load_standard_faces()
    # Placeholder ranks during build_features; replaced by as-of next.
    feats = build_features(faces, log, opp_ranks={})
    rank_asof = build_asof_opp_def_ranks(log)
    feats, bottom10 = attach_asof_ranks(feats, log, rank_asof)
    global _BOTTOM10
    _BOTTOM10 = bottom10
    n_with = sum(1 for f in feats if f.opp_def_rank is not None)
    n_bot = sum(1 for v in bottom10.values() if v)
    print(f"[asof] faces with opp_def_rank: {n_with}/{len(feats)}; bottom10 flags: {n_bot}")

    train, hold, train_nights, hold_nights = split_train_holdout(feats)
    split_info = describe_split(train, hold)
    print(
        f"[split] train {split_info['train_span']} phases={split_info['train_phase_faces']}"
    )
    print(
        f"[split] holdout {split_info['holdout_span']} phases={split_info['holdout_phase_faces']}"
    )
    print(f"[split] {split_info['holdout_label']}")

    gates = [
        ("UNDER_search", "UNDER", "gap_l10>0 & line_above_mean & minutes_HIGH", pred_under_search),
        ("UNDER_simple", "UNDER", "line_above_L10_mean & minutes_HIGH", pred_under_simple),
        ("OVER_asof", "OVER", "L10>=8 & line_below_mode & opp_def_bottom10_asof", pred_over_asof),
    ]

    # --- TRAIN recheck (Over as-of + Under simple) ---
    train_rows = []
    for gid, direction, gname, pred in gates:
        sub = [f for f in train if f.direction == direction]
        ev = eval_gate(sub, pred)
        train_rows.append(
            {
                "id": gid,
                "gate": gname,
                "direction": direction,
                "split": "train",
                **ev,
                "be_2pick": BE_2,
                "be_3pick": BE_3,
                "clears_be3_night_lo": bool(
                    (ev.get("night_ci_lo") or 0) >= BE_3 and (ev.get("picks") or 0) >= 100
                ),
            }
        )

    # Snapshot Over (compromised) for comparison on train only — not a holdout gate.
    snap = load_opp_ranks()
    feats_snap = build_features(faces, log, opp_ranks=snap)
    train_snap, _, _, _ = split_train_holdout(feats_snap)

    def pred_over_snap(f: FaceFeat) -> bool:
        return (
            f.l10 is not None
            and f.l10 >= 8
            and f.line_vs_mode is not None
            and f.line_vs_mode < 0
            and f.opp_def_rank is not None
            and f.opp_def_rank >= 23
        )

    snap_ev = eval_gate([f for f in train_snap if f.direction == "OVER"], pred_over_snap)
    train_rows.append(
        {
            "id": "OVER_snapshot_AUDIT_ONLY",
            "gate": "L10>=8 & line_below_mode & opp_def_bottom10_SNAPSHOT",
            "direction": "OVER",
            "split": "train_audit",
            **snap_ev,
            "be_2pick": BE_2,
            "be_3pick": BE_3,
            "note": "lookahead snapshot — do not holdout; comparison only",
        }
    )

    # --- HOLDOUT once ---
    hold_rows = []
    for gid, direction, gname, pred in gates:
        sub = [f for f in hold if f.direction == direction]
        ev = eval_gate(sub, pred)
        v = verdict(ev)
        hold_rows.append(
            {
                "id": gid,
                "gate": gname,
                "direction": direction,
                "split": "holdout",
                **ev,
                "be_2pick": BE_2,
                "be_3pick": BE_3,
                "pass_rule": f"night_ci_lo>={PASS_NIGHT_LO} & picks>={PASS_MIN_PICKS}",
                "verdict": v,
                "ticket_note": (
                    "3-pick Power only; forward-tracking flag"
                    if v == "PASS"
                    else "rejected on holdout"
                ),
            }
        )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report = {
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "pass_rule_path": str(rule_path),
        "pass_rule": rule,
        "split": split_info,
        "asof_rank": {
            "rule": "def PA/G from team boxes with game_date < night; rank 1=stingiest; bottom10=rank>=23",
            "n_faces_with_rank": n_with,
            "n_faces": len(feats),
        },
        "train": train_rows,
        "holdout": hold_rows,
        "note": "Holdout scored once. No retune.",
    }
    out_json = OUT / f"nba_standard_holdout_candidates_{stamp}.json"
    latest = OUT / "nba_standard_holdout_candidates_latest.json"
    out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    latest.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    def fmt(r: dict) -> str:
        hr = r.get("hit_rate")
        lo, hi = r.get("night_ci_lo"), r.get("night_ci_hi")
        hr_s = f"{hr:.1%}" if hr is not None else "—"
        band = f"[{lo:.1%}, {hi:.1%}]" if lo is not None and hi is not None else "—"
        return (
            f"| {r['id']} | {r['gate']} | {r['direction']} | {r.get('picks', 0)} | "
            f"{r.get('player_nights', 0)} | {r.get('nights', 0)} | {hr_s} | {band} | "
            f"{r.get('verdict', r.get('split'))} |"
        )

    lines = [
        f"# NBA Standard holdout — two candidates ({stamp})",
        "",
        "## Pass rule (locked before scoring)",
        "",
        f"- Gates: Under search form, Under simple (`line_above_L10_mean & minutes_HIGH`), "
        f"Over with **as-of** `opp_def_bottom10`.",
        f"- **PASS** = night-cluster 95% low ≥ **{PASS_NIGHT_LO:.0%}** AND picks ≥ **{PASS_MIN_PICKS}**.",
        "- Run once. No tuning after.",
        "- Even on PASS → 3-pick Power only, forward-tracking flags (2-pick BE 57.7% not cleared on train).",
        f"- Rule file: `{rule_path.name}`",
        "",
        "## Holdout composition",
        "",
        f"- Train: **{split_info['train_span'][0]} → {split_info['train_span'][1]}** "
        f"({split_info['train_nights']} nights, {split_info['train_faces']} faces) "
        f"phases={split_info['train_phase_faces']}",
        f"- Holdout: **{split_info['holdout_span'][0]} → {split_info['holdout_span'][1]}** "
        f"({split_info['holdout_nights']} nights, {split_info['holdout_faces']} faces) "
        f"phases={split_info['holdout_phase_faces']}",
        f"- Label: {split_info['holdout_label']}",
        "",
        "## Train recheck (as-of Over + Under simple)",
        "",
        "| Id | Gate | Dir | Picks | PN | Nights | Hit | Night 95% | Note |",
        "|---|---|---|---:|---:|---:|---:|---|---|",
    ]
    for r in train_rows:
        hr = r.get("hit_rate")
        lo, hi = r.get("night_ci_lo"), r.get("night_ci_hi")
        hr_s = f"{hr:.1%}" if hr is not None else "—"
        band = f"[{lo:.1%}, {hi:.1%}]" if lo is not None else "—"
        note = r.get("note") or (
            "clears BE3 mins" if r.get("clears_be3_night_lo") else "train"
        )
        lines.append(
            f"| {r['id']} | {r['gate']} | {r['direction']} | {r.get('picks', 0)} | "
            f"{r.get('player_nights', 0)} | {r.get('nights', 0)} | {hr_s} | {band} | {note} |"
        )

    lines += [
        "",
        "## Holdout (once)",
        "",
        "| Id | Gate | Dir | Picks | PN | Nights | Hit | Night 95% | Verdict |",
        "|---|---|---|---:|---:|---:|---:|---|---|",
    ]
    for r in hold_rows:
        lines.append(fmt(r))

    lines += [
        "",
        f"JSON: `{latest}`",
        "",
    ]
    md = OUT / "nba_standard_holdout_candidates_latest.md"
    md.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
