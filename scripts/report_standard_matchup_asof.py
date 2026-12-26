#!/usr/bin/env python3
"""Preregistered Standard matchup as-of report (protocol 1.1).

Observe-only. Does not wire tickets.
  py -3.14 scripts/report_standard_matchup_asof.py
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from analyze_graded_history import (  # noqa: E402
    _norm_dir,
    _norm_pick,
    _norm_sport,
    _parse_hit,
)
from utils.dnp_zero_void import is_dnp_zero_actual  # noqa: E402
from utils.standard_matchup_asof import (  # noqa: E402
    OOS_LATEST_FRAC,
    PROP_AXES,
    PROP_CANON,
    PROTOCOL_VERSION,
    TOP_N_PLAYERS,
    asof_defense_ranks,
    asof_l10_hits,
    asof_l5_hits,
    asof_player_avg,
    canon_team,
    coverage_block,
    interesting_cell,
    night_paired_delta,
    norm_player,
    norm_prop,
    parse_date,
    protocol_header,
    summarize_cell,
)

PRIMARY_GATES = ("ungated", "l5ge4", "l10ge8")
DESCRIPTIVE_GATES = ("l5eq5",)

GRADED_DIR = ROOT / "ui_runner" / "templates"
OUT_JSON = ROOT / "data" / "reports" / "standard_matchup_asof_latest.json"
OUT_MD = ROOT / "data" / "reports" / "standard_matchup_asof_latest.md"

TEST_CTRL = (
    ("over_bottom5", "over_middle10", "OVER"),
    ("under_top5", "under_middle10", "UNDER"),
)


def _step8_player_game_dates(slate: str, sport: str) -> dict[str, str]:
    sport_u = sport.upper()
    candidates: list[Path] = []
    if sport_u == "NBA":
        candidates.append(ROOT / "outputs" / slate / "nba" / "step8_all_direction_clean.xlsx")
    if sport_u == "NFL":
        candidates.extend(
            [
                ROOT / "outputs" / slate / "nfl" / "step8_nfl_direction_clean.xlsx",
                ROOT / "outputs" / slate / f"step8_nfl_direction_clean_{slate}.xlsx",
            ]
        )
    if sport_u == "CFB":
        candidates.extend(
            [
                ROOT / "outputs" / slate / "cfb" / "step8_cfb_direction_clean.xlsx",
                ROOT / "outputs" / slate / f"step8_cfb_direction_clean_{slate}.xlsx",
            ]
        )
    import pandas as pd

    out: dict[str, str] = {}
    for path in candidates:
        if not path.is_file():
            continue
        try:
            df = pd.read_excel(path, sheet_name="ALL", header=1)
        except Exception:
            try:
                df = pd.read_excel(path, sheet_name=0)
            except Exception:
                continue
        cols = {str(c).strip().lower(): c for c in df.columns}
        pcol = cols.get("player")
        dcol = cols.get("game date") or cols.get("game_date") or cols.get("start_time")
        if not pcol or not dcol:
            continue
        for _, row in df.iterrows():
            pname = str(row.get(pcol) or "").strip().lower()
            raw = str(row.get(dcol) or "")[:10]
            if pname and len(raw) == 10 and raw[4] == "-" and pname not in out:
                out[pname] = raw
        if out:
            break
    return out


_STEP8_CACHE: dict[tuple[str, str], dict[str, str]] = {}


def _game_date_for(leg: dict[str, Any], file_date: str, sport: str) -> str | None:
    gd = parse_date(leg.get("game_date") or leg.get("Game Date") or leg.get("start_time"))
    if gd:
        return gd
    key = (file_date, sport.upper())
    if key not in _STEP8_CACHE:
        _STEP8_CACHE[key] = _step8_player_game_dates(file_date, sport)
    return _STEP8_CACHE[key].get(str(leg.get("player") or "").strip().lower()) or parse_date(
        file_date
    )


def _load_raw_legs() -> tuple[list[dict[str, Any]], dict[str, int]]:
    audits: dict[str, int] = defaultdict(int)
    rows: list[dict[str, Any]] = []
    paths = sorted(p for p in GRADED_DIR.glob("graded_props_*.json") if ".bak_" not in p.name)
    for path in paths:
        file_date = path.stem.replace("graded_props_", "")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            audits["bad_json"] += 1
            continue
        legs = data if isinstance(data, list) else (data.get("props") or data.get("legs") or [])
        if not isinstance(legs, list):
            continue
        for leg in legs:
            sport = _norm_sport(leg.get("sport") or leg.get("Sport") or "")
            if sport not in PROP_AXES:
                continue
            if _norm_pick(leg.get("pick_type") or leg.get("Pick Type")) != "standard":
                continue
            prop_raw = norm_prop(leg.get("prop") or leg.get("Prop") or "")
            if prop_raw not in PROP_AXES[sport]:
                continue
            prop_k = PROP_CANON[sport][prop_raw]
            side = _norm_dir(leg.get("direction") or leg.get("over_under") or leg.get("side"))
            if side not in {"OVER", "UNDER"}:
                continue
            try:
                line = float(leg.get("line") if leg.get("line") is not None else leg.get("Line"))
            except (TypeError, ValueError):
                continue
            result = str(leg.get("result") or "").strip().upper()
            if result in {"VOID", "PUSH", "UNKNOWN", ""}:
                audits["skip_result"] += 1
                continue
            # Same VOID rule for Overs and Unders
            if is_dnp_zero_actual(leg):
                audits["dnp_void"] += 1
                continue
            hit = _parse_hit(leg.get("result"))
            if hit is None:
                audits["skip_unparsed_hit"] += 1
                continue
            player = str(leg.get("player") or leg.get("Player") or "").strip()
            if not player:
                continue
            team = canon_team(sport, leg.get("team") or leg.get("Team"))
            opp = canon_team(sport, leg.get("opp_team") or leg.get("Opp") or leg.get("opponent"))
            game_date = _game_date_for(leg, file_date, sport)
            if not game_date:
                audits["missing_game_date"] += 1
                continue
            board = parse_date(
                leg.get("source_board_date") or leg.get("board_date") or file_date
            )
            if board and game_date and board != game_date:
                audits["board_game_mismatch"] += 1
                continue
            rows.append(
                {
                    "sport": sport,
                    "prop": prop_k,
                    "player": player,
                    "player_norm": norm_player(player),
                    "team": team,
                    "opp_team": opp,
                    "side": side,
                    "line": line,
                    "hit": int(hit),
                    "game_date": game_date,
                    "file_date": file_date,
                }
            )
            audits["kept"] += 1
    return rows, dict(audits)


def _select_top5_ppn(legs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not legs:
        return []
    sport = legs[0]["sport"]
    prop = legs[0]["prop"]
    game_date = legs[0]["game_date"]

    by_player: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in legs:
        by_player[r["player_norm"]].append(r)

    scored: list[tuple[float, str, dict[str, Any]]] = []
    for pn, plist in by_player.items():
        overs = [x for x in plist if x["side"] == "OVER"]
        unders = [x for x in plist if x["side"] == "UNDER"]
        avg, n_used, season_n, padded = asof_player_avg(
            sport, prop, plist[0]["player"], game_date
        )
        if avg is None:
            continue
        chosen: list[dict[str, Any]] = []
        if overs:
            chosen.append(max(overs, key=lambda x: x["line"]))
        if unders:
            chosen.append(min(unders, key=lambda x: x["line"]))
        for c in chosen:
            c = dict(c)
            c["asof_avg"] = avg
            c["asof_games"] = n_used
            c["asof_season_n"] = season_n
            c["asof_padded"] = padded
            scored.append((avg, pn, c))

    scored.sort(key=lambda x: (-x[0], x[1]))
    seen: set[str] = set()
    top_players: list[str] = []
    for _avg, pn, _c in scored:
        if pn in seen:
            continue
        seen.add(pn)
        top_players.append(pn)
        if len(top_players) >= TOP_N_PLAYERS:
            break
    top_set = set(top_players)
    out = [c for _a, pn, c in scored if pn in top_set]
    final: list[dict[str, Any]] = []
    seen_ps: set[tuple[str, str]] = set()
    for r in out:
        key = (r["player_norm"], r["side"])
        if key in seen_ps:
            continue
        seen_ps.add(key)
        final.append(r)
    return final


def _attach_matchup(legs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cache: dict[tuple[str, str, str], dict[str, Any]] = {}
    out: list[dict[str, Any]] = []
    for r in legs:
        key = (r["sport"], r["prop"], r["game_date"])
        if key not in cache:
            cache[key] = asof_defense_ranks(r["sport"], r["prop"], r["game_date"])
        ranks = cache[key]
        opp = r.get("opp_team") or ""
        info = (ranks.get("teams") or {}).get(opp)
        if not info:
            continue
        band = info.get("band")
        if not band:
            continue
        side = r["side"]
        if side == "OVER" and band == "bottom5":
            arm = "over_bottom5"
        elif side == "OVER" and band == "middle10":
            arm = "over_middle10"
        elif side == "UNDER" and band == "top5":
            arm = "under_top5"
        elif side == "UNDER" and band == "middle10":
            arm = "under_middle10"
        else:
            continue
        l5 = asof_l5_hits(
            r["sport"], r["prop"], r["player"], r["game_date"], float(r["line"]), side
        )
        l10 = asof_l10_hits(
            r["sport"], r["prop"], r["player"], r["game_date"], float(r["line"]), side
        )
        row = dict(r)
        row["def_rank"] = info["rank"]
        row["def_allowed_pg"] = info["allowed_pg"]
        row["def_games"] = info["games"]
        row["def_band"] = band
        row["arm"] = arm
        row["l5_hits"] = l5
        row["l10_hits"] = l10
        row["l5eq5"] = bool(l5 == 5)
        row["l5ge4"] = bool(l5 is not None and l5 >= 4)
        row["l10ge8"] = bool(l10 is not None and l10 >= 8)
        row["early_def_night"] = bool(ranks.get("early_season"))
        row["def_n_teams"] = ranks.get("n_teams")
        out.append(row)
    return out


def _oos_night_set(matched: list[dict[str, Any]]) -> set[str]:
    nights = sorted(
        {str(r.get("game_date") or "")[:10] for r in matched if r.get("game_date")}
    )
    if not nights:
        return set()
    k = max(1, int(round(len(nights) * OOS_LATEST_FRAC)))
    return set(nights[-k:])


def _filter_window(
    matched: list[dict[str, Any]], *, window: str, oos_nights: set[str]
) -> list[dict[str, Any]]:
    if window == "all":
        return matched
    if window == "oos_latest_30pct":
        return [r for r in matched if str(r.get("game_date") or "")[:10] in oos_nights]
    if window == "early_def":
        return [r for r in matched if r.get("early_def_night")]
    if window == "mature_def":
        return [r for r in matched if not r.get("early_def_night")]
    return matched


def _gate_ok(r: dict[str, Any], gate: str) -> bool:
    if gate == "ungated":
        return True
    if gate == "l5ge4":
        return bool(r.get("l5ge4"))
    if gate == "l10ge8":
        return bool(r.get("l10ge8"))
    if gate == "l5eq5":
        return bool(r.get("l5eq5"))
    return False


def _legs_for(
    matched: list[dict[str, Any]],
    *,
    gate: str,
    arm: str,
    sport: str | None = None,
    prop: str | None = None,
) -> list[dict[str, Any]]:
    out = []
    for r in matched:
        if not _gate_ok(r, gate):
            continue
        if r.get("arm") != arm:
            continue
        if sport and r.get("sport") != sport:
            continue
        if prop and r.get("prop") != prop:
            continue
        out.append(r)
    return out


def _delta_row(
    *,
    level: str,
    sport: str | None,
    prop: str | None,
    gate: str,
    side: str,
    test_arm: str,
    ctrl_arm: str,
    matched: list[dict[str, Any]],
) -> dict[str, Any]:
    test = _legs_for(matched, gate=gate, arm=test_arm, sport=sport, prop=prop)
    ctrl = _legs_for(matched, gate=gate, arm=ctrl_arm, sport=sport, prop=prop)
    cell = summarize_cell(test)
    delta = night_paired_delta(test, ctrl)
    return {
        "level": level,
        "sport": sport or "ALL",
        "prop": prop or "ALL",
        "gate": gate,
        "side": side,
        "test_arm": test_arm,
        "control_arm": ctrl_arm,
        "coverage": coverage_block(test),
        "control_coverage": coverage_block(ctrl),
        "cell": cell,
        "delta": delta,
        "interesting_observe_only": interesting_cell(cell, delta),
    }


def _build_window(matched: list[dict[str, Any]], window: str) -> dict[str, Any]:
    primary: list[dict[str, Any]] = []
    secondary: list[dict[str, Any]] = []
    descriptive: list[dict[str, Any]] = []
    for gate in PRIMARY_GATES:
        for test_arm, ctrl_arm, side in TEST_CTRL:
            primary.append(
                _delta_row(
                    level="primary_pooled",
                    sport=None,
                    prop=None,
                    gate=gate,
                    side=side,
                    test_arm=test_arm,
                    ctrl_arm=ctrl_arm,
                    matched=matched,
                )
            )

    seen_props: set[tuple[str, str]] = set()
    for sport, cmap in PROP_CANON.items():
        for prop in set(cmap.values()):
            seen_props.add((sport, prop))
    for sport, prop in sorted(seen_props):
        for gate in PRIMARY_GATES:
            for test_arm, ctrl_arm, side in TEST_CTRL:
                row = _delta_row(
                    level="secondary",
                    sport=sport,
                    prop=prop,
                    gate=gate,
                    side=side,
                    test_arm=test_arm,
                    ctrl_arm=ctrl_arm,
                    matched=matched,
                )
                if row["coverage"]["legs"] or row["control_coverage"]["legs"]:
                    secondary.append(row)
    for gate in DESCRIPTIVE_GATES:
        for test_arm, ctrl_arm, side in TEST_CTRL:
            descriptive.append(
                _delta_row(
                    level="descriptive_l5eq5",
                    sport=None,
                    prop=None,
                    gate=gate,
                    side=side,
                    test_arm=test_arm,
                    ctrl_arm=ctrl_arm,
                    matched=matched,
                )
            )

    fam_cov: dict[str, Any] = {}
    for sport, prop in sorted(seen_props):
        legs = [r for r in matched if r["sport"] == sport and r["prop"] == prop]
        top_pn = {
            (r["game_date"], r["player_norm"]) for r in legs
        }
        fam_cov[f"{sport}|{prop}"] = {
            **coverage_block(legs),
            "top5_player_nights": len(top_pn),
            "padded_player_legs": sum(1 for r in legs if r.get("asof_padded")),
            "early_def_legs": sum(1 for r in legs if r.get("early_def_night")),
        }

    return {
        "window": window,
        "coverage_overall": coverage_block(matched),
        "coverage_by_family": fam_cov,
        "primary": primary,
        "secondary": secondary,
        "descriptive": descriptive,
    }


def _pct(x: Any) -> str:
    return "—" if x is None else f"{100 * float(x):.1f}%"


def _md_delta_table(rows: list[dict[str, Any]], title: str) -> list[str]:
    lines = [
        f"### {title}",
        "",
        "| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for d in rows:
        cell = d["cell"]
        delta = d["delta"]
        lines.append(
            f"| {d['level']} | {d['sport']} | {d['prop']} | {d['gate']} | {d['side']} | "
            f"{cell['n']}/{cell['nights']} | {delta['control_n']} | "
            f"{_pct(delta['test_rate'])} | {_pct(delta['control_rate'])} | "
            f"{_pct(delta['delta_pooled'])} | {_pct(delta['delta_night_mean'])} | "
            f"{_pct(delta['delta_975_lo'])} | "
            f"{'YES' if delta['lift'] else 'no'} | "
            f"{'YES' if d['interesting_observe_only'] else 'no'} |"
        )
    lines.append("")
    return lines


def _md(payload: dict[str, Any]) -> str:
    lines = [
        f"# Standard matchup as-of (protocol {PROTOCOL_VERSION})",
        "",
        f"Generated: {payload.get('generated_at')}",
        "",
        "Observe-only. **Primary = pooled** × {ungated, l5ge4, l10ge8}. "
        "l5eq5 descriptive only. Lift only if Δ 97.5% lo > 0. Tickets not wired.",
        "",
        "## Plain-language (what we tested)",
        "",
        "Whether a **star** with **recent consistency** vs a **weak/strong defense** "
        "makes Standards hit more than the same stars vs average D. "
        "v1.1 was **inconclusive** (almost all NBA points; football thin; L5=5 n≈1). "
        "v1.2 loosens consistency to L5≥4 and L10≥8 so that idea can actually be tested.",
        "",
    ]
    for win_name in ("all", "oos_latest_30pct", "mature_def", "early_def"):
        block = (payload.get("windows") or {}).get(win_name)
        if not block:
            continue
        cov = block["coverage_overall"]
        lines.extend(
            [
                f"## Window: `{win_name}`",
                "",
                "### Coverage (print first)",
                "",
                f"- nights={cov['nights']}  player_nights={cov['player_nights']}  legs={cov['legs']}",
                "",
                "| Family | Nights | Player-nights | Legs | Top5 PN | Padded | Early-def legs |",
                "|---|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for fam, c in sorted((block.get("coverage_by_family") or {}).items()):
            lines.append(
                f"| {fam} | {c['nights']} | {c['player_nights']} | {c['legs']} | "
                f"{c['top5_player_nights']} | {c['padded_player_legs']} | {c['early_def_legs']} |"
            )
        lines.append("")
        lines.extend(_md_delta_table(block.get("primary") or [], "Primary pooled"))
        lines.extend(_md_delta_table(block.get("secondary") or [], "Secondary (per sport/prop)"))
        lines.extend(
            _md_delta_table(block.get("descriptive") or [], "Descriptive only (l5eq5)")
        )

    lines.extend(
        [
            "## Audits",
            "",
            "```json",
            json.dumps(payload.get("audits") or {}, indent=2),
            "```",
            "",
            "## Read guide",
            "",
            "- Clean zero / Δ lo ≤ 0 in both all + OOS → matchup Standard idea closed.",
            "- Lift (Δ lo > 0) in both halves → candidate only; still needs forward freeze; tickets off.",
            "- Lift in one half only → noise.",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> int:
    print(f"[protocol {PROTOCOL_VERSION}] loading graded Standards…", flush=True)
    raw, audits = _load_raw_legs()
    print(f"  raw decided Standard legs in scope: {len(raw)}", flush=True)

    by_night: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in raw:
        by_night[(r["game_date"], r["sport"], r["prop"])].append(r)

    top_legs: list[dict[str, Any]] = []
    for _key, legs in sorted(by_night.items()):
        top_legs.extend(_select_top5_ppn(legs))
    print(f"  top-5 player-night faces: {len(top_legs)}", flush=True)

    matched = _attach_matchup(top_legs)
    print(f"  matchup-banded legs: {len(matched)}", flush=True)

    oos_nights = _oos_night_set(matched)
    windows: dict[str, Any] = {}
    for win in ("all", "oos_latest_30pct", "mature_def", "early_def"):
        subset = _filter_window(matched, window=win, oos_nights=oos_nights)
        windows[win] = _build_window(subset, win)
        cov = windows[win]["coverage_overall"]
        print(
            f"  window {win}: nights={cov['nights']} legs={cov['legs']}",
            flush=True,
        )

    payload = {
        "protocol": protocol_header(),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "audits": {
            **audits,
            "nights_scored": len(by_night),
            "top5_faces": len(top_legs),
            "matchup_banded": len(matched),
            "oos_nights": len(oos_nights),
            "ungated_n": len(matched),
            "l5eq5_n": sum(1 for r in matched if r.get("l5eq5")),
            "l5ge4_n": sum(1 for r in matched if r.get("l5ge4")),
            "l10ge8_n": sum(1 for r in matched if r.get("l10ge8")),
            "padded_n": sum(1 for r in matched if r.get("asof_padded")),
            "early_def_n": sum(1 for r in matched if r.get("early_def_night")),
        },
        "windows": windows,
        "verdict_note": (
            "v1.1 inconclusive (not clean zero). v1.2 tests star+consistency via l5ge4/l10ge8."
        ),
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    OUT_MD.write_text(_md(payload), encoding="utf-8")
    print(f"WROTE {OUT_JSON}")
    print(f"WROTE {OUT_MD}")

    print("\n=== PRIMARY (all nights) ===", flush=True)
    for d in windows["all"]["primary"]:
        delta = d["delta"]
        print(
            f"  {d['gate']} {d['side']}: n={d['cell']['n']} "
            f"test={delta['test_rate']} ctrl={delta['control_rate']} "
            f"Δ={delta['delta_pooled']} Δlo={delta['delta_975_lo']} "
            f"lift={delta['lift']} interesting={d['interesting_observe_only']}",
            flush=True,
        )
    print("\n=== PRIMARY (OOS latest 30%) ===", flush=True)
    for d in windows["oos_latest_30pct"]["primary"]:
        delta = d["delta"]
        print(
            f"  {d['gate']} {d['side']}: n={d['cell']['n']} "
            f"Δ={delta['delta_pooled']} Δlo={delta['delta_975_lo']} lift={delta['lift']}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
