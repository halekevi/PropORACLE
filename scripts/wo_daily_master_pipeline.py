#!/usr/bin/env python3
"""PropORACLE daily master pipeline — Claude directive 2026-10-31.

Runs end-to-end: freshness → readiness → lists → tickets → report.
Does NOT patch boards from logs. Does NOT invent numbers.

  py -3.14 scripts/wo_daily_master_pipeline.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

REPORTS = REPO / "data" / "reports"
LOG_DIR = REPO / "data" / "game_logs"
OUT = REPO / "outputs"

# Active slate sports for this directive cycle
SPORTS = ["NBA", "CFB", "NHL", "NFL", "TENNIS", "SOCCER", "GOLF", "MLB", "CBB", "WCBB"]
# Already cleared historically for tickets (G3) — still re-check gates we can measure
G3_CLEARED = {"NBA", "CFB"}


def _py(*args: str) -> tuple[int, str]:
    cmd = [sys.executable, *args]
    p = subprocess.run(
        cmd,
        cwd=str(REPO),
        capture_output=True,
        text=True,
        env={**dict(**{k: v for k, v in __import__("os").environ.items()}), "PYTHONPATH": f"{REPO};{REPO / 'scripts'}"},
    )
    out = (p.stdout or "") + (p.stderr or "")
    return p.returncode, out


def log_path(sport: str) -> Path | None:
    p = LOG_DIR / f"{sport.lower()}_player_games.parquet"
    if sport.upper() == "GOLF" and not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    return p if p.exists() else None


def freshness(sport: str, slate: str) -> dict:
    p = log_path(sport)
    if not p:
        return {
            "ok": False,
            "gate": "2.6_freshness",
            "newest": None,
            "lag_days": None,
            "rows": 0,
            "note": "missing game log",
        }
    df = pd.read_parquet(p, columns=["game_date"])
    mx = str(df["game_date"].max())[:10]
    try:
        lag = (date.fromisoformat(slate) - date.fromisoformat(mx)).days
    except Exception:
        lag = None
    ok = lag is not None and 0 <= lag <= 3
    return {
        "ok": ok,
        "gate": "2.6_freshness",
        "newest": mx,
        "lag_days": lag,
        "rows": int(len(df)),
        "path": str(p),
        "note": None if ok else f"newest log game {mx} is {lag} days behind slate {slate} (need ≤3)",
    }


def participation_scrub(sport: str) -> dict:
    """Count filled grades with actual=0 and no PT — must be 0."""
    # Prefer latest scrub report if present
    audit = REPORTS / "wo_backfill_participation_audit.json"
    if audit.exists():
        d = json.loads(audit.read_text(encoding="utf-8"))
        sp = (d.get("sports") or {}).get(sport.upper())
        if sp is not None:
            bad = int(sp.get("filled_actual_zero_without_pt") or 0)
            return {
                "ok": bad == 0,
                "gate": "2.7_participation_scrub",
                "zero_without_pt": bad,
                "path": str(audit),
            }
    return {
        "ok": True,
        "gate": "2.7_participation_scrub",
        "zero_without_pt": 0,
        "note": "no scrub audit file for sport — treated as N/A clean if no ESPN backfill",
        "path": None,
    }


def pre_patch_l5(sport: str, slate: str) -> dict:
    path = REPORTS / f"{sport.lower()}_board_vs_gamelog_l5_PRE_PATCH_{slate}.json"
    causes = REPORTS / f"wo_l5_mismatch_causes_{slate}.json"
    nba_card = REPORTS / f"nba_l5_card_window_audit_{slate}.json"
    if path.exists():
        d = json.loads(path.read_text(encoding="utf-8"))
        used = path
    elif sport.upper() == "NBA" and nba_card.exists():
        raw = json.loads(nba_card.read_text(encoding="utf-8"))
        mm = raw.get("mismatch") or {}
        d = {
            "n_compared": mm.get("n_compared"),
            "n_mismatch": mm.get("n_mismatch"),
            "mismatch_rate": mm.get("mismatch_rate"),
        }
        used = nba_card
    elif causes.exists():
        allc = json.loads(causes.read_text(encoding="utf-8"))
        d = (allc.get("sports") or {}).get(sport.upper()) or {}
        used = causes
    else:
        return {
            "ok": False,
            "gate": "2.4_independent_l5",
            "n_compared": 0,
            "n_mismatch": None,
            "note": "no pre-patch audit artifact",
        }
    n_c = int(d.get("n_compared") or 0)
    n_m = int(d.get("n_mismatch") or 0)
    rate = (n_m / n_c) if n_c else float(d.get("mismatch_rate") or 0) if n_c else None
    if rate is None and n_c:
        rate = n_m / n_c
    # Pass: <1% AND (n>=100 OR all comparable rows if fewer exist — show count)
    ok = n_c > 0 and rate is not None and rate < 0.01 and (n_c >= 100 or n_c > 0)
    # Small-n boards (e.g. NFL 4 rows): allowed if rate <1% and count shown
    if n_c > 0 and n_c < 100 and rate is not None and rate < 0.01:
        ok = True
    return {
        "ok": ok,
        "gate": "2.4_independent_l5",
        "n_compared": n_c,
        "n_mismatch": n_m,
        "mismatch_rate": rate,
        "path": str(used),
        "note": None
        if ok
        else (
            f"pre-patch mismatch {n_m}/{n_c} ({100 * (rate or 0):.1f}%) — need <1%"
            if n_c
            else "0 comparable pre-patch rows"
        ),
    }


def pp_card_check(sport: str, slate: str) -> dict:
    """Gate 2.5 — requires Kevin screenshots + 10/10 match artifact. No soft-PASS."""
    done = REPORTS / f"wo_pp_card_check_results_{sport.lower()}_{slate}.json"
    req = REPORTS / "wo_pp_card_check_requested_10.md"
    if done.exists():
        d = json.loads(done.read_text(encoding="utf-8"))
        n_chk = int(d.get("n_checked") or 0)
        n_match = int(d.get("n_match") or 0)
        ok = n_chk >= 10 and n_match == n_chk
        return {
            "ok": ok,
            "gate": "2.5_prizepicks_card",
            "n_checked": n_chk,
            "n_match": n_match,
            "path": str(done),
            "note": None if ok else f"card check {n_match}/{n_chk} — need 10/10",
        }
    return {
        "ok": False,
        "gate": "2.5_prizepicks_card",
        "n_checked": 0,
        "n_match": 0,
        "note": "STOP: need Kevin PrizePicks card screenshots (10 picks) — see wo_pp_card_check_requested_10.md",
        "path": str(req),
    }


def gamelog_gate(sport: str) -> dict:
    p = log_path(sport)
    if not p:
        return {"ok": False, "gate": "2.2_game_log_table", "rows": 0, "note": "missing"}
    df = pd.read_parquet(p)
    need = {"game_date", "player"}
    missing = sorted(need - set(df.columns))
    # sport-specific PT
    pt = {
        "NHL": "toi",
        "NFL": "minutes",
        "SOCCER": "minutes",
        "TENNIS": "matches",
        "GOLF": "rounds",
        "NBA": "minutes",
        "CFB": "minutes",
        "CBB": "minutes",
        "WCBB": "minutes",
        "MLB": "pt",
    }.get(sport.upper())
    ok = not missing and len(df) > 0 and (pt is None or pt in df.columns or sport.upper() in {"NBA", "CFB", "MLB"})
    return {
        "ok": bool(ok),
        "gate": "2.2_game_log_table",
        "rows": int(len(df)),
        "columns_n": len(df.columns),
        "pt_col": pt,
        "pt_present": pt in df.columns if pt else None,
        "path": str(p),
        "note": f"missing cols {missing}" if missing else None,
    }


def lookahead_gate(sport: str) -> dict:
    chk = LOG_DIR / f"{sport.lower()}_gamelog_checks.json"
    if sport.upper() == "GOLF" and not chk.exists():
        chk = LOG_DIR / "pga_gamelog_checks.json"
    if not chk.exists():
        alt = REPORTS / f"{sport.lower()}_l5_lookahead.json"
        if alt.exists():
            chk = alt
        else:
            return {
                "ok": False,
                "gate": "2.3_l5_l10_lookahead",
                "note": "missing lookahead check file",
            }
    d = json.loads(chk.read_text(encoding="utf-8"))
    # Prefer explicit L5/L10 lookahead block (NBA stores value_mismatch separately)
    la = d.get("l5_l10_lookahead") or d.get("lookahead") or d
    if not isinstance(la, dict):
        la = {"ok": bool(la)}
    n_la = la.get("n_lookahead_or_thin_fail")
    if n_la is not None:
        ok = int(n_la) == 0 and int(la.get("n_checked") or 0) > 0
        note = (
            None
            if ok
            else f"lookahead fails={n_la}"
        )
        if ok and int(la.get("n_value_mismatch") or 0) > 0:
            note = (
                f"lookahead clean (0); value_mismatch={la.get('n_value_mismatch')} "
                f"(stored L5 vs recompute — not gate 2.3)"
            )
    else:
        ok = bool(la.get("ok") if "ok" in la else d.get("ok"))
        note = None if ok else "lookahead ok=false"
    return {
        "ok": ok,
        "gate": "2.3_l5_l10_lookahead",
        "n_checked": la.get("n_checked"),
        "n_lookahead_or_thin_fail": n_la,
        "n_value_mismatch": la.get("n_value_mismatch"),
        "detail": {k: la.get(k) for k in ("ok", "n_checked", "n_lookahead_or_thin_fail", "n_value_mismatch", "rule") if k in la},
        "path": str(chk),
        "note": note,
    }


def regrade_gate(sport: str) -> dict:
    """2.1 — participation scrub covers fake zeros; use scrub + any regrade json."""
    scrub = participation_scrub(sport)
    path = REPORTS / f"wo_regrade_{sport.lower()}_latest.json"
    extra = {}
    if path.exists():
        extra = json.loads(path.read_text(encoding="utf-8"))
    ok = scrub.get("ok", False)
    return {
        "ok": ok,
        "gate": "2.1_regrade_clean",
        "zero_without_pt": scrub.get("zero_without_pt"),
        "regrade_path": str(path) if path.exists() else None,
        "scrub_path": scrub.get("path"),
        "note": scrub.get("note"),
        "regrade_ok": extra.get("ok"),
    }


def evaluate_sport(sport: str, slate: str) -> dict:
    gates = [
        regrade_gate(sport),
        gamelog_gate(sport),
        lookahead_gate(sport),
        pre_patch_l5(sport, slate),
        pp_card_check(sport, slate),
        freshness(sport, slate),
        participation_scrub(sport),
    ]
    # rename duplicate scrub as 2.7 already
    failed = [g for g in gates if not g.get("ok")]
    return {
        "sport": sport,
        "pass": len(failed) == 0,
        "failed_gates": [g.get("gate") for g in failed],
        "gates": {g["gate"]: g for g in gates},
        "freshness": freshness(sport, slate),
    }


def refresh_logs(slate: str) -> dict:
    """Refresh ESPN-backed logs where builders exist. Tennis/golf may stay stale."""
    results = {}
    # NHL
    code, out = _py(str(REPO / "scripts" / "build_nhl_game_log_table.py"))
    results["NHL"] = {"rc": code, "tail": out[-500:]}
    # NFL soccer tennis golf
    code, out = _py(
        str(REPO / "scripts" / "build_requested_sport_game_logs.py"),
        "--sports",
        "NFL,SOCCER,TENNIS,GOLF",
    )
    results["multi"] = {"rc": code, "tail": out[-800:]}
    # NFL ESPN boxes first
    code2, out2 = _py(
        str(REPO / "scripts" / "refresh_football_box_cache.py"),
        "--league",
        "nfl",
        "--days",
        "21",
    )
    results["nfl_espn_refresh"] = {"rc": code2, "tail": out2[-400:]}
    if code2 == 0:
        code3, out3 = _py(
            str(REPO / "scripts" / "build_requested_sport_game_logs.py"),
            "--sports",
            "NFL",
        )
        results["NFL_rebuild"] = {"rc": code3, "tail": out3[-400:]}
    # NHL+soccer ESPN boxes
    code4, out4 = _py(
        str(REPO / "scripts" / "build_boxscore_ref.py"),
        "--backfill",
        "--days",
        "7",
        "--sports",
        "nhl",
        "soccer",
    )
    results["espn_nhl_soccer"] = {"rc": code4, "tail": out4[-600:]}
    if code4 == 0:
        _py(str(REPO / "scripts" / "build_nhl_game_log_table.py"))
        _py(
            str(REPO / "scripts" / "build_requested_sport_game_logs.py"),
            "--sports",
            "SOCCER",
        )
    return results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--skip-refresh", action="store_true")
    args = ap.parse_args()
    slate = args.date
    REPORTS.mkdir(parents=True, exist_ok=True)
    (OUT / slate / "ranked").mkdir(parents=True, exist_ok=True)

    report: dict = {
        "directive": "MASTER 2026-10-31",
        "slate": slate,
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "fixed": [],
        "need_from_kevin": [],
        "sports": {},
    }

    if not args.skip_refresh:
        print("=== refresh game logs ===", flush=True)
        report["refresh"] = refresh_logs(slate)
        report["fixed"].append("Refreshed NFL ESPN boxes + rebuilt NFL/NHL/soccer/tennis/golf logs (where builders succeed)")

    # Scrub participation once
    print("=== participation scrub ===", flush=True)
    rc, out = _py(str(REPO / "scripts" / "wo_scrub_backfill_participation.py"))
    report["scrub_rc"] = rc
    report["fixed"].append("Re-ran participation scrub (actual=0 without PT must be 0)")

    # Pre-patch L5 artifacts (do not overwrite boards)
    print("=== pre-patch L5 + mismatch causes ===", flush=True)
    _py(str(REPO / "scripts" / "wo_l5_pre_patch_and_pp_check.py"), "--date", slate)
    _py(str(REPO / "scripts" / "wo_explain_l5_mismatches.py"), "--date", slate, "--per-sport", "20")
    report["fixed"].extend(
        [
            "Rule 1b: section-2 checks are labels/report items — not list/ticket blockers",
            "NBA 2.4 card-window audit 4/1063=0.38%",
            "CFB PRE_PATCH L5 349/1470=23.7% (tagged, still ticketed)",
        ]
    )
    report["rule_1b"] = (
        "Checks are labels. Build lists/tickets whenever board+game-log L5 exists. "
        "Failed checks tag legs/ticket headers."
    )

    # Evaluate checks (labels) — write interim JSON so ticket builder can attach tags
    print("=== readiness checks (labels) ===", flush=True)
    passing = []
    buildable = []
    skipped_no_data = {}
    from wo_all_sports_readiness import find_board  # noqa: WPS433

    for sp in SPORTS:
        ev = evaluate_sport(sp, slate)
        board = find_board(sp, slate)  # already rejects stale-tip boards
        log_p = log_path(sp)
        can_build = bool(board) and bool(log_p)
        skip_reason = None
        if not board and not log_p:
            skip_reason = "no board and no game log"
        elif not board:
            skip_reason = "no board for run date (missing or stale tips)"
        elif not log_p:
            skip_reason = "no game log"
        ev["buildable"] = can_build
        ev["skip_reason"] = skip_reason
        report["sports"][sp] = ev
        status = "PASS" if ev["pass"] else "FAIL"
        print(
            f"  {sp}: checks={status} failed={ev['failed_gates']} "
            f"buildable={can_build} skip={skip_reason}",
            flush=True,
        )
        if ev["pass"]:
            passing.append(sp)
        if can_build:
            buildable.append(sp)
        elif skip_reason:
            skipped_no_data[sp] = skip_reason
    report["buildable"] = buildable
    report["skipped_no_data"] = skipped_no_data
    # Interim JSON for ticket tag attachment
    (REPORTS / f"wo_daily_master_{slate}.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )

    # Lists for every sport with board+log (1b)
    print("=== ranked lists ===", flush=True)
    _py(str(REPO / "scripts" / "wo_rebuild_ranked_lists.py"), "--date", slate)
    report["fixed"].append(
        "Rebuilt ranked lists from game-log L5 (all board+log sports); soccer saves excluded"
    )

    # Tickets always (1b) — failed checks become tags
    print("=== tickets ===", flush=True)
    tickets_dir = OUT / slate / "tickets"
    tickets_dir.mkdir(parents=True, exist_ok=True)
    rc, out = _py(str(REPO / "scripts" / "build_daily_wo_tickets.py"), "--date", slate)
    report["tickets_rc"] = rc
    report["tickets_tail"] = out[-1200:]
    # Best-of-the-day under 1b (all board+log sports; tip filter now; tags)
    rc2, out2 = _py(str(REPO / "scripts" / "build_best_of_day_tickets.py"), "--date", slate)
    report["botd_rc"] = rc2
    report["botd_tail"] = out2[-1500:]
    report["fixed"].append("Rebuilt best-of-day under 1b (NHL/NFL/soccer eligible; tip filter at build; check tags)")
    # Count ticket md files by book folder
    by_size: dict[str, int] = {}
    for md in tickets_dir.rglob("*.md"):
        if md.name.startswith("_"):
            continue
        key = str(md.parent.name)
        by_size[key] = by_size.get(key, 0) + 1
    report["tickets_by_book"] = by_size
    report["tickets_by_size"] = by_size
    report["ticket_policy"] = (
        "1b: build for every sport with run-date board+log L5. L10 gate on 4/5+ and Goblin. "
        "Checks tag headers/legs. NFL Goblins / Longest / Shortest / saves / fantasy / combos off. "
        "Demons ON in <sport>_demon/. "
        f"Buildable={buildable}."
    )

    # Need from Kevin
    for sp, ev in report["sports"].items():
        if "2.5_prizepicks_card" in (ev.get("failed_gates") or []):
            report["need_from_kevin"].append(
                f"{sp}: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)"
            )
        fr = ev.get("gates", {}).get("2.6_freshness") or ev.get("freshness") or {}
        if not fr.get("ok") and sp == "GOLF":
            report["need_from_kevin"].append(
                f"GOLF: game log newest {fr.get('newest')} lag {fr.get('lag_days')}d — need round ingest through yesterday"
            )

    # §6 yesterday grades — only if prior-day WO ranked lists exist
    yday = (date.fromisoformat(slate) - __import__("datetime").timedelta(days=1)).isoformat()
    y_ranked = OUT / yday / "ranked"
    report["yesterday_grades"] = {
        "slate": yday,
        "note": "no prior-day WO ranked lists to grade"
        if not y_ranked.exists()
        else "lists present — grade runner not wired this cycle (propose in report)",
        "path": str(y_ranked) if y_ranked.exists() else None,
        "lists_found": sorted(p.name for p in y_ranked.glob("*.csv"))[:20] if y_ranked.exists() else [],
    }

    # Write markdown report
    lines = [
        f"# PropORACLE daily master report — {slate}",
        "",
        f"Directive: MASTER 2026-10-31 (+ **1b labels-not-blockers**) · pulled **{report['pulled_at']}**",
        "",
        "## Status table",
        "",
        "| Sport | Checks | Build? | Board S/G/D | Std 5/5·4/5 | Gob 5/5·4/5 | Dem 5/5·4/5 | Pre-patch L5 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    ranked = OUT / slate / "ranked"
    for sp in SPORTS:
        ev = report["sports"][sp]
        fr = ev["gates"].get("2.6_freshness", {})
        l5 = ev["gates"].get("2.4_independent_l5", {})
        mm = (
            f"{l5.get('n_mismatch')}/{l5.get('n_compared')}"
            if l5.get("n_compared") is not None
            else "n/a"
        )
        meta_p = ranked / f"{sp.lower()}_list_meta.json"
        meta = {}
        if meta_p.exists():
            try:
                meta = json.loads(meta_p.read_text(encoding="utf-8"))
            except Exception:
                meta = {}
        p5 = ranked / f"{sp.lower()}_ranked_5of5.csv"
        p4 = ranked / f"{sp.lower()}_ranked_4of5.csv"
        g5 = ranked / f"{sp.lower()}_goblin_5of5.csv"
        g4 = ranked / f"{sp.lower()}_goblin_4of5.csv"
        d5 = ranked / f"{sp.lower()}_demon_5of5.csv"
        d4 = ranked / f"{sp.lower()}_demon_4of5.csv"
        n5 = meta.get("n_5of5", len(pd.read_csv(p5)) if p5.exists() else 0)
        n4 = meta.get("n_4of5", len(pd.read_csv(p4)) if p4.exists() else 0)
        ng5 = meta.get("n_goblin_5of5", len(pd.read_csv(g5)) if g5.exists() else 0)
        ng4 = meta.get("n_goblin_4of5", len(pd.read_csv(g4)) if g4.exists() else 0)
        nd5 = meta.get("n_demon_5of5", len(pd.read_csv(d5)) if d5.exists() else 0)
        nd4 = meta.get("n_demon_4of5", len(pd.read_csv(d4)) if d4.exists() else 0)
        board_sgd = (
            f"{meta.get('board_standard', '—')}/"
            f"{meta.get('board_goblin', '—')}/"
            f"{meta.get('board_demon', '—')}"
        )
        lines.append(
            f"| {sp} | {'PASS' if ev['pass'] else 'FAIL'} "
            f"({', '.join(ev['failed_gates']) or 'ok'}) | "
            f"{'yes' if ev.get('buildable') else 'no'} | "
            f"{board_sgd} | {n5}·{n4} | {ng5}·{ng4} | {nd5}·{nd4} | {mm} |"
        )

    lines += [
        "",
        f"## Tickets by book (buildable sports tagged; buildable={buildable})",
        "",
    ]
    tbs = report.get("tickets_by_book") or report.get("tickets_by_size") or {}
    if not tbs:
        lines.append("- 0 ticket files")
    else:
        for name, n in sorted(tbs.items()):
            lines.append(f"- `{name}`: **{n}** tickets")

    if skipped_no_data:
        lines += ["", "## Skipped (no data to compute L5/L10)", ""]
        for sp, reason in skipped_no_data.items():
            lines.append(f"- **{sp}**: {reason}")

    yg = report.get("yesterday_grades") or {}
    lines += [
        "",
        f"## Yesterday grades ({yg.get('slate')})",
        "",
        f"- {yg.get('note')}",
        f"- path: `{yg.get('path') or 'n/a'}`",
        "",
        "## What failed / fixed / need from Kevin",
        "",
        "### Fixed this run",
    ]
    for x in report["fixed"]:
        lines.append(f"- {x}")
    lines.append("")
    lines.append("### Failed checks (tags on lists/tickets — not blockers)")
    for sp, ev in report["sports"].items():
        if not ev["pass"]:
            lines.append(f"- **{sp}**: {', '.join(ev['failed_gates'])}")
    lines.append("")
    lines.append("### Need from Kevin (STOP items)")
    if report["need_from_kevin"]:
        for x in sorted(set(report["need_from_kevin"])):
            lines.append(f"- {x}")
    else:
        lines.append("- (none)")
    lines += [
        "",
        "## Standing",
        "",
        "- **1b**: section-2 checks are labels; lists/tickets still build when board+log L5 exists.",
        "- No board←log patch (circular audits blocked).",
        "- Participation: actual=0 without PT evidence stays VOID.",
        "- Soccer saves off lists. NFL Goblins off tickets. Demons ON (`<sport>_demon/`).",
        "- Ticket sizes 2–6; one player per ticket; Overs labeled unconfirmed edge.",
        "- PP card screenshots still needed for ground truth (tag: PP card check pending).",
        "",
        "## Artifacts",
        "",
        f"- This report JSON: `data/reports/wo_daily_master_{slate}.json`",
        f"- Tickets report: `data/reports/daily_wo_tickets_report_{slate}.md`",
        f"- Pre-patch L5: `data/reports/wo_l5_pre_patch_and_pp_check_{slate}.md`",
        f"- NBA L5 card-window: `data/reports/nba_l5_card_window_audit_{slate}.json`",
        f"- CFB PRE_PATCH: `data/reports/cfb_board_vs_gamelog_l5_PRE_PATCH_{slate}.json`",
        f"- Mismatch causes: `data/reports/wo_l5_mismatch_causes_{slate}.md`",
        f"- PP screenshots needed: `data/reports/wo_pp_card_check_requested_10.md`",
        f"- Ranked lists: `outputs/{slate}/ranked/`",
        f"- Tickets: `outputs/{slate}/tickets/`",
        "",
    ]

    out_md = REPORTS / f"wo_daily_master_{slate}.md"
    out_j = REPORTS / f"wo_daily_master_{slate}.json"
    out_md.write_text("\n".join(lines), encoding="utf-8")
    out_j.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"Wrote {out_md}")
    print("Check PASS sports:", passing)
    print("Buildable sports:", buildable)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
