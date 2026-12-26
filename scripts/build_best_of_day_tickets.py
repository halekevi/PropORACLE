#!/usr/bin/env python3
"""Best-of-the-day tickets (Kevin 1a/1b, 2026-10-31).

Every sport with a run-date board + game-log L5/L10 list qualifies.
Top 3 from each sport's 5/5 Standard, Goblin, and Demon lists → pool → sort by
L10 rate, L10 hits, L5, within-sport rank (never raw Model across sports).
Demon pass tags every leg "Demon, unconfirmed edge" with the actual Demon line.
Tag failed section-2 checks on each leg. Re-run 30-min tip filter at build.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

ET = ZoneInfo("America/New_York")
BE_PER_LEG = {2: 0.577, 3: 0.550, 4: 0.562, 5: 0.549, 6: 0.550}

# Candidate sports — 1b includes all with board+log lists; NFL Goblins stay off; Demons ON.
CANDIDATE_STD = ["NBA", "CFB", "NHL", "NFL", "TENNIS", "SOCCER", "GOLF", "CBB"]
CANDIDATE_GOB = ["NBA", "CFB", "NHL", "TENNIS", "SOCCER", "GOLF", "CBB"]  # no NFL Goblin
CANDIDATE_DEM = ["NBA", "CFB", "NHL", "NFL", "TENNIS", "SOCCER", "GOLF", "CBB"]


def parse_tip(raw) -> datetime | None:
    if raw is None or (isinstance(raw, float) and math.isnan(raw)):
        return None
    s = str(raw).replace(" ET", "").strip()
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ET)
        return dt.astimezone(ET)
    except Exception:
        pass
    for fmt in (
        "%Y-%m-%d %I:%M %p",
        "%Y-%m-%d %H:%M",
        "%m/%d %I:%M %p",
        "%m/%d/%Y %I:%M %p",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=ET)
            return dt.astimezone(ET)
        except Exception:
            continue
    return None


def parse_frac(s: str) -> tuple[int, int]:
    m = re.match(r"(\d+)/(\d+)", str(s or ""))
    if not m:
        return 0, 0
    return int(m.group(1)), int(m.group(2))


def player_key(name: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]+", "", str(name).lower())).strip()


def _load_check_tags(slate: str) -> dict[str, list[str]]:
    path = REPO / "data" / "reports" / f"wo_daily_master_{slate}.json"
    out: dict[str, list[str]] = {}
    if not path.exists():
        return out
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return out
    for sp, ev in (d.get("sports") or {}).items():
        tags: list[str] = []
        gates = ev.get("gates") or {}
        l5 = gates.get("2.4_independent_l5") or {}
        if not l5.get("ok"):
            n_m, n_c = l5.get("n_mismatch"), l5.get("n_compared")
            if n_c:
                pct = 100.0 * float(n_m or 0) / float(n_c)
                tags.append(f"UNVERIFIED L5, pre-patch mismatch {pct:.0f}% ({n_m}/{n_c})")
            else:
                tags.append("UNVERIFIED L5")
        if not (gates.get("2.5_prizepicks_card") or {}).get("ok"):
            tags.append("PP card check pending")
        fr = gates.get("2.6_freshness") or {}
        if not fr.get("ok"):
            tags.append(f"STALE LOG newest={fr.get('newest')} lag={fr.get('lag_days')}d")
        out[str(sp).upper()] = tags
    return out


def load_top3(
    path: Path, sport: str, now: datetime, buffer_min: int, tags: list[str]
) -> tuple[pd.DataFrame, dict]:
    meta = {
        "sport": sport,
        "list_rows": 0,
        "after_tip": 0,
        "top3": 0,
        "qualified": False,
        "skip": None,
        "players": [],
    }
    if not path.exists():
        meta["skip"] = "no 5/5 list file"
        return pd.DataFrame(), meta
    df = pd.read_csv(path)
    meta["list_rows"] = int(len(df))
    if df.empty:
        meta["skip"] = "empty 5/5 list"
        return pd.DataFrame(), meta
    rows = []
    cutoff = now + timedelta(minutes=buffer_min)
    for r in df.to_dict(orient="records"):
        tip = parse_tip(r.get("tip"))
        if tip is None or tip <= cutoff:
            continue
        player = str(r.get("player") or "")
        if not player and r.get("player_team"):
            player = str(r["player_team"]).split(" (")[0]
        l10_h, l10_n = parse_frac(r.get("l10", ""))
        l5_h, _ = parse_frac(r.get("l5", ""))
        team = str(r.get("team") or "")
        tip_s = tip.strftime("%Y-%m-%dT%H:%M")
        rows.append(
            {
                **r,
                "sport": sport,
                "player": player,
                "pk": player_key(player),
                "tip_dt": tip,
                "l10_hits": l10_h,
                "l10_n": l10_n or 10,
                "l5_hits": l5_h,
                "model": float(pd.to_numeric(r.get("model_or_score"), errors="coerce") or 0),
                "side": str(r.get("side") or "").upper(),
                "rank_in_sport": int(r.get("rank") or 999),
                "unconfirmed_edge": str(r.get("side") or "").upper().startswith("O"),
                "game_key": f"{team}|{tip_s}",
                "check_tags": list(tags),
            }
        )
    meta["after_tip"] = len(rows)
    out = pd.DataFrame(rows)
    if out.empty:
        meta["skip"] = "all tips started or within 30m (or unparseable)"
        return out, meta
    out = out.sort_values("rank_in_sport")
    # One player per sport in the BOTD top-3 pool (list may have multi-prop same player)
    out = out.drop_duplicates(subset=["pk"], keep="first").head(3).copy()
    meta["top3"] = int(len(out))
    meta["qualified"] = True
    meta["players"] = [
        f"{r['player']} {r.get('side')} {r.get('prop')} {r.get('line')} L10={r.get('l10')} tip={r.get('tip')}"
        for r in out.to_dict(orient="records")
    ]
    return out, meta


def pool_sort(frames: list[pd.DataFrame]) -> pd.DataFrame:
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    df["l10_rate"] = df.apply(
        lambda r: (r["l10_hits"] / r["l10_n"]) if r["l10_n"] else 0.0, axis=1
    )
    return df.sort_values(
        ["l10_rate", "l10_hits", "l5_hits", "rank_in_sport"],
        ascending=[False, False, False, True],
        kind="mergesort",
    ).reset_index(drop=True)


def alternate_pick(pool: pd.DataFrame, n: int) -> list[dict] | None:
    if pool.empty or len(pool) < n:
        return None
    chosen: list[dict] = []
    used_players: set[str] = set()
    games: Counter = Counter()
    last_sport = None
    remaining = pool.to_dict(orient="records")

    def try_add(prefer_alt: bool) -> bool:
        nonlocal last_sport
        for i, r in enumerate(remaining):
            if r["pk"] in used_players:
                continue
            if games[r.get("game_key") or ""] >= 2:
                continue
            if prefer_alt and last_sport and r["sport"] == last_sport:
                continue
            chosen.append(r)
            used_players.add(r["pk"])
            games[r.get("game_key") or ""] += 1
            last_sport = r["sport"]
            remaining.pop(i)
            return True
        return False

    while len(chosen) < n:
        if not try_add(prefer_alt=True):
            if not try_add(prefer_alt=False):
                return None
    return chosen


def build_sizes(pool: pd.DataFrame) -> dict[int, list[dict]]:
    out: dict[int, list[dict]] = {}
    for size in (2, 3, 4, 5, 6):
        legs = alternate_pick(pool, size)
        if legs:
            out[size] = legs
    return out


def _tag_line(legs: list[dict]) -> str:
    tags: list[str] = []
    for l in legs:
        for t in l.get("check_tags") or []:
            if t and t not in tags:
                tags.append(t)
    return ", ".join(tags)


def ticket_md(legs: list[dict], *, book: str, size: int, tid: str) -> str:
    sports = sorted({l["sport"] for l in legs})
    all_nba = sports == ["NBA"]
    lines = [
        f"# Best-of-the-day {book} {size}-leg — {tid}",
        "",
        f"Sports: {', '.join(sports)} · alternating when possible",
        "",
    ]
    tag_line = _tag_line(legs)
    if tag_line:
        lines.append(f"Checks (labels, not blockers): **{tag_line}**")
        lines.append("")
    if all_nba and book == "Standard":
        prod = 1.0
        for l in legs:
            prod *= float(l["model"])
        be = BE_PER_LEG.get(size, 0.55) ** size
        lines.append(
            f"NBA Model product: **{prod:.4f}** (info only) · BE ref ticket ≈ {be:.4f}. Not a gate."
        )
    else:
        lines.append("Probability: **n/a (mixed model / score)** — never product Score×Model.")
    if book == "Demon":
        lines.append("Every leg: **Demon, unconfirmed edge** (actual Demon line).")
    elif any(l.get("unconfirmed_edge") for l in legs):
        lines.append("Contains Over leg(s): **unconfirmed edge**.")
    lines += [
        "",
        "| Sport | Player | Side | Prop | Line | L10 | L5 | Model/Score | Tip | Tags |",
        "| --- | --- | --- | --- | ---: | --- | --- | ---: | --- | --- |",
    ]
    for l in legs:
        score = l["model"]
        cell = f"{score:.3f}" if score else ""
        tags = "; ".join(l.get("check_tags") or [])
        if book == "Demon" and "Demon, unconfirmed edge" not in tags:
            tags = ("Demon, unconfirmed edge; " + tags).rstrip("; ")
        lines.append(
            f"| {l['sport']} | {l['player']} | {l['side']} | {l['prop']} | {l['line']} | "
            f"{l.get('l10','')} | {l.get('l5','')} | {cell} | {l.get('tip','')} | {tags} |"
        )
    lines.append("")
    return "\n".join(lines)


def run_book(
    *,
    slate: str,
    book: str,
    now: datetime,
    buffer_min: int,
    out_dir: Path,
    check_tags: dict[str, list[str]],
) -> dict:
    ranked = REPO / "outputs" / slate / "ranked"
    if book == "Goblin":
        candidates = CANDIDATE_GOB
    elif book == "Demon":
        candidates = CANDIDATE_DEM
    else:
        candidates = CANDIDATE_STD
    frames = []
    sport_meta: dict[str, dict] = {}
    for sport in candidates:
        if book == "Goblin":
            path = ranked / f"{sport.lower()}_goblin_5of5.csv"
        elif book == "Demon":
            path = ranked / f"{sport.lower()}_demon_5of5.csv"
        else:
            path = ranked / f"{sport.lower()}_ranked_5of5.csv"
        top, meta = load_top3(path, sport, now, buffer_min, check_tags.get(sport, []))
        sport_meta[sport] = meta
        if not top.empty:
            frames.append(top)
    pool = pool_sort(frames)
    out_dir.mkdir(parents=True, exist_ok=True)
    for p in out_dir.glob(f"bestofday_{book.lower()}_*.md"):
        p.unlink(missing_ok=True)
    for p in out_dir.glob(f"bestofday_{book.lower()}_*.json"):
        p.unlink(missing_ok=True)

    tickets = build_sizes(pool)
    files = []
    for size, legs in tickets.items():
        tid = f"bestofday_{book.lower()}_{size}leg"
        md = ticket_md(legs, book=book, size=size, tid=tid)
        (out_dir / f"{tid}.md").write_text(md, encoding="utf-8")
        (out_dir / f"{tid}.json").write_text(
            json.dumps({"ticket_id": tid, "size": size, "legs": legs}, indent=2, default=str),
            encoding="utf-8",
        )
        files.append(tid)

    qualifying = [s for s, m in sport_meta.items() if m.get("qualified")]
    skipped = {s: m.get("skip") for s, m in sport_meta.items() if not m.get("qualified")}
    idx = [
        f"# Best-of-the-day {book}",
        "",
        f"Built {now.isoformat()} · tip buffer {buffer_min}m · **1b labels-not-blockers**",
        f"Qualifying sports (top-3 after tip filter): {', '.join(qualifying) or 'none'}",
        f"Pool n={len(pool)} · tickets: {', '.join(files) or 'none'}",
        "",
        "Sort: L10 rate → L10 hits → L5 hits → within-sport rank (never raw Model across sports).",
        "",
        "## Per-sport qualification",
    ]
    for sp, m in sport_meta.items():
        if m.get("qualified"):
            idx.append(f"- **{sp}**: QUALIFIED · list={m['list_rows']} · after_tip={m['after_tip']} · top3={m['top3']}")
            for p in m.get("players") or []:
                idx.append(f"  - {p}")
        else:
            idx.append(f"- **{sp}**: skipped — {m.get('skip')}")
    idx += ["", "## Skipped summary"]
    for sp, why in skipped.items():
        idx.append(f"- **{sp}**: {why}")
    (out_dir / f"_index_bestofday_{book.lower()}.md").write_text("\n".join(idx) + "\n", encoding="utf-8")
    return {
        "book": book,
        "qualifying": qualifying,
        "sport_meta": sport_meta,
        "pool": int(len(pool)),
        "tickets": files,
        "skipped": skipped,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--tip-buffer-min", type=int, default=30)
    ap.add_argument("--now-et", default="")
    ap.add_argument("--preview", action="store_true")
    args = ap.parse_args()
    slate = args.date
    if args.now_et:
        now = datetime.fromisoformat(args.now_et)
        if now.tzinfo is None:
            now = now.replace(tzinfo=ET)
        now = now.astimezone(ET)
    else:
        now = datetime.now(ET)

    check_tags = _load_check_tags(slate)
    out = REPO / "outputs" / slate / "tickets" / "best_of_day"
    out.mkdir(parents=True, exist_ok=True)
    std = run_book(
        slate=slate,
        book="Standard",
        now=now,
        buffer_min=args.tip_buffer_min,
        out_dir=out,
        check_tags=check_tags,
    )
    gob = run_book(
        slate=slate,
        book="Goblin",
        now=now,
        buffer_min=args.tip_buffer_min,
        out_dir=out,
        check_tags=check_tags,
    )
    dem = run_book(
        slate=slate,
        book="Demon",
        now=now,
        buffer_min=args.tip_buffer_min,
        out_dir=out,
        check_tags=check_tags,
    )

    rep = {
        "built_at_et": now.isoformat(),
        "tip_buffer_min": args.tip_buffer_min,
        "rule_1b": True,
        "rule_1a_demons": True,
        "preview": bool(args.preview),
        "standard": std,
        "goblin": gob,
        "demon": dem,
    }
    reports = REPO / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    (reports / f"best_of_day_report_{slate}.json").write_text(
        json.dumps(rep, indent=2, default=str), encoding="utf-8"
    )
    md = [
        f"# Best-of-the-day report — {slate}",
        "",
        f"Built **{now.isoformat()}** · tip buffer {args.tip_buffer_min}m · 1b",
        "",
        f"## Standard qualifying: {', '.join(std['qualifying']) or 'none'}",
        f"- pool {std['pool']} · tickets {std['tickets']}",
        "",
    ]
    for sp, m in (std.get("sport_meta") or {}).items():
        if m.get("qualified"):
            md.append(f"### {sp} (Standard top-3)")
            for p in m.get("players") or []:
                md.append(f"- {p}")
            md.append("")
        else:
            md.append(f"- **{sp}** skipped: {m.get('skip')}")
    md += [
        "",
        f"## Goblin qualifying: {', '.join(gob['qualifying']) or 'none'}",
        f"- pool {gob['pool']} · tickets {gob['tickets']}",
        "",
        f"## Demon qualifying: {', '.join(dem['qualifying']) or 'none'}",
        f"- pool {dem['pool']} · tickets {dem['tickets']}",
        "",
    ]
    for sp, m in (dem.get("sport_meta") or {}).items():
        if m.get("qualified"):
            md.append(f"### {sp} (Demon top-3)")
            for p in m.get("players") or []:
                md.append(f"- {p}")
            md.append("")
        else:
            md.append(f"- **{sp}** skipped: {m.get('skip')}")
    md += [
        "",
        f"Files: `outputs/{slate}/tickets/best_of_day/`",
        "",
    ]
    path = reports / f"best_of_day_report_{slate}.md"
    path.write_text("\n".join(md), encoding="utf-8")
    print(path.read_text(encoding="utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
