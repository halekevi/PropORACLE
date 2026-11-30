#!/usr/bin/env python3
"""
Fetch NFL or CFB player stat actuals from ESPN box scores for slate grading.

  py -3.14 scripts/fetch_football_actuals.py --league nfl --date 2025-09-07
  py -3.14 scripts/fetch_football_actuals.py --league cfb --date 2025-11-15

CFB defaults to --days-back 1 (day-ahead boards often live under tomorrow while ESPN
lists Saturday night tips on yesterday). NFL defaults to --days-forward 1 so Sunday
Night Football on the UTC next calendar day is included.

ESPN often 403s bare site.api calls; we send a browser Referer and fall back to
site.web.api (same pattern as CFB boxscore engine / fetch_actuals soccer).
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import requests

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.espn.com/",
    "Origin": "https://www.espn.com",
}

LEAGUE_PATH = {
    "nfl": "football/nfl",
    "cfb": "football/college-football",
}

# ESPN stat group label -> (prop_type, stat label in group)
_STAT_ROWS: list[tuple[str, str, str]] = [
    ("passing", "YDS", "passing_yards"),
    ("passing", "TD", "passing_tds"),
    ("passing", "C", "completions"),
    ("passing", "CMP", "completions"),
    ("passing", "INT", "interceptions"),
    ("passing", "LONG", "longest_completion"),  # rare; usually missing on NFL/CFB box
    ("rushing", "YDS", "rushing_yards"),
    ("rushing", "TD", "rushing_tds"),
    ("rushing", "CAR", "rushing_attempts"),
    ("rushing", "LONG", "longest_rush"),
    ("receiving", "YDS", "receiving_yards"),
    ("receiving", "REC", "receptions"),
    ("receiving", "TD", "receiving_tds"),
    ("receiving", "TGTS", "targets"),
    ("receiving", "LONG", "longest_reception"),
    ("defensive", "TOT", "tackles_assists"),
    ("defensive", "SACK", "sacks"),
    ("defensive", "SACKS", "sacks"),
    ("defensive", "INT", "defensive_interceptions"),
    ("kicking", "PTS", "kicking_points"),
    ("kicking", "FG", "fg_made"),
    ("kicking", "XP", "pat_made"),
    ("kicking", "LONG", "longest_fg_made"),
]

# Pass-reception play text: "F.Mendoza pass ... for 23 yards"
_PASS_LONG_RE = re.compile(
    r"([A-Z])\.([A-Za-z][A-Za-z'\-]+).*?\bpass\b.*?for (-?\d+) yards",
    re.IGNORECASE,
)
# Pass attempt attributed to a QB in drive text (completion, incompletion, INT, spike).
_PASS_ATTEMPT_RE = re.compile(
    r"([A-Z])\.([A-Za-z][A-Za-z'\-]+).*?\bpass\b",
    re.IGNORECASE,
)
_PASS_COMPLETE_TYPES = frozenset({"pass reception", "passing touchdown"})
_PASS_INCOMPLETE_TYPES = frozenset(
    {"pass incompletion", "pass interception", "interception return touchdown"}
)

# Categories whose TD count toward anytime / player_touchdowns (not passing TDs).
_SCORING_TD_CATS = frozenset(
    {"rushing", "receiving", "kickreturns", "puntreturns", "defensive", "interceptions"}
)

# PrizePicks NFL fantasy (verify vs app chart). Not nflverse PPR — INT/2PT differ.
# Kickers: ESPN kicking PTS (3×FG + XP) is the fantasy total when they have no skill stats.


def _att_from_stat_map(stat_map: dict) -> float | None:
    """Pass attempts from ESPN 'C/ATT' ("22/31" -> 31) or a bare 'ATT' label."""
    raw = stat_map.get("C/ATT")
    if raw is not None:
        s = str(raw).strip()
        if "/" in s:
            try:
                return float(s.split("/", 1)[1].strip())
            except ValueError:
                return None
    return _num(stat_map.get("ATT"))


def _num(x) -> float | None:
    if x is None:
        return None
    s = str(x).strip()
    if not s or s in ("-", "--"):
        return None
    # FG / XP often arrive as "1/2" (made/att) — take the made half.
    if "/" in s:
        left = s.split("/", 1)[0].strip()
        try:
            return float(left)
        except ValueError:
            pass
    try:
        return float(s)
    except ValueError:
        m = re.search(r"-?\d+(?:\.\d+)?", s)
        return float(m.group(0)) if m else None


def _scoreboard_urls(league_path: str, date_str: str) -> list[str]:
    d = date_str.replace("-", "")
    q = f"{league_path}/scoreboard?dates={d}"
    return [
        f"https://site.api.espn.com/apis/site/v2/sports/{q}",
        f"https://site.web.api.espn.com/apis/site/v2/sports/{q}",
    ]


def _summary_urls(league_path: str, event_id: str) -> list[str]:
    q = f"{league_path}/summary?event={event_id}"
    return [
        f"https://site.web.api.espn.com/apis/site/v2/sports/{q}",
        f"https://site.api.espn.com/apis/site/v2/sports/{q}",
    ]


def _espn_get_json(urls: list[str]) -> dict | None:
    last_err: Exception | str | None = None
    for url in urls:
        try:
            r = requests.get(url, headers=HEADERS, timeout=25)
            if r.status_code == 403:
                last_err = f"403 from {url.split('//', 1)[-1].split('/', 1)[0]}"
                continue
            r.raise_for_status()
            payload = r.json()
            if isinstance(payload, dict):
                return payload
            last_err = "non-dict JSON"
        except Exception as exc:
            last_err = exc
            continue
    print(f"  ERROR ESPN GET: {last_err}")
    return None


def _name_parts(full_name: str) -> list[str]:
    n = re.sub(r"[^A-Za-z0-9 ]", " ", str(full_name or ""))
    n = re.sub(r"\b(jr|sr|ii|iii|iv|v)\b", " ", n, flags=re.IGNORECASE)
    return [p for p in n.split() if p]


def _abbr_key(full_name: str) -> str:
    """Map 'Demond Williams Jr.' -> 'd.williams' for drive-play matching."""
    parts = _name_parts(full_name)
    if len(parts) < 2:
        return ""
    return f"{parts[0][0].lower()}.{parts[-1].lower()}"


def _resolve_passer(
    initial: str, last: str, passers: dict[str, tuple[str, str]]
) -> tuple[str, str] | None:
    """Match drive text F.Last to a box passer; tolerate Jr. suffixes and shared last names."""
    key = f"{initial.lower()}.{last.lower()}"
    hit = passers.get(key)
    if hit:
        return hit
    # Unique last-name fallback when only one box passer matches.
    matches = [
        v
        for k, v in passers.items()
        if k.endswith("." + last.lower()) and k.startswith(initial.lower() + ".")
    ]
    if len(matches) == 1:
        return matches[0]
    return None


def _iter_drive_plays(summary: dict):
    for drive in (summary.get("drives") or {}).get("previous") or []:
        if not isinstance(drive, dict):
            continue
        for play in drive.get("plays") or []:
            if isinstance(play, dict):
                yield play


def _parse_longest_completions(summary: dict, passers: dict[str, tuple[str, str]]) -> list[dict]:
    """ESPN pass box usually has no LONG column — take max completed pass yards from drives.

    Uses box-score passer full names (keyed by F.Last) so board matching stays on display names.
    Skips penalty plays; when play-by-play and box disagree, box still wins for rush/rec LONG.
    """
    if not passers:
        return []
    best: dict[tuple[str, str], float] = {}
    for play in _iter_drive_plays(summary):
        if play.get("isPenalty"):
            continue
        text = str(play.get("text") or "")
        m = _PASS_LONG_RE.search(text)
        if not m:
            continue
        resolved = _resolve_passer(m.group(1), m.group(2), passers)
        if not resolved:
            continue
        try:
            yds = float(m.group(3))
        except ValueError:
            continue
        if yds < 0:
            continue
        best[resolved] = max(best.get(resolved, 0.0), yds)
    return [
        {"player": name, "team": team, "prop_type": "longest_completion", "actual": yds}
        for (name, team), yds in best.items()
    ]


def _parse_completion_streaks(summary: dict, passers: dict[str, tuple[str, str]]) -> list[dict]:
    """Max consecutive pass completions in a game (sacks/scrambles/2PT excluded)."""
    if not passers:
        return []
    streaks: dict[tuple[str, str], list[int]] = {v: [] for v in set(passers.values())}
    for play in _iter_drive_plays(summary):
        if play.get("isPenalty"):
            continue
        ptype = str((play.get("type") or {}).get("text") or "").strip().lower()
        text = str(play.get("text") or "")
        tl = text.lower()
        # Sacks, scrambles, and 2-point tries do not count as pass attempts here.
        if "sack" in ptype or "rush" in ptype:
            continue
        if "two-point" in ptype or "two-point" in tl or "2-pt" in tl or "two point" in tl:
            continue
        if "pass" not in ptype and "pass" not in tl:
            continue
        m = _PASS_ATTEMPT_RE.search(text)
        if not m:
            continue
        resolved = _resolve_passer(m.group(1), m.group(2), passers)
        if not resolved or resolved not in streaks:
            continue
        if ptype in _PASS_COMPLETE_TYPES:
            streaks[resolved].append(1)
        elif ptype in _PASS_INCOMPLETE_TYPES or "incomplete" in tl or "intercept" in tl or "spike" in tl:
            streaks[resolved].append(0)
        elif re.search(r"for -?\d+ yards?", text, re.I):
            streaks[resolved].append(1)
        else:
            streaks[resolved].append(0)
    rows = []
    for (name, team), seq in streaks.items():
        if not seq:
            continue
        best = cur = 0
        for c in seq:
            cur = cur + 1 if c == 1 else 0
            best = max(best, cur)
        rows.append(
            {
                "player": name,
                "team": team,
                "prop_type": "consecutive_pass_completions",
                "actual": float(best),
            }
        )
    return rows


def _pp_fantasy_score(comp: dict[str, float]) -> float:
    return (
        comp.get("passing_yards", 0.0) * 0.04
        + comp.get("passing_tds", 0.0) * 4.0
        + comp.get("interceptions", 0.0) * -1.0
        + comp.get("rushing_yards", 0.0) * 0.1
        + comp.get("rushing_tds", 0.0) * 6.0
        + comp.get("receiving_yards", 0.0) * 0.1
        + comp.get("receiving_tds", 0.0) * 6.0
        + comp.get("receptions", 0.0) * 1.0
        + comp.get("fumbles_lost", 0.0) * -1.0
        + comp.get("two_point_conversions", 0.0) * 2.0
        + comp.get("return_tds", 0.0) * 6.0
        + comp.get("kicking_points", 0.0)
    )


def _parse_two_point_conversions(summary: dict, athletes: dict[str, tuple[str, str]]) -> dict[tuple[str, str], float]:
    """Count 2-point conversions credited to a player from drive text."""
    out: dict[tuple[str, str], float] = {}
    for play in _iter_drive_plays(summary):
        if play.get("isPenalty"):
            continue
        text = str(play.get("text") or "")
        tl = text.lower()
        if "two-point" not in tl and "2-pt" not in tl and "two point" not in tl:
            continue
        if "fails" in tl or "failed" in tl or "no good" in tl:
            continue
        # "D.Watson pass ... for the two-point conversion" / "A.Jeanty rush ... two-point"
        m = re.search(r"([A-Z])\.([A-Za-z][A-Za-z'\-]+)", text)
        if not m:
            continue
        resolved = _resolve_passer(m.group(1), m.group(2), athletes)
        if not resolved:
            continue
        out[resolved] = out.get(resolved, 0.0) + 1.0
    return out


def _parse_box(summary: dict) -> list[dict]:
    rows: list[dict] = []
    # Scoring TDs (rush/rec/return/def) for player_touchdowns / anytime_td.
    # Every athlete who appears in the box gets a TD total (0 if none) so OVER 0.5
    # props grade as MISS instead of NO_ACTUAL when the player played but did not score.
    td_totals: dict[tuple[str, str], float] = {}
    return_tds: dict[tuple[str, str], float] = {}
    seen_athletes: set[tuple[str, str]] = set()
    passers: dict[str, tuple[str, str]] = {}
    all_abbr: dict[str, tuple[str, str]] = {}
    fantasy_comp: dict[tuple[str, str], dict[str, float]] = {}
    has_box_pass_long = False

    def _bump(name: str, team: str, prop: str, val: float) -> None:
        key = (name, team)
        fantasy_comp.setdefault(key, {})
        fantasy_comp[key][prop] = fantasy_comp[key].get(prop, 0.0) + float(val)

    box = summary.get("boxscore") or {}
    for team_block in box.get("players") or []:
        team = str((team_block.get("team") or {}).get("abbreviation") or "").strip().upper()
        if not team:
            continue
        for group in team_block.get("statistics") or []:
            cat = str(group.get("name") or group.get("displayName") or "").strip().lower()
            labels = [str(x).strip().upper() for x in (group.get("labels") or [])]
            for athlete in group.get("athletes") or []:
                ath = athlete.get("athlete") or {}
                name = str(ath.get("displayName") or ath.get("shortName") or "").strip()
                if not name:
                    continue
                seen_athletes.add((name, team))
                ak = _abbr_key(name)
                if ak:
                    all_abbr[ak] = (name, team)
                stats = athlete.get("stats") or []
                stat_map = {labels[i]: stats[i] for i in range(min(len(labels), len(stats)))}

                # Completions may only appear inside C/ATT.
                if "C" not in stat_map and "CMP" not in stat_map and "C/ATT" in stat_map:
                    made = _num(stat_map.get("C/ATT"))
                    if made is not None:
                        rows.append(
                            {
                                "player": name,
                                "team": team,
                                "prop_type": "completions",
                                "actual": made,
                            }
                        )

                # Pass attempts: the right half of C/ATT (or a bare ATT label). Never emitted
                # before, which let the grader's zero-fill invent 0 for every QB.
                if "passing" in cat:
                    att = _att_from_stat_map(stat_map)
                    if att is not None:
                        rows.append(
                            {
                                "player": name,
                                "team": team,
                                "prop_type": "pass_attempts",
                                "actual": att,
                            }
                        )
                    if ak:
                        passers[ak] = (name, team)

                if "fumble" in cat:
                    lost = _num(stat_map.get("LOST"))
                    if lost is not None:
                        rows.append(
                            {
                                "player": name,
                                "team": team,
                                "prop_type": "fumbles_lost",
                                "actual": lost,
                            }
                        )
                        _bump(name, team, "fumbles_lost", lost)

                for gcat, label, prop_type in _STAT_ROWS:
                    if gcat not in cat:
                        continue
                    val = _num(stat_map.get(label.upper()))
                    if val is None:
                        continue
                    # Longest FG is undefined with zero makes — never emit 0.
                    if prop_type == "longest_fg_made":
                        fg_made = _num(stat_map.get("FG"))
                        if fg_made is None or fg_made <= 0:
                            continue
                    if prop_type == "longest_completion":
                        has_box_pass_long = True
                    rows.append(
                        {
                            "player": name,
                            "team": team,
                            "prop_type": prop_type,
                            "actual": val,
                        }
                    )
                    if prop_type in (
                        "passing_yards",
                        "passing_tds",
                        "interceptions",
                        "rushing_yards",
                        "rushing_tds",
                        "receiving_yards",
                        "receiving_tds",
                        "receptions",
                        "kicking_points",
                    ):
                        _bump(name, team, prop_type, val)

                if any(c in cat for c in _SCORING_TD_CATS):
                    td_val = _num(stat_map.get("TD"))
                    if td_val is not None:
                        key = (name, team)
                        td_totals[key] = td_totals.get(key, 0.0) + float(td_val)
                        if any(x in cat for x in ("kickreturn", "puntreturn", "interception")):
                            return_tds[key] = return_tds.get(key, 0.0) + float(td_val)

    for name, team in seen_athletes:
        td = float(td_totals.get((name, team), 0.0))
        rows.append(
            {
                "player": name,
                "team": team,
                "prop_type": "player_touchdowns",
                "actual": td,
            }
        )
        rows.append(
            {
                "player": name,
                "team": team,
                "prop_type": "anytime_td",
                "actual": 1.0 if td >= 1 else 0.0,
            }
        )
        rt = float(return_tds.get((name, team), 0.0))
        if rt:
            _bump(name, team, "return_tds", rt)

    # Prefer box LONG when present; otherwise max completed pass from drive text.
    if not has_box_pass_long:
        rows.extend(_parse_longest_completions(summary, passers))
    rows.extend(_parse_completion_streaks(summary, passers))

    two_pt = _parse_two_point_conversions(summary, all_abbr)
    for key, n in two_pt.items():
        _bump(key[0], key[1], "two_point_conversions", n)

    for (name, team), comp in fantasy_comp.items():
        fs = round(_pp_fantasy_score(comp), 2)
        # Emit for anyone with skill/kicker components so board fantasy_score can grade.
        if any(comp.get(k) for k in comp):
            rows.append(
                {"player": name, "team": team, "prop_type": "fantasy_score", "actual": fs}
            )
    return rows


def _date_window(date_str: str, days_back: int, days_forward: int) -> list[str]:
    """ESPN scoreboard dates to pull. CFB late tips often sit on day-1; SNF can land on UTC day+1."""
    base = date.fromisoformat(date_str)
    back = max(0, int(days_back))
    fwd = max(0, int(days_forward))
    return [(base + timedelta(days=off)).strftime("%Y-%m-%d") for off in range(-back, fwd + 1)]


def fetch_football_actuals(
    league: str,
    date_str: str,
    *,
    days_back: int = 0,
    days_forward: int = 0,
) -> pd.DataFrame:
    league = league.lower().strip()
    if league not in LEAGUE_PATH:
        raise ValueError(f"Unknown league: {league}")
    path = LEAGUE_PATH[league]
    dates = _date_window(date_str, days_back, days_forward)
    print(f"\n=== {league.upper()} actuals for {date_str} (ESPN dates: {', '.join(dates)}) ===\n")
    all_rows: list[dict] = []
    seen_events: set[str] = set()
    for d in dates:
        urls = _scoreboard_urls(path, d)
        print(f"  Scoreboard {d}: {urls[0]}")
        payload = _espn_get_json(urls)
        if not payload:
            continue
        events = payload.get("events") or []
        print(f"  Events on {d}: {len(events)}")
        for event in events:
            eid = str(event.get("id") or "")
            if not eid or eid in seen_events:
                continue
            state = ((event.get("status") or {}).get("type") or {}).get("state", "")
            completed = ((event.get("status") or {}).get("type") or {}).get("completed", False)
            if state != "post" and not completed:
                print(f"  Skip {event.get('shortName', '')} — not final")
                continue
            seen_events.add(eid)
            print(f"  Grading: {event.get('shortName', eid)}")
            summary = _espn_get_json(_summary_urls(path, eid))
            if not summary:
                print("    ERROR: summary fetch failed")
                continue
            parsed = _parse_box(summary)
            print(f"    -> {len(parsed)} stat rows")
            all_rows.extend(parsed)
            time.sleep(0.2)

    if not all_rows:
        return pd.DataFrame(columns=["player", "team", "prop_type", "actual"])
    df = pd.DataFrame(all_rows)
    df["actual"] = pd.to_numeric(df["actual"], errors="coerce")
    return df.dropna(subset=["actual"]).drop_duplicates(
        subset=["player", "team", "prop_type"], keep="last"
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", required=True, choices=["nfl", "cfb"])
    ap.add_argument("--date", default="", help="YYYY-MM-DD (default: yesterday)")
    ap.add_argument(
        "--days-back",
        type=int,
        default=None,
        help="Also pull ESPN scoreboards for N prior days (default: cfb=1, nfl=0)",
    )
    ap.add_argument(
        "--days-forward",
        type=int,
        default=None,
        help="Also pull ESPN scoreboards for N later days (default: nfl=1 for SNF UTC, cfb=0)",
    )
    ap.add_argument("--output", default="")
    args = ap.parse_args()

    if not args.date:
        args.date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
    if args.days_back is None:
        args.days_back = 1 if args.league == "cfb" else 0
    if args.days_forward is None:
        args.days_forward = 1 if args.league == "nfl" else 0
    if not args.output:
        args.output = str(_REPO / "outputs" / args.date / f"actuals_{args.league}_{args.date}.csv")

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    df = fetch_football_actuals(
        args.league, args.date, days_back=args.days_back, days_forward=args.days_forward
    )
    if df.empty:
        pd.DataFrame(columns=["player", "team", "prop_type", "actual"]).to_csv(out, index=False)
        print(f"\nNo actuals yet — wrote empty stub -> {out}")
        return
    df.to_csv(out, index=False)
    print(f"\nSaved -> {out}  ({len(df)} rows)")
    print(f"Prop types: {sorted(df['prop_type'].unique().tolist())}")


if __name__ == "__main__":
    main()
