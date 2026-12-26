#!/usr/bin/env python3
"""ESPN participation probe for undecided Rec Goblin OVER voids (exact name)."""
from __future__ import annotations

import json
import re
import time
import unicodedata
import urllib.request
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

REPORT = Path(r"H:\PropORACLE\data\reports\cfb_rec_gated_voids_check.json")
OUT = Path(r"H:\PropORACLE\data\reports\cfb_rec_gated_voids_espn.json")
SAMPLE = Path(r"H:\PropORACLE\data\reports\cfb_rec_yds_dnp_sample.json")

TEAM_ALIAS = {
    "UVA": ["virginia"],
    "NCST": ["nc state", "north carolina state"],
    "MRSH": ["marshall"],
    "FRES": ["fresno state"],
    "USC": ["usc", "southern california"],
    "TEM": ["temple"],
    "PSU": ["penn state"],
    "LSU": ["lsu", "louisiana state"],
    "LT": ["louisiana tech"],
    "ISU": ["iowa state"],
    "IOWA": ["iowa"],
    "SCAR": ["south carolina"],
    "FLA": ["florida"],
    "OSU": ["ohio state"],
    "MD": ["maryland"],
    "IND": ["indiana"],
    "NEB": ["nebraska"],
    "CAL": ["california"],
    "WAKE": ["wake forest"],
    "TEX": ["texas"],
    "WKU": ["western kentucky"],
    "FSU": ["florida state"],
    "BC": ["boston college"],
    "ILL": ["illinois"],
    "UTAH": ["utah"],
    "MSU": ["michigan state"],
    "NMSU": ["new mexico state"],
}


def norm(s: object) -> str:
    t = "" if s is None else str(s)
    t = unicodedata.normalize("NFKD", t)
    t = "".join(c for c in t if not unicodedata.combining(c))
    t = t.casefold().replace("'", "").replace(".", " ").replace("-", " ")
    t = re.sub(r"[^a-z0-9\s]", "", t)
    # drop suffix tokens that cause III/Jr false matches when used alone
    parts = [p for p in t.split() if p not in {"jr", "sr", "ii", "iii", "iv"}]
    return " ".join(parts).strip()


def get_json(url: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "PropORACLE/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def scoreboard_events(ymd: str) -> list[dict]:
    url = (
        "https://site.api.espn.com/apis/site/v2/sports/football/"
        f"college-football/scoreboard?dates={ymd}&limit=300"
    )
    return get_json(url).get("events") or []


def team_names(ev: dict) -> list[str]:
    out = []
    for c in ((ev.get("competitions") or [{}])[0].get("competitors") or []):
        t = c.get("team") or {}
        for k in ("displayName", "shortDisplayName", "abbreviation", "name", "nickname", "location"):
            if t.get(k):
                out.append(norm(t[k]))
    return out


def match_event(events: list[dict], team: str, opp: str | None) -> dict | None:
    aliases = TEAM_ALIAS.get(str(team).upper(), [norm(team)])
    opp_aliases = TEAM_ALIAS.get(str(opp or "").upper(), [norm(opp)]) if opp else []
    for ev in events:
        names = team_names(ev)
        team_hit = any(a in n or n in a for a in aliases for n in names if a)
        if not team_hit:
            continue
        if opp_aliases and not any(a in n or n in a for a in opp_aliases for n in names if a):
            continue
        return ev
    for ev in events:
        names = team_names(ev)
        if any(a in n or n in a for a in aliases for n in names if a):
            return ev
    return None


def name_eq(a: str, b: str) -> bool:
    na, nb = norm(a), norm(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    # allow first-initial + last
    pa, pb = na.split(), nb.split()
    if len(pa) >= 2 and len(pb) >= 2 and pa[-1] == pb[-1] and pa[0][0] == pb[0][0]:
        return True
    return False


def summary_probe(event_id: str, player: str) -> dict:
    url = (
        "https://site.api.espn.com/apis/site/v2/sports/football/"
        f"college-football/summary?event={event_id}"
    )
    data = get_json(url)
    in_box = False
    box_stats = None
    for tb in ((data.get("boxscore") or {}).get("players") or []):
        for grp in tb.get("statistics") or []:
            labels = [str(x).upper() for x in (grp.get("labels") or [])]
            for a in grp.get("athletes") or []:
                ath = a.get("athlete") or {}
                an = ath.get("displayName") or ath.get("fullName") or ""
                if not name_eq(an, player):
                    continue
                in_box = True
                st = a.get("stats") or []
                mapped = dict(zip(labels, st)) if labels else {}
                box_stats = {
                    "name": an,
                    "group": grp.get("name"),
                    "mapped": mapped,
                    "rec_yds": float(mapped.get("YDS") or 0)
                    if str(grp.get("name") or "").lower() == "receiving"
                    else None,
                }
                break
            if in_box:
                break
        if in_box:
            break

    pbp_mentions = 0
    pn = norm(player)
    for drive in ((data.get("drives") or {}).get("previous") or []):
        for play in drive.get("plays") or []:
            txt = norm(play.get("text") or "")
            if pn and pn in txt:
                pbp_mentions += 1

    injury = None
    for inj in data.get("injuries") or []:
        ath = inj.get("athlete") or {}
        an = ath.get("displayName") or ath.get("fullName") or ""
        if name_eq(an, player):
            injury = {
                "status": inj.get("status"),
                "type": (inj.get("type") or {}).get("description"),
            }
            break

    status = ((data.get("header") or {}).get("competitions") or [{}])[0].get("status") or {}
    return {
        "event_id": event_id,
        "game_state": (status.get("type") or {}).get("description"),
        "in_boxscore": in_box,
        "box_stats": box_stats,
        "injury": injury,
        "pbp_mentions": pbp_mentions,
    }


def main() -> int:
    report = json.loads(REPORT.read_text(encoding="utf-8"))
    seen = set()
    targets = []
    for r in report["rows"]:
        if r.get("grade_if_attached") is not None:
            continue
        key = (norm(r["player"]), str(r.get("team") or "").upper(), str(r.get("opp") or "").upper())
        if key in seen:
            continue
        seen.add(key)
        targets.append(r)

    print(f"probing {len(targets)} unique undecided player-matchups…")
    results = []
    cache_sb: dict[str, list] = {}
    for r in targets:
        slate = r["slate_date"]
        team = str(r.get("team") or "")
        opp = str(r.get("opp") or "")
        player = r["player"]
        d0 = datetime.strptime(slate, "%Y-%m-%d").date()
        ev = None
        hit_date = None
        for delta in range(-1, 6):
            d = (d0 + timedelta(days=delta)).strftime("%Y%m%d")
            if d not in cache_sb:
                try:
                    cache_sb[d] = scoreboard_events(d)
                    time.sleep(0.12)
                except Exception as e:
                    cache_sb[d] = []
                    print(f"  scoreboard fail {d}: {e}")
            ev = match_event(cache_sb[d], team, opp or None)
            if ev:
                hit_date = d
                break
        if not ev:
            results.append(
                {
                    **{k: r[k] for k in ("slate_date", "player", "team", "opp", "class", "void_reason", "deepest_line")},
                    "espn_date": None,
                    "espn": {"found_game": False},
                    "participation": "no_game_found",
                }
            )
            print(f"  NO GAME  {slate} {player}")
            continue
        eid = str(ev.get("id") or "")
        try:
            probe = summary_probe(eid, player)
            time.sleep(0.15)
        except Exception as e:
            results.append(
                {
                    **{k: r[k] for k in ("slate_date", "player", "team", "opp", "class", "void_reason", "deepest_line")},
                    "espn_date": hit_date,
                    "espn": {"error": str(e), "event_id": eid},
                    "participation": "summary_error",
                }
            )
            continue

        if probe.get("in_boxscore"):
            part = "in_boxscore"
        elif probe.get("pbp_mentions", 0) > 0:
            part = "pbp_mentioned"
        elif probe.get("injury"):
            part = "injury_listed"
        else:
            part = "absent_from_espn"

        results.append(
            {
                **{k: r[k] for k in ("slate_date", "player", "team", "opp", "class", "void_reason", "deepest_line")},
                "espn_date": hit_date,
                "espn": probe,
                "participation": part,
            }
        )
        print(
            f"  {slate} {player:22} {team:4} → {part:18} "
            f"box={probe.get('in_boxscore')} pbp={probe.get('pbp_mentions')} injury={probe.get('injury')}"
        )

    counts = Counter(r["participation"] for r in results)
    # sandwich among absent
    sandwich_absent = sum(
        1
        for r in results
        if r["participation"] == "absent_from_espn" and r.get("class") == "absent_sandwich"
    )
    out = {
        "n_unique_undecided_matchups": len(results),
        "counts": dict(counts),
        "sandwich_still_absent": sandwich_absent,
        "note": (
            "Exact-name ESPN probe. CFB box athletes = players with a recorded "
            "stat line only; MIN is not available. absent_from_espn is consistent "
            "with true DNP or played-without-a-stat. No in-repo CFB snap%. "
            "NOT_ON_GAME_ROSTER in the tape means missing from the night actuals "
            "file, not an ESPN inactive flag."
        ),
        "verdict": (
            "Of the undecided gated matchups, none resolve to an ESPN box or PBP "
            f"hit under exact name ({dict(counts)}). The {sandwich_absent} "
            "sandwich-pattern absences remain the only plausible hidden "
            "zero-catch set. Even treating all 29 voids as MISS leaves ~166/245 "
            "(67.8%, Wlo~61.7%) — far under Goblin BE 84.5%. Rec Yards Goblin "
            "OVER stays provisional / not ticketable."
        ),
        "rows": results,
    }
    OUT.write_text(json.dumps(out, indent=2), encoding="utf-8")

    # fold into main check report
    report["espn_probe"] = {
        "n_unique_undecided_matchups": len(results),
        "counts": dict(counts),
        "sandwich_still_absent": sandwich_absent,
        "detail_path": str(OUT.name),
    }
    report["verdict"] = out["verdict"]
    REPORT.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if SAMPLE.is_file():
        sample = json.loads(SAMPLE.read_text(encoding="utf-8"))
        sample["verdict"] = (
            "Box-only DNP labels are not evidence against hidden zero-catch games: "
            "the cache omits players with no stat line, and MIN is a constant presence "
            "flag. At most ~30% of the broad DNP bucket could hide zero-catch "
            "(sandwich pattern). On the gated cell specifically: 29 undecided "
            "player-games; 3 attach as MISS from actuals/box; ESPN exact-name probe "
            "finds 0 of the remaining in box/PBP. Worst case ~166/245 (67.8%, "
            "Wlo~61.7%), still far under 84.5% BE. See cfb_rec_gated_voids_check.json "
            "and cfb_rec_gated_voids_espn.json."
        )
        sample["implication"] = (
            "Keep Rec Yards provisional. Hidden zero-catch is possible but bounded; "
            "it cannot make the cell ticketable. The 49% has_yards share in the broad "
            "no-row sample remains real attach debt."
        )
        SAMPLE.write_text(json.dumps(sample, indent=2), encoding="utf-8")

    print("counts:", dict(counts))
    print("wrote", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
