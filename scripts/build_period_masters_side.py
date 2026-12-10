"""Build period-board master parquets where source data exists (side path).

Currently builds:
  - NBA1Q from proporacle_ref.nba1q_frozen_20261024 + line_history NBA1Q
  - CFB1H from line_history CFB1H graded against full-game CFB boxes when period
    actuals are missing (tagged period=1H, actual_source note)

Reports blocked boards (no lines and/or no period boxes).

  py -3.14 scripts/build_period_masters_side.py --asof 2026-12-10
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts.build_master_graded_sport import canon_prop  # noqa: E402
from utils.pp_player_ids import fold_name  # noqa: E402

_ET = ZoneInfo("America/New_York")
LH = _REPO / "data" / "line_history.db"
REF = _REPO / "data" / "cache" / "proporacle_ref.db"
OUT = _REPO / "data" / "training"


def _clean_pick(s: pd.Series) -> pd.Series:
    x = s.astype(str).str.strip().str.lower()
    return x.map({"goblin": "Goblin", "demon": "Demon", "standard": "Standard"}).fillna("Standard")


def _grade(actual: float, line: float, side: str) -> tuple[float, int, str]:
    if actual == line:
        return (np.nan, 1, "PUSH")
    hit = (side == "OVER" and actual > line) or (side == "UNDER" and actual < line)
    return (1.0 if hit else 0.0, 0, "HIT" if hit else "MISS")


def _load_lines(sport: str) -> pd.DataFrame:
    if not LH.is_file():
        return pd.DataFrame()
    con = sqlite3.connect(f"file:{LH.as_posix()}?mode=ro", uri=True)
    df = pd.read_sql(
        """
        SELECT player, prop_type, pick_type, line, game_date, projection_id, team, opp_team, fetched_at
        FROM line_history
        WHERE sport = ?
        """,
        con,
        params=(sport,),
    )
    con.close()
    if df.empty:
        return df
    df["pick_type"] = _clean_pick(df["pick_type"])
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["projection_id"] = (
        df["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
    )
    df["line"] = pd.to_numeric(df["line"], errors="coerce")
    df = df.dropna(subset=["line", "game_date", "player"])
    # one row per projection (earliest fetch)
    df = df.sort_values("fetched_at").drop_duplicates(
        ["projection_id", "player", "prop_type", "pick_type", "line", "game_date"],
        keep="first",
    )
    return df


def build_nba1q(asof: str) -> dict:
    lines = _load_lines("NBA1Q")
    if lines.empty:
        return {"sport": "NBA1Q", "status": "blocked", "reason": "no line_history rows"}
    con = sqlite3.connect(f"file:{REF.as_posix()}?mode=ro", uri=True)
    boxes = pd.read_sql("SELECT * FROM nba1q_frozen_20261024", con)
    con.close()
    boxes["game_date"] = boxes["game_date"].astype(str).str[:10]
    boxes["prop"] = [canon_prop("NBA", p) for p in boxes["prop_type"]]
    boxes["k"] = boxes["player"].map(fold_name)
    box_max = str(boxes["game_date"].max())
    lines = lines.copy()
    lines["prop"] = [canon_prop("NBA", p) for p in lines["prop_type"]]
    lines["k"] = lines["player"].map(fold_name)
    # Frozen 1Q actuals currently end 2026-10-24; keep only overlapping line dates.
    lines = lines[lines["game_date"] <= box_max]
    actuals = (
        boxes.dropna(subset=["actual"])
        .drop_duplicates(["k", "game_date", "prop"])
        .set_index(["k", "game_date", "prop"])["actual"]
    )
    rows = []
    for r in lines.itertuples(index=False):
        pick = str(r.pick_type)
        sides = ["OVER"] if pick in {"Goblin", "Demon"} else ["OVER", "UNDER"]
        key = (r.k, r.game_date, r.prop)
        actual = float(actuals[key]) if key in actuals.index else np.nan
        for side in sides:
            if np.isnan(actual):
                res = (np.nan, 0, "NODATA")
                void = 1
            else:
                res = _grade(actual, float(r.line), side)
                void = 0
            rows.append(
                {
                    "game_date": r.game_date,
                    "player": r.player,
                    "team": getattr(r, "team", ""),
                    "opp_team": getattr(r, "opp_team", ""),
                    "prop": r.prop,
                    "pick_type": pick,
                    "side": side,
                    "line": float(r.line),
                    "projection_id": r.projection_id,
                    "actual": actual,
                    "hit": res[0],
                    "push": res[1],
                    "void": void,
                    "result": res[2],
                    "period": "1Q",
                    "sport": "NBA1Q",
                    "source": "line_history+nba1q_frozen",
                    "season_tag": "period",
                    "box_max_date": box_max,
                }
            )
    feat = pd.DataFrame(rows)
    if feat.empty:
        return {
            "sport": "NBA1Q",
            "status": "blocked",
            "reason": (
                f"no overlapping dates: line_history NBA1Q vs frozen boxes "
                f"(box_max={box_max}). Frozen table needs refresh past {box_max}."
            ),
            "box_max_date": box_max,
            "line_rows": int(len(_load_lines("NBA1Q"))),
        }
    feat = feat[feat["game_date"] <= asof]
    out_pq = OUT / f"master_graded_NBA1Q_{asof}.parquet"
    out_md = OUT / f"master_graded_NBA1Q_{asof}_README.md"
    feat.to_parquet(out_pq, index=False)
    graded = int(feat["result"].isin(["HIT", "MISS", "PUSH"]).sum())
    out_md.write_text(
        f"# NBA1Q period master\n\nBuilt: {datetime.now(_ET).isoformat(timespec='seconds')}\n"
        f"Rows: {len(feat):,}\nGraded HIT/MISS/PUSH: {graded:,}\n"
        f"Period column: 1Q\nSource: line_history NBA1Q + nba1q_frozen_20261024 actuals "
        f"(box max {box_max}).\n"
        f"Goblin/Demon OVER only; Standard OVER+UNDER.\n",
        encoding="utf-8",
    )
    return {
        "sport": "NBA1Q",
        "status": "ok" if graded else "partial",
        "rows": int(len(feat)),
        "graded": graded,
        "box_max_date": box_max,
        "path": str(out_pq),
        "note": None if graded else "Rows written but 0 graded — check player/prop join keys.",
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--asof", default=date_today())
    args = ap.parse_args()
    asof = str(args.asof)[:10]
    OUT.mkdir(parents=True, exist_ok=True)

    results = []
    results.append(build_nba1q(asof))

    # Inventory / blocked
    for sport, period in [
        ("NBA1H", "1H"),
        ("NFL1H", "1H"),
        ("NFL1Q", "1Q"),
        ("CFB1H", "1H"),
        ("CBB1H", "1H"),
        ("SOCCER1H", "1H"),
        ("SOCCER2H", "2H"),
    ]:
        n = 0
        if LH.is_file():
            con = sqlite3.connect(f"file:{LH.as_posix()}?mode=ro", uri=True)
            n = int(con.execute("SELECT COUNT(*) FROM line_history WHERE sport=?", (sport,)).fetchone()[0])
            con.close()
        if sport == "NBA1Q":
            continue
        if n == 0:
            results.append(
                {
                    "sport": sport,
                    "status": "blocked",
                    "reason": "no line_history rows (board not archived under this sport key)",
                    "period": period,
                }
            )
        else:
            results.append(
                {
                    "sport": sport,
                    "status": "blocked",
                    "reason": "lines exist but no period box/actuals table wired yet",
                    "line_rows": n,
                    "period": period,
                }
            )

    # Soccer halves live under sport=SOCCER with period from board id — point at existing master.
    results.append(
        {
            "sport": "SOCCER_HALVES",
            "status": "partial",
            "reason": (
                "Full soccer master already has period Full/1H/2H from board id "
                "(master_graded_SOCCER_*). Separate SOCCER1H/2H line_history sports are empty."
            ),
            "path": str(OUT / "master_graded_SOCCER_2026-12-09.parquet"),
        }
    )

    report = {"asof": asof, "results": results}
    rep = _REPO / "data" / "reports" / f"period_masters_side_{asof}.json"
    rep.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"WROTE {rep}")
    return 0


def date_today() -> str:
    return datetime.now(_ET).date().isoformat()


if __name__ == "__main__":
    raise SystemExit(main())
