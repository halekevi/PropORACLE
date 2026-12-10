"""Roll up line_history on a COPY only; compare NBA first/last/move.

Keeps every snapshot for the last --keep-days (default 21). Older dates collapse
via window functions to first/last/high/low per player+prop+pick+date.

Never touches data/line_history.db.

  py -3.14 scripts/rollup_line_history_copy.py --keep-days 21
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
_ET = ZoneInfo("America/New_York")
SRC = _REPO / "data" / "line_history.db"
COPY = _REPO / "data" / "cache" / "line_history_rollup_copy.db"


def _nba_first_last(db: Path) -> pd.DataFrame:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    df = pd.read_sql(
        """
        WITH ordered AS (
          SELECT projection_id, player, prop_type, game_date, line, fetched_at,
                 ROW_NUMBER() OVER (PARTITION BY projection_id ORDER BY fetched_at) AS rn_asc,
                 ROW_NUMBER() OVER (PARTITION BY projection_id ORDER BY fetched_at DESC) AS rn_desc
          FROM line_history
          WHERE sport='NBA'
            AND projection_id IS NOT NULL AND TRIM(projection_id) != ''
            AND projection_id NOT LIKE 'rollup:%'
        )
        SELECT
          projection_id,
          MAX(player) AS player,
          MAX(prop_type) AS prop_type,
          MAX(substr(game_date,1,10)) AS game_date,
          MAX(CASE WHEN rn_asc=1 THEN line END) AS first_line,
          MAX(CASE WHEN rn_desc=1 THEN line END) AS last_line,
          MAX(line) AS high_line,
          MIN(line) AS low_line,
          COUNT(*) AS n_fetches
        FROM ordered
        GROUP BY projection_id
        """,
        con,
    )
    con.close()
    if df.empty:
        return df
    df["line_move"] = pd.to_numeric(df["last_line"], errors="coerce") - pd.to_numeric(
        df["first_line"], errors="coerce"
    )
    return df


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--keep-days", type=int, default=21)
    args = ap.parse_args()
    if not SRC.is_file():
        raise SystemExit(f"missing {SRC}")

    COPY.parent.mkdir(parents=True, exist_ok=True)
    if COPY.exists():
        COPY.unlink()
    print(f"Copying {SRC.name} ({SRC.stat().st_size/(1024**3):.2f} GB) ...")
    shutil.copy2(SRC, COPY)
    before_bytes = COPY.stat().st_size
    keep_from = (date.today() - timedelta(days=int(args.keep_days))).isoformat()
    print(f"keep_from={keep_from}")

    before_nba = _nba_first_last(SRC)

    con = sqlite3.connect(str(COPY))
    cur = con.cursor()
    n_before = cur.execute("SELECT COUNT(*) FROM line_history").fetchone()[0]
    print(f"rows before={n_before:,}; building rollup ...")

    cur.execute("DROP TABLE IF EXISTS line_history_rollup")
    cur.execute(
        """
        CREATE TABLE line_history_rollup AS
        WITH ordered AS (
          SELECT
            sport, player, prop_type, pick_type, game_date, line, fetched_at, projection_id,
            ROW_NUMBER() OVER (
              PARTITION BY sport, player, prop_type, pick_type, game_date
              ORDER BY fetched_at
            ) AS rn_asc,
            ROW_NUMBER() OVER (
              PARTITION BY sport, player, prop_type, pick_type, game_date
              ORDER BY fetched_at DESC
            ) AS rn_desc
          FROM line_history
          WHERE substr(COALESCE(game_date,''),1,10) < ?
            AND game_date IS NOT NULL AND TRIM(game_date) != ''
        )
        SELECT
          sport, player, prop_type, pick_type, game_date,
          MAX(CASE WHEN rn_asc=1 THEN line END) AS first_line,
          MAX(CASE WHEN rn_desc=1 THEN line END) AS last_line,
          MAX(line) AS high_line,
          MIN(line) AS low_line,
          COUNT(*) AS n_fetches,
          MIN(fetched_at) AS first_fetched_at,
          MAX(fetched_at) AS last_fetched_at
        FROM ordered
        GROUP BY sport, player, prop_type, pick_type, game_date
        """,
        (keep_from,),
    )
    n_rollup = cur.execute("SELECT COUNT(*) FROM line_history_rollup").fetchone()[0]
    print(f"rollup groups={n_rollup:,}; deleting old detail ...")
    cur.execute(
        "DELETE FROM line_history WHERE substr(COALESCE(game_date,''),1,10) < ? "
        "AND game_date IS NOT NULL AND TRIM(game_date) != ''",
        (keep_from,),
    )
    print("re-inserting first/last synthetic snapshots ...")
    cur.execute(
        """
        INSERT INTO line_history (
          sport, player, prop_type, pick_type, line, game_date, fetched_at, projection_id
        )
        SELECT sport, player, prop_type, pick_type, first_line, game_date, first_fetched_at,
               'rollup:first'
        FROM line_history_rollup WHERE first_line IS NOT NULL
        """
    )
    cur.execute(
        """
        INSERT INTO line_history (
          sport, player, prop_type, pick_type, line, game_date, fetched_at, projection_id
        )
        SELECT sport, player, prop_type, pick_type, last_line, game_date, last_fetched_at,
               'rollup:last'
        FROM line_history_rollup
        WHERE last_line IS NOT NULL
          AND (
            last_fetched_at IS NULL OR first_fetched_at IS NULL
            OR last_fetched_at != first_fetched_at
            OR last_line != first_line
          )
        """
    )
    n_after = cur.execute("SELECT COUNT(*) FROM line_history").fetchone()[0]
    con.commit()
    print("VACUUM ...")
    con.execute("VACUUM")
    con.close()
    after_bytes = COPY.stat().st_size

    # NBA before/after on rollup table (player|prop|date), since projection_ids collapse.
    con = sqlite3.connect(f"file:{COPY.as_posix()}?mode=ro", uri=True)
    roll = pd.read_sql(
        """
        SELECT player, prop_type, game_date, first_line, last_line, high_line, low_line
        FROM line_history_rollup WHERE sport='NBA'
        """,
        con,
    )
    con.close()
    roll["line_move"] = pd.to_numeric(roll["last_line"], errors="coerce") - pd.to_numeric(
        roll["first_line"], errors="coerce"
    )
    roll["k"] = (
        roll["player"].astype(str)
        + "|"
        + roll["prop_type"].astype(str)
        + "|"
        + roll["game_date"].astype(str).str[:10]
    )

    # Rebuild before keys from live first/last by player|prop|date (not projection),
    # for rows whose game_date is older than keep_from.
    con = sqlite3.connect(f"file:{SRC.as_posix()}?mode=ro", uri=True)
    before_key = pd.read_sql(
        """
        WITH ordered AS (
          SELECT player, prop_type, game_date, line, fetched_at,
                 ROW_NUMBER() OVER (
                   PARTITION BY player, prop_type, game_date ORDER BY fetched_at
                 ) AS rn_asc,
                 ROW_NUMBER() OVER (
                   PARTITION BY player, prop_type, game_date ORDER BY fetched_at DESC
                 ) AS rn_desc
          FROM line_history
          WHERE sport='NBA'
            AND substr(COALESCE(game_date,''),1,10) < ?
        )
        SELECT
          player, prop_type, game_date,
          MAX(CASE WHEN rn_asc=1 THEN line END) AS first_line,
          MAX(CASE WHEN rn_desc=1 THEN line END) AS last_line
        FROM ordered
        GROUP BY player, prop_type, game_date
        """,
        con,
        params=(keep_from,),
    )
    con.close()
    before_key["line_move"] = pd.to_numeric(before_key["last_line"], errors="coerce") - pd.to_numeric(
        before_key["first_line"], errors="coerce"
    )
    before_key["k"] = (
        before_key["player"].astype(str)
        + "|"
        + before_key["prop_type"].astype(str)
        + "|"
        + before_key["game_date"].astype(str).str[:10]
    )
    m = before_key.merge(roll, on="k", how="inner", suffixes=("_before", "_roll"))

    def _pct(a: str, b: str, atol: float = 0.01):
        aa = pd.to_numeric(m[a], errors="coerce")
        bb = pd.to_numeric(m[b], errors="coerce")
        filled = aa.notna() & bb.notna()
        if not filled.any():
            return None, 0
        return round(100.0 * float(np.isclose(aa[filled], bb[filled], atol=atol).mean()), 2), int(
            filled.sum()
        )

    # merge suffixes: before_key cols keep names; roll cols become *_roll when overlapping
    first_pct, first_n = _pct("first_line_before", "first_line_roll")
    last_pct, last_n = _pct("last_line_before", "last_line_roll")
    move_col = "line_move_roll" if "line_move_roll" in m.columns else "line_move"
    if "line_move_before" not in m.columns and "line_move" in m.columns:
        # only one side named line_move
        m = m.rename(columns={"line_move": "line_move_before"})
        move_col = "line_move_roll" if "line_move_roll" in m.columns else "line_move"
    move_pct, move_n = _pct("line_move_before", move_col)

    report = {
        "keep_from": keep_from,
        "keep_days": int(args.keep_days),
        "copy_gb_before": round(before_bytes / (1024**3), 2),
        "copy_gb_after": round(after_bytes / (1024**3), 2),
        "size_drop_gb": round((before_bytes - after_bytes) / (1024**3), 2),
        "line_history_rows_before": n_before,
        "line_history_rows_after": n_after,
        "rollup_rows": n_rollup,
        "live_db_untouched": str(SRC),
        "copy_db": str(COPY),
        "nba_before_after_match_pct": {
            "first_line": first_pct,
            "last_line": last_pct,
            "line_move": move_pct,
            "n_first": first_n,
            "n_last": last_n,
            "n_move": move_n,
        },
        "built_at": datetime.now(_ET).isoformat(timespec="seconds"),
    }
    out = _REPO / "data" / "reports" / "line_history_rollup_copy_report.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"WROTE {COPY}")
    print(f"WROTE {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
