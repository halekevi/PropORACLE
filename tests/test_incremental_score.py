from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from utils.incremental_score import (
    merge_reuse,
    overlay_injuries,
    plan_reuse,
    row_key,
    split_dirty,
    write_snapshot,
)


def _board(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


def test_row_key_normalizes_line_and_case():
    a = row_key({"player": "A.J. Green", "prop_type": "Points", "line": "20.50", "pick_type": "Goblin"})
    b = row_key({"Player": "a.j. green", "Prop": "points", "Line": 20.5, "Pick Type": "goblin"})
    assert a == b


def test_plan_reuses_unchanged_rows_and_marks_moved_line(tmp_path: Path):
    prev = _board(
        [
            {"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin"},
            {"player": "Bea", "prop_type": "Rebounds", "line": 4.5, "pick_type": "Standard"},
            {"player": "Dee", "prop_type": "Assists", "line": 6.5, "pick_type": "Goblin"},
            {"player": "Eve", "prop_type": "Points", "line": 12.5, "pick_type": "Standard"},
        ]
    )
    cur = _board(
        [
            {"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin"},
            {"player": "Bea", "prop_type": "Rebounds", "line": 5.5, "pick_type": "Standard"},
            {"player": "Cyd", "prop_type": "Assists", "line": 3.5, "pick_type": "Goblin"},
            {"player": "Dee", "prop_type": "Assists", "line": 6.5, "pick_type": "Goblin"},
            {"player": "Eve", "prop_type": "Points", "line": 12.5, "pick_type": "Standard"},
        ]
    )
    step1 = tmp_path / "step1.csv"
    snap1 = tmp_path / "snap_step1.csv"
    scored = tmp_path / "step6e.csv"
    cur.to_csv(step1, index=False)
    prev.to_csv(snap1, index=False)
    prev.to_csv(scored, index=False)
    plan = plan_reuse(step1, snap1, scored, box_fp="2026-12-31|10")
    assert plan["action"] == "reuse"
    assert plan["dirty"] == 2
    assert plan["clean"] == 3
    assert plan["removed"] == 1


def test_plan_full_when_box_db_changes(tmp_path: Path):
    rows = [{"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin"}]
    step1 = tmp_path / "step1.csv"
    snap1 = tmp_path / "snap.csv"
    scored = tmp_path / "scored.csv"
    meta = tmp_path / "meta.json"
    _board(rows).to_csv(step1, index=False)
    _board(rows).to_csv(snap1, index=False)
    _board(rows).to_csv(scored, index=False)
    meta.write_text(json.dumps({"box_fp": "2026-12-30|9"}), encoding="utf-8")
    plan = plan_reuse(step1, snap1, scored, box_fp="2026-12-31|10", snapshot_meta=meta)
    assert plan["action"] == "full"
    assert plan["reason"] == "box_db_changed"


def test_merge_keeps_previous_score_and_drops_removed(tmp_path: Path):
    previous = tmp_path / "prev.csv"
    fresh = tmp_path / "fresh.csv"
    board = tmp_path / "board.csv"
    out = tmp_path / "out.csv"
    pd.DataFrame(
        [
            {"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin", "rank_score": 1},
            {"player": "Bea", "prop_type": "Rebounds", "line": 4.5, "pick_type": "Standard", "rank_score": 2},
        ]
    ).to_csv(previous, index=False)
    pd.DataFrame(
        [
            {"player": "Bea", "prop_type": "Rebounds", "line": 5.5, "pick_type": "Standard", "rank_score": 9},
        ]
    ).to_csv(fresh, index=False)
    pd.DataFrame(
        [
            {"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin"},
            {"player": "Bea", "prop_type": "Rebounds", "line": 5.5, "pick_type": "Standard"},
        ]
    ).to_csv(board, index=False)
    info = merge_reuse(previous, fresh, board, out)
    got = pd.read_csv(out)
    assert info == {"rows": 2, "reused": 1, "rescored": 1}
    assert list(got["rank_score"]) == [1, 9]


def test_overlay_injuries_updates_reused_row(tmp_path: Path):
    scored = tmp_path / "scored.csv"
    stats = tmp_path / "stats.csv"
    out = tmp_path / "out.csv"
    pd.DataFrame(
        [
            {
                "player": "Ann",
                "prop_type": "Points",
                "line": 10.5,
                "pick_type": "Goblin",
                "usage_tier": "high",
                "usage_vacuum": 0.0,
                "team_star_out": False,
                "injury_boost_candidate": False,
            }
        ]
    ).to_csv(scored, index=False)
    pd.DataFrame(
        [
            {
                "player": "Ann",
                "prop_type": "Points",
                "line": 10.5,
                "pick_type": "Goblin",
                "usage_vacuum": 0.2,
                "team_star_out": True,
                "key_facilitator_out": False,
            }
        ]
    ).to_csv(stats, index=False)
    assert overlay_injuries(scored, stats, out) == 1
    got = pd.read_csv(out).iloc[0]
    assert float(got["usage_vacuum"]) == 0.2
    assert bool(got["team_star_out"]) is True
    assert bool(got["injury_boost_candidate"]) is True


def test_split_dirty_writes_only_changed_rows(tmp_path: Path):
    scored = tmp_path / "scored.csv"
    dest = tmp_path / "dirty.csv"
    pd.DataFrame(
        [
            {"player": "Ann", "prop_type": "Points", "line": 10.5, "pick_type": "Goblin"},
            {"player": "Bea", "prop_type": "Rebounds", "line": 5.5, "pick_type": "Standard"},
        ]
    ).to_csv(scored, index=False)
    dirty = [row_key({"player": "Bea", "prop_type": "Rebounds", "line": 5.5, "pick_type": "Standard"})]
    assert split_dirty(scored, dirty, dest) == 1
    assert list(pd.read_csv(dest)["player"]) == ["Bea"]


def test_snapshot_copies_step1_and_scored(tmp_path: Path):
    step1 = tmp_path / "step1.csv"
    scored = tmp_path / "step6e.csv"
    step1.write_text("player\nAnn\n", encoding="utf-8")
    scored.write_text("player\nAnn\n", encoding="utf-8")
    dest = tmp_path / "reuse"
    write_snapshot(dest, step1=step1, files={"step6e.csv": scored}, box_fp="x")
    assert (dest / "step1.csv").is_file()
    assert (dest / "step6e.csv").is_file()
    meta = json.loads((dest / "meta.json").read_text(encoding="utf-8"))
    assert meta["box_fp"] == "x"
