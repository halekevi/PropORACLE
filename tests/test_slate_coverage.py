from collections import Counter

import pytest

pytest.importorskip("python_calamine")
from scripts.audit_slate_coverage import audit_day, event_day, face, reconcile


def test_exact_line_direction_and_multiplicity():
    row = dict(player="A", prop="Points", line=10.5, direction="OVER", pick_type="Standard")
    scores = [row, row, dict(row, line=11), dict(row, direction="UNDER"), dict(row, player="B")]
    grade = dict(row, line="10.50", result="PUSH")
    counts, causes = reconcile(scores, [grade], Counter({(face(row), "PUSH"): 1}))
    assert counts["graded"] == counts["push"] == 1
    assert counts["export_gap"] == 0
    assert counts["unmatched"] == 4
    assert causes == {"LINE_MISMATCH": 1, "DIRECTION_MISMATCH": 1, "DUPLICATE_FACE": 1, "NO_GRADE_ROW": 1}


def test_exclusions_are_grader_specific_and_voids_stay_in_denominator():
    row = dict(player="A", prop="Points", line=10.5, pick_type="Goblin", direction="OVER")
    scores = [row, dict(row, player="B", void_reason="FORCED_OVER_NEG_EDGE")]
    grade = dict(row, result="VOID", void_reason_grade="INJURY_REPORT_DNP")
    counts, causes = reconcile(scores, [grade], Counter(), sport="nba")
    assert counts["excluded"] == counts["voided"] == counts["export_gap"] == 1
    assert causes == {"VOID_DNP": 1}
    counts, causes = reconcile(scores, [], Counter(), "SOCCER_WRONG_DAY_INPUT", "soccer")
    assert counts["unmatched"] == 2
    assert causes == {"SOCCER_WRONG_DAY_INPUT": 2}


def test_offline_missing_vs_empty_vs_no_slate(tmp_path):
    day = "2026-12-28"
    folder = tmp_path / "outputs" / day
    for board in ("cbb", "nba", "golf"):
        (folder / board).mkdir(parents=True)
    (folder / "cbb/step1_cbb.csv").write_text("game_date\n2026-12-28\n2026-12-29\n")
    (folder / "nba/step1_pp_props_today.csv").write_text("game_date\n")
    (folder / "golf/step1_fetch_status.json").write_text('{"status":"no_slate"}')
    by = {r["sport"]: r for r in audit_day(tmp_path, day)}
    assert by["CBB"]["fetched"] == 2 and by["CBB"]["fetched_today"] == 1
    assert by["CBB"]["state"] == "NO_STEP8"
    assert by["NBA"]["state"] == "EMPTY_FETCH"
    assert by["GOLF"]["state"] == "NO_SLATE"
    assert by["NHL"]["state"] == "NO_FETCH_FILE"
    assert by["MLB"]["state"] == "NOT_SCHEDULED"
    assert by["CBB"]["pct"] is None
    assert event_day("2026-12-29T02:00:00Z", day) == day
