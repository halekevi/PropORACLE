"""Option 1: uniform pipeline stage labels (logs/timings only).

Invokes Resolve-PropOraclePipelineStage from prizepicks_step1_cascade.ps1.
No step7/step8 files are renamed; CFB/CBB stay folded as rank_with_hitrates.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CASCADE = ROOT / "scripts" / "prizepicks_step1_cascade.ps1"

CASES = [
    ("NBA Step 4 - Player Stats (ESPN)", "attach_stats"),
    ("NBA Step 4b - Usage/Pace Context", "context_enrich"),
    ("NBA Step 5 - Line Hit Rates", "hit_rates"),
    ("NBA Step 6 - Team Role Context", "context_enrich"),
    ("NBA Step 6e - Intel", "context_enrich"),
    ("NBA Step 7 - Rank Props", "rank"),
    ("NBA Step 8 - Direction Context", "direction"),
    ("NFL Step 4 - Defense Rankings", "defense_opp"),
    ("NFL Step 5 - Boxscore Stats", "attach_stats"),
    ("NFL Step 6 - Hit Rates", "hit_rates"),
    ("NFL Step 7 - Rank Props", "rank"),
    ("NFL Step 8 - Direction Context", "direction"),
    ("CFB Step 4 - Attach ESPN IDs", "attach_stats"),
    ("CFB Step 5 - Boxscore Stats", "attach_stats"),
    ("CFB Step 6 - Rank Props", "rank_with_hitrates"),
    ("CFB Step 8 - Direction Context", "direction"),
    ("CBB Step 6 - Rank Props", "rank_with_hitrates"),
    ("WCBB Step 6 - Rank Props", "rank_with_hitrates"),
    ("Soccer Step 5 - Line Hit Rates", "hit_rates"),
    ("S5", "hit_rates"),
    ("S6", "context_enrich"),
    ("S7b", "rank"),
    ("[hit_rates] already prefixed", "hit_rates"),
]


def _resolve(label: str) -> str:
    if not CASCADE.is_file():
        pytest.skip("prizepicks_step1_cascade.ps1 missing")
    ps = f"""
. '{CASCADE}'
Write-Output (Resolve-PropOraclePipelineStage -Label '{label.replace("'", "''")}')
"""
    r = subprocess.run(
        ["pwsh", "-NoProfile", "-Command", ps],
        capture_output=True,
        text=True,
        cwd=str(ROOT),
        timeout=60,
    )
    assert r.returncode == 0, r.stderr or r.stdout
    lines = [ln.strip() for ln in (r.stdout or "").splitlines() if ln.strip()]
    assert lines, f"empty resolve for {label!r}: {r.stdout!r} {r.stderr!r}"
    return lines[-1]


@pytest.mark.parametrize("label,stage", CASES)
def test_resolve_pipeline_stage(label: str, stage: str) -> None:
    assert _resolve(label) == stage


def test_format_prefixes_once() -> None:
    ps = f"""
. '{CASCADE}'
$a = Format-PropOracleStagedLabel -Label 'NBA Step 5 - Line Hit Rates'
$b = Format-PropOracleStagedLabel -Label $a
Write-Output $a
Write-Output $b
"""
    r = subprocess.run(
        ["pwsh", "-NoProfile", "-Command", ps],
        capture_output=True,
        text=True,
        cwd=str(ROOT),
        timeout=60,
    )
    assert r.returncode == 0, r.stderr
    lines = [ln.strip() for ln in (r.stdout or "").splitlines() if ln.strip()]
    assert lines[0] == "[hit_rates] NBA Step 5 - Line Hit Rates"
    assert lines[1] == lines[0]


def test_step7_step8_scripts_untouched_by_option1() -> None:
    """Guard: Option 1 must not rename rank/direction scripts."""
    # Spot-check canonical paths still exist under original names.
    must = [
        ROOT / "Sports" / "NBA" / "scripts" / "step7_rank_props.py",
        ROOT / "Sports" / "NBA" / "scripts" / "step8_add_direction_context.py",
        ROOT / "Sports" / "NFL" / "scripts" / "step7_rank_props_nfl.py",
        ROOT / "Sports" / "NFL" / "scripts" / "step8_add_direction_context_nfl.py",
        ROOT / "Sports" / "CFB" / "scripts" / "pipeline" / "step6_rank_props_cfb.py",
        ROOT / "Sports" / "CFB" / "scripts" / "pipeline" / "step8_add_direction_context_cfb.py",
    ]
    missing = [str(p) for p in must if not p.is_file()]
    assert not missing, missing
