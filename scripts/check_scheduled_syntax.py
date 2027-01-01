#!/usr/bin/env python3
"""Parse-check scheduled PowerShell scripts + py_compile their Python closure.

Used by the 8:30 PM publish-tree preflight and the overnight grader so a bad
edit (Unicode em-dash under PS 5.1, syntax error) alerts before the run.

  py -3.14 scripts/check_scheduled_syntax.py
  py -3.14 scripts/check_scheduled_syntax.py --root H:\\PropORACLE_main_cp --json

Exit 0 = all ok. Exit 1 = at least one parse/compile failure.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import py_compile
import re
import subprocess
import sys
from pathlib import Path

SCHEDULED_PS1 = (
    "run_pipeline.ps1",
    "scripts/run_pipeline.ps1",
    "scripts/run_daily.ps1",
    "scripts/run_daily_day_ahead.ps1",
    "scripts/run_daily_1am.ps1",
    "scripts/run_daily_5am.ps1",
    "scripts/run_daily_window.ps1",
    "scripts/Publish-WindowLiveSite.ps1",
    "scripts/run_daily_8am.ps1",
    "scripts/run_refresh_with_log.ps1",
    "scripts/run_nba_late_fetch.ps1",
    "scripts/run_grader_evening.ps1",
    "scripts/run_grader.ps1",
    "scripts/run_mlb_day_ahead_fill.ps1",
    "scripts/run_live_payout_capture.ps1",
    "scripts/run_payout_cdp.ps1",
    "scripts/Register_Daily_Task.ps1",
    "scripts/Launch_Scheduled_OnSecondary.ps1",
    "scripts/Write-PropOracleRunReport.ps1",
    "scripts/prizepicks_step1_cascade.ps1",
    "scripts/pp_fetch_stagger.ps1",
    "scripts/Publish-LiveSite.ps1",
    "scripts/Apply-SoftPullFetchPlan.ps1",
    "scripts/check_publish_tree_preflight.ps1",
    "scripts/Ensure-CleanPull.ps1",
    "scripts/Invoke-LoggedPwsh.ps1",
    "scripts/run_injuries.ps1",
    "scripts/run_injury_refresh.ps1",
    "scripts/run_free_window.ps1",
    "scripts/run_fetch_only.ps1",
    "scripts/run_closing_odds_snapshot.ps1",
    "scripts/run_ladder_fill.ps1",
    "scripts/run_promo_watcher.ps1",
)

ALWAYS_PY = (
    "scripts/combined_slate_tickets.py",
    "scripts/build_goblin100_tickets.py",
    "scripts/check_publish_tree.py",
    "scripts/check_scheduled_syntax.py",
    "scripts/assert_live_publish.py",
    "scripts/write_run_report.py",
    "scripts/soft_pull_fetch_plan.py",
    "scripts/fetch_historical_actuals.py",
)

_PS1_REF = re.compile(
    r"(?:(?:scripts|Sports)[\\/][A-Za-z0-9_\\/.\-]+?\.ps1)|(?:[A-Za-z0-9_\-]+\.ps1)",
    re.IGNORECASE,
)
_PY_REF = re.compile(
    r"(?:(?:scripts|Sports|utils)[\\/][A-Za-z0-9_\\/.\-]+?\.py)"
    r"|(?:-m\s+(?:scripts|utils|proporacle)\.[A-Za-z0-9_.]+)",
)


def collect_ps1(root: Path) -> list[Path]:
    found: set[Path] = set()
    queue: list[Path] = []
    for rel in SCHEDULED_PS1:
        p = root / rel
        if p.is_file():
            queue.append(p)
    while queue:
        p = queue.pop()
        rp = p.resolve()
        if rp in found:
            continue
        found.add(rp)
        try:
            text = p.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for m in _PS1_REF.finditer(text):
            raw = m.group(0).replace("\\", "/")
            if not raw.lower().endswith(".ps1"):
                continue
            cand = root / raw if "/" in raw else root / "scripts" / raw
            if not cand.is_file():
                cand = p.parent / Path(raw).name
            if cand.is_file() and cand.resolve() not in found:
                queue.append(cand)
    return sorted(found)


def collect_py(root: Path, ps1_files: list[Path]) -> list[Path]:
    found: set[Path] = set()
    for rel in ALWAYS_PY:
        p = root / rel
        if p.is_file():
            found.add(p.resolve())
    for ps1 in ps1_files:
        try:
            text = ps1.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for m in _PY_REF.finditer(text):
            raw = m.group(0)
            if raw.startswith("-m "):
                mod = raw[3:].strip()
                p = root / (mod.replace(".", "/") + ".py")
            else:
                p = root / raw.replace("\\", "/")
            if p.is_file():
                found.add(p.resolve())
    queue = list(found)
    seen: set[Path] = set()
    while queue:
        p = queue.pop()
        if p in seen:
            continue
        seen.add(p)
        try:
            tree = ast.parse(p.read_text(encoding="utf-8", errors="replace"), filename=str(p))
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            mods: list[str] = []
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                mods = [node.module]
            for mod in mods:
                head = mod.split(".")[0]
                if head not in ("utils", "scripts", "proporacle", "ui_runner", "ml"):
                    continue
                cand = root / (mod.replace(".", "/") + ".py")
                if not cand.is_file():
                    cand = root / mod.replace(".", "/") / "__init__.py"
                if cand.is_file() and cand.resolve() not in found:
                    found.add(cand.resolve())
                    queue.append(cand.resolve())
    return sorted(found)


def parse_ps1(path: Path) -> str | None:
    ps = (
        "$p = $env:SYNTAX_CHECK_PATH; "
        "$errs = $null; $tok = $null; "
        "$null = [System.Management.Automation.Language.Parser]::ParseFile("
        "$p, [ref]$tok, [ref]$errs); "
        "if ($errs -and $errs.Count) { "
        "($errs | Select-Object -First 1 | ForEach-Object { $_.ToString() }); exit 1 }; "
        "exit 0"
    )
    env = os.environ.copy()
    env["SYNTAX_CHECK_PATH"] = str(path)
    env["PYTHONIOENCODING"] = "utf-8"
    try:
        r = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            env=env,
            timeout=60,
        )
    except Exception as e:
        return f"parse invoke failed: {e}"
    if r.returncode == 0:
        return None
    text = ((r.stdout or b"") + (r.stderr or b"")).decode("utf-8", errors="replace").strip()
    return (text.splitlines() or [f"exit {r.returncode}"])[0][:240]


def compile_py(path: Path) -> str | None:
    try:
        py_compile.compile(str(path), doraise=True)
        return None
    except py_compile.PyCompileError as e:
        return str(e).splitlines()[0][:240]


def non_ascii_hits(path: Path) -> list[str]:
    """Flag non-ASCII in .ps1 (PS 5.1 UTF-8-without-BOM hazard)."""
    if path.suffix.lower() != ".ps1":
        return []
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    hits: list[str] = []
    for i, ch in enumerate(text):
        if ord(ch) > 127:
            line = text.count("\n", 0, i) + 1
            hits.append(f"U+{ord(ch):04X}@L{line}")
            if len(hits) >= 5:
                break
    return hits


def check_root(root: Path) -> dict:
    ps1s = collect_ps1(root)
    pys = collect_py(root, ps1s)
    failures: list[dict] = []
    warnings: list[dict] = []
    for p in ps1s:
        rel = str(p.relative_to(root)).replace("\\", "/") if p.is_relative_to(root) else str(p)
        for hit in non_ascii_hits(p):
            warnings.append({"path": rel, "kind": "non_ascii", "detail": hit})
        err = parse_ps1(p)
        if err:
            failures.append({"path": rel, "kind": "ps1_parse", "detail": err})
    for p in pys:
        rel = str(p.relative_to(root)).replace("\\", "/") if p.is_relative_to(root) else str(p)
        err = compile_py(p)
        if err:
            failures.append({"path": rel, "kind": "py_compile", "detail": err})
    return {
        "ok": len(failures) == 0,
        "root": str(root),
        "ps1_checked": len(ps1s),
        "py_checked": len(pys),
        "failures": failures,
        "warnings": warnings,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default="", help="Repo root (default: parent of scripts/)")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    root = Path(args.root).resolve() if str(args.root).strip() else Path(__file__).resolve().parents[1]
    report = check_root(root)
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(
            f"root={report['root']} ps1={report['ps1_checked']} "
            f"py={report['py_checked']} ok={report['ok']}"
        )
        for f in report["failures"]:
            print(f"  FAIL [{f['kind']}] {f['path']}: {f['detail']}")
        for w in report["warnings"][:20]:
            print(f"  WARN [{w['kind']}] {w['path']}: {w['detail']}")
        if len(report["warnings"]) > 20:
            print(f"  WARN ... +{len(report['warnings']) - 20} more non-ASCII hits")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
