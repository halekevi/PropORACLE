"""Day-ahead fetch order and not-posted-yet report status. No PrizePicks calls."""
from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _load(name: str, rel: str):
    path = _ROOT / rel
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_spf = _load("soft_pull_fetch_plan_dayahead", "scripts/soft_pull_fetch_plan.py")
_wrr = _load("write_run_report_dayahead", "scripts/write_run_report.py")


def test_9pm_fetch_order_early_posters_then_nba_last():
    order = list(_spf._WINDOW_BASE["9PM"])
    assert order[0] == "NFL"
    assert order.index("SOCCER") < order.index("NBA")
    assert order.index("TENNIS") < order.index("NBA")
    assert order.index("CFB") < order.index("NBA")
    assert order.index("CBB") < order.index("NBA")
    assert order.index("NHL") < order.index("NBA")
    assert order[-1] == "NBA"


def test_run_report_not_posted_yet_is_not_a_failed_fetch():
    code = _wrr._canonicalize_reason(
        status="not_posted_yet",
        reason="http_other_date_rows",
        blocked=False,
        rows=0,
        timing_exit=0,
        soft_skip="",
    )
    assert code == "not_posted_yet"


def test_cascade_other_date_http_is_not_posted_yet():
    proc = subprocess.run(
        ["pwsh", "-NoProfile", "-File", str(_ROOT / "tests" / "test_cascade_not_posted.ps1")],
        cwd=str(_ROOT),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "ok" in proc.stdout
