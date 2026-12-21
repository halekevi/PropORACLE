"""Refuse prop models whose holdout scores only make sense with an outcome leak.

Pregame prop models land around AUC 0.55-0.70 (NBA 0.62). A test AUC at or above
``LEAK_AUC`` means a post-game field reached the features (NHL/soccer trained on graded
``edge`` = actual - line and scored AUC 1.0). Trainers refuse to save such a model, and
step7 skips any model whose saved metrics cross the line, so an honest retrain re-enables
itself with no config change.
"""
from __future__ import annotations

import json
from pathlib import Path

LEAK_AUC = 0.85
MIN_TEST_ROWS = 1000


def refuse_reason(auc, n_test: int) -> str:
    """Why a trainer must not save this model ('' = save)."""
    leak = leak_reason_for_auc(auc)
    if leak:
        return leak
    if int(n_test) < MIN_TEST_ROWS:
        return f"only {int(n_test)} holdout rows (< {MIN_TEST_ROWS}); AUC {auc} is not trustworthy"
    return ""


def leak_reason_for_auc(auc) -> str:
    try:
        a = float(auc)
    except (TypeError, ValueError):
        return ""
    if a != a:
        return ""
    return f"test AUC {a:.3f} >= {LEAK_AUC} (post-game field in features)" if a >= LEAK_AUC else ""


def model_leak_reason(repo_root: Path, sport: str) -> str:
    """'' when the saved model looks honest; else why step7 must not use it."""
    p = Path(repo_root) / "models" / f"prop_model_{sport.lower()}_metrics.json"
    if not p.is_file():
        return ""
    try:
        m = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ""
    for k in ("auc", "roc_auc", "auc_test"):
        if m.get(k) is not None:
            return leak_reason_for_auc(m.get(k))
    return ""
