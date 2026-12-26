#!/usr/bin/env python3
"""Freeze the exact cfb_manual_card faces (pre-tip) and stamp the observe log.

- Writes a dedicated 8-row freeze under pre_tip (own sha + timestamp).
- Stamps each cfb_manual_card leg with freeze sha / proof fields.
- selection_rule has no D (D is observe-only label).
- counts_toward_forward_n100 = False (never merge into forward cell counts).

  py -3.14 scripts/freeze_cfb_manual_card_faces.py
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.freeze_pre_tip_board import KEEP_COLS, freeze_frame, write_freeze  # noqa: E402
from utils.cfb_goblin_forward_shadow import _fold, _read_log, _write_log  # noqa: E402

SLATE = "2026-10-31"
TRACK = "cfb_manual_card"
BOARD = ROOT / "outputs" / SLATE / "cfb" / "step5b_cfb.csv"
LOG = ROOT / "data" / "reports" / "track_comparison.jsonl"
PARENT_FREEZE = (
    ROOT
    / "data"
    / "ledger"
    / "pre_tip"
    / f"slate_date={SLATE}"
    / "sport=CFB"
    / "current.json"
)

CARD: list[tuple[str, str, float]] = [
    ("Brad Jackson", "Pass Yards", 149.5),
    ("Noah Fifita", "Pass Yards", 249.5),
    ("Arch Manning", "Pass Yards", 149.5),
    ("LaNorris Sellers", "Pass Yards", 149.5),
    ("Devon Dampier", "Pass Yards", 199.5),
    ("Anthony Evans III", "Receptions", 4.5),
    ("Andrew Marsh", "Receptions", 2.5),
    ("Caleb Hawkins", "Rush Yards", 49.5),
]

SELECTION_RULE = (
    "manual_card_v2: Goblin OVER L5=5; order pass>receptions>rush; "
    "exact face; no line/avg band; no D in selection (D observe-only)"
)


def main() -> int:
    raw = pd.read_csv(BOARD, low_memory=False)
    raw = raw[raw["start_time"].astype(str).str.startswith(SLATE)].copy()
    parts: list[pd.DataFrame] = []
    for player, prop, line in CARD:
        m = raw[
            (raw["player"] == player)
            & (raw["prop_type"] == prop)
            & (pd.to_numeric(raw["line"], errors="coerce") == float(line))
        ]
        if m.empty:
            print(f"MISSING {player} {prop} {line}", file=sys.stderr)
            return 1
        parts.append(m.iloc[[0]])
    board8 = pd.concat(parts, ignore_index=True)
    if "prop" not in board8.columns and "prop_type" in board8.columns:
        board8 = board8.rename(columns={"prop_type": "prop"})

    frozen = freeze_frame(
        board8,
        sport="CFB",
        slate_date=SLATE,
        source_path=BOARD.resolve(),
        allow_missing_tip=True,
    )
    # Tag as manual-card subset freeze (still pre_tip schema)
    frozen["card_name"] = "sat_cfb_play_card_v2"
    frozen["track"] = TRACK
    # write under sport=CFB_MANUAL_CARD so it doesn't supersede the full board freeze
    meta = write_freeze(frozen, "CFB_MANUAL_CARD", SLATE)
    sha = meta["sha256"]
    short = sha[:16]
    frozen_at = meta["frozen_at"]

    parent_sha = None
    if PARENT_FREEZE.is_file():
        parent_sha = json.loads(PARENT_FREEZE.read_text(encoding="utf-8")).get("sha256")

    # Sidecar manifest for the 8 faces
    faces_doc = {
        "track": TRACK,
        "card_name": "sat_cfb_play_card_v2",
        "slate_date": SLATE,
        "frozen_at": frozen_at,
        "content_sha256": sha,
        "n_faces": 8,
        "parent_board_freeze_sha256": parent_sha,
        "selection_rule": SELECTION_RULE,
        "counts_toward_forward_n100": False,
        "d_in_selection": False,
        "unbiased": False,
        "representative_sample": False,
        "proof_eligible_means": (
            "Recorded before tip with freeze sha/timestamp only. "
            "Hand-picked faces are not a representative sample and must not be read as unbiased. "
            "counts_toward_forward_n100 stays false for that reason."
        ),
        "faces": [
            {"player": p, "prop": prop, "line": line} for p, prop, line in CARD
        ],
        "path": meta["path"],
    }
    out_json = (
        ROOT
        / "data"
        / "reports"
        / f"cfb_manual_card_freeze_{SLATE}.json"
    )
    out_json.write_text(json.dumps(faces_doc, indent=2) + "\n", encoding="utf-8")

    # Stamp observe log legs
    rows = _read_log(LOG)
    stamped = 0
    for rec in rows:
        if rec.get("track") != TRACK or rec.get("kind") != "leg":
            continue
        if str(rec.get("date") or "")[:10] != SLATE:
            continue
        rec["selection_rule"] = SELECTION_RULE
        rec["d_in_selection"] = False
        rec["counts_toward_forward_n100"] = False
        rec["proof_eligible"] = True
        rec["freeze_sha256"] = sha
        rec["freeze_sha16"] = short
        rec["freeze_frozen_at"] = frozen_at
        rec["parent_board_freeze_sha256"] = parent_sha
        rec["card_name"] = "sat_cfb_play_card_v2"
        # keep def_tier as observe label only
        stamped += 1
    _write_log(rows, LOG)

    print(
        json.dumps(
            {
                **faces_doc,
                "legs_stamped": stamped,
                "report": str(out_json),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
