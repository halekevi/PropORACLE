#!/usr/bin/env python3
"""Overwrite board L5/L10 from game log so audit and ranked lists agree.

BLOCKED by default (Claude 2026-10-31): patching makes board-vs-log circular.
Do not run until PrizePicks card check says which source is right, then pass
--force-after-pp-check.

  py -3.14 scripts/wo_patch_board_l5_from_log.py --date 2026-10-31 --sports NHL \\
      --force-after-pp-check
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from wo_all_sports_readiness import find_board  # noqa: E402
from wo_rebuild_ranked_lists import _load_log, _log_dir_hits  # noqa: E402
from utils.game_log_windows import norm_player  # noqa: E402


def patch(sport: str, slate: str) -> dict:
    board_path = find_board(sport, slate)
    if not board_path:
        return {"ok": False, "reason": "no board"}
    log = _load_log(sport)
    if log is None:
        return {"ok": False, "reason": "no log"}
    log_by = {k: g for k, g in log.groupby("player_key", sort=False)}
    df = pd.read_excel(board_path) if board_path.suffix in {".xlsx", ".xls"} else pd.read_csv(board_path)
    # preserve original columns; work with a lower map for lookups
    colmap = {str(c).strip().lower().replace(" ", "_"): c for c in df.columns}
    prop_c = next((colmap[k] for k in ("prop_type", "prop", "prop_norm") if k in colmap), None)
    player_c = next((colmap[k] for k in ("player", "player_name") if k in colmap), None)
    side_c = next((colmap[k] for k in ("direction", "bet_direction", "side") if k in colmap), None)
    line_c = colmap.get("line")
    if not prop_c or not player_c or not line_c:
        return {"ok": False, "reason": "missing cols"}
    # ensure L5/L10 cols exist
    for want, aliases in (
        ("l5_over", ("l5_over", "L5 Over")),
        ("l5_under", ("l5_under", "L5 Under")),
        ("l10_over", ("l10_over", "L10 Over")),
        ("l10_under", ("l10_under", "L10 Under")),
        ("sample_L5", ("sample_L5", "sample_l5", "L10 Games")),
        ("sample_L10", ("sample_L10", "sample_l10", "L10 Games")),
    ):
        if want not in colmap:
            # create using preferred display name
            df[want] = pd.NA
            colmap[want.lower()] = want

    n = 0
    for i, r in df.iterrows():
        side = str(r.get(side_c) or "OVER") if side_c else "OVER"
        h5, h10, n5, n10 = _log_dir_hits(
            log_by,
            player=r.get(player_c),
            prop=r.get(prop_c),
            side=side,
            line=r.get(line_c),
            asof=slate,
            sport=sport,
        )
        if h5 is None:
            continue
        # write both directions' hit counts for the line (over and under are complements on non-pushes
        # but we only know directional hits for the posted side — recompute both)
        h5o, h10o, _, _ = _log_dir_hits(
            log_by, player=r.get(player_c), prop=r.get(prop_c), side="OVER",
            line=r.get(line_c), asof=slate, sport=sport,
        )
        h5u, h10u, _, _ = _log_dir_hits(
            log_by, player=r.get(player_c), prop=r.get(prop_c), side="UNDER",
            line=r.get(line_c), asof=slate, sport=sport,
        )
        for key, val in (
            ("l5_over", h5o),
            ("l5_under", h5u),
            ("l10_over", h10o),
            ("l10_under", h10u),
            ("sample_L5", n5),
            ("sample_L10", n10),
        ):
            c = colmap.get(key.lower()) or colmap.get(key)
            if c is not None and val is not None:
                df.at[i, c] = val
        # also common Title Case board cols
        for c, val in (
            (colmap.get("l5_over"), h5o),
            (colmap.get("l5_under"), h5u),
            (colmap.get("l10_over"), h10o),
            (colmap.get("l10_under"), h10u),
        ):
            if c is not None and val is not None:
                df.at[i, c] = val
        n += 1

    out_dir = REPO / "outputs" / slate / sport.lower()
    out_dir.mkdir(parents=True, exist_ok=True)
    out_x = out_dir / f"step8_{sport.lower()}_direction_clean.xlsx"
    bak = out_dir / f"step8_{sport.lower()}_pre_log_l5_{slate}.xlsx"
    if not bak.exists():
        shutil.copy2(board_path, bak)
    # Always write dated outputs copy (preferred by find_board for NHL/NFL)
    df.to_excel(out_x, index=False)
    # Also overwrite the board find_board returned (Sports/ paths for tennis/soccer)
    if board_path.resolve() != out_x.resolve():
        try:
            if board_path.suffix.lower() == ".csv":
                df.to_csv(board_path, index=False)
            else:
                df.to_excel(board_path, index=False)
        except Exception as e:
            return {"ok": True, "n_patched": n, "path": str(out_x), "sports_write_error": str(e)}
    return {"ok": True, "n_patched": n, "path": str(out_x), "board": str(board_path)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--sports", default="NHL,NFL,TENNIS,SOCCER,GOLF")
    ap.add_argument(
        "--force-after-pp-check",
        action="store_true",
        help="Required. Claude 2026-10-31: do not patch board from log until PrizePicks card check says which source is right.",
    )
    args = ap.parse_args()
    if not args.force_after_pp_check:
        print(
            "REFUSED: patching board from log is blocked (circular L5 audits). "
            "Re-run with --force-after-pp-check only after PrizePicks card check.",
            flush=True,
        )
        return 2
    for sp in [s.strip().upper() for s in args.sports.split(",") if s.strip()]:
        r = patch(sp, args.date)
        print(sp, r)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
