import importlib.util
from pathlib import Path

import pandas as pd

from utils.props_board_query import trim_board_row

ROOT = Path(__file__).resolve().parents[1]


def _load(rel):
    spec = importlib.util.spec_from_file_location(Path(rel).stem, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_nfl_step2_reads_position_column(tmp_path, monkeypatch):
    monkeypatch.setenv("NFL_PIPELINE_ACTIVE", "1")
    src = tmp_path / "s1.csv"
    out = tmp_path / "s2.csv"
    pd.DataFrame({
        "player_name": ["A", "B", "C", "D"],
        "team": ["KC"] * 4,
        "opp_team": ["SF"] * 4,
        "prop_type": ["Receiving Yards", "Receiving Yards", "Kicking Points", "Tackles+Ast"],
        "position": ["TE", "RB", "K", "DL"],
        "line": [10.5] * 4,
    }).to_csv(src, index=False)
    monkeypatch.setattr("sys.argv", ["step2", "--input", str(src), "--output", str(out)])
    _load("Sports/NFL/scripts/step2_clean_props.py").main()
    assert pd.read_csv(out)["position_group"].tolist() == ["TE", "RB", "K", "DEF"]


def test_board_row_keeps_pos():
    assert trim_board_row({"player": "A", "pos": "G-F"})["pos"] == "G-F"
