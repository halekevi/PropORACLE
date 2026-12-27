"""Play-by-play zero fills must only count games the athlete actually played."""
from __future__ import annotations

from utils import nfl_gamelog_zeros as z


def _summary(*drives, **extra):
    return {
        "drives": {
            "previous": [
                {"team": {"id": tid}, "plays": [{"text": t} for t in texts]}
                for tid, texts in drives
            ]
        },
        **extra,
    }


def _row(aid, name, tid, eid, gd, source=""):
    return {
        "espn_athlete_id": aid, "player_norm": name, "team_id": tid,
        "event_id": eid, "game_date": gd, "opp_team_id": "30", "SOURCE": source,
    }


def _cache(name="brian rowe jr"):
    return [
        _row("100", name, "26", "e1", "20261101"),
        _row("200", "someone else", "26", "e2", "20261108"),
    ]


def _fill(monkeypatch, summary, rows=None, league="cfb"):
    monkeypatch.setattr(z, "_fetch_summary", lambda *a, **k: summary)
    return z.team_game_zero_rows(rows or _cache(), {"100"}, end_date="2026-12-01", league=league)


def test_target_on_own_drive_is_filled(monkeypatch):
    s = _summary(("26", ["Shotgun #14 T.Dieffenbach pass incomplete short right to #2 B.Rowe Jr. thrown to UCLA43"]))
    out = _fill(monkeypatch, s)
    assert [r["event_id"] for r in out] == ["e2"]
    assert out[0]["SOURCE"] == z.PBP_SOURCE


def test_nfl_never_fills(monkeypatch):
    s = _summary(("26", ["#14 T.Dieffenbach pass incomplete short right to #2 B.Rowe Jr."]))
    assert _fill(monkeypatch, s, league="nfl") == []


def test_same_surname_other_player_is_ignored(monkeypatch):
    s = _summary(
        ("26", ["#14 T.Dieffenbach rush left for 2 yards (#90 B.Rowe)", "#9 C.Rowe rush right for 3 yards"]),
        ("30", ["#5 B.Rowe rush left for 9 yards"]),
        article={"text": "athlete 100 is out"},
    )
    assert _fill(monkeypatch, s) == []


def test_teammate_with_same_initial_is_ambiguous(monkeypatch):
    rows = _cache() + [_row("300", "ben rowe", "26", "e1", "20261101")]
    s = _summary(("26", ["#2 B.Rowe rush left for 0 yards"]))
    assert _fill(monkeypatch, s, rows=rows) == []


def test_hyphenated_surname_matches():
    assert z._athlete_touched_ball(["#4 s.mills-knight rush left for 0 yards"], "shekai mills knight")


def test_purge_drops_nfl_legacy_and_rechecks_cfb(monkeypatch):
    rows = _cache() + [
        _row("100", "brian rowe jr", "26", "e2", "20261108", z.LEGACY_SOURCE),
        _row("400", "jake johnson", "26", "e2", "20261108", z.LEGACY_SOURCE),
        _row("500", "real zero", "26", "e2", "20261108", "espn_gamelog"),
    ]
    nfl, n = z.purge_legacy_team_zeros([dict(r) for r in rows], league="nfl")
    assert n == 2 and [r["SOURCE"] for r in nfl] == ["", "", "espn_gamelog"]

    s = _summary(("26", ["#14 T.Dieffenbach pass incomplete to #2 B.Rowe Jr. broken up by #27 C.Johnson"]))
    monkeypatch.setattr(z, "_fetch_summary", lambda *a, **k: s)
    cfb, n = z.purge_legacy_team_zeros([dict(r) for r in rows], league="cfb")
    assert n == 2
    assert {r["espn_athlete_id"]: r["SOURCE"] for r in cfb} == {
        "100": z.PBP_SOURCE, "200": "", "500": "espn_gamelog",
    }
