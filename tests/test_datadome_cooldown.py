"""DataDome cooldown must expire so later morning windows can fetch."""
from __future__ import annotations

import time
from pathlib import Path

import pytest

from utils import prizepicks_cdp as pp


@pytest.fixture()
def stamp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "pp_datadome_cooldown.stamp"
    monkeypatch.setattr(pp, "_datadome_cooldown_path", lambda: path)
    monkeypatch.setattr(pp, "log_pp_403", lambda **kwargs: None)
    return path


def test_cooldown_is_four_hours_not_next_9pm(stamp: Path):
    before = time.time()
    pp.mark_datadome_cooldown(minutes=240, sport="NBA1Q", detail="test")
    until = float(stamp.read_text(encoding="utf-8").strip())
    elapsed = until - before
    assert 239 * 60 <= elapsed <= 241 * 60
    # A next-9PM stamp is many hours past a 4h window during the morning.
    assert until < before + 6 * 3600


def test_expired_cooldown_does_not_block(stamp: Path):
    stamp.write_text(str(time.time() - 10), encoding="utf-8")
    active, left = pp.datadome_cooldown_active()
    assert active is False
    assert left == 0
    assert not stamp.exists()
