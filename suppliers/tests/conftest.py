import os
import sys

import pytest

# Имитатор — модуль main.py в suppliers/
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import main  # noqa: E402


@pytest.fixture(autouse=True)
def fresh_simulator(monkeypatch):
    """Каждый тест начинает с пустого имитатора и без задержек."""
    for kind in main.PREFIX:
        main.reservations[kind].clear()
        main.faults[kind] = {"mode": "ok", "count": 0}
    monkeypatch.setattr(main, "TIMEOUT_SLEEP", 0)
    monkeypatch.setattr(main, "SLOW_SECONDS", 0)
    monkeypatch.setattr(main, "AMBIGUOUS_SECONDS", 0)
    yield
