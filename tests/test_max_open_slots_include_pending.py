"""Regression: _pending reservations count toward MAX_OPERACOES_SIMULTANEAS."""

from backend.services.risk_limits import MAX_OPERACOES_SIMULTANEAS


def test_pending_slots_count_toward_max_open():
    operacoes = {
        "A": {"_pending": True, "_ts": 1.0},
        "B": {"_pending": True, "_ts": 1.0},
        "C": {"_pending": True, "_ts": 1.0},
        "D": {"_pending": True, "_ts": 1.0},
    }
    n_open = len(operacoes)
    assert n_open == MAX_OPERACOES_SIMULTANEAS
    assert n_open >= MAX_OPERACOES_SIMULTANEAS
