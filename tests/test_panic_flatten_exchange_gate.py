"""Regression: safe-shutdown flatten must retain tracking when exchange close fails."""

import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_BACKEND = Path(__file__).resolve().parents[1] / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from server import _panic_flatten_open_positions  # noqa: E402


class _PanicBot:
    def __init__(self, close_ok: bool):
        self._ops_lock = threading.Lock()
        self.operacoes_abertas = {
            "ETHUSDT": {"tipo": "SHORT", "qty_real": 0.5},
        }
        self.modo_real = True
        self.fechar_ordem_real = MagicMock(return_value=close_ok)
        self.get_bybit_client = MagicMock(
            return_value=MagicMock(cancel_all_orders=MagicMock())
        )


def test_panic_flatten_keeps_position_on_exchange_failure():
    bot = _PanicBot(close_ok=False)
    snapshot = dict(bot.operacoes_abertas)

    errs = _panic_flatten_open_positions(bot, snapshot)

    assert any("fechar_ordem_real=False" in e for e in errs)
    assert "ETHUSDT" in bot.operacoes_abertas


def test_panic_flatten_removes_position_on_exchange_success():
    bot = _PanicBot(close_ok=True)
    snapshot = dict(bot.operacoes_abertas)

    errs = _panic_flatten_open_positions(bot, snapshot)

    assert not errs
    assert "ETHUSDT" not in bot.operacoes_abertas
