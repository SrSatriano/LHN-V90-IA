"""
Regression: manual close must not drop operacoes_abertas when the exchange rejects.
"""

import asyncio
import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_BACKEND = Path(__file__).resolve().parents[1] / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from engine_mixin import EngineMixin  # noqa: E402


class _ManualCloseBot(EngineMixin):
    def __init__(self):
        self._ops_lock = threading.Lock()
        self.operacoes_abertas = {
            "BTCUSDT": {
                "tipo": "LONG",
                "qty_real": 0.01,
                "margem": 50.0,
                "preco": 50000.0,
            }
        }
        self.saldo_atual = 1000.0
        self._msgs = []

    def is_real_account_mode(self):
        return True

    def fechar_ordem_real(self, ativo, lado_original, qty, allow_retry_enqueue=True):
        return False

    def log_msg(self, msg):
        self._msgs.append(msg)

    def erro_msg(self, msg):
        self._msgs.append(msg)

    def _resolve_preco_saida_manual(self, ativo, op):
        return float(op.get("preco") or 0.0)

    def _calcular_pnl_fechamento_posicao(self, op, preco_saida):
        return 0.0

    def _calcular_campos_pnl_trade(self, op, preco_saida, lucro_fallback=0.0):
        return float(lucro_fallback), 0.0

    def _ajustar_saldo_pos_fechamento(self, lucro, is_real):
        self.saldo_atual += float(lucro)

    def _radar_enqueue_saldo_persist(self):
        pass

    def _registrar_fechamento_manual_sessao(self, *args, **kwargs):
        pass


@pytest.mark.asyncio
async def test_manual_close_keeps_position_when_exchange_fails():
    bot = _ManualCloseBot()
    saldo_before = bot.saldo_atual

    closed = await bot.encerrar_operacao_manual("BTCUSDT")

    assert closed is False
    assert "BTCUSDT" in bot.operacoes_abertas
    assert bot.saldo_atual == saldo_before


@pytest.mark.asyncio
async def test_manual_close_removes_position_when_exchange_succeeds():
    bot = _ManualCloseBot()
    bot.fechar_ordem_real = MagicMock(return_value=True)

    closed = await bot.encerrar_operacao_manual("BTCUSDT")

    assert closed is True
    assert "BTCUSDT" not in bot.operacoes_abertas
    bot.fechar_ordem_real.assert_called_once()
