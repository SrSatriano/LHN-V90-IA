"""Regression: manual/arb close must not drop local state if exchange close fails."""

import asyncio
import threading

import pytest

from backend.engine_mixin import EngineMixin


class _StubEngine(EngineMixin):
    def __init__(self):
        self._ops_lock = threading.Lock()
        self.operacoes_abertas = {
            "BTCUSDT": {
                "tipo": "LONG",
                "qty_real": 0.01,
                "preco": 50000.0,
                "margem": 100.0,
                "alav": 10,
            }
        }
        self.saldo_atual = 1000.0
        self.cfg = {}
        self._close_calls = []

    def is_real_account_mode(self):
        return True

    def fechar_ordem_real(self, ativo, lado_original, qty, allow_retry_enqueue=True):
        self._close_calls.append((ativo, lado_original, qty))
        return False

    def _resolve_preco_saida_manual(self, ativo, op):
        return float(op.get("preco", 0) or 0)

    def _calcular_pnl_fechamento_posicao(self, op, preco_saida):
        return 0.0

    def _calcular_campos_pnl_trade(self, op, preco_saida, lucro_fallback=0.0):
        return float(lucro_fallback), 0.0

    def log_msg(self, msg):
        pass

    def erro_msg(self, msg):
        pass

    def _radar_enqueue_saldo_persist(self):
        pass

    def _registrar_fechamento_manual_sessao(self, *args, **kwargs):
        raise AssertionError("must not register close when exchange failed")


def test_encerrar_operacao_manual_keeps_position_when_exchange_close_fails():
    bot = _StubEngine()
    asyncio.run(bot.encerrar_operacao_manual("BTCUSDT"))
    assert "BTCUSDT" in bot.operacoes_abertas
    assert len(bot._close_calls) == 1


class _StubArbClose(_StubEngine):
    def _registrar_fechamento_manual_sessao(self, *args, **kwargs):
        raise AssertionError("must not register close when exchange failed")


def test_fechar_operacao_mercado_sync_returns_false_when_exchange_close_fails():
    bot = _StubArbClose()
    ok = bot._fechar_operacao_mercado_sync("BTCUSDT", origem_label="TEST_ARB")
    assert ok is False
    assert "BTCUSDT" in bot.operacoes_abertas
