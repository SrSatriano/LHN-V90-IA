"""Manual close must not drop local state when the exchange close fails."""

import sys
from unittest.mock import MagicMock

# server.py pulls the full bot stack; stub optional heavy deps for unit tests.
for _mod in (
    "pandas",
    "numpy",
    "tensorflow",
    "keras",
    "pyarrow",
    "scipy",
    "fastparquet",
    "sklearn",
):
    sys.modules.setdefault(_mod, MagicMock())


class _BotStub:
  def __init__(self):
    self.operacoes_abertas = {
      "BTCUSDT": {
        "tipo": "LONG",
        "qty_real": 0.01,
        "margem": 50.0,
        "preco": 60000.0,
        "alav": 10,
      }
    }
    self._ops_lock = __import__("threading").RLock()
    self.saldo_atual = 1000.0
    self.erro_msgs = []

  def is_real_account_mode(self):
    return True

  def fechar_ordem_real(self, ativo, lado, qty):
    return False

  def erro_msg(self, msg):
    self.erro_msgs.append(msg)

  def _resolve_preco_saida_manual(self, ativo, op):
    return float(op.get("preco", 0))

  def _calcular_pnl_fechamento_posicao(self, op, preco_saida):
    return 1.0

  def _calcular_campos_pnl_trade(self, op, preco_saida, lucro_fallback=0):
    return float(lucro_fallback), 0.1

  def _radar_enqueue_saldo_persist(self):
    pass

  def _registrar_fechamento_manual_sessao(self, *args, **kwargs):
    pass

  def log_msg(self, msg):
    pass


def test_manual_close_keeps_position_when_exchange_fails():
  import asyncio

  from engine_mixin import EngineMixin

  bot = _BotStub()
  asyncio.run(EngineMixin.encerrar_operacao_manual(bot, "BTCUSDT"))
  assert "BTCUSDT" in bot.operacoes_abertas
  assert bot.erro_msgs


def test_panic_flatten_keeps_position_when_exchange_fails():
  from server import _panic_flatten_open_positions

  bot = MagicMock()
  bot.is_real_account_mode.return_value = True
  bot.get_bybit_client.return_value = MagicMock()
  bot.fechar_ordem_real.return_value = False
  bot._ops_lock = __import__("threading").RLock()
  bot.operacoes_abertas = {"BTCUSDT": {"tipo": "LONG", "qty_real": 0.5}}
  snapshot = dict(bot.operacoes_abertas)
  errs = _panic_flatten_open_positions(bot, snapshot)
  assert any("fechar_ordem_real=False" in e for e in errs)
  bot.fechar_ordem_real.assert_called_once()
  assert "BTCUSDT" in bot.operacoes_abertas


def test_panic_flatten_removes_on_success():
  from server import _panic_flatten_open_positions

  bot = MagicMock()
  bot.is_real_account_mode.return_value = True
  bot.get_bybit_client.return_value = MagicMock()
  bot.fechar_ordem_real.return_value = True
  bot._ops_lock = __import__("threading").RLock()
  bot.operacoes_abertas = {"BTCUSDT": {"tipo": "LONG", "qty_real": 0.5}}
  errs = _panic_flatten_open_positions(bot, {"BTCUSDT": bot.operacoes_abertas["BTCUSDT"]})
  assert errs == []
  assert "BTCUSDT" not in bot.operacoes_abertas
