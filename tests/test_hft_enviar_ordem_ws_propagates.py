"""
_enviar_ordem_ws must not swallow exchange errors: executar_ordem_real waits on
run_coroutine_threadsafe(...).result(), which only fails if the coroutine raises.
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_BACKEND = Path(__file__).resolve().parent.parent / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from engine_mixin import EngineMixin  # noqa: E402


class _StubBot(EngineMixin):
    """Minimal host for _enviar_ordem_ws without full backend init."""

    def __init__(self, client):
        self._test_client = client

    def get_bybit_client(self):
        return self._test_client

    def log_msg(self, *_args, **_kwargs):
        pass

    def erro_msg(self, *_args, **_kwargs):
        pass


@pytest.mark.asyncio
async def test_enviar_ordem_ws_propagates_place_order_failure():
    client = MagicMock()
    client.place_order.side_effect = RuntimeError("simulated Bybit rejection")

    bot = _StubBot(client)

    with pytest.raises(RuntimeError, match="simulated Bybit rejection"):
        await bot._enviar_ordem_ws(
            "order.place",
            {
                "symbol": "BTCUSDT",
                "side": "BUY",
                "type": "MARKET",
                "quantity": 0.001,
            },
        )
