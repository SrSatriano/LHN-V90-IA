"""
HFT path: _enviar_ordem_ws must not swallow exchange errors.

If the coroutine catches FailedRequestError and returns without raising,
run_coroutine_threadsafe(...).result() completes successfully and
executar_ordem_real reports success without an exchange fill (ghost positions).
"""

import asyncio
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
_BACKEND = _REPO / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from engine_mixin import EngineMixin  # noqa: E402

try:
    from pybit.exceptions import FailedRequestError
except ImportError:  # pragma: no cover
    FailedRequestError = RuntimeError  # type: ignore


class _ClientPlaceOrderRaises:
    def place_order(self, **_kwargs):
        raise FailedRequestError(
            {},
            "simulated exchange rejection",
            400,
            0,
            {},
        )


def test_enviar_ordem_ws_reraises_failed_request():
    bot = object.__new__(EngineMixin)
    bot.get_bybit_client = lambda: _ClientPlaceOrderRaises()
    bot.erro_msg = lambda _msg: None
    bot._abortar_se_erro_autenticacao_api = lambda _e: False

    async def _run():
        await bot._enviar_ordem_ws(
            "order.place",
            {
                "symbol": "BTCUSDT",
                "side": "BUY",
                "type": "MARKET",
                "quantity": 0.001,
            },
        )

    with pytest.raises(FailedRequestError, match="(?i)simulated exchange rejection"):
        asyncio.run(_run())
