"""
Regression guard: asyncio.run_coroutine_threadsafe returns a Future whose
errors only surface after result().

The real-account HFT path must await that Future; otherwise the caller can
return success while the exchange call failed (ghost positions).

Also: _enviar_ordem_ws must re-raise exchange errors after logging; otherwise
fut.result() succeeds and executar_ordem_real reports success without a fill.
"""

import asyncio
import sys
import threading
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# backend modules resolve bybit_helpers, config, etc. from backend/
_BACKEND = Path(__file__).resolve().parents[1] / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from engine_mixin import EngineMixin  # noqa: E402

try:
    from pybit.exceptions import FailedRequestError
except ImportError:
    FailedRequestError = Exception  # type: ignore[misc,assignment]


def test_threadsafe_future_propagates_coroutine_exception():
    loop = asyncio.new_event_loop()
    started = threading.Event()

    def _run_loop():
        asyncio.set_event_loop(loop)
        started.set()
        loop.run_forever()

    th = threading.Thread(target=_run_loop, daemon=True)
    th.start()
    assert started.wait(timeout=5.0)

    async def _failing_place():
        raise RuntimeError("simulated exchange rejection")

    fut = asyncio.run_coroutine_threadsafe(_failing_place(), loop)
    with pytest.raises(RuntimeError, match="simulated exchange rejection"):
        fut.result(timeout=5.0)

    loop.call_soon_threadsafe(loop.stop)
    th.join(timeout=5.0)


def test_enviar_ordem_ws_propagates_exchange_failure():
    """Bybit rejections must surface to executar_ordem_real via Future.result()."""

    async def _run():
        obj = EngineMixin.__new__(EngineMixin)
        mock_client = MagicMock()
        mock_client.place_order.side_effect = FailedRequestError(
            "POST /v5/order/create",
            "Qty invalid",
            400,
            0.0,
            None,
        )
        obj.get_bybit_client = lambda: mock_client
        obj.erro_msg = MagicMock()
        obj.log_msg = MagicMock()
        obj._abortar_se_erro_autenticacao_api = types.MethodType(
            EngineMixin._abortar_se_erro_autenticacao_api, obj
        )
        params = {
            "symbol": "BTCUSDT",
            "side": "BUY",
            "type": "MARKET",
            "quantity": 0.001,
        }
        await EngineMixin._enviar_ordem_ws(obj, "order.place", params)

    with pytest.raises(FailedRequestError):
        asyncio.run(_run())
