"""
Regression guard: asyncio.run_coroutine_threadsafe returns a Future whose
errors only surface after result().

The real-account HFT path must await that Future; otherwise the caller can
return success while the exchange call failed (ghost positions).

The coroutine scheduled on the HFT loop must also re-raise after logging;
otherwise result() completes normally even when place_order failed.
"""

import asyncio
import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_REPO = Path(__file__).resolve().parents[1]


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


def test_enviar_ordem_ws_propagates_place_order_failure():
    """_enviar_ordem_ws must not swallow executor errors (or fut.result is useless)."""
    backend = str(_REPO / "backend")
    if backend not in sys.path:
        sys.path.insert(0, backend)

    from engine_mixin import EngineMixin  # noqa: E402

    class _Bot(EngineMixin):
        def get_bybit_client(self):
            c = MagicMock()
            c.place_order.side_effect = RuntimeError("simulated exchange rejection")
            return c

        def erro_msg(self, msg):
            pass

    async def _run():
        bot = _Bot()
        await bot._enviar_ordem_ws(
            "order.place",
            {
                "symbol": "BTCUSDT",
                "side": "BUY",
                "type": "MARKET",
                "quantity": 0.001,
            },
        )

    with pytest.raises(RuntimeError, match="simulated exchange rejection"):
        asyncio.run(_run())
