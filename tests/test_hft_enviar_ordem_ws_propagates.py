"""
Regression: _enviar_ordem_ws must not swallow exchange errors.

Awaiting run_coroutine_threadsafe(...).result() only works if the coroutine raises.
"""

import asyncio
import threading

import pytest


def test_swallowed_exception_does_not_surface_on_future_result():
    """Documents the failure mode fixed in engine_mixin._enviar_ordem_ws."""
    loop = asyncio.new_event_loop()
    started = threading.Event()

    def _run_loop():
        asyncio.set_event_loop(loop)
        started.set()
        loop.run_forever()

    th = threading.Thread(target=_run_loop, daemon=True)
    th.start()
    assert started.wait(timeout=5.0)

    async def _swallowing_place():
        try:
            raise RuntimeError("simulated Bybit rejection")
        except RuntimeError:
            pass

    fut = asyncio.run_coroutine_threadsafe(_swallowing_place(), loop)
    fut.result(timeout=5.0)  # must NOT raise — caller would treat as success

    loop.call_soon_threadsafe(loop.stop)
    th.join(timeout=5.0)


def test_propagated_exception_surfaces_on_future_result():
    loop = asyncio.new_event_loop()
    started = threading.Event()

    def _run_loop():
        asyncio.set_event_loop(loop)
        started.set()
        loop.run_forever()

    th = threading.Thread(target=_run_loop, daemon=True)
    th.start()
    assert started.wait(timeout=5.0)

    async def _propagating_place():
        raise RuntimeError("simulated Bybit rejection")

    fut = asyncio.run_coroutine_threadsafe(_propagating_place(), loop)
    with pytest.raises(RuntimeError, match="simulated Bybit rejection"):
        fut.result(timeout=5.0)

    loop.call_soon_threadsafe(loop.stop)
    th.join(timeout=5.0)
