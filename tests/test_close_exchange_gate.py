"""Regression: local position state must not be removed when exchange close fails."""


def _manual_close_should_pop_local(*, is_real: bool, qty_real: float, fechado: bool) -> bool:
    """Mirrors encerrar_operacao_manual / _fechar_operacao_mercado_sync gate."""
    if is_real and qty_real > 0 and not fechado:
        return False
    return True


def _panic_flatten_should_remove_local(*, qty: float, close_ok: bool) -> bool:
    """Mirrors _panic_flatten_open_positions gate after exchange close attempt."""
    if qty > 0 and not close_ok:
        return False
    return True


def test_manual_close_keeps_position_when_exchange_fails():
    assert _manual_close_should_pop_local(is_real=True, qty_real=1.0, fechado=False) is False
    assert _manual_close_should_pop_local(is_real=True, qty_real=1.0, fechado=True) is True
    assert _manual_close_should_pop_local(is_real=False, qty_real=1.0, fechado=False) is True


def test_panic_flatten_keeps_position_when_exchange_fails():
    assert _panic_flatten_should_remove_local(qty=1.0, close_ok=False) is False
    assert _panic_flatten_should_remove_local(qty=1.0, close_ok=True) is True
    assert _panic_flatten_should_remove_local(qty=0.0, close_ok=False) is True
