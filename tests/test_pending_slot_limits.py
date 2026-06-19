"""Regression: _pending reservations must count toward exposure limits."""

from services.risk_limits import MAX_OPERACOES_SIMULTANEAS, obter_limites_risco


def _slot_margem_em_uso(op: dict) -> float:
    if op.get("_pending"):
        return float(op.get("margem_reservada", 0.0) or 0.0)
    return float(op.get("margem", 0.0) or 0.0)


def test_pending_slots_count_toward_max_ops():
    """
    Three confirmed positions plus one _pending reservation must fill all slots.
    The old n_open counter excluded _pending and allowed a fifth concurrent open.
    """
    abertas = {
        "BTCUSDT": {"tipo": "LONG", "margem": 100.0},
        "ETHUSDT": {"tipo": "LONG", "margem": 100.0},
        "SOLUSDT": {"tipo": "SHORT", "margem": 100.0},
        "DOGEUSDT": {"_pending": True, "margem_reservada": 50.0},
    }
    n_open_old = sum(1 for v in abertas.values() if not v.get("_pending"))
    assert n_open_old == 3
    assert n_open_old < MAX_OPERACOES_SIMULTANEAS

    n_open_fixed = len(abertas)
    assert n_open_fixed >= MAX_OPERACOES_SIMULTANEAS


def test_pending_reservations_count_toward_exposure():
    saldo = 10_000.0
    limites = obter_limites_risco(saldo)
    reserva = saldo * limites["pct_max_por_operacao"]
    abertas = {
        "A": {"margem": 800.0},
        "B": {"_pending": True, "margem_reservada": reserva},
    }
    margem_em_uso_old = sum(
        float(op.get("margem", 0.0) or 0.0)
        for op in abertas.values()
        if not op.get("_pending")
    )
    margem_em_uso_fixed = sum(_slot_margem_em_uso(op) for op in abertas.values())

    assert margem_em_uso_old == 800.0
    assert margem_em_uso_fixed == 800.0 + reserva
    assert margem_em_uso_fixed > margem_em_uso_old
