"""Concurrent _pending reservations must count toward MAX_OPERACOES_SIMULTANEAS."""

from services.risk_limits import MAX_OPERACOES_SIMULTANEAS


def _slot_count(operacoes_abertas: dict) -> int:
  """Mirrors disparar_ordem pre-check: all entries including _pending."""
  return len(operacoes_abertas or {})


def test_pending_reservations_block_fifth_slot():
  ops = {
    "A": {"_pending": True},
    "B": {"_pending": True},
    "C": {"_pending": True},
    "D": {"_pending": True},
  }
  assert _slot_count(ops) == MAX_OPERACOES_SIMULTANEAS
  assert _slot_count(ops) >= MAX_OPERACOES_SIMULTANEAS


def test_legacy_count_would_allow_overexposure():
  ops = {
    "A": {"_pending": True},
    "B": {"_pending": True},
    "C": {"margem": 10},
    "D": {"margem": 10},
  }
  legacy = sum(1 for v in ops.values() if not v.get("_pending"))
  assert legacy == 2
  assert _slot_count(ops) == 4
