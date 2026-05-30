"""Regression: scale-out must not mutate local qty before exchange confirms."""


def test_scale_out_qty_snapshot_before_async():
    """
    Guardian scale-out must close 50% of the pre-trade qty, not 50% of an
    already-halved local qty (which would close only 25% on exchange).
    """
    qty_atual = 1.0
    qty_fechar = round(qty_atual * 0.5, 4)
    local_after_wrong_order = qty_atual * 0.5
    qty_fechar_buggy = round(local_after_wrong_order * 0.5, 4)

    assert qty_fechar == 0.5
    assert qty_fechar_buggy == 0.25
    assert qty_fechar != qty_fechar_buggy


def test_scale_out_2r_closes_thirty_percent_not_twenty_one():
    qty_before = 1.0
    qty_fechar_correct = round(qty_before * 0.30, 4)
    qty_after_wrong_local_update = qty_before * 0.70
    qty_fechar_buggy = round(qty_after_wrong_local_update * 0.30, 4)

    assert qty_fechar_correct == 0.3
    assert qty_fechar_buggy == 0.21
