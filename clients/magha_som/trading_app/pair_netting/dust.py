"""Dust & under-fill shortfall allocation (SPEC Sec.9).

Two rules:
  * Under-fill dust -- if an order's residual falls below ``min_lot``, the order is marked
    DONE_WITH_SHORTFALL (the engine does this in step 7). Sub-lot noise; the model is left
    fractionally unhedged.
  * Grouped-order dust allocation = FIXED-ORDER FIFO -- when a placed order groups N models and
    some quantity dusts out, the LAST model (by fixed order, e.g. the 100th) bears the shortfall.
    Fixed, NOT rotated -- sub-lot size makes any systematic disadvantage negligible (Sec.9/Sec.12).
"""

from typing import List

EPS = 1e-9


def allocate_grouped_fifo(intended: List[float], executed: float) -> List[float]:
    """Allocate ``executed`` across ordered per-model ``intended`` quantities (fixed-order FIFO).

    Front models receive their full intended quantity; the LAST model(s) absorb any shortfall.
    Returns a list of allocated quantities aligned with ``intended`` (sum == executed, clamped >= 0).
    """
    out: List[float] = []
    remaining = max(executed, 0.0)
    for qty in intended:
        a = min(qty, remaining)
        out.append(a)
        remaining -= a
    return out


def shortfall_bearers(intended: List[float], allocated: List[float], eps: float = EPS) -> List[int]:
    """Indices of models allocated strictly less than intended -- i.e. those bearing the shortfall.

    Under fixed-order FIFO these are the trailing models (typically just the last one for sub-lot
    dust).
    """
    return [i for i, (q, a) in enumerate(zip(intended, allocated)) if q - a > eps]
