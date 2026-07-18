"""Attribution / pricing (SPEC Sec.8).

An order's reported fill price (PER LEG) is the quantity-weighted VWAP blend of THREE sources:
  1. crossed qty    -> the synced BBO-mid at the cross instant (INV4)            [from net_leg]
  2. market qty     -> the order's realized TWAP VWAP from the websocket          [engine true-up,
                       already split pro-rata by scheduled participation, Sec.8]
  3. protected tail -> the standalone order's OWN fills (no cross / no allocation) [carve-out, Sec.7]

The two allocation rules that PRODUCE these components live elsewhere and are deliberately
DIFFERENT:
  * FIFO by arrival_seq decides WHO crosses at the mid (net_leg).
  * pro-rata by scheduled participation splits a blended trail's fills among concurrent
    same-side contributors (engine true-up) -- NOT stream-FIFO.

This module only BLENDS the components an order has accumulated. A component with zero quantity
contributes zero weight, so crossed_qty == 0 never divides by cross (the trap flagged and fixed in
the Step 3 review). Legs are blended INDEPENDENTLY -- a mixed-ratio order can be all-cross on one
leg and cross+market on the other (SPEC S5); per-leg -> spread combination lives in the grading
layer, not here (Sec.8).
"""

from dataclasses import dataclass
from typing import Dict, Iterable, Optional

from .domain import LegId, Order, ProtectedLeg, StandaloneProtectedOrder


@dataclass
class LegFill:
    """The blended fill for one leg of one order, with its components kept visible."""

    leg: LegId
    crossed_qty: float = 0.0
    cross_px: float = 0.0        # avg cross mid = crossed_notional / crossed_qty
    market_qty: float = 0.0
    market_px: float = 0.0       # trail VWAP (this order's pro-rata share)
    protected_qty: float = 0.0
    protected_px: float = 0.0    # standalone (protected-tail) VWAP

    @property
    def total_qty(self) -> float:
        return self.crossed_qty + self.market_qty + self.protected_qty

    @property
    def vwap(self) -> float:
        q = self.total_qty
        if q <= 0:
            return 0.0
        return (self.crossed_qty * self.cross_px
                + self.market_qty * self.market_px
                + self.protected_qty * self.protected_px) / q


def leg_fill(order: Order, leg: LegId,
             protected_leg: Optional[ProtectedLeg] = None) -> LegFill:
    """Blend one leg's three price sources for ``order`` (SPEC Sec.8)."""
    lt = order.legs[leg]
    cross_px = (lt.crossed_notional / lt.crossed_qty) if lt.crossed_qty > 0 else 0.0
    lf = LegFill(
        leg=leg,
        crossed_qty=lt.crossed_qty, cross_px=cross_px,
        market_qty=lt.filled_qty, market_px=lt.vwap_px,
    )
    if protected_leg is not None:
        lf.protected_qty = protected_leg.filled_qty
        lf.protected_px = protected_leg.vwap_px
    return lf


def order_fills(order: Order,
                standalones: Iterable[StandaloneProtectedOrder] = ()) -> Dict[LegId, LegFill]:
    """Per-leg blended fills for ``order`` (folds in its standalone protected-tail legs, if any)."""
    pleg_by_leg: Dict[LegId, ProtectedLeg] = {}
    for spo in standalones:
        if spo.owner_order_id != order.order_id:
            continue
        for leg, pl in spo.legs.items():
            pleg_by_leg[leg] = pl
    return {leg: leg_fill(order, leg, pleg_by_leg.get(leg)) for leg in order.legs}
