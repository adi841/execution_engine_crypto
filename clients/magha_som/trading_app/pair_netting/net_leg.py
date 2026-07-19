"""net_leg -- per-leg internal crossing + FIFO match + residual (SPEC Sec.6, HC2/HC3).

The single most error-prone routine in the system (per the spec: "the part most likely to be
implemented wrong"). For ONE leg, independently, it:

  * computes ``cross_qty = min(total_buy, total_sell)`` -- per-leg min(), NOT spread-unit
    netting (HC3 / INV6); models MAY send different ratios per leg;
  * FIFO-matches buys against sells at the single synced ``mid`` -- oldest ``arrival_seq``
    first (SPEC Sec.8 cross allocation); every cross settles at the SAME mid (INV4);
  * sets each order's ``fully_crossed_this_resolve`` flag, which feeds the
    COMPLETE-iff-fully-crossed-on-EVERY-leg rule (INV7, applied by the engine);
  * returns the residual on the larger side, with its uncrossed owners (SPEC Sec.6 step 8).

Legs net independently: an order can be the larger side on one leg and the smaller on the
other, ending up crossed-complete on one leg while a naked residual works the other (SPEC S5).
This routine NEVER collapses the two legs into spread units.

Crossing is instantaneous at the mid (INV4) -- it does not touch the order book and is not
paced. Only the residual returned here is later worked as a TWAP by the engine.
"""

from dataclasses import dataclass
from typing import Dict, List

from utils.zmq_server_schema import SideEnum

from .domain import Contribution, LegId, ResidualOwner, ResidualSpec

# Numerical tolerance for "is this quantity positive / fully matched". Sub-lot dust handling
# (DONE_WITH_SHORTFALL etc.) is the engine's concern (SPEC Sec.9); here we only need to avoid
# float-noise comparisons.
EPS = 1e-9


@dataclass
class NetLegResult:
    """Outcome of netting one leg (consumed by the engine for re-pace + snapshot)."""

    leg: LegId
    mid: float
    cross_qty: float            # quantity matched internally on EACH side at `mid` (INV6)
    residual: ResidualSpec      # net leftover on the larger side -> what the trail will work


def _fifo_assign(contribs: List[Contribution], leg: LegId, to_cross: float, mid: float) -> Dict[int, float]:
    """Cross ``to_cross`` across one side's ``contribs`` (sorted oldest arrival_seq first).

    Mutates each matched order's leg target (``crossed_qty += m``,
    ``crossed_notional += m * mid``) and returns ``{id(contribution): matched_amount}``.
    Oldest orders are crossed to the hilt before younger ones get any (FIFO, SPEC Sec.8).
    """
    matched: Dict[int, float] = {}
    remaining = to_cross
    for c in contribs:
        m = min(remaining, c.rem) if remaining > EPS else 0.0
        if m > 0.0:
            lt = c.order.legs[leg]
            lt.crossed_qty += m
            lt.crossed_notional += m * mid
            remaining -= m
        matched[id(c)] = m
    return matched


def net_leg(leg: LegId, contributions: List[Contribution], mid: float) -> NetLegResult:
    """Net one leg: cross opposing flow at ``mid``, return the residual on the larger side.

    ``contributions`` are the ACTIVE orders' per-leg rows (each ``rem`` = target - actual).
    ``mid`` is the synced BBO-mid sampled once at this re-solve instant (the engine samples it,
    same timestamp across legs -- INV4). PROTECTED orders are excluded by the engine (INV8).
    """
    # arrival_seq is the FIFO key (SPEC Sec.8); it is monotonic/unique per spec, but order_id is
    # a deterministic secondary tiebreak so partial-cross allocation never depends on the caller's
    # list order even if two rows ever share a seq.
    buys = sorted([c for c in contributions if c.side == SideEnum.BUY and c.rem > EPS],
                  key=lambda c: (c.arrival_seq, c.order.order_id))
    sells = sorted([c for c in contributions if c.side == SideEnum.SELL and c.rem > EPS],
                   key=lambda c: (c.arrival_seq, c.order.order_id))

    total_buy = sum(c.rem for c in buys)
    total_sell = sum(c.rem for c in sells)
    cross_qty = min(total_buy, total_sell)   # per-leg min() -- HC3 / INV6

    # FIFO cross at the single synced mid (INV4). Each side crosses `cross_qty` in total.
    matched_buy = _fifo_assign(buys, leg, cross_qty, mid)
    matched_sell = _fifo_assign(sells, leg, cross_qty, mid)

    # Per-leg full-cross flag: True ONLY when THIS resolve's cross eliminated the order's entire
    # pre-cross residual on this leg. A contribution with rem <= EPS (already done, fully
    # MARKET-filled, or OVERSHOT with rem < 0) did NOT cross-complete this resolve and stays
    # False -- otherwise a market-filled / overshot order could masquerade as cross-completed,
    # be wrongly driven to COMPLETE-via-cross (INV7) and mispriced off zero crossed_notional, or
    # skip the Sec.9 overshoot alert. The engine decides terminal state from residuals + a
    # SEPARATE overshoot check (Steps 4/9); it MUST NOT rely on this flag alone to COMPLETE a
    # market-finished order. (Hardened per the Step 3 adversarial review.)
    matched = {**matched_buy, **matched_sell}
    for c in contributions:
        lt = c.order.legs[leg]
        lt.fully_crossed_this_resolve = (c.rem > EPS) and (matched.get(id(c), 0.0) >= c.rem - EPS)

    # Residual = leftover on the larger side, owned by that side's still-uncrossed orders.
    # sum(owners.rem) == residual.qty by construction (up to float tolerance). With >1 owner the
    # residual leg is shared pro-rata by scheduled participation later (SPEC Sec.6 / Step 5).
    net = total_buy - total_sell
    if net > EPS:
        owners = [ResidualOwner(order=c.order, rem=c.rem - matched_buy[id(c)])
                  for c in buys if (c.rem - matched_buy[id(c)]) > EPS]
        residual = ResidualSpec(side=SideEnum.BUY, qty=net, owners=owners)
    elif net < -EPS:
        owners = [ResidualOwner(order=c.order, rem=c.rem - matched_sell[id(c)])
                  for c in sells if (c.rem - matched_sell[id(c)]) > EPS]
        residual = ResidualSpec(side=SideEnum.SELL, qty=-net, owners=owners)
    else:
        residual = ResidualSpec.empty()

    return NetLegResult(leg=leg, mid=mid, cross_qty=cross_qty, residual=residual)
