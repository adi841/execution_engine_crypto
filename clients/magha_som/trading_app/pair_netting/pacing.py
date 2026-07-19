"""Target curve + linear pacing (SPEC Sec.3, HC4).

Desk pacing is **linear by policy** (HC4). The engine MUST NOT predict the third-party
algo's fill curve; it only reads realized fills and reconciles at each boundary.

Two ideas live here:

1. **Absolute-target sizing (HC4 / INV3).** The residual to work is ALWAYS
   ``target - actual`` -- never a running delta. ``remaining()`` is the single named
   locus of that rule.

2. **Scheduled participation (SPEC Sec.8).** Each order has a linear pace
   ``residual / remaining_min`` (qty per MINUTE). This is the weight used to (a) split a
   blended trail's fills back to concurrent same-side contributors (Step 5 attribution) and
   (b) size each slice so the consolidated trail runs at the *sum* of its contributors'
   per-order rates (Step 4 engine). This is NOT stream-FIFO: every contributor keeps trading
   on its own horizon so no order's clock expires before the queue reaches it.

Time is measured in MINUTES throughout (signals/actions are minute-cadence and horizons are
integer minutes). Durations are still derived from true wall-clock timestamps, so the :05
offset is preserved (SPEC Sec.8 -- never snapped to :00).
"""

import datetime as dt
from typing import Iterable

from .domain import LegId, LegTarget, Order, round_to_min, sign

# Pace is undefined for a zero/negative remaining horizon; clamp the denominator so we
# never divide by zero. ACTIVE orders always have >= 1 min left, so this only guards the
# degenerate/overrun path.
_MIN_REMAINING_MIN = 1e-9


# --------------------------------------------------------------------------- #
# Absolute-target sizing (HC4 / INV3)
# --------------------------------------------------------------------------- #
def remaining(target: float, actual: float) -> float:
    """Residual = target - actual. The ONE expression of HC4 (never a running delta)."""
    return target - actual


def leg_residual(lt: LegTarget) -> float:
    """Per-leg residual via the canonical ``remaining`` rule.

    Equals ``LegTarget.residual`` (kept consistent by the test); actual = market fills +
    internal crosses.
    """
    return remaining(lt.qty, lt.filled_qty + lt.crossed_qty)


# --------------------------------------------------------------------------- #
# Signed linear target curve (SPEC Sec.3)
# --------------------------------------------------------------------------- #
def signed_target(order: Order, leg: LegId, now: dt.datetime) -> float:
    """Signed cumulative target quantity for ``order`` on ``leg`` by time ``now``.

        signed_target(t) = sign(side) * qty * min(elapsed / horizon, 1)

    Linear, clamped at the horizon, signed by side (BUY=+, SELL=-) (SPEC Sec.3).
    """
    lt = order.legs[leg]
    if order.horizon_s <= 0:
        frac = 1.0
    else:
        frac = min(order.elapsed_min(now) / order.horizon_min, 1.0)
    return sign(lt.side) * lt.qty * frac


# --------------------------------------------------------------------------- #
# Scheduled participation / pacing rate (SPEC Sec.8)
# --------------------------------------------------------------------------- #
def scheduled_pace(order: Order, leg: LegId, now: dt.datetime) -> float:
    """Linear pace (qty per MINUTE) needed to finish this leg's residual on its own horizon.

        pace = residual_on(leg) / remaining_min

    Unsigned (magnitude). This is an order's "scheduled participation" weight (SPEC Sec.8):
    used to split blended same-side fills and to size the consolidated trail's slice. Using
    residual/remaining_min (not qty/horizon) keeps an ahead/behind order self-correcting
    toward its absolute target (HC4) while still finishing on its original wall-clock end.
    """
    rem_min = max(order.remaining_min(now), _MIN_REMAINING_MIN)
    return order.residual_on(leg) / rem_min


def combined_pace(orders: Iterable[Order], leg: LegId, now: dt.datetime) -> float:
    """Sum of per-order paces on a leg (qty per minute).

    For a consolidated trail blending several same-side ACTIVE orders, this is the rate the
    single venue TWAP must run at so the desk trades exactly as much as running them
    concurrently would (SPEC S1: "combined slice rate == sum of the two per-minute rates").
    """
    return sum(scheduled_pace(o, leg, now) for o in orders)


def slice_target_qty(
    orders: Iterable[Order], leg: LegId, now: dt.datetime, breakpoint_ts: dt.datetime
) -> float:
    """Quantity the consolidated trail should work over the current slice.

        qty = combined_pace(orders, leg, now) [qty/min] * slice_minutes(now -> breakpoint)

    i.e. each contributor's per-order rate, summed, applied over the placed-slice horizon
    (now -> next breakpoint, SPEC Sec.8). At the breakpoint the engine re-solves and
    re-places, so longer-horizon orders keep working their tail at their own rate.
    """
    slice_min = round_to_min(max((breakpoint_ts - now).total_seconds() / 60.0, 0.0))
    return combined_pace(orders, leg, now) * slice_min
