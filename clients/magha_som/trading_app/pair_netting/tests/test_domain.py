"""Step 1 verification -- domain types (SPEC Sec.3).

Asserts:
  * residual_on / LegTarget.residual == qty - filled - crossed (HC4 / INV3 mechanics).
  * sign(BUY)=+1, sign(SELL)=-1.
  * elapsed / remaining_time arithmetic.
  * The mixed-ratio S5 shape is representable: an order can be "crossed-complete on
    leg A" while "still working naked on leg B" -- per-leg state, not spread units.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402  (sys.path set in _util)

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId,
    LegTarget,
    Order,
    OrderState,
    ConsolidatedTrail,
    TrailLeg,
    StandaloneProtectedOrder,
    ProtectedLeg,
    Contribution,
    ResidualOwner,
    ResidualSpec,
    sign,
)
from utils.zmq_server_schema import SideEnum  # noqa: E402


def _mk_order(order_id, seq, start_ts, horizon_s, legs):
    return Order(
        order_id=order_id,
        arrival_seq=seq,
        arrival_ts=start_ts,
        start_ts=start_ts,
        horizon_s=horizon_s,
        legs=legs,
    )


def test_sign():
    banner("sign")
    check(sign(SideEnum.BUY) == 1, "sign(BUY) must be +1")
    check(sign(SideEnum.SELL) == -1, "sign(SELL) must be -1")
    ok()


def test_residual_is_target_minus_actual():
    banner("residual = target - actual (HC4)")
    lt = LegTarget(side=SideEnum.BUY, qty=5.0, filled_qty=1.0, crossed_qty=2.0)
    check(approx(lt.residual, 2.0), f"residual want 2.0 got {lt.residual}")

    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    o = _mk_order("o1", 1, start, 300, {LegId.LEG_A: lt})
    check(approx(o.residual_on(LegId.LEG_A), 2.0), "residual_on must mirror LegTarget.residual")

    # Mutating actuals (true-up) recomputes residual absolutely, not incrementally.
    lt.filled_qty = 3.0
    lt.crossed_qty = 2.0
    check(approx(o.residual_on(LegId.LEG_A), 0.0), "after fills, residual must be 0.0 (5-3-2)")
    ok()


def test_clock_helpers():
    banner("elapsed_min / remaining_min / horizon_min")
    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    o = _mk_order("o1", 1, start, 300, {LegId.LEG_A: LegTarget(SideEnum.BUY, 1.0)})

    check(approx(o.horizon_min, 5.0), "horizon_min of 300s must be 5.0")
    now = start + dt.timedelta(seconds=60)
    check(approx(o.elapsed_min(now), 1.0), "elapsed @ +60s must be 1.0 min")
    check(approx(o.remaining_min(now), 4.0), "remaining @ +1min of 5min must be 4.0 min")

    # Sub-second :05 jitter must be rounded away (resolve firing at :05.4, not :05.0).
    jitter = start + dt.timedelta(seconds=60.4)
    check(approx(o.elapsed_min(jitter), 1.0), "elapsed must round +60.4s jitter to 1.0")
    check(approx(o.remaining_min(jitter), 4.0), "remaining must round +60.4s jitter to 4.0")

    # Before start -> elapsed clamps to 0.
    check(approx(o.elapsed_min(start - dt.timedelta(seconds=10)), 0.0), "elapsed must clamp >= 0")

    # Overrun -> remaining_min goes negative (meaningful for <1min PROTECTED test).
    over = start + dt.timedelta(seconds=420)  # 7 min into a 5 min order
    check(approx(o.remaining_min(over), -2.0), "remaining_min @ +7min of 5min must be -2.0")
    ok()


def test_s5_half_complete_half_working_representable():
    """SPEC S5: order is crossed-complete on BTC (leg A) but still works naked SELL 400 ETH (leg B).

    The model MUST hold this without collapsing to spread units.
    """
    banner("S5 mixed-ratio half-complete/half-working shape")
    start = dt.datetime(2026, 1, 1, 12, 0, 5)

    # Leg A (BTC): target 4, fully crossed -> residual 0, fully_crossed flag set.
    leg_a = LegTarget(side=SideEnum.BUY, qty=4.0, crossed_qty=4.0)
    leg_a.fully_crossed_this_resolve = True
    # Leg B (ETH): target 4000, crossed 3600 -> residual 400 working naked, flag NOT set.
    leg_b = LegTarget(side=SideEnum.SELL, qty=4000.0, crossed_qty=3600.0)

    o1 = _mk_order("o1", 1, start, 300, {LegId.LEG_A: leg_a, LegId.LEG_B: leg_b})

    check(approx(o1.residual_on(LegId.LEG_A), 0.0), "leg A residual must be 0 (crossed-complete)")
    check(approx(o1.residual_on(LegId.LEG_B), 400.0), "leg B residual must be 400 (naked working)")
    check(o1.legs[LegId.LEG_A].fully_crossed_this_resolve is True, "leg A full-cross flag set")
    check(o1.legs[LegId.LEG_B].fully_crossed_this_resolve is False, "leg B full-cross flag NOT set")
    # Not COMPLETE: COMPLETE requires fully crossed on EVERY leg (INV7) -- proven in Step 3/4.
    check(o1.state == OrderState.ACTIVE, "order with a naked leg must NOT be COMPLETE")

    # The two legs even have opposite sides -> definitively not a single spread unit.
    check(o1.legs[LegId.LEG_A].side != o1.legs[LegId.LEG_B].side, "legs are independent, opposite sides")
    ok()


def test_trail_and_protected_containers():
    banner("combo trail / protected / residual containers")
    trail = ConsolidatedTrail()
    check(trail.is_working is False, "fresh trail is not working")
    trail.venue_order_id = "v1"
    trail.legs = {LegId.LEG_A: TrailLeg(side=SideEnum.BUY, qty=2.0, contributing_order_ids=["o1"])}
    check(trail.is_working is True, "trail with venue id is working")
    trail.clear()
    check(trail.is_working is False and trail.legs == {}, "cleared trail resets")

    spo = StandaloneProtectedOrder(
        venue_order_id="p1", owner_order_id="o9", end_ts=dt.datetime(2026, 1, 1, 12, 2, 5),
        legs={LegId.LEG_A: ProtectedLeg(side=SideEnum.BUY, qty=1.5)},
    )
    check(spo.owner_order_id == "o9" and approx(spo.legs[LegId.LEG_A].qty, 1.5),
          "standalone combo tracks owner + per-leg remainder")

    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    o = _mk_order("o1", 7, start, 300, {LegId.LEG_A: LegTarget(SideEnum.BUY, 3.0)})
    c = Contribution(order=o, side=SideEnum.BUY, rem=3.0)
    check(c.arrival_seq == 7, "Contribution exposes arrival_seq for FIFO")

    empty = ResidualSpec.empty()
    check(empty.side is None and approx(empty.qty, 0.0) and empty.owners == [], "empty residual")
    spec = ResidualSpec(side=SideEnum.BUY, qty=2.0, owners=[ResidualOwner(order=o, rem=2.0)])
    check(len(spec.owners) == 1 and spec.owners[0].order.order_id == "o1", "residual owner wired")
    ok()


def main():
    test_sign()
    test_residual_is_target_minus_actual()
    test_clock_helpers()
    test_s5_half_complete_half_working_representable()
    test_trail_and_protected_containers()
    print("\nStep 1 (domain types): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
