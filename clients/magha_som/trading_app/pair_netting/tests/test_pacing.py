"""Step 2 verification -- target curve + linear pacing (SPEC Sec.3, HC4, Sec.8).

Asserts:
  * remaining() == target - actual, and agrees with LegTarget.residual (HC4 / INV3).
  * signed_target() is linear, clamped at the horizon, signed by side.
  * scheduled_pace() == residual / remaining_time, and equals the original qty/horizon
    rate when an order is exactly on schedule.
  * S1 pacing claim: combined slice rate == sum of the per-order per-minute rates, and the
    slice quantity == combined_rate * slice_duration.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId,
    LegTarget,
    Order,
)
from clients.magha_som.trading_app.pair_netting import pacing  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

T0 = dt.datetime(2026, 1, 1, 12, 0, 5)


def _order(order_id, seq, start_ts, horizon_s, side, qty, filled=0.0, crossed=0.0):
    lt = LegTarget(side=side, qty=qty, filled_qty=filled, crossed_qty=crossed)
    return Order(order_id=order_id, arrival_seq=seq, arrival_ts=start_ts,
                 start_ts=start_ts, horizon_s=horizon_s, legs={LegId.LEG_A: lt})


def test_remaining_is_hc4():
    banner("remaining = target - actual (HC4)")
    check(approx(pacing.remaining(5.0, 3.0), 2.0), "5-3 must be 2")
    lt = LegTarget(side=SideEnum.BUY, qty=5.0, filled_qty=1.0, crossed_qty=2.0)
    # leg_residual must agree with the domain property (single source of truth).
    check(approx(pacing.leg_residual(lt), lt.residual), "leg_residual must equal LegTarget.residual")
    check(approx(pacing.leg_residual(lt), 2.0), "5-(1+2) must be 2")
    ok()


def test_signed_target_linear_clamped_signed():
    # Evaluated on-grid (integer minutes), the regime in which the engine acts. elapsed_min
    # quantizes to whole minutes, so signed_target steps minute-by-minute (4 * k/5).
    banner("signed_target linear / clamped / signed (on-grid)")
    buy = _order("b", 1, T0, 300, SideEnum.BUY, 4.0)
    check(approx(pacing.signed_target(buy, LegId.LEG_A, T0), 0.0), "frac 0 at start")
    check(approx(pacing.signed_target(buy, LegId.LEG_A, T0 + dt.timedelta(seconds=60)), 0.8), "1min -> +0.8")
    check(approx(pacing.signed_target(buy, LegId.LEG_A, T0 + dt.timedelta(seconds=180)), 2.4), "3min -> +2.4")
    check(approx(pacing.signed_target(buy, LegId.LEG_A, T0 + dt.timedelta(seconds=300)), 4.0), "full -> +4")
    check(approx(pacing.signed_target(buy, LegId.LEG_A, T0 + dt.timedelta(seconds=600)), 4.0), "overrun clamps to +4")

    sell = _order("s", 2, T0, 300, SideEnum.SELL, 4.0)
    check(approx(pacing.signed_target(sell, LegId.LEG_A, T0 + dt.timedelta(seconds=300)), -4.0), "SELL full -> -4")
    ok()


def test_scheduled_pace():
    banner("scheduled_pace = residual / remaining_min (qty per minute)")
    # On-schedule order: pace must equal the original qty-per-minute rate.
    o = _order("o", 1, T0, 300, SideEnum.BUY, 4.0, filled=0.8)  # at +1min, on-schedule fill
    now = T0 + dt.timedelta(seconds=60)
    pace = pacing.scheduled_pace(o, LegId.LEG_A, now)            # residual 3.2 over 4 min
    check(approx(pace, 3.2 / 4.0), "pace must be residual/remaining_min")
    check(approx(pace, 4.0 / 5.0), "on-schedule pace must equal original qty-per-min rate (0.8)")
    ok()


def test_s1_combined_rate_and_slice_qty():
    """SPEC S1: consolidated slice runs at the SUM of the contributors' per-minute rates."""
    banner("S1 combined rate == sum of per-min rates; slice qty == rate * duration")
    now = dt.datetime(2026, 1, 1, 12, 1, 5)  # re-solve when order2 arrives (T0 + 1min)

    # order1: BUY 4 over 5min from T0; on-schedule after 1min -> filled 0.8, residual 3.2 over 4min.
    o1 = _order("o1", 1, T0, 300, SideEnum.BUY, 4.0, filled=0.8)
    # order2: BUY 3 over 3min, fresh at now.
    o2 = _order("o2", 2, now, 180, SideEnum.BUY, 3.0)

    rate1_per_min = pacing.scheduled_pace(o1, LegId.LEG_A, now)
    rate2_per_min = pacing.scheduled_pace(o2, LegId.LEG_A, now)
    check(approx(rate1_per_min, 0.8), f"order1 per-min rate want 0.8 got {rate1_per_min}")
    check(approx(rate2_per_min, 1.0), f"order2 per-min rate want 1.0 got {rate2_per_min}")

    combined_per_min = pacing.combined_pace([o1, o2], LegId.LEG_A, now)
    check(approx(combined_per_min, 1.8), f"combined per-min rate want 1.8 got {combined_per_min}")

    # Next breakpoint = soonest ACTIVE end = order2's end (now + 3min). Slice qty over 180s.
    breakpoint_ts = now + dt.timedelta(seconds=180)
    qty = pacing.slice_target_qty([o1, o2], LegId.LEG_A, now, breakpoint_ts)
    check(approx(qty, 5.4), f"slice qty want 5.4 (1.8/min * 3min) got {qty}")
    ok()


def main():
    test_remaining_is_hc4()
    test_signed_target_linear_clamped_signed()
    test_scheduled_pace()
    test_s1_combined_rate_and_slice_qty()
    print("\nStep 2 (pacing / target curve): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
