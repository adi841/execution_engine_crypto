"""Step 4 verification -- resolve orchestration (SPEC Sec.6 steps 1-9) end-to-end vs fakes.

  * S1 consolidation: two same-side orders -> ONE trail/leg running at the SUM of per-order rates.
  * S2/S3/S5 cross -> COMPLETE: the smaller/fully-crossed order COMPLETEs; the residual works on.
  * S6 carve-out: a <60s order -> PROTECTED standalone (never cancelled), excluded from netting;
    the new order's trail and the standalone coexist on the same leg, OPPOSITE directions.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId, LegTarget, Order, OrderState,
)
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MID_A, MID_B = 50000.0, 3000.0


def _mins(t0, m):
    return t0 + dt.timedelta(minutes=m)


def _engine(legs):
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, MID_A - 1, MID_A + 1)
    md.set(B, MID_B - 1, MID_B + 1)
    cfg = EngineConfig(min_lot={A: 0.001, B: 0.001}, legs=legs)
    return PairNettingEngine(cfg, venue, md, fills, clk, alert), venue, md, fills


def _o2(oid, seq, start, horizon_s, side_a, qty_a, side_b, qty_b):
    legs = {A: LegTarget(side=side_a, qty=qty_a), B: LegTarget(side=side_b, qty=qty_b)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s, legs=legs)


def _o1(oid, seq, start, horizon_s, side, qty):
    legs = {A: LegTarget(side=side, qty=qty)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s, legs=legs)


# --------------------------------------------------------------------------- #
def test_s1_consolidation_combined_rate():
    banner("S1 consolidation -> one trail/leg at combined rate")
    eng, venue, md, fills = _engine(legs=(A,))

    # R1: order1 BUY 5 over 5 min, alone.
    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v1 = s1.trail_vid
    check(approx(s1.trail[A]["qty"], 5.0) and s1.trail[A]["side"] == BUY, "R1 trail BUY 5 (paced over 5min)")

    # order1 fills 1.0 on schedule over the first minute.
    fills.set(v1, A, 1.0, MID_A)

    # R2: order2 BUY 3 over 3 min arrives.
    o2 = _o1("o2", 2, _mins(T0, 1), 180, BUY, 3.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check(approx(o1.legs[A].filled_qty, 1.0), "true-up: order1 filled 1.0 from its trail")
    check(approx(o1.residual_on(A), 4.0), "order1 residual 4.0 (target-actual)")
    # breakpoint = order2 end (T0+4m) -> slice 3 min; combined pace = 4/4 + 3/3 = 2.0/min.
    check(approx(s2.trail[A]["qty"], 6.0), f"R2 trail qty 6.0 (2.0/min * 3min), got {s2.trail[A]['qty']}")
    slice_min = (s2.breakpoint - _mins(T0, 1)).total_seconds() / 60.0
    rate = s2.trail[A]["qty"] / slice_min
    check(approx(rate, 2.0), f"combined slice rate 2.0/min == sum of per-min rates (1.0+1.0), got {rate}")
    check(set(s2.trail[A]["contributing"]) == {"o1", "o2"}, "trail consolidates both orders")
    check(len(venue.live_submits()) == 1, "open-order count reduced to 1 combo")
    check(v1 in venue.cancels, "R1 trail cancelled (HC5 cancel-replace)")
    ok()


def test_s2_cross_smaller_completes():
    banner("S2 cross: smaller opposite order COMPLETEs, residual works on")
    eng, venue, md, fills = _engine(legs=(A, B))

    o1 = _o2("o1", 1, T0, 300, BUY, 5.0, SELL, 5000.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    fills.set(s1.trail_vid, A, 1.0, MID_A)        # 1 BTC filled
    fills.set(s1.trail_vid, B, 1000.0, MID_B)     # 1000 ETH filled

    o2 = _o2("o2", 2, _mins(T0, 1), 120, SELL, 2.0, BUY, 2000.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check("o2" in s2.newly_completed, "order2 COMPLETE (fully crossed both legs)")
    check(eng.completed["o2"].state == OrderState.COMPLETE, "order2 state COMPLETE")
    check(approx(o2.legs[A].crossed_qty, 2.0) and approx(o2.legs[B].crossed_qty, 2000.0), "order2 crossed 2/2000 at mid")
    check("o1" in eng.active_orders, "order1 still ACTIVE")
    check(approx(o1.residual_on(A), 2.0) and approx(o1.residual_on(B), 2000.0), "order1 residual 2 BTC / 2000 ETH")
    check(s2.trail[A]["side"] == BUY and approx(s2.trail[A]["qty"], 2.0), "order1 BTC residual trail BUY 2")
    check(s2.trail[B]["side"] == SELL and approx(s2.trail[B]["qty"], 2000.0), "order1 ETH residual trail SELL 2000")
    ok()


def test_s3_net_flips_completes():
    banner("S3 net flips: order1 COMPLETEs, order2 residual works on")
    eng, venue, md, fills = _engine(legs=(A, B))

    o1 = _o2("o1", 1, T0, 300, BUY, 5.0, SELL, 5000.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    fills.set(s1.trail_vid, A, 1.0, MID_A)
    fills.set(s1.trail_vid, B, 1000.0, MID_B)

    o2 = _o2("o2", 2, _mins(T0, 1), 300, SELL, 5.0, BUY, 5000.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check("o1" in s2.newly_completed, "order1 COMPLETE (fully crossed both legs)")
    check(approx(o1.legs[A].crossed_qty, 4.0) and approx(o1.legs[B].crossed_qty, 4000.0), "order1 crossed 4/4000")
    check("o2" in eng.active_orders, "order2 ACTIVE")
    check(approx(o2.residual_on(A), 1.0) and approx(o2.residual_on(B), 1000.0), "order2 residual SELL 1 BTC / BUY 1000 ETH")
    check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 1.0), "BTC residual trail SELL 1 (net flipped)")
    check(s2.trail[B]["side"] == BUY and approx(s2.trail[B]["qty"], 1000.0), "ETH residual trail BUY 1000")
    ok()


def test_s5_mixed_ratio_naked_leg():
    banner("S5 mixed ratio: order2 COMPLETE, order1 works a naked leg")
    eng, venue, md, fills = _engine(legs=(A, B))

    # Both fresh, same minute -> cross at one mid, no early market (S5 / S4 symmetry).
    o1 = _o2("o1", 1, T0, 300, BUY, 4.0, SELL, 4000.0)     # 1:1000
    o2 = _o2("o2", 2, T0, 300, SELL, 4.0, BUY, 3600.0)     # 1:900
    eng.intake(o1)
    eng.intake(o2)
    s = eng.resolve(T0)

    check("o2" in s.newly_completed, "order2 COMPLETE (fully crossed both legs)")
    check("o1" in eng.active_orders, "order1 ACTIVE (still working a naked leg)")
    check(approx(o1.residual_on(A), 0.0), "order1 BTC fully crossed -> residual 0")
    check(approx(o1.residual_on(B), 400.0), "order1 ETH naked residual 400")
    check(s.trail[A] is None, "no BTC trail (net 0 -> no market trade)")
    check(s.trail[B]["side"] == SELL and approx(s.trail[B]["qty"], 400.0), "ETH trail SELL 400 (naked leg)")
    ok()


def test_s6_protected_carveout_antinetting():
    banner("S6 protect-time: trail ADOPTED (never cancelled) + 2-order overlap + anti-netting")
    # A6-gate rule (2026-07-21): a trail carrying protected qty is ADOPTED, not cancel+carved.
    eng, venue, md, fills = _engine(legs=(A,))

    # order1 BUY 3 BTC, 2 min, started 12:00:05.
    o1 = _o1("o1", 1, T0, 120, BUY, 3.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v_trail1 = s1.trail_vid
    fills.set(v_trail1, A, 1.5, MID_A)               # filled 1.5 of 3 over the first minute

    # 12:01:05: order2 SELL 5 BTC arrives; order1 now has exactly 60s left -> PROTECTED.
    o2 = _o1("o2", 2, _mins(T0, 1), 300, SELL, 5.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check(o1.state == OrderState.PROTECTED and "o1" in eng.protected_orders, "order1 -> PROTECTED")
    check("o1" not in eng.active_orders, "order1 excluded from active netting set (INV8)")
    check(s2.newly_adopted == [v_trail1], "order1's running combo ADOPTED (A6-gate rule)")
    check(v_trail1 not in venue.cancels, "the protected-qty combo is NEVER cancelled (INV5, extended)")
    ac = eng.adopted[0]
    check(ac.protected_owner_ids == ["o1"] and approx(ac.shares[A]["o1"].open_qty, 1.5),
          "adopted open share = order1 remainder 1.5")
    check(ac.deadline is None, "unshared adoption -> no backstop deadline (venue extends)")
    check(approx(s2.cross_qty[A], 0.0), "anti-netting: order2 does NOT cross the protected tail (Sec.7)")

    # order2 placed as the consolidated SELL trail; adopted BUY combo coexists -> two BTC venue
    # orders, opposite sides (same Sec.7 coexistence as the old standalone, new mechanism).
    check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 5.0), "order2 trail SELL 5")
    live = venue.live_submits()
    check(len(live) == 2, f"two BTC venue orders coexist (adopted + trail), got {len(live)}")
    sides = {venue.leg_side(s["vid"], A) for s in live}
    check(sides == {BUY, SELL}, "they trade OPPOSITE directions (anti-netting tolerated, Sec.7)")

    # order1's tail keeps filling on the ADOPTED combo (delta-ingested at later resolves).
    fills.set(v_trail1, A, 3.0, MID_A + 2.5)         # cum avg -> delta 1.5 priced at MID_A+5
    eng.resolve(_mins(T0, 2))
    check(approx(o1.legs[A].filled_qty, 3.0), f"tail delta-ingested once, got {o1.legs[A].filled_qty}")
    check(v_trail1 not in venue.cancels, "adopted combo still never cancelled after later resolves")

    # Venue reports the adopted combo done -> the protected owner settles COMPLETE.
    done = eng.sweep_venue_complete(v_trail1, _mins(T0, 2))
    check(set(done) == {"o1"} and eng.completed["o1"].state == OrderState.COMPLETE,
          "owner settles via the venue order_completed sweep")
    ok()


def main():
    test_s1_consolidation_combined_rate()
    test_s2_cross_smaller_completes()
    test_s3_net_flips_completes()
    test_s5_mixed_ratio_naked_leg()
    test_s6_protected_carveout_antinetting()
    print("\nStep 4 (resolve orchestration): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
