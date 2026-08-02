"""Single-leg (sleg) engine verification -- the 1-leg cross/lifecycle shapes that until now
only existed as 2-leg scenarios. The engine core is leg-count generic; these lock down the
single-asset netting semantics the magha sleg path relies on:

  * SL-A4 perfect offset: two fresh opposing singles fully cross -> BOTH COMPLETE with ZERO
    venue footprint (no combo ever placed) at one synced mid.
  * SL-A3 mixed directions: cross = min(buy, sell) assigned FIFO by arrival_seq; residual
    consolidates into ONE trail.
  * SL-B2 blend: a mid-flight opposing smaller order crosses against the TRUED-UP residual;
    the survivor's attribution blends cross@mid with market fills (INV2 conservation).
  * SL-B3 clean net flip: the survivor flips the trail direction; old trail cancelled (HC5).
  * SL-B4 exact offset mid-flight: both wiped -> no replacement trail at all.
  * SL-A7 sub-lot: DONE_WITH_SHORTFALL at the first resolve, zero venue footprint.
  * SL-B6 flip-flop: three windows, <=1 live trail after every resolve (INV1).
  * SL-A2 pro-rata: grouped same-side singles share trail fills by scheduled pace.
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
A = LegId.LEG_A
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MID_A = 50000.0


def _mins(t0, m):
    return t0 + dt.timedelta(minutes=m)


def _engine():
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, MID_A - 1, MID_A + 1)
    cfg = EngineConfig(min_lot={A: 0.001}, legs=(A,))
    return PairNettingEngine(cfg, venue, md, fills, clk, alert), venue, md, fills


def _o1(oid, seq, start, horizon_s, side, qty):
    legs = {A: LegTarget(side=side, qty=qty)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s, legs=legs)


# --------------------------------------------------------------------------- #
def test_sl_perfect_offset_zero_venue():
    banner("SL-A4 perfect offset: full cross, both COMPLETE, ZERO venue footprint")
    eng, venue, md, fills = _engine()

    eng.intake(_o1("o1", 1, T0, 300, BUY, 2.0))
    eng.intake(_o1("o2", 2, T0, 300, SELL, 2.0))
    s = eng.resolve(T0)

    check(approx(s.cross_qty[A], 2.0), f"cross 2.0 at one mid, got {s.cross_qty[A]}")
    check(set(s.newly_completed) == {"o1", "o2"}, "both orders COMPLETE in the same resolve")
    check(s.trail[A] is None and s.trail_vid is None, "no residual -> no trail")
    check(len(venue.submits) == 0, "ZERO venue orders placed (fully internalized)")
    for oid in ("o1", "o2"):
        lf = eng.attribution(oid)[A]
        check(approx(lf.crossed_qty, 2.0) and approx(lf.market_qty, 0.0),
              f"{oid} 100% crossed, 0 market")
        check(approx(lf.vwap, MID_A), f"{oid} vwap == mid {MID_A}, got {lf.vwap}")
    ok()


def test_sl_mixed_directions_fifo():
    banner("SL-A3 mixed directions: cross=min(buy,sell) FIFO, residual -> one trail")
    eng, venue, md, fills = _engine()

    eng.intake(_o1("o1", 1, T0, 300, BUY, 1.0))
    eng.intake(_o1("o2", 2, T0, 300, BUY, 2.0))
    eng.intake(_o1("o3", 3, T0, 300, BUY, 1.0))
    eng.intake(_o1("o4", 4, T0, 300, SELL, 1.5))
    eng.intake(_o1("o5", 5, T0, 300, SELL, 0.5))
    s = eng.resolve(T0)

    check(approx(s.cross_qty[A], 2.0), f"cross = min(4 buy, 2 sell) = 2.0, got {s.cross_qty[A]}")
    check(set(s.newly_completed) == {"o1", "o4", "o5"},
          f"o1 (FIFO first buy) + both sells COMPLETE, got {s.newly_completed}")
    o2, o3 = eng.active_orders["o2"], eng.active_orders["o3"]
    check(approx(eng.completed["o1"].legs[A].crossed_qty, 1.0), "o1 fully crossed (FIFO)")
    check(approx(o2.legs[A].crossed_qty, 1.0), "o2 partially crossed 1.0 (FIFO second)")
    check(approx(o3.legs[A].crossed_qty, 0.0), "o3 crossed nothing (FIFO last)")
    check(s.trail[A]["side"] == BUY and approx(s.trail[A]["qty"], 2.0),
          f"one consolidated BUY 2.0 trail, got {s.trail[A]}")
    check(set(s.trail[A]["contributing"]) == {"o2", "o3"}, "trail owned by the residual buys")
    for oid in ("o1", "o4", "o5"):
        check(approx(eng.attribution(oid)[A].vwap, MID_A), f"{oid} pure-mid vwap")
    ok()


def test_sl_s2_blend():
    banner("SL-B2 blend: mid-flight cross vs trued-up residual; survivor blends 3 sources")
    eng, venue, md, fills = _engine()

    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v1 = s1.trail_vid
    check(approx(s1.trail[A]["qty"], 5.0), "R1 trail BUY 5.0")
    fills.set(v1, A, 1.0, 49000.0)                    # 1.0 filled below mid

    o2 = _o1("o2", 2, _mins(T0, 1), 120, SELL, 2.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check(approx(o1.legs[A].filled_qty, 1.0), "true-up: o1 filled 1.0 from v1")
    check("o2" in s2.newly_completed, "o2 fully crossed -> COMPLETE")
    check(approx(s2.cross_qty[A], 2.0), "cross vs trued-up residual (4.0) = 2.0")
    lf2 = eng.attribution("o2")[A]
    check(approx(lf2.vwap, MID_A), f"o2 pure cross-mid vwap {MID_A}, got {lf2.vwap}")
    check(s2.trail[A]["side"] == BUY and approx(s2.trail[A]["qty"], 2.0), "o1 residual trail BUY 2.0")
    v2 = s2.trail_vid
    fills.set(v2, A, 2.0, 51000.0)                    # remaining 2.0 fills above mid

    s3 = eng.resolve(_mins(T0, 5))                    # o1 horizon end (breakpoint)
    check("o1" in s3.newly_completed, "o1 COMPLETE at horizon end")
    lf1 = eng.attribution("o1")[A]
    check(approx(lf1.crossed_qty, 2.0) and approx(lf1.market_qty, 3.0), "o1 = 2 crossed + 3 market")
    want = (2 * MID_A + 1 * 49000.0 + 2 * 51000.0) / 5.0     # 50200
    check(approx(lf1.vwap, want, 1e-6), f"o1 blend vwap {want}, got {lf1.vwap} (INV2)")
    ok()


def test_sl_net_flip_clean():
    banner("SL-B3 clean net flip: survivor flips the trail; old trail cancelled (HC5)")
    eng, venue, md, fills = _engine()

    o1 = _o1("o1", 1, T0, 300, BUY, 3.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v1 = s1.trail_vid
    fills.set(v1, A, 1.0, MID_A)

    o2 = _o1("o2", 2, _mins(T0, 1), 300, SELL, 5.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check("o1" in s2.newly_completed, "o1 COMPLETE (1 market + 2 crossed = 3.0, INV2)")
    lf1 = eng.attribution("o1")[A]
    check(approx(lf1.crossed_qty, 2.0) and approx(lf1.market_qty, 1.0) and approx(lf1.total_qty, 3.0),
          f"o1 fill conservation, got crossed={lf1.crossed_qty} market={lf1.market_qty}")
    check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 3.0),
          f"trail FLIPS to SELL 3.0 (o2 residual), got {s2.trail[A]}")
    check(v1 in venue.cancels, "old BUY trail cancelled (HC5 cancel-replace)")
    ok()


def test_sl_exact_offset_midflight():
    banner("SL-B4 exact offset mid-flight: both wiped, no replacement trail")
    eng, venue, md, fills = _engine()

    o1 = _o1("o1", 1, T0, 300, BUY, 3.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v1 = s1.trail_vid
    fills.set(v1, A, 1.0, MID_A)

    o2 = _o1("o2", 2, _mins(T0, 1), 300, SELL, 2.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))

    check(set(s2.newly_completed) == {"o1", "o2"}, "cross wipes both (trued residual == opposite qty)")
    check(s2.trail[A] is None and s2.trail_vid is None, "no replacement combo placed")
    check(v1 in venue.cancels, "old trail cancelled")
    check(len(venue.live_submits()) == 0, "no live venue orders remain")
    ok()


def test_sl_sublot_immediate_shortfall():
    banner("SL-A7 sub-lot single: DONE_WITH_SHORTFALL at first resolve, zero venue footprint")
    eng, venue, md, fills = _engine()

    eng.intake(_o1("o1", 1, T0, 300, BUY, 0.0005))    # < min_lot 0.001
    s = eng.resolve(T0)

    check("o1" in s.newly_completed, "settled at the FIRST resolve")
    check(eng.completed["o1"].state == OrderState.DONE_WITH_SHORTFALL, "state DONE_WITH_SHORTFALL")
    check(len(venue.submits) == 0, "no venue order ever placed")
    ok()


def test_sl_flip_flop():
    banner("SL-B6 flip-flop: BUY/SELL/BUY across three windows, <=1 live trail throughout (INV1)")
    eng, venue, md, fills = _engine()

    o1 = _o1("o1", 1, T0, 300, BUY, 6.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    v1 = s1.trail_vid
    check(len(venue.live_submits()) == 1, "R1: one live trail")
    fills.set(v1, A, 1.0, MID_A)

    o2 = _o1("o2", 2, _mins(T0, 1), 300, SELL, 8.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))
    check("o1" in s2.newly_completed, "o1 COMPLETE (1 market + 5 crossed)")
    check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 3.0), "trail flips SELL 3.0")
    check(len(venue.live_submits()) == 1, "R2: still exactly one live trail (INV1)")
    v2 = s2.trail_vid
    fills.set(v2, A, 0.5, MID_A)

    o3 = _o1("o3", 3, _mins(T0, 2), 300, BUY, 1.0)
    eng.intake(o3)
    s3 = eng.resolve(_mins(T0, 2))
    check("o3" in s3.newly_completed, "o3 fully crossed against the SELL flow -> COMPLETE")
    lf3 = eng.attribution("o3")[A]
    check(approx(lf3.crossed_qty, 1.0) and approx(lf3.total_qty, 1.0), "o3 INV2: all crossed")
    check(s3.trail[A]["side"] == SELL and approx(s3.trail[A]["qty"], 1.5),
          f"trail re-sized off trued residual (8 - 5 - 0.5 - 1 = 1.5), got {s3.trail[A]}")
    check(len(venue.live_submits()) == 1, "R3: still exactly one live trail (INV1)")
    check(set(s3.trail[A]["contributing"]) == {"o2"}, "surviving SELL owns the trail")
    ok()


def test_sl_three_order_prorata():
    banner("SL-A2 grouped singles: trail fills shared pro-rata by scheduled pace")
    eng, venue, md, fills = _engine()

    eng.intake(_o1("o1", 1, T0, 180, BUY, 0.6))
    eng.intake(_o1("o2", 2, T0, 180, BUY, 1.0))
    eng.intake(_o1("o3", 3, T0, 180, BUY, 0.4))
    s1 = eng.resolve(T0)
    check(approx(s1.trail[A]["qty"], 2.0) and set(s1.trail[A]["contributing"]) == {"o1", "o2", "o3"},
          "ONE consolidated trail BUY 2.0 for the group")
    v1 = s1.trail_vid
    fills.set(v1, A, 2.0, 50100.0)

    s2 = eng.resolve(_mins(T0, 3))                    # shared horizon end
    check(set(s2.newly_completed) == {"o1", "o2", "o3"}, "all three COMPLETE together")
    shares = {oid: eng.attribution(oid)[A] for oid in ("o1", "o2", "o3")}
    check(approx(shares["o1"].market_qty, 0.6, 1e-9) and approx(shares["o2"].market_qty, 1.0, 1e-9)
          and approx(shares["o3"].market_qty, 0.4, 1e-9),
          f"pro-rata by scheduled pace 0.6/1.0/0.4, got "
          f"{[shares[o].market_qty for o in ('o1', 'o2', 'o3')]}")
    for oid, lf in shares.items():
        check(approx(lf.vwap, 50100.0), f"{oid} identical vwap 50100, got {lf.vwap}")
    ok()


def main():
    test_sl_perfect_offset_zero_venue()
    test_sl_mixed_directions_fifo()
    test_sl_s2_blend()
    test_sl_net_flip_clean()
    test_sl_exact_offset_midflight()
    test_sl_sublot_immediate_shortfall()
    test_sl_flip_flop()
    test_sl_three_order_prorata()
    print("\nSingle-leg engine (sleg): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
