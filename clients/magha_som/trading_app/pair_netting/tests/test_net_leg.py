"""Step 3 verification -- net_leg (SPEC Sec.6, HC2/HC3; scenarios S2-S5).

Asserts the EXACT quantity splits, ownership, per-leg full-cross flags, and cross prices for:
  * S2  opposite side, new order smaller than remaining
  * S3  opposite side, new order >= remaining, net flips
  * S4  same-minute opposing arrival (symmetric, no early-market leg)
  * S5  mixed ratio -> naked single-leg residual (HC3 stress)
plus edge cases the §10 happy paths don't cover:
  * FIFO by arrival_seq with a partial cross + multi-owner residual
  * no opposing flow (cross_qty == 0)

leg A = BTC, leg B = ETH. Prices P_* are placeholders; we assert quantity/ownership/flags
exactly and that every cross settles at the one synced mid (INV4).
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    Contribution,
    LegId,
    LegTarget,
    Order,
)
from clients.magha_som.trading_app.pair_netting.net_leg import net_leg  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MID_A = 50000.0   # BTC
MID_B = 3000.0    # ETH


def _order(oid, seq, side_a, qty_a, side_b, qty_b, filled_a=0.0, filled_b=0.0):
    legs = {
        LegId.LEG_A: LegTarget(side=side_a, qty=qty_a, filled_qty=filled_a),
        LegId.LEG_B: LegTarget(side=side_b, qty=qty_b, filled_qty=filled_b),
    }
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=T0, start_ts=T0, horizon_s=300, legs=legs)


def _single_leg(oid, seq, side, qty, filled=0.0):
    legs = {LegId.LEG_A: LegTarget(side=side, qty=qty, filled_qty=filled)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=T0, start_ts=T0, horizon_s=300, legs=legs)


def _contribs(orders, leg):
    return [Contribution(order=o, side=o.legs[leg].side, rem=o.residual_on(leg)) for o in orders]


def _owner_map(spec):
    return {ow.order.order_id: ow.rem for ow in spec.owners}


def _fc(order, leg):
    return order.legs[leg].fully_crossed_this_resolve


def test_s2_smaller_opposite():
    banner("S2 opposite side, new order smaller")
    # o1 spread BUY 5 BTC / SELL 5000 ETH (long BTC, short ETH); 1 BTC / 1000 ETH already filled.
    o1 = _order("o1", 1, BUY, 5.0, SELL, 5000.0, filled_a=1.0, filled_b=1000.0)  # rem A=4, B=4000
    # o2 spread SELL: SELL 2 BTC / BUY 2000 ETH; fresh.
    o2 = _order("o2", 2, SELL, 2.0, BUY, 2000.0)                                  # rem A=2, B=2000

    a = net_leg(LegId.LEG_A, _contribs([o1, o2], LegId.LEG_A), MID_A)
    check(approx(a.cross_qty, 2.0), "BTC cross must be min(4,2)=2")
    check(a.residual.side == BUY and approx(a.residual.qty, 2.0), "BTC residual BUY 2")
    check(_owner_map(a.residual) == {"o1": 2.0}, "BTC residual owned by o1, rem 2")
    check(_fc(o2, LegId.LEG_A) and not _fc(o1, LegId.LEG_A), "o2 fully crossed BTC; o1 not")
    check(approx(o1.legs[LegId.LEG_A].crossed_qty, 2.0) and approx(o2.legs[LegId.LEG_A].crossed_qty, 2.0),
          "both sides crossed 2 BTC")
    check(approx(o2.legs[LegId.LEG_A].crossed_notional, 2.0 * MID_A), "cross priced at mid (INV4)")

    b = net_leg(LegId.LEG_B, _contribs([o1, o2], LegId.LEG_B), MID_B)
    check(approx(b.cross_qty, 2000.0), "ETH cross must be min(4000,2000)=2000")
    check(b.residual.side == SELL and approx(b.residual.qty, 2000.0), "ETH residual SELL 2000")
    check(_owner_map(b.residual) == {"o1": 2000.0}, "ETH residual owned by o1, rem 2000")
    check(_fc(o2, LegId.LEG_B) and not _fc(o1, LegId.LEG_B), "o2 fully crossed ETH; o1 not")
    # o2 fully crossed on BOTH legs -> engine marks COMPLETE (Step 4).
    ok()


def test_s3_ge_remaining_net_flips():
    banner("S3 opposite side, >= remaining, net flips")
    o1 = _order("o1", 1, BUY, 5.0, SELL, 5000.0, filled_a=1.0, filled_b=1000.0)  # rem A=4, B=4000
    o2 = _order("o2", 2, SELL, 5.0, BUY, 5000.0)                                  # rem A=5, B=5000

    a = net_leg(LegId.LEG_A, _contribs([o1, o2], LegId.LEG_A), MID_A)
    check(approx(a.cross_qty, 4.0), "BTC cross min(4,5)=4")
    check(a.residual.side == SELL and approx(a.residual.qty, 1.0), "BTC residual SELL 1 (net flips)")
    check(_owner_map(a.residual) == {"o2": 1.0}, "BTC residual owned by o2, rem 1")
    check(_fc(o1, LegId.LEG_A) and not _fc(o2, LegId.LEG_A), "o1 fully crossed BTC; o2 not")

    b = net_leg(LegId.LEG_B, _contribs([o1, o2], LegId.LEG_B), MID_B)
    check(approx(b.cross_qty, 4000.0), "ETH cross min(4000,5000)=4000")
    check(b.residual.side == BUY and approx(b.residual.qty, 1000.0), "ETH residual BUY 1000")
    check(_owner_map(b.residual) == {"o2": 1000.0}, "ETH residual owned by o2, rem 1000")
    check(_fc(o1, LegId.LEG_B) and not _fc(o2, LegId.LEG_B), "o1 fully crossed ETH; o2 not")
    # o1 fully crossed on BOTH legs -> COMPLETE; o2 residual SELL 1 BTC / BUY 1000 ETH.
    ok()


def test_s4_same_minute_symmetric():
    banner("S4 same-minute opposing arrival (symmetric, no early market)")
    o1 = _order("o1", 1, BUY, 3.0, SELL, 3000.0)   # both fresh, no prior fills
    o2 = _order("o2", 2, SELL, 3.0, BUY, 3000.0)

    a = net_leg(LegId.LEG_A, _contribs([o1, o2], LegId.LEG_A), MID_A)
    check(approx(a.cross_qty, 3.0) and a.residual.side is None and approx(a.residual.qty, 0.0),
          "BTC entirely crossed, no residual")
    check(_fc(o1, LegId.LEG_A) and _fc(o2, LegId.LEG_A), "both fully crossed BTC")

    b = net_leg(LegId.LEG_B, _contribs([o1, o2], LegId.LEG_B), MID_B)
    check(approx(b.cross_qty, 3000.0) and b.residual.side is None, "ETH entirely crossed, no residual")
    check(_fc(o1, LegId.LEG_B) and _fc(o2, LegId.LEG_B), "both fully crossed ETH")
    # No early-market leg for either side (no filled_qty); both COMPLETE.
    ok()


def test_s5_mixed_ratio_naked_leg():
    banner("S5 mixed ratio -> naked single-leg residual")
    o1 = _order("o1", 1, BUY, 4.0, SELL, 4000.0)    # 1:1000
    o2 = _order("o2", 2, SELL, 4.0, BUY, 3600.0)    # 1:900

    a = net_leg(LegId.LEG_A, _contribs([o1, o2], LegId.LEG_A), MID_A)
    check(approx(a.cross_qty, 4.0) and a.residual.side is None, "BTC cross 4, net 0, no market trade")
    check(_fc(o1, LegId.LEG_A) and _fc(o2, LegId.LEG_A), "both fully crossed BTC")

    b = net_leg(LegId.LEG_B, _contribs([o1, o2], LegId.LEG_B), MID_B)
    check(approx(b.cross_qty, 3600.0), "ETH cross min(4000,3600)=3600")
    check(b.residual.side == SELL and approx(b.residual.qty, 400.0), "ETH residual SELL 400")
    check(_owner_map(b.residual) == {"o1": 400.0}, "ETH residual owned by o1")
    check(_fc(o2, LegId.LEG_B) and not _fc(o1, LegId.LEG_B), "o2 fully crossed ETH; o1 NOT")
    # o2 COMPLETE (both legs); o1 = crossed-complete on BTC, working naked SELL 400 ETH.
    check(_fc(o1, LegId.LEG_A) and not _fc(o1, LegId.LEG_B),
          "o1 half-complete (BTC) / half-working (ETH) -- not collapsed to spread units")
    ok()


def test_fifo_partial_and_multi_owner_residual():
    banner("FIFO by arrival_seq + multi-owner residual")
    # buys: o1(seq1, rem 2), o3(seq3, rem 3); sell: o2(seq2, rem 1). total_buy 5, total_sell 1.
    o1 = _single_leg("o1", 1, BUY, 2.0)
    o2 = _single_leg("o2", 2, SELL, 1.0)
    o3 = _single_leg("o3", 3, BUY, 3.0)
    # Pass in shuffled order to prove sorting is by arrival_seq, not list order.
    a = net_leg(LegId.LEG_A, _contribs([o3, o1, o2], LegId.LEG_A), MID_A)

    check(approx(a.cross_qty, 1.0), "cross min(5,1)=1")
    # FIFO: oldest buy o1 absorbs the whole cross before o3 gets any.
    check(approx(o1.legs[LegId.LEG_A].crossed_qty, 1.0), "o1 (oldest) crossed 1")
    check(approx(o3.legs[LegId.LEG_A].crossed_qty, 0.0), "o3 (younger) crossed 0")
    check(_fc(o2, LegId.LEG_A), "o2 fully crossed (its full 1)")
    check(not _fc(o1, LegId.LEG_A) and not _fc(o3, LegId.LEG_A), "neither buy fully crossed")
    check(a.residual.side == BUY and approx(a.residual.qty, 4.0), "residual BUY 4")
    check(_owner_map(a.residual) == {"o1": 1.0, "o3": 3.0}, "two residual owners: o1 rem1, o3 rem3")
    check(approx(sum(ow.rem for ow in a.residual.owners), a.residual.qty), "owners sum to residual qty")
    ok()


def test_no_opposing_flow():
    banner("no opposing flow -> cross 0, all residual")
    o1 = _single_leg("o1", 1, BUY, 4.0)
    o2 = _single_leg("o2", 2, BUY, 3.0)
    a = net_leg(LegId.LEG_A, _contribs([o1, o2], LegId.LEG_A), MID_A)
    check(approx(a.cross_qty, 0.0), "no sells -> cross 0")
    check(a.residual.side == BUY and approx(a.residual.qty, 7.0), "residual BUY 7")
    check(_owner_map(a.residual) == {"o1": 4.0, "o2": 3.0}, "both own full residual")
    check(not _fc(o1, LegId.LEG_A) and not _fc(o2, LegId.LEG_A), "nothing crossed")
    check(approx(o1.legs[LegId.LEG_A].crossed_qty, 0.0), "no crossed_qty written")
    ok()


def test_market_filled_and_overshoot_not_cross_completed():
    # Hardened per the Step 3 adversarial review: only a genuine cross sets fully_crossed.
    banner("market-filled / overshoot NOT flagged cross-completed (hardened)")
    o_mkt = _single_leg("om", 1, BUY, 5.0, filled=5.0)   # rem 0 via MARKET, crossed 0
    o_b = _single_leg("ob", 2, BUY, 3.0)                 # rem 3
    o_s = _single_leg("os", 3, SELL, 3.0)                # rem 3 -> a real cross runs alongside
    net_leg(LegId.LEG_A, _contribs([o_mkt, o_b, o_s], LegId.LEG_A), MID_A)
    check(not _fc(o_mkt, LegId.LEG_A), "market-filled order must NOT be flagged cross-completed")
    check(approx(o_mkt.legs[LegId.LEG_A].crossed_qty, 0.0), "market-filled order crossed nothing")
    check(_fc(o_b, LegId.LEG_A) and _fc(o_s, LegId.LEG_A), "genuine cross still flags both sides")

    # Overshoot: filled > qty -> rem < 0 -> excluded from crossing AND not flagged.
    o_over = _single_leg("oo", 4, BUY, 5.0, filled=6.0)  # rem -1
    o_s2 = _single_leg("os2", 5, SELL, 2.0)
    r = net_leg(LegId.LEG_A, _contribs([o_over, o_s2], LegId.LEG_A), MID_A)
    check(not _fc(o_over, LegId.LEG_A), "overshoot order must NOT be flagged cross-completed")
    check(approx(r.cross_qty, 0.0), "overshoot excluded -> nothing to cross against")
    check(approx(o_over.legs[LegId.LEG_A].crossed_qty, 0.0), "overshoot not crossed")
    ok()


def test_fifo_tie_deterministic():
    banner("equal arrival_seq -> deterministic FIFO by order_id")
    oa = _single_leg("oa", 5, BUY, 2.0)   # same seq as ob; order_id "oa" < "ob"
    ob = _single_leg("ob", 5, BUY, 2.0)
    os = _single_leg("os", 6, SELL, 1.0)
    # Pass shuffled -> result must NOT depend on caller list order.
    net_leg(LegId.LEG_A, _contribs([ob, oa, os], LegId.LEG_A), MID_A)
    check(approx(oa.legs[LegId.LEG_A].crossed_qty, 1.0), "oa wins the tie (order_id) -> crossed first")
    check(approx(ob.legs[LegId.LEG_A].crossed_qty, 0.0), "ob crossed after oa")
    ok()


def main():
    test_s2_smaller_opposite()
    test_s3_ge_remaining_net_flips()
    test_s4_same_minute_symmetric()
    test_s5_mixed_ratio_naked_leg()
    test_fifo_partial_and_multi_owner_residual()
    test_no_opposing_flow()
    test_market_filled_and_overshoot_not_cross_completed()
    test_fifo_tie_deterministic()
    print("\nStep 3 (net_leg): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
