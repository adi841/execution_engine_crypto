"""Step 5 verification -- attribution / pricing (SPEC Sec.8).

  * blend formula: per-leg VWAP = qty-weighted blend of cross / market / protected sources;
    crossed_qty==0 contributes zero weight (no divide-by-cross -- Step 3 review).
  * pro-rata true-up split: a blended same-side trail's fills are split among contributors by
    scheduled participation (NOT stream-FIFO) -> each gets its scheduled share.
  * S2 blend: order1 = VWAP(early market + cross + residual market); order2 = crossed mids only.
  * S5 blend: order1 ETH = VWAP(cross + residual market); BTC = cross only (fully crossed).
  * S6 blend: order1's protected tail priced on its OWN standalone fills.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId, LegTarget, Order, ProtectedLeg,
)
from clients.magha_som.trading_app.pair_netting.attribution import leg_fill  # noqa: E402
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MID_A, MID_B = 50000.0, 3000.0
PTOL = 1e-3   # price tolerance


def _mins(m):
    return T0 + dt.timedelta(minutes=m)


def _engine(legs):
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, MID_A - 1, MID_A + 1)
    md.set(B, MID_B - 1, MID_B + 1)
    return PairNettingEngine(EngineConfig(min_lot={A: 0.001, B: 0.001}, legs=legs),
                             venue, md, fills, clk, alert), venue, md, fills


def _o2(oid, seq, start, horizon_s, sa, qa, sb, qb):
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s,
                 legs={A: LegTarget(side=sa, qty=qa), B: LegTarget(side=sb, qty=qb)})


def _o1(oid, seq, start, horizon_s, side, qty):
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s,
                 legs={A: LegTarget(side=side, qty=qty)})


def test_blend_formula():
    banner("blend formula: cross + market + protected, qty-weighted")
    o = _o1("o", 1, T0, 300, BUY, 10.0)
    lt = o.legs[A]
    lt.crossed_qty = 2.0
    lt.crossed_notional = 2.0 * 100.0            # cross avg 100
    lt.filled_qty = 5.0
    lt.vwap_px = 110.0                           # market
    pleg = ProtectedLeg(side=BUY, qty=3.0, filled_qty=3.0, vwap_px=120.0)   # protected-tail leg
    lf = leg_fill(o, A, pleg)
    check(approx(lf.total_qty, 10.0), "total qty 2+5+3 = 10")
    # vwap = (2*100 + 5*110 + 3*120)/10 = (200+550+360)/10 = 111.0
    check(approx(lf.vwap, 111.0, PTOL), f"blended vwap 111.0, got {lf.vwap}")

    # crossed_qty == 0 -> no divide-by-cross; falls back to market.
    lt2 = LegTarget(side=BUY, qty=5.0, filled_qty=5.0, vwap_px=200.0)
    o2 = Order(order_id="o2", arrival_seq=1, arrival_ts=T0, start_ts=T0, horizon_s=300, legs={A: lt2})
    lf2 = leg_fill(o2, A)
    check(approx(lf2.vwap, 200.0, PTOL) and approx(lf2.cross_px, 0.0), "market-only order priced at market VWAP")
    ok()


def test_prorata_true_up_split():
    banner("pro-rata true-up split by scheduled participation (NOT stream-FIFO)")
    eng, venue, md, fills = _engine(legs=(A,))
    # Both fresh at T0, same side -> one blended trail. paces: o1 4/4=1.0, o2 6/2=3.0 -> 0.25/0.75.
    o1 = _o1("o1", 1, T0, 240, BUY, 4.0)
    o2 = _o1("o2", 2, T0, 120, BUY, 6.0)
    eng.intake(o1)
    eng.intake(o2)
    s = eng.resolve(T0)
    vid = s.trail_vid
    check(approx(s.trail[A]["qty"], 8.0), "blended trail BUY 8.0 (combined pace 4.0/min * 2min)")

    fills.set(vid, A, 8.0, 100.0)     # trail fully filled @ 100
    eng.resolve(_mins(2))             # breakpoint was T0+2m (o2 end)

    a1 = eng.attribution("o1")[A]
    a2 = eng.attribution("o2")[A]
    check(approx(a1.market_qty, 2.0), f"o1 gets scheduled share 0.25*8 = 2.0, got {a1.market_qty}")
    check(approx(a2.market_qty, 6.0), f"o2 gets scheduled share 0.75*8 = 6.0, got {a2.market_qty}")
    check(approx(a1.market_px, 100.0, PTOL) and approx(a2.market_px, 100.0, PTOL), "both priced at trail VWAP")
    check("o2" in eng.completed, "o2 (faster pace) completes its full 6.0 in 2 min")
    ok()


def test_s2_blend():
    banner("S2 blend: order1 = early market + cross + residual market; order2 = cross only")
    eng, venue, md, fills = _engine(legs=(A, B))
    o1 = _o2("o1", 1, T0, 300, BUY, 5.0, SELL, 5000.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    fills.set(s1.trail_vid, A, 1.0, 49000.0)        # early market BTC: 1 @ 49000
    fills.set(s1.trail_vid, B, 1000.0, 2900.0)      # early market ETH: 1000 @ 2900

    o2 = _o2("o2", 2, _mins(1), 120, SELL, 2.0, BUY, 2000.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(1))                      # cross 2 BTC @ 50000, 2000 ETH @ 3000
    fills.set(s2.trail_vid, A, 2.0, 51000.0)        # residual market BTC: 2 @ 51000
    fills.set(s2.trail_vid, B, 2000.0, 3100.0)      # residual market ETH: 2000 @ 3100

    eng.resolve(_mins(5))                              # o1 horizon end -> true-up residual, COMPLETE

    a1 = eng.attribution("o1")
    # BTC: cross 2 @ 50000 + market 3 @ (1*49000 + 2*51000)/3 -> vwap (2*50000 + 1*49000 + 2*51000)/5
    check(approx(a1[A].crossed_qty, 2.0) and approx(a1[A].cross_px, 50000.0, PTOL), "o1 BTC cross 2 @ 50000")
    check(approx(a1[A].market_qty, 3.0), "o1 BTC market 3 (1 early + 2 residual)")
    check(approx(a1[A].vwap, (2 * 50000 + 1 * 49000 + 2 * 51000) / 5.0, PTOL), "o1 BTC blended vwap = 50200")
    check(approx(a1[B].vwap, (2000 * 3000 + 1000 * 2900 + 2000 * 3100) / 5000.0, PTOL), "o1 ETH blended vwap")

    a2 = eng.attribution("o2")
    check(approx(a2[A].market_qty, 0.0) and approx(a2[A].vwap, 50000.0, PTOL), "o2 BTC = crossed mid only")
    check(approx(a2[B].vwap, 3000.0, PTOL), "o2 ETH = crossed mid only")
    ok()


def test_s5_blend():
    banner("S5 blend: order1 ETH = cross + residual market; BTC = cross only")
    eng, venue, md, fills = _engine(legs=(A, B))
    o1 = _o2("o1", 1, T0, 300, BUY, 4.0, SELL, 4000.0)
    o2 = _o2("o2", 2, T0, 300, SELL, 4.0, BUY, 3600.0)
    eng.intake(o1)
    eng.intake(o2)
    s = eng.resolve(T0)                                # BTC fully crossed; ETH cross 3600, residual SELL 400
    fills.set(s.trail_vid, B, 400.0, 3100.0)           # residual ETH market: 400 @ 3100
    eng.resolve(_mins(1))                              # true-up residual -> o1 COMPLETE

    a1 = eng.attribution("o1")
    check(approx(a1[A].crossed_qty, 4.0) and approx(a1[A].market_qty, 0.0), "o1 BTC fully crossed (no market)")
    check(approx(a1[A].vwap, 50000.0, PTOL), "o1 BTC = crossed mid")
    check(approx(a1[B].crossed_qty, 3600.0) and approx(a1[B].market_qty, 400.0), "o1 ETH cross 3600 + market 400")
    check(approx(a1[B].vwap, (3600 * 3000 + 400 * 3100) / 4000.0, PTOL), "o1 ETH blended vwap = 3010")

    a2 = eng.attribution("o2")
    check(approx(a2[A].vwap, 50000.0, PTOL) and approx(a2[B].vwap, 3000.0, PTOL), "o2 = crossed mids both legs")
    ok()


def test_s6_protected_tail_blend():
    banner("S6 blend: protected tail priced via the ADOPTED combo's delta fills (A6-gate rule)")
    # The protect-time combo is no longer cancel+carved: it is ADOPTED and keeps filling the
    # tail; those delta fills stay in the MARKET bucket (they ARE trail fills). The standalone
    # protected bucket still exists for the fallback carve-out path (covered in EC10).
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 120, BUY, 3.0)
    eng.intake(o1)
    s1 = eng.resolve(T0)
    fills.set(s1.trail_vid, A, 1.5, 50000.0)           # pre-protect market: 1.5 @ 50000

    o2 = _o1("o2", 2, _mins(1), 300, SELL, 5.0)
    eng.intake(o2)
    eng.resolve(_mins(1))                              # o1 -> PROTECTED, combo ADOPTED (no spo)
    check(not eng.protected and eng.adopted, "no standalone carved; combo adopted instead")
    # Tail fills on the adopted combo: cum 1.5@50000 -> 3.0@50005 == delta 1.5 @ 50010.
    fills.set(s1.trail_vid, A, 3.0, 50005.0)
    eng.resolve(_mins(2))                              # delta ingest

    a1 = eng.attribution("o1")[A]
    check(approx(a1.market_qty, 3.0) and approx(a1.market_px, 50005.0, PTOL),
          "market bucket carries pre-protect + adopted-tail fills: 3.0 @ 50005")
    check(approx(a1.protected_qty, 0.0), "protected bucket unused on the adoption path")
    check(approx(a1.vwap, 50005.0, PTOL), "blended vwap = 50005 (same number as the old path)")
    ok()


def main():
    test_blend_formula()
    test_prorata_true_up_split()
    test_s2_blend()
    test_s5_blend()
    test_s6_protected_tail_blend()
    print("\nStep 5 (attribution / pricing): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
