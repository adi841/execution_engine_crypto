"""Step 7 verification -- dust / under-fill shortfall (SPEC Sec.9, scenario S8).

  * fixed-order FIFO: front models fully allocated, the LAST model bears the shortfall.
  * end-to-end: a grouped order whose residual dusts below min_lot -> DONE_WITH_SHORTFALL, and
    its executed splits so models 1..99 are full and model 100 is short.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId, LegTarget, Order, OrderState,
)
from clients.magha_som.trading_app.pair_netting import dust  # noqa: E402
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

A = LegId.LEG_A
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)


def test_fifo_last_model_bears_shortfall():
    banner("fixed-order FIFO: last model bears the shortfall")
    intended = [1.0] * 100
    executed = 100.0 - 0.0005                      # sub-lot dust short
    alloc = dust.allocate_grouped_fifo(intended, executed)
    check(all(approx(a, 1.0) for a in alloc[:99]), "models 1..99 fully allocated 1.0 each")
    check(approx(alloc[99], 1.0 - 0.0005), f"model 100 short by the dust, got {alloc[99]}")
    check(approx(sum(alloc), executed), "allocations sum to executed (conservation)")
    bearers = dust.shortfall_bearers(intended, alloc)
    check(bearers == [99], "only the LAST model (index 99) bears the shortfall")
    ok()


def test_s8_grouped_order_done_with_shortfall():
    banner("S8 grouped order dusts -> DONE_WITH_SHORTFALL, last model short")
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, 99.9, 100.1)
    eng = PairNettingEngine(EngineConfig(min_lot={A: 0.001}, legs=(A,)), venue, md, fills, clk, alert)

    models = [f"m{i}" for i in range(1, 101)]
    o = Order(order_id="grp", arrival_seq=1, arrival_ts=T0, start_ts=T0, horizon_s=300,
              legs={A: LegTarget(side=SideEnum.BUY, qty=100.0)},
              member_models=models, member_qty={m: {A: 1.0} for m in models})
    eng.intake(o)
    s1 = eng.resolve(T0)

    # The trail fills all but a sub-lot 0.0005 -> residual dusts below min_lot.
    fills.set(s1.trail_vid, A, 100.0 - 0.0005, 100.0)
    eng.resolve(T0 + dt.timedelta(minutes=5))      # horizon-end resolve -> true-up + settle

    check(eng.completed["grp"].state == OrderState.DONE_WITH_SHORTFALL, "order -> DONE_WITH_SHORTFALL")
    alloc = eng.model_allocations("grp")
    check(all(approx(alloc[f"m{i}"][A], 1.0) for i in range(1, 100)), "models 1..99 fully allocated")
    check(approx(alloc["m100"][A], 1.0 - 0.0005), f"model 100 bears the shortfall, got {alloc['m100'][A]}")
    ok()


def main():
    test_fifo_last_model_bears_shortfall()
    test_s8_grouped_order_done_with_shortfall()
    print("\nStep 7 (dust / shortfall): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
