"""Step 10 verification -- S7 no-drift property test (SPEC S7 / HC4 / INV3).

Over many random trials: drive an order through a sequence of re-solves whose per-slice fills are
drawn AHEAD/BEHIND the linear schedule (random splits of the target). Because the engine reconciles
to ACTUAL every resolve (residual = target - filled - crossed, never a running delta), the final
filled quantity MUST equal the target (+- min_lot) regardless of the intermediate fill timing -- and
the residual is never a running delta (asserted each resolve). This is the core HC4/INV3 guarantee;
the <=400ms cancel-gap is self-corrected by the same absolute-target true-up.
"""

import datetime as dt
import random

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import LegId, LegTarget, Order, OrderState  # noqa: E402
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

A = LegId.LEG_A
BUY = SideEnum.BUY
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MIN_LOT = 0.001
PRICE = 100.0


def _engine():
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, PRICE - 1, PRICE + 1)
    cfg = EngineConfig(min_lot={A: MIN_LOT}, legs=(A,))
    return PairNettingEngine(cfg, venue, md, fills, clk, alert), fills


def _random_increments(rng, total, n):
    """n non-negative increments summing to `total` (random ahead/behind splits)."""
    cuts = sorted(rng.uniform(0, total) for _ in range(n - 1))
    pts = [0.0] + cuts + [total]
    return [pts[i + 1] - pts[i] for i in range(n)]


def test_s7_no_drift():
    banner("S7 no-drift: final filled == target (+- min_lot) under random ahead/behind fills")
    trials = 200
    for trial in range(trials):
        rng = random.Random(trial)
        qty = round(rng.uniform(1.0, 20.0), 3)
        horizon_min = rng.choice([3, 4, 5])
        n_resolves = horizon_min - 1                 # complete by the rem=1min resolve (pre-protect)
        increments = _random_increments(rng, qty, n_resolves)

        eng, fills = _engine()
        o = Order(order_id="o", arrival_seq=1, arrival_ts=T0, start_ts=T0, horizon_s=horizon_min * 60,
                  legs={A: LegTarget(side=BUY, qty=qty)})
        eng.intake(o)
        snap = eng.resolve(T0)                        # place the initial trail
        vid = snap.trail_vid

        for i in range(n_resolves):
            now = T0 + dt.timedelta(minutes=i + 1)
            if vid is not None:
                fills.set(vid, A, increments[i], PRICE)   # this trail's cumulative fill
            snap = eng.resolve(now)
            if o.order_id in eng.active_orders:          # residual is ALWAYS target - actual (INV3)
                lt = o.legs[A]
                check(approx(o.residual_on(A), lt.qty - lt.filled_qty - lt.crossed_qty),
                      f"trial {trial}: residual must equal target-actual (no running delta)")
                check(o.residual_on(A) >= -1e-9, f"trial {trial}: residual never negative mid-flight")
            vid = snap.trail_vid

        done = eng.completed.get("o")
        check(done is not None and done.state == OrderState.COMPLETE, f"trial {trial}: order COMPLETE")
        check(approx(o.legs[A].filled_qty, qty, MIN_LOT),
              f"trial {trial}: final filled {o.legs[A].filled_qty} == target {qty} (+- min_lot)")
    print(f"({trials} random trials)", end=" ")
    ok()


def main():
    test_s7_no_drift()
    print("\nStep 10 (S7 no-drift property): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
