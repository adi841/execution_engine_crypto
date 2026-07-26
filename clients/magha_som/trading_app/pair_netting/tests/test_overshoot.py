"""Step 8 verification -- overshoot alerting (SPEC Sec.9, scenario S9).

  * a leg fill exceeding target emits a CRITICAL alert, PER LEG.
  * payload contains {leg, signed_delta, order_group}.
  * NO auto-squaring trade is issued (no opposite-direction venue order to undo the overshoot).
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId, LegTarget, Order,
)
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

A, B = LegId.LEG_A, LegId.LEG_B
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)


def _engine(legs):
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, 49999.0, 50001.0)
    md.set(B, 2999.0, 3001.0)
    return PairNettingEngine(EngineConfig(min_lot={A: 0.001, B: 0.001}, legs=legs),
                             venue, md, fills, clk, alert), venue, md, fills, alert


def test_s9_overshoot_alert_no_autotrade():
    banner("S9 overshoot -> CRITICAL alert, payload, NO auto-square")
    eng, venue, md, fills, alert = _engine(legs=(A,))
    o = Order(order_id="o1", arrival_seq=1, arrival_ts=T0, start_ts=T0, horizon_s=300,
              legs={A: LegTarget(side=SideEnum.BUY, qty=5.0)}, member_models=["m1", "m2"])
    eng.intake(o)
    s1 = eng.resolve(T0)
    trail_vid = s1.trail_vid

    # The venue overshoots: filled 6.0 vs target 5.0.
    fills.set(trail_vid, A, 6.0, 50000.0)
    submits_before = len(venue.submits)
    eng.resolve(T0 + dt.timedelta(minutes=1))

    crit = [a for a in alert.alerts if a.get("type") == "overshoot"]
    check(len(crit) == 1, "exactly one CRITICAL overshoot alert emitted (per leg)")
    p = crit[0]
    check(p["severity"] == "critical", "alert severity CRITICAL")
    check(p["leg"] == A, "payload has leg")
    check(approx(p["signed_delta"], 1.0), "payload signed_delta = filled-target = +1.0")
    check(p["order_group"] == ["m1", "m2"], "payload has the order group")

    # No auto-squaring: the overshot order terminates, so NOTHING new is placed to undo it.
    new_submits = venue.submits[submits_before:]
    check(len(new_submits) == 0, "no square-off order issued (overshot order terminated, not re-paced)")
    check(len(venue.live_submits()) == 0, "overshot order terminated -> no working trail")
    ok()


def test_overshoot_per_leg():
    banner("overshoot alerts PER LEG (both legs over -> two alerts)")
    eng, venue, md, fills, alert = _engine(legs=(A, B))
    o = Order(order_id="o1", arrival_seq=1, arrival_ts=T0, start_ts=T0, horizon_s=300,
              legs={A: LegTarget(side=SideEnum.BUY, qty=5.0), B: LegTarget(side=SideEnum.SELL, qty=5000.0)})
    eng.intake(o)
    s1 = eng.resolve(T0)
    fills.set(s1.trail_vid, A, 6.0, 50000.0)        # over on BTC
    fills.set(s1.trail_vid, B, 5500.0, 3000.0)      # over on ETH
    eng.resolve(T0 + dt.timedelta(minutes=1))

    legs_alerted = {a["leg"] for a in alert.alerts if a.get("type") == "overshoot"}
    check(legs_alerted == {A, B}, "an alert per overshot leg (BTC and ETH)")
    ok()


def main():
    test_s9_overshoot_alert_no_autotrade()
    test_overshoot_per_leg()
    print("\nStep 8 (overshoot alerting): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
