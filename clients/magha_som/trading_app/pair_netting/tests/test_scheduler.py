"""Step 6 verification -- trigger scheduler / clock timeline (SPEC Sec.8).

  * :05 accumulation window -- a signal at M:00 is acted at M:05.
  * a TWAP placed at M:05 horizon n ends at (M+n):05 -- the :05 offset is carried, NEVER snapped.
  * next_breakpoint = soonest event (horizon-end or new-order window) at TRUE wall-clock.
  * two horizons: placed-slice (to next breakpoint) vs trail lifetime (longest active order).
  * do-nothing minute: no new signal and no horizon-end -> no re-solve.
  * Scheduler.assign: monotonic arrival_seq + :05 start_ts.
"""

import datetime as dt

from _util import check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import LegId, LegTarget, Order  # noqa: E402
from clients.magha_som.trading_app.pair_netting import scheduler as sch  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

A = LegId.LEG_A


def _order(oid, start, horizon_s):
    return Order(order_id=oid, arrival_seq=1, arrival_ts=start, start_ts=start, horizon_s=horizon_s,
                 legs={A: LegTarget(side=SideEnum.BUY, qty=1.0)})


def test_window_close():
    banner(":05 accumulation window")
    sig = dt.datetime(2026, 1, 1, 12, 0, 0)        # produced at top of minute
    check(sch.window_close(sig) == dt.datetime(2026, 1, 1, 12, 0, 5), "M:00 signal acted at M:05")
    sig2 = dt.datetime(2026, 1, 1, 12, 3, 0)
    check(sch.window_close(sig2) == dt.datetime(2026, 1, 1, 12, 3, 5), "M:03:00 -> M:03:05")
    late = dt.datetime(2026, 1, 1, 12, 0, 10)       # arrived after its window closed
    check(sch.window_close(late) == dt.datetime(2026, 1, 1, 12, 1, 5), "post-window signal rolls to next :05")
    ok()


def test_horizon_end_no_snap():
    banner("horizon-end carries :05 offset, never snapped to :00")
    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    o5 = _order("o", start, 300)                    # placed 12:00:05, 5 min
    end = sch.horizon_end(o5)
    check(end == dt.datetime(2026, 1, 1, 12, 5, 5), "M:05 + 5min -> (M+5):05 (full horizon, drift carried)")
    check(end.second == 5, "end is at :05, NOT snapped to :00")
    o3 = _order("o3", start, 180)
    check(sch.horizon_end(o3) == dt.datetime(2026, 1, 1, 12, 3, 5), "3-min order ends 12:03:05")
    ok()


def test_next_breakpoint_and_two_horizons():
    banner("next_breakpoint = soonest event; placed-slice vs trail-lifetime")
    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    now = dt.datetime(2026, 1, 1, 12, 1, 5)
    o_long = _order("long", start, 300)             # ends 12:05:05
    o_short = _order("short", dt.datetime(2026, 1, 1, 12, 1, 5), 180)  # ends 12:04:05
    active = [o_long, o_short]

    bp = sch.next_breakpoint(now, active)
    check(bp == dt.datetime(2026, 1, 1, 12, 4, 5), "placed-slice horizon = soonest end (12:04:05)")
    life = sch.trail_lifetime_end(active)
    check(life == dt.datetime(2026, 1, 1, 12, 5, 5), "trail lifetime = longest end (12:05:05)")
    check(bp != life, "the two horizons are distinct (do not conflate)")

    # A nearer new-order window wins the breakpoint.
    win = dt.datetime(2026, 1, 1, 12, 2, 5)
    check(sch.next_breakpoint(now, active, next_window_ts=win) == win, "a nearer new-order window is the breakpoint")
    # No snapping anywhere.
    check(bp.second == 5 and life.second == 5, "breakpoints stay at true :05 wall-clock")
    ok()


def test_do_nothing_minute():
    banner("do-nothing minute: no new signal + no horizon-end -> no re-solve")
    start = dt.datetime(2026, 1, 1, 12, 0, 5)
    o = _order("o", start, 300)                     # ends 12:05:05
    quiet = dt.datetime(2026, 1, 1, 12, 2, 5)       # mid-flight, nothing happening
    check(sch.has_change_event(quiet, [o], num_new_signals=0) is False, "quiet minute -> do nothing")
    check(sch.has_change_event(quiet, [o], num_new_signals=1) is True, "a new signal -> re-solve")
    end = dt.datetime(2026, 1, 1, 12, 5, 5)
    check(sch.has_change_event(end, [o], num_new_signals=0) is True, "a horizon-end -> re-solve")
    ok()


def test_scheduler_assign():
    banner("Scheduler.assign: monotonic arrival_seq + :05 start_ts")
    s = sch.Scheduler()
    seq1, start1 = s.assign(dt.datetime(2026, 1, 1, 12, 0, 0))
    seq2, start2 = s.assign(dt.datetime(2026, 1, 1, 12, 0, 0))   # same window
    seq3, start3 = s.assign(dt.datetime(2026, 1, 1, 12, 1, 0))   # next window
    check(seq1 == 1 and seq2 == 2 and seq3 == 3, "arrival_seq is monotonic (drives FIFO)")
    check(start1 == start2 == dt.datetime(2026, 1, 1, 12, 0, 5), "same-window signals share :05 start")
    check(start3 == dt.datetime(2026, 1, 1, 12, 1, 5), "next-window signal starts at next :05")
    ok()


def main():
    test_window_close()
    test_horizon_end_no_snap()
    test_next_breakpoint_and_two_horizons()
    test_do_nothing_minute()
    test_scheduler_assign()
    print("\nStep 6 (scheduler / triggers): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
