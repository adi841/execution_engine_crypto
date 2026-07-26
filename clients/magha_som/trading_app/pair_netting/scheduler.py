"""Trigger scheduler / clock timeline (SPEC Sec.8).

Event-driven, NOT a fixed tick. Signals are produced on minute boundaries; a 5-second
accumulation window means a signal arriving in minute M is acted at M:05 (execution start). The
engine re-solves ONLY on a change:
  * new-order event   -- >=1 new signal this minute, acted at :05
  * horizon-end event -- an ACTIVE order reaches its TWAP end (true wall-clock)
Most minutes have neither -> the engine does NOTHING; the existing trail keeps running.

Clock MUSTs:
  * a TWAP placed at M:05 with horizon n runs to (M+n):05 -- full horizon from start; the :05
    offset is CARRIED, never snapped to :00 (snapping desyncs the HLC/3 benchmark window).
  * placed-slice horizon = time to the next breakpoint (soonest event); trail lifetime = the
    longest-horizon ACTIVE order. "Slice to the nearest breakpoint, re-submit there" is how
    max-lifetime consolidation is implemented.

These are pure functions over an injected clock; the live wiring to a real timer
(PeriodicTimerAsync) is Step 9.
"""

import datetime as dt
from typing import List, Optional

from .domain import Order

DEFAULT_ACCUM_WINDOW_S = 5
_EVENT_TOL_S = 1.0   # a timer fires "at" a horizon-end within this slop


def floor_minute(ts: dt.datetime) -> dt.datetime:
    return ts.replace(second=0, microsecond=0)


def window_close(arrival_ts: dt.datetime, accum_window_s: int = DEFAULT_ACCUM_WINDOW_S) -> dt.datetime:
    """The :05 batch time at which a signal arriving at ``arrival_ts`` is acted (SPEC Sec.8).

    Signals are produced at the top of the minute (M:00); the window M:00..M:05 accumulates them
    and the batch begins at M:05. A signal that somehow arrives after its window has closed rolls
    to the next minute's :05.
    """
    close = floor_minute(arrival_ts) + dt.timedelta(seconds=accum_window_s)
    if arrival_ts > close:
        close += dt.timedelta(minutes=1)
    return close


def horizon_end(order: Order) -> dt.datetime:
    """True wall-clock end of an order's TWAP = start_ts + horizon_s.

    Carries the :05 offset (placed at M:05, horizon n -> ends (M+n):05); NEVER snapped to :00.
    """
    return order.start_ts + dt.timedelta(seconds=order.horizon_s)


def next_breakpoint(now: dt.datetime, active_orders: List[Order],
                    next_window_ts: Optional[dt.datetime] = None) -> Optional[dt.datetime]:
    """Soonest event strictly after ``now``: min of ACTIVE true horizon-ends and the next
    new-order window (SPEC Sec.8). The placed slice runs to this breakpoint. Returns None when
    there is nothing pending (no active orders, no known window)."""
    cands = [horizon_end(o) for o in active_orders if horizon_end(o) > now]
    if next_window_ts is not None and next_window_ts > now:
        cands.append(next_window_ts)
    return min(cands) if cands else None


def trail_lifetime_end(active_orders: List[Order]) -> Optional[dt.datetime]:
    """Longest-horizon ACTIVE order's true end -- the trail's maximum lifetime (SPEC Sec.8).

    Distinct from the placed-slice horizon (next_breakpoint): the trail conceptually lives until
    this time, realized by slicing to each nearer breakpoint and re-submitting there.
    """
    ends = [horizon_end(o) for o in active_orders]
    return max(ends) if ends else None


def has_change_event(now: dt.datetime, active_orders: List[Order], num_new_signals: int,
                     tol_s: float = _EVENT_TOL_S) -> bool:
    """Should the engine re-solve at ``now``? True iff a new-order event (signals batched this
    window) or a horizon-end event (an ACTIVE order ends now). Otherwise it's a do-nothing
    minute and the existing trail keeps running (SPEC Sec.8)."""
    if num_new_signals > 0:
        return True
    return any(abs((horizon_end(o) - now).total_seconds()) <= tol_s for o in active_orders)


class Scheduler:
    """Assigns the FIFO ordering + execution start to incoming signals (SPEC Sec.3/Sec.8).

    arrival_seq is the stable, monotonic key that drives FIFO cross allocation; start_ts is the
    :05 window close. The live runner (Step 9) owns the actual timer; this just hands out the
    deterministic ordering/timing the engine relies on.
    """

    def __init__(self, accum_window_s: int = DEFAULT_ACCUM_WINDOW_S) -> None:
        self.accum_window_s = accum_window_s
        self._seq = 0

    def assign(self, arrival_ts: dt.datetime) -> tuple:
        """Return (arrival_seq, start_ts) for a newly-arrived signal."""
        self._seq += 1
        return self._seq, window_close(arrival_ts, self.accum_window_s)
