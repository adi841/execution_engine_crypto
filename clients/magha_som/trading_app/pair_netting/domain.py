"""Domain model for the pair-order netting engine (SPEC Sec.3 -- build first).

All quantities/prices are plain ``float`` (repo-idiomatic; matches SHM prices and
TreadFi payloads). Use a ``min_lot`` / epsilon tolerance for every "== target" and
dust comparison; never test floats for exact equality.

This module is pure data + tiny helpers. It MUST be able to represent the mixed-ratio
case where an order is "crossed-complete on leg A, still-working naked on leg B"
(SPEC S5) -- i.e. per-leg state is tracked independently and is NEVER collapsed back
into spread units.
"""

import datetime as dt
import math
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple

# Reuse the venue-wide Side enum (BUY=1, SELL=2) rather than redefining it, so the
# engine interoperates directly with order objects flowing through the ZMQ server.
from utils.zmq_server_schema import SideEnum


# --------------------------------------------------------------------------- #
# Enums (SPEC Sec.3)
# --------------------------------------------------------------------------- #
class OrderState(Enum):
    """Lifecycle of a single model's pair order (SPEC Sec.3)."""

    ACTIVE = 1               # worked via the consolidated trail
    PROTECTED = 2            # <60s remaining; carved into its own standalone TWAP (Sec.7)
    COMPLETE = 3             # fully crossed internally on EVERY leg (INV7)
    DONE_WITH_SHORTFALL = 4  # residual dusted below min_lot (Sec.9)


class LegId(Enum):
    """Generic leg identifier for the configured pair (leg A / leg B).

    The concrete symbols (e.g. BTC-USDT.PERP / ETH-USDT.PERP) are mapped to these
    in ``EngineConfig`` so the core engine stays symbol-agnostic (SPEC Sec.3).
    """

    LEG_A = 1
    LEG_B = 2


def sign(side: SideEnum) -> int:
    """+1 for BUY, -1 for SELL (SPEC Sec.3 signed target curve)."""
    return 1 if side == SideEnum.BUY else -1


def round_to_min(minutes: float) -> float:
    """Round a DURATION (in minutes) to the nearest whole minute (round-half-up).

    Resolves fire on the :05 grid and horizons are integer minutes, so true durations are
    whole minutes; this strips sub-second wall-clock jitter (e.g. a resolve firing at :05.3)
    from the pacing/classification math. It is applied ONLY to derived minute-counts -- never
    to the recorded wall-clock timestamps (start_ts/end_ts), which stay un-snapped so the
    HLC/3 benchmark window is preserved (SPEC Sec.8).
    """
    return math.floor(minutes + 0.5)


# --------------------------------------------------------------------------- #
# Entities (SPEC Sec.3)
# --------------------------------------------------------------------------- #
@dataclass
class LegTarget:
    """Per-leg target + realized state for one order (SPEC Sec.3).

    ``residual`` is ALWAYS ``qty - filled_qty - crossed_qty`` (absolute target minus
    actual, HC4 / INV3) -- never a running delta.
    """

    side: SideEnum
    qty: float                              # absolute target quantity for this leg
    filled_qty: float = 0.0                 # cumulative market fills (WS true-up)
    vwap_px: float = 0.0                    # cumulative market avg price (WS)
    crossed_qty: float = 0.0                # quantity matched internally at mid
    crossed_notional: float = 0.0           # Sum(crossed_qty * cross_mid) for blended pricing
    # Transient per-resolve flag: set True when this leg matched its entire residual in
    # the current net_leg pass. Reset at the start of every resolve.
    fully_crossed_this_resolve: bool = False

    @property
    def residual(self) -> float:
        """Remaining quantity to work on this leg = target - actual (HC4)."""
        return self.qty - self.filled_qty - self.crossed_qty

    def reset_resolve_flags(self) -> None:
        """Clear transient flags before a fresh resolve pass."""
        self.fully_crossed_this_resolve = False


@dataclass
class Order:
    """A single model's pair order (SPEC Sec.3).

    ``arrival_seq`` is the stable, monotonic arrival ordering that drives FIFO cross
    allocation (SPEC Sec.8); it MUST be deterministic within a minute window.
    """

    order_id: str
    arrival_seq: int
    arrival_ts: dt.datetime
    start_ts: dt.datetime                   # execution start = window close (:05); SPEC Sec.8
    horizon_s: int                          # TWAP duration in seconds (integer minutes * 60); venue-facing
    legs: Dict[LegId, LegTarget]
    state: OrderState = OrderState.ACTIVE
    member_models: List[str] = field(default_factory=list)  # a placed order MAY group many models (Sec.9)
    # Per-model intended quantity (model_id -> leg -> qty) in FIXED order (== member_models order).
    # Used only for grouped-order dust shortfall allocation (Sec.9 / Step 7); empty otherwise.
    member_qty: Dict[str, Dict[LegId, float]] = field(default_factory=dict)

    # The engine reasons in MINUTES: signals/actions are minute-cadence and horizons are
    # integer minutes, so durations between :05 breakpoints come out as clean minutes.
    # ``horizon_s`` stays the canonical seconds value (matches SPEC Sec.3 and is what the
    # venue TWAP duration wants); minutes are DERIVED from true wall-clock timestamps, which
    # preserves the :05 offset -- no snapping to :00 (SPEC Sec.8).
    @property
    def horizon_min(self) -> float:
        """TWAP horizon in minutes (horizon_s / 60)."""
        return self.horizon_s / 60.0

    def elapsed_min(self, now: dt.datetime) -> float:
        """Whole minutes elapsed since execution start (clamped >= 0, jitter-rounded)."""
        return round_to_min(max(0.0, (now - self.start_ts).total_seconds() / 60.0))

    def remaining_min(self, now: dt.datetime) -> float:
        """Whole minutes left in this order's horizon (jitter-rounded to the :05 grid).

        May go negative once the order overruns its wall-clock end; callers needing a TWAP
        duration should clamp with ``max(0.0, ...)``. A value of 1.0 (or less) drives the
        PROTECTED classification: at the resolve where exactly one minute remains the order
        cannot complete another full slice, so it is frozen (SPEC Sec.6 step 3 / S6).
        """
        raw = self.horizon_min - (now - self.start_ts).total_seconds() / 60.0
        return round_to_min(raw)

    def residual_on(self, leg: LegId) -> float:
        """Per-leg residual = target - actual (HC4)."""
        return self.legs[leg].residual

    def reset_resolve_flags(self) -> None:
        for lt in self.legs.values():
            lt.reset_resolve_flags()


@dataclass
class TrailLeg:
    """One leg of the consolidated combo trail (net residual side/qty + its contributors)."""

    side: SideEnum
    qty: float
    contributing_order_ids: List[str] = field(default_factory=list)


@dataclass
class ConsolidatedTrail:
    """The single live COMBO venue order representing the net of all ACTIVE orders for the pair.

    The TreadFi venue is combo-only: both legs are one order (one ``venue_order_id``, cancelled
    atomically). At most one ACTIVE combo trail (INV1, per-leg trivially). ``legs`` carries each
    leg's net residual; a leg with no real residual is carried as a tiny dust leg at submit time
    (the venue rejects zero-qty legs). ``venue_order_id`` is None when nothing is working;
    ``end_ts`` is this slice's horizon end at TRUE wall-clock time -- never snapped (SPEC Sec.8).
    """

    venue_order_id: Optional[str] = None
    legs: Dict[LegId, TrailLeg] = field(default_factory=dict)
    end_ts: Optional[dt.datetime] = None

    @property
    def is_working(self) -> bool:
        return self.venue_order_id is not None

    def clear(self) -> None:
        """Reset to "no trail working" (after a cancel, or when there is no residual)."""
        self.venue_order_id = None
        self.legs = {}
        self.end_ts = None


@dataclass
class ProtectedLeg:
    """One leg of a carved-out protected combo: its remainder + that leg's OWN fills."""

    side: SideEnum
    qty: float
    filled_qty: float = 0.0                 # this leg's OWN cumulative fills (the protected tail)
    vwap_px: float = 0.0                    # this leg's OWN avg price (priced here, no cross/alloc)


@dataclass
class StandaloneProtectedOrder:
    """A carved-out COMBO venue order for one PROTECTED order's remainder (SPEC Sec.7).

    NEVER cancelled or re-paced (INV5). MAY overrun its wall-clock ``end_ts``. Excluded from the
    consolidated trail's target and netting (INV8). Each leg priced on its OWN fills. One combo
    per protected order (confirmed design); a leg with no remainder is carried as a dust leg.
    """

    venue_order_id: str
    owner_order_id: str
    end_ts: dt.datetime                     # may overrun
    legs: Dict[LegId, ProtectedLeg] = field(default_factory=dict)


@dataclass
class AdoptedShare:
    """One order's stake in one leg of an adopted combo: the open (unfilled) quantity that was
    working for it when the combo was adopted, plus what has been FIFO-allocated to it since."""

    open_qty: float
    allocated: float = 0.0

    @property
    def remaining(self) -> float:
        return max(self.open_qty - self.allocated, 0.0)


@dataclass
class AdoptedCombo:
    """A combo LEFT RUNNING at protect-time instead of cancel+carve-out (user decision at the
    A6 gate, 2026-07-21: "never cancel protected quantity -- let it finish").

    Future fills are DELTA-ingested against ``last_cum`` (the combo lives across resolves, so
    the trail's read-cumulative-once accounting does not apply) and allocated FIFO -- protected
    owners first, then active co-riders, arrival order within each group -- capped at each
    order's open share recorded at adoption. Active co-riders' re-pace combos are sized NET of
    their remaining share here, so total live venue qty == sum of residuals (no double-fill).

    Terminates via the venue ``order_completed`` sweep (venue TWAPs extend past duration), or --
    when shared with active co-riders -- via the backstop at ``deadline`` (the co-riders'
    re-pace breakpoint): cancel, final ingest, protected owners settle DONE_WITH_SHORTFALL +
    CRITICAL if still short. Never cancelled before that (INV5 extended)."""

    venue_order_id: str
    shares: Dict[LegId, Dict[str, AdoptedShare]] = field(default_factory=dict)
    fifo_order: List[str] = field(default_factory=list)     # protected first, then actives
    protected_owner_ids: List[str] = field(default_factory=list)
    last_cum: Dict[LegId, Tuple[float, float]] = field(default_factory=dict)   # (qty, avg) last read
    deadline: Optional[dt.datetime] = None                  # backstop; None -> wait for the venue
    cancel_sent_ts: Optional[dt.datetime] = None            # backstop cancel POSTed (awaiting confirm)
    backstop_alert_ts: Optional[dt.datetime] = None         # last CANCEL_CONFIRM_OVERDUE alert


# --------------------------------------------------------------------------- #
# net_leg I/O structures (SPEC Sec.6) -- populated/consumed by net_leg.py
# --------------------------------------------------------------------------- #
@dataclass
class Contribution:
    """One ACTIVE order's contribution to a leg's netting (SPEC Sec.6 step 6).

    ``rem`` is that order's per-leg residual (target - actual) at this resolve.
    """

    order: Order
    side: SideEnum
    rem: float

    @property
    def arrival_seq(self) -> int:
        return self.order.arrival_seq


@dataclass
class ResidualOwner:
    """A same-side order that still owns part of a leg's residual after the cross.

    With >1 owner the residual leg is shared pro-rata by scheduled participation
    (SPEC Sec.6 "Residual ownership"). The single-owner case is the degenerate case.
    """

    order: Order
    rem: float                              # uncrossed remaining for this owner on the leg


@dataclass
class ResidualSpec:
    """Net residual on a leg after the internal cross (SPEC Sec.6 step 8)."""

    side: Optional[SideEnum]
    qty: float
    owners: List[ResidualOwner] = field(default_factory=list)

    @classmethod
    def empty(cls) -> "ResidualSpec":
        return cls(side=None, qty=0.0, owners=[])
