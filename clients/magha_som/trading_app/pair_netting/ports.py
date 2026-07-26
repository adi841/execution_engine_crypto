"""External ports (SPEC Sec.4) -- the ONLY way the core engine touches the outside world.

Defined as typing.Protocol for documentation + structural typing; the engine calls these by
duck typing, so any object with the right methods works (the in-memory fakes in fakes.py, or
the live TreadFi/SHM/WS adapters wired in Step 9). Keeping these behind interfaces is what lets
the engine be exercised deterministically with no live venue (SPEC Sec.0/Sec.4).
"""

import datetime as dt
from typing import Dict, Protocol, Tuple

from utils.zmq_server_schema import SideEnum

from .domain import LegId


class VenuePort(Protocol):
    def submit_combo(self, legs: Dict[LegId, Tuple[SideEnum, float]], horizon_s: int) -> str:
        """Submit a native 2-leg COMBO TWAP; returns a venue_order_id. Replace NOT supported (HC5).

        ``legs`` maps each LegId to (side, qty). The venue rejects zero-qty legs, so callers pass a
        tiny dust qty for a leg with no real residual.
        """
        ...

    def cancel(self, venue_order_id: str) -> bool:
        """Cancel a working combo venue order -- atomic for both legs (HC5; p99 < 400ms)."""
        ...


class MarketDataPort(Protocol):
    def bbo(self, leg: LegId) -> Tuple[float, float]:
        """Best (bid, ask) for the leg -- for the synced mid."""
        ...


class FillsPort(Protocol):
    def cumulative(self, venue_order_id: str) -> Dict[LegId, Tuple[float, float]]:
        """Real-time cumulative {leg: (filled_qty, avg_px)} for a combo venue order (WS true-up)."""
        ...

    def is_terminal(self, venue_order_id: str) -> bool:
        """True once the venue has confirmed the order terminal (CANCELLED/CLOSED via WS) -- the
        cumulative numbers are FINAL. Cancel-confirm-before-replace (behavior change #3) gates
        the trail's single authoritative read on this."""
        ...


class ClockPort(Protocol):
    def now(self) -> dt.datetime:
        ...


class AlertPort(Protocol):
    def critical(self, payload: dict) -> None:
        """Emit a CRITICAL alert (e.g. overshoot square-off; SPEC Sec.9)."""
        ...
