"""In-memory fakes for the §4 ports (SPEC Sec.11 step 2).

Deterministic, scriptable, record-everything -- so the engine can be exercised end-to-end with
no live venue. The live adapters (TreadFi REST / SHM / WS / masterlog) replace these in Step 9.
"""

import datetime as dt
from typing import Dict, List, Tuple

from .domain import LegId
from utils.zmq_server_schema import SideEnum


class FakeVenue:
    """Records every combo submit/cancel and mints monotonic venue order ids."""

    def __init__(self) -> None:
        self.submits: List[dict] = []
        self.cancels: List[str] = []
        self._n = 0
        # Optional hook(vid), fired on cancel -- simulates the CANCEL RACE (fills that land
        # between the cancel POST and the venue-side halt; behavior change #3 / EC12).
        self.on_cancel = None

    def submit_combo(self, legs: Dict[LegId, Tuple[SideEnum, float]], horizon_s: int) -> str:
        self._n += 1
        vid = f"v{self._n}"
        self.submits.append({"vid": vid, "legs": dict(legs), "horizon_s": horizon_s})
        return vid

    def cancel(self, venue_order_id: str) -> bool:
        self.cancels.append(venue_order_id)
        if self.on_cancel is not None:
            self.on_cancel(venue_order_id)
        return True

    # --- test helpers ---
    def submit_for(self, vid: str) -> dict:
        return next(s for s in self.submits if s["vid"] == vid)

    def live_vids(self) -> set:
        return {s["vid"] for s in self.submits} - set(self.cancels)

    def live_submits(self) -> List[dict]:
        return [s for s in self.submits if s["vid"] in self.live_vids()]

    def leg_qty(self, vid: str, leg: LegId) -> float:
        """(side, qty) helper -> qty for a leg of a recorded combo, 0.0 if absent."""
        legs = self.submit_for(vid)["legs"]
        return legs[leg][1] if leg in legs else 0.0

    def leg_side(self, vid: str, leg: LegId):
        legs = self.submit_for(vid)["legs"]
        return legs[leg][0] if leg in legs else None


class FakeMarketData:
    """Scriptable BBO per leg."""

    def __init__(self, books: Dict[LegId, Tuple[float, float]] = None) -> None:
        self.books: Dict[LegId, Tuple[float, float]] = dict(books or {})

    def set(self, leg: LegId, bid: float, ask: float) -> None:
        self.books[leg] = (bid, ask)

    def bbo(self, leg: LegId) -> Tuple[float, float]:
        return self.books[leg]


class FakeFills:
    """Scriptable per-leg cumulative {leg: (filled, avg)} keyed by combo venue_order_id.

    ``is_terminal`` defaults True (cancel-confirm arrives instantly in tests); use
    ``set_terminal(vid, False)`` to script a held/deferred confirmation (EC13/EC14)."""

    def __init__(self) -> None:
        self.data: Dict[str, Dict[LegId, Tuple[float, float]]] = {}
        self.terminal: Dict[str, bool] = {}

    def set(self, venue_order_id: str, leg: LegId, filled: float, avg: float) -> None:
        self.data.setdefault(venue_order_id, {})[leg] = (filled, avg)

    def set_terminal(self, venue_order_id: str, value: bool) -> None:
        self.terminal[venue_order_id] = value

    def cumulative(self, venue_order_id: str) -> Dict[LegId, Tuple[float, float]]:
        return self.data.get(venue_order_id, {})

    def is_terminal(self, venue_order_id: str) -> bool:
        return self.terminal.get(venue_order_id, True)


class FakeClock:
    """Manually-advanced clock."""

    def __init__(self, t: dt.datetime) -> None:
        self._t = t

    def now(self) -> dt.datetime:
        return self._t

    def set(self, t: dt.datetime) -> None:
        self._t = t


class FakeAlert:
    """Records CRITICAL alert payloads."""

    def __init__(self) -> None:
        self.alerts: List[dict] = []

    def critical(self, payload: dict) -> None:
        self.alerts.append(payload)
