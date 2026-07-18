"""Live adapters -- bind the combo ports to the existing magha_som TreadFi/SHM/WS/masterlog plumbing.

The engine's ``resolve`` runs synchronously in the grouping daemon thread, so:
  * submit is synchronous (``place_all_mleg_batch_order`` uses ``requests``) and called directly;
  * cancel is async (``send_cancel_order``) and driven from the sync thread by mirroring the existing
    ``grouping_orders.py::retry_parent_order`` pattern (no running loop in the thread -> ``asyncio.run``);
  * BBO comes from SHM (``pn_bbo``), fills from the WS-populated ``ORDERS_DICT`` (``get_ws_order_info``).

One adapter set is built per pair/order_key by the runner (Step 9d). LEG_A maps to symbol1 and LEG_B
to symbol2 CONSISTENTLY across submit and fills, so the venue's ``executed_qty1`` is LEG_A's fill.

Nothing here is imported by the deterministic test suite; it is only used on the live path.
"""

import datetime as dt
from typing import Dict, Tuple

import requests

from config import configObject
from utils.zmq_server_schema import OrderStatusState, SideEnum

from ..trading_utils import generate_secret_key
from .domain import LegId

# 9c testnet spike learnings:
#  * Use the SINGLE endpoint /api/multi_orders/ (returns a clear 201/4xx). The BATCH endpoint
#    /api/batch_multi_order/ silently swallows errors (e.g. an unauthorized account returns
#    accepted:1 but no order is ever created).
#  * Submit/cancel are synchronous requests.post -> fit the grouping thread; no asyncio dance.
#  * Reuse get_mleg_place_order_payload (payload shape) + get_headers; override `duration`.
_OK = (200, 201, 202)


class LiveVenue:
    """VenuePort -> TreadFi combo submit/cancel via the single /api/multi_orders/ endpoint."""

    def __init__(self, app, order_key: str, account: str, symbol_by_leg: Dict[LegId, str]) -> None:
        self.app = app
        self.order_key = order_key
        self.account = account
        self.symbol_by_leg = symbol_by_leg

    def submit_combo(self, legs: Dict[LegId, Tuple[SideEnum, float]], horizon_s: int) -> str:
        vid = f"{self.order_key}_{generate_secret_key()}"          # client custom_order_id, unique

        ## Single-asset (sleg) engine: one leg registered -> 1-element child_orders on the
        ## same /api/multi_orders/ endpoint (keeps WS parse / fills / cancel / reconciler paths).
        if LegId.LEG_B not in self.symbol_by_leg:
            sym = self.symbol_by_leg[LegId.LEG_A]
            side_a, qty_a = legs[LegId.LEG_A]
            payload = self.app.get_sleg_place_order_payload(
                symbol=sym, side=side_a, qty=qty_a,
                order_param_key=self.order_key, account=self.account, order_id=vid)
            payload["duration"] = int(horizon_s)
            # num_legs=1 registration drives the single-leg branch of get_child_order_info.
            try:
                self.app.dump_raw_parent_order_info(vid, {"symbol1": sym, "symbol2": None,
                                                          "qty1": float(qty_a), "qty2": 0.0,
                                                          "num_legs": 1,
                                                          "account": self.account})
            except Exception as e:
                configObject.masterlog.get_logger("pair_netting", "warning")(f"register combo {vid} failed: {e}")
            r = requests.post(f"{configObject.base_rest_url}/api/multi_orders/", json=payload,
                              headers=self.app.get_headers(),
                              timeout=configObject.request_timeout_config.get("place_order", 30))
            if r.status_code not in _OK:
                configObject.masterlog.get_logger("pair_netting", "critical")(
                    f"submit_combo FAILED http={r.status_code} vid={vid} resp={r.text[:300]}")
            return vid

        sym_a, sym_b = self.symbol_by_leg[LegId.LEG_A], self.symbol_by_leg[LegId.LEG_B]
        side_a, qty_a = legs[LegId.LEG_A]                          # engine guarantees both legs (dusted)
        side_b, qty_b = legs[LegId.LEG_B]
        payload = self.app.get_mleg_place_order_payload(
            symbol1=sym_a, side1=side_a, qty1=qty_a,
            symbol2=sym_b, side2=side_b, qty2=qty_b,
            order_param_key=self.order_key, account=self.account, order_id=vid)
        # Override the config duration with the engine's slice horizon -- the venue TWAP must run to
        # the breakpoint, not the config default. Passiveness / strategy_params stay from config.
        payload["duration"] = int(horizon_s)
        # Register the combo's underlying symbols so the existing WS handler (get_child_order_info)
        # can attribute per-leg fills into ORDERS_DICT (which LiveFills reads). Without this the WS
        # handler crashes on our combos and no true-up happens. LEG_A->symbol1 / LEG_B->symbol2 must
        # match the child_orders order in the payload (it does).
        try:
            self.app.dump_raw_parent_order_info(vid, {"symbol1": sym_a, "symbol2": sym_b,
                                                      "qty1": float(qty_a), "qty2": float(qty_b),
                                                      "account": self.account})
        except Exception as e:
            configObject.masterlog.get_logger("pair_netting", "warning")(f"register combo {vid} failed: {e}")
        r = requests.post(f"{configObject.base_rest_url}/api/multi_orders/", json=payload,
                          headers=self.app.get_headers(),
                          timeout=configObject.request_timeout_config.get("place_order", 30))
        if r.status_code not in _OK:
            configObject.masterlog.get_logger("pair_netting", "critical")(
                f"submit_combo FAILED http={r.status_code} vid={vid} resp={r.text[:300]}")
        return vid

    def cancel(self, venue_order_id: str) -> bool:
        r = requests.post(f"{configObject.base_rest_url}/api/cancel_multi_orders/",
                          json={"custom_order_ids": [venue_order_id]}, headers=self.app.get_headers(),
                          timeout=configObject.request_timeout_config.get("cancel_order", 30))
        if r.status_code not in _OK:
            configObject.masterlog.get_logger("pair_netting", "warning")(
                f"cancel http={r.status_code} vid={venue_order_id} resp={r.text[:300]}")
        return True


class LiveMarketData:
    """MarketDataPort -> SHM best bid/ask (descaled) for the leg's symbol."""

    def __init__(self, app, symbol_by_leg: Dict[LegId, str]) -> None:
        self.app = app
        self.symbol_by_leg = symbol_by_leg

    def bbo(self, leg: LegId) -> Tuple[float, float]:
        return self.app.pn_bbo(self.symbol_by_leg[leg])           # (bid, ask); None if no snapshot


class LiveFills:
    """FillsPort -> per-leg cumulative (filled, avg) from the WS-populated OrderInfoMleg."""

    def __init__(self, app, legs=(LegId.LEG_A, LegId.LEG_B)) -> None:
        self.app = app
        self.legs = legs

    def cumulative(self, venue_order_id: str) -> Dict[LegId, Tuple[float, float]]:
        oi = self.app.get_ws_order_info(venue_order_id)
        if oi is None:
            return {}
        out: Dict[LegId, Tuple[float, float]] = {}
        if LegId.LEG_A in self.legs:
            out[LegId.LEG_A] = (oi.executed_qty1 or 0.0, oi.avg_price1 or 0.0)
        if LegId.LEG_B in self.legs:
            out[LegId.LEG_B] = (oi.executed_qty2 or 0.0, oi.avg_price2 or 0.0)
        return out

    def is_terminal(self, venue_order_id: str) -> bool:
        """Venue-confirmed terminal (order_canceled/order_completed landed in ORDERS_DICT) --
        the fills above are FINAL. Gates cancel-confirm-before-replace (behavior change #3)."""
        oi = self.app.get_ws_order_info(venue_order_id)
        return oi is not None and oi.raw_order_status in (OrderStatusState.CANCELLED,
                                                          OrderStatusState.CLOSED)


class LiveClock:
    """ClockPort -> wall clock."""

    def now(self) -> dt.datetime:
        return dt.datetime.now()


class LiveAlerts:
    """AlertPort -> masterlog CRITICAL (operator square-off visibility; SPEC Sec.9)."""

    def __init__(self, logger_name: str = "pair_netting_alert") -> None:
        self.logger_name = logger_name

    def critical(self, payload: dict) -> None:
        configObject.masterlog.get_logger(self.logger_name, "critical")(str(payload))
