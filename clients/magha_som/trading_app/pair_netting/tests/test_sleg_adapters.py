"""Single-leg (sleg) live-adapter verification -- unit-smoke with a stub app and a
monkeypatched ``requests.post`` (no network). Asserts:

  * LiveVenue.submit_combo with a 1-leg symbol_by_leg builds the payload via
    get_sleg_place_order_payload, POSTs to the SAME single /api/multi_orders/ endpoint,
    OVERRIDES duration with the engine slice horizon, ships exactly ONE child order
    (no phantom LEG_B), and registers the parent with num_legs=1 / symbol2=None
    (the discriminator for base.get_child_order_info's single-leg parse branch).
  * a 4xx submit does not raise (vid still returned; engine keeps its bookkeeping).
  * cancel is unchanged (custom_order_ids -> /api/cancel_multi_orders/).
  * LiveFills(legs=(LEG_A,)) maps executed_qty1/avg_price1 to LEG_A ONLY.
  * LiveMarketData.bbo(LEG_A) reads the single symbol's book.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import LegId  # noqa: E402
from clients.magha_som.trading_app.pair_netting import live_adapters as la  # noqa: E402
from utils.zmq_server_schema import OrderStatusState, SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B
BTC = "BTC-USDT.PERP"


class _Resp:
    def __init__(self, code=201, text="ok"):
        self.status_code, self.text = code, text


class _PostRec:
    def __init__(self, code=201):
        self.calls, self.code = [], code

    def __call__(self, url, json=None, headers=None, timeout=None):
        self.calls.append({"url": url, "json": json, "headers": headers})
        return _Resp(self.code)


class _OI:
    def __init__(self, e1, a1, e2=0.0, a2=0.0, status=OrderStatusState.OPEN):
        self.executed_qty1, self.avg_price1 = e1, a1
        self.executed_qty2, self.avg_price2 = e2, a2
        self.raw_order_status = status


class StubApp:
    def __init__(self):
        self.ws = {}
        self.books = {}
        self.registrations = []              # (vid, dict) from dump_raw_parent_order_info

    def get_headers(self):
        return {"Authorization": "Token x"}

    def dump_raw_parent_order_info(self, vid, dict_data, **k):
        self.registrations.append((vid, dict_data))

    def get_sleg_place_order_payload(self, symbol, side, qty, order_param_key, account, order_id):
        return {
            "duration": 999,                 # config default -> adapter must override
            "strategy": "TWAP",
            "accounts": [account],
            "custom_order_id": order_id,
            "child_orders": [
                {"pair": symbol, "side": "buy" if side == BUY else "sell", "base_asset_qty": qty}],
        }

    def get_ws_order_info(self, vid):
        return self.ws.get(vid)

    def pn_bbo(self, symbol):
        return self.books.get(symbol)


def test_sleg_submit_endpoint_payload_duration():
    banner("sleg submit: single endpoint, 1 child order, duration override, num_legs=1 registration")
    app = StubApp()
    rec = _PostRec()
    la.requests.post = rec
    venue = la.LiveVenue(app, order_key="BTC", account="IntegrationTesting", symbol_by_leg={A: BTC})

    vid = venue.submit_combo({A: (BUY, 0.01)}, horizon_s=180)
    check(vid.startswith("BTC_"), "vid prefixed by the sleg order_key")
    check(len(rec.calls) == 1, "exactly one POST")
    c = rec.calls[0]
    check(c["url"].endswith("/api/multi_orders/"), f"same single endpoint as pairs, got {c['url']}")
    p = c["json"]
    check(p["duration"] == 180, f"duration overridden with engine horizon (180), got {p['duration']}")
    check(p["custom_order_id"] == vid, "payload carries the client vid")
    check(p["accounts"] == ["IntegrationTesting"], "account passed through")
    check(len(p["child_orders"]) == 1, f"exactly ONE child order (no phantom LEG_B), got {p['child_orders']}")
    co = p["child_orders"][0]
    check(co["pair"] == BTC and co["side"] == "buy" and approx(co["base_asset_qty"], 0.01),
          f"single leg mapped, got {co}")

    check(len(app.registrations) == 1, "parent registered for the WS parse branch")
    rvid, reg = app.registrations[0]
    check(rvid == vid, "registered under the combo vid")
    check(reg.get("num_legs") == 1 and reg.get("symbol2") is None,
          f"num_legs=1 / symbol2=None discriminator, got {reg}")
    check(reg.get("symbol1") == BTC and approx(reg.get("qty1"), 0.01) and approx(reg.get("qty2"), 0.0),
          f"single symbol + qty registered, got {reg}")
    ok()


def test_sleg_submit_failure_no_raise():
    banner("sleg submit: 4xx response does not raise; vid still returned")
    app = StubApp()
    rec = _PostRec(code=422)
    la.requests.post = rec
    venue = la.LiveVenue(app, order_key="BTC", account="IntegrationTesting", symbol_by_leg={A: BTC})
    vid = venue.submit_combo({A: (SELL, 0.0123456789)}, horizon_s=60)
    check(isinstance(vid, str) and vid.startswith("BTC_"), "vid returned despite venue rejection")
    check(len(rec.calls) == 1, "the rejected POST was attempted once (no auto-retry, v1)")
    ok()


def test_sleg_cancel():
    banner("sleg cancel: unchanged custom_order_ids -> /api/cancel_multi_orders/")
    app = StubApp()
    rec = _PostRec()
    la.requests.post = rec
    venue = la.LiveVenue(app, order_key="BTC", account="IntegrationTesting", symbol_by_leg={A: BTC})
    venue.cancel("BTC_abc1")
    c = rec.calls[0]
    check(c["url"].endswith("/api/cancel_multi_orders/"), "cancel endpoint used")
    check(c["json"] == {"custom_order_ids": ["BTC_abc1"]}, f"cancel by custom_order_id, got {c['json']}")
    ok()


def test_sleg_fills_mapping_one_leg():
    banner("LiveFills(legs=(LEG_A,)): leg-A only mapping + terminal detection")
    app = StubApp()
    fills = la.LiveFills(app, legs=(A,))

    app.ws["v1"] = _OI(0.007, 50000.5)
    cum = fills.cumulative("v1")
    check(cum == {A: (0.007, 50000.5)}, f"LEG_A <- executed_qty1/avg_price1, got {cum}")
    check(B not in cum, "no LEG_B key for a 1-leg fills adapter")
    check(fills.cumulative("missing") == {}, "unknown vid -> empty (no fills yet)")

    check(not fills.is_terminal("v1"), "OPEN status is not terminal")
    app.ws["v1"] = _OI(0.01, 50000.5, status=OrderStatusState.CLOSED)
    check(fills.is_terminal("v1"), "CLOSED (order_completed) is terminal")
    app.ws["v2"] = _OI(0.0, 0.0, status=OrderStatusState.CANCELLED)
    check(fills.is_terminal("v2"), "CANCELLED is terminal")
    ok()


def test_sleg_marketdata():
    banner("LiveMarketData: bbo(LEG_A) reads the single symbol's book")
    app = StubApp()
    app.books[BTC] = (49999.0, 50001.0)
    md = la.LiveMarketData(app, {A: BTC})
    check(md.bbo(A) == (49999.0, 50001.0), "bbo(LEG_A) reads the symbol's SHM book")
    ok()


def main():
    test_sleg_submit_endpoint_payload_duration()
    test_sleg_submit_failure_no_raise()
    test_sleg_cancel()
    test_sleg_fills_mapping_one_leg()
    test_sleg_marketdata()
    print("\nSingle-leg adapters (sleg): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
