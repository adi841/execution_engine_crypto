"""Step 9b verification -- live adapters wire the combo ports onto the existing app methods.

Unit-smoke with a stub `app` + a monkeypatched `requests.post` (no network). Asserts:
  * submit_combo POSTs to the SINGLE /api/multi_orders/ endpoint, builds the payload via
    get_mleg_place_order_payload, OVERRIDES duration with the engine slice horizon, maps both legs
    to symbol1/symbol2, and uses a client custom_order_id.
  * cancel POSTs {"custom_order_ids":[vid]} to /api/cancel_multi_orders/.
  * LiveMarketData.bbo / LiveFills.cumulative map symbol/leg correctly.
The real venue round-trip was validated by the 9c testnet spike (201 create + 200 cancel).
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import LegId  # noqa: E402
from clients.magha_som.trading_app.pair_netting import live_adapters as la  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B


class _Resp:
    def __init__(self, code=201, text="ok"):
        self.status_code, self.text = code, text


class _PostRec:
    """Records requests.post(url, json=..., ...) calls and returns a 201."""

    def __init__(self):
        self.calls = []

    def __call__(self, url, json=None, headers=None, timeout=None):
        self.calls.append({"url": url, "json": json, "headers": headers})
        return _Resp(201)


class _OI:
    def __init__(self, e1, a1, e2, a2):
        self.executed_qty1, self.avg_price1 = e1, a1
        self.executed_qty2, self.avg_price2 = e2, a2


class StubApp:
    def __init__(self):
        self.ws = {}            # vid -> _OI
        self.books = {}         # symbol -> (bid, ask)

    def get_headers(self):
        return {"Authorization": "Token x"}

    def dump_raw_parent_order_info(self, *a, **k):
        pass

    def get_mleg_place_order_payload(self, symbol1, side1, qty1, symbol2, side2, qty2,
                                     order_param_key, account, order_id):
        return {
            "duration": 999,                          # config default -> adapter must override
            "strategy": "TWAP",
            "accounts": [account],
            "custom_order_id": order_id,
            "child_orders": [
                {"pair": symbol1, "side": "buy" if side1 == BUY else "sell", "base_asset_qty": qty1},
                {"pair": symbol2, "side": "buy" if side2 == BUY else "sell", "base_asset_qty": qty2},
            ],
        }

    def get_ws_order_info(self, vid):
        return self.ws.get(vid)

    def pn_bbo(self, symbol):
        return self.books.get(symbol)


def _ctx():
    return StubApp(), {A: "BTC-USDT.PERP", B: "ETH-USDT.PERP"}


def test_submit_combo_single_endpoint_and_duration_override():
    banner("submit_combo: single endpoint, duration override, both legs mapped")
    app, sbl = _ctx()
    rec = _PostRec()
    la.requests.post = rec                            # monkeypatch (no network)
    venue = la.LiveVenue(app, order_key="BTC_ETH_5T_LONG", account="IntegrationTesting", symbol_by_leg=sbl)

    vid = venue.submit_combo({A: (BUY, 2.0), B: (SELL, 2000.0)}, horizon_s=180)
    check(vid.startswith("BTC_ETH_5T_LONG_"), "vid is a client custom_order_id prefixed by order_key")
    check(len(rec.calls) == 1, "exactly one POST")
    c = rec.calls[0]
    check(c["url"].endswith("/api/multi_orders/"), f"single endpoint used, got {c['url']}")
    p = c["json"]
    check(p["duration"] == 180, f"duration overridden with engine horizon (180), got {p['duration']}")
    check(p["custom_order_id"] == vid, "payload carries the client vid")
    check(p["accounts"] == ["IntegrationTesting"], "authorized account passed through")
    co = p["child_orders"]
    check(co[0]["pair"] == "BTC-USDT.PERP" and co[0]["side"] == "buy" and approx(co[0]["base_asset_qty"], 2.0),
          "leg A -> symbol1 BUY 2.0")
    check(co[1]["pair"] == "ETH-USDT.PERP" and co[1]["side"] == "sell" and approx(co[1]["base_asset_qty"], 2000.0),
          "leg B -> symbol2 SELL 2000.0")
    ok()


def test_cancel_posts_custom_order_id():
    banner("cancel -> POST custom_order_ids to /api/cancel_multi_orders/")
    app, sbl = _ctx()
    rec = _PostRec()
    la.requests.post = rec
    venue = la.LiveVenue(app, order_key="K", account="IntegrationTesting", symbol_by_leg=sbl)
    venue.cancel("K_abc")
    c = rec.calls[0]
    check(c["url"].endswith("/api/cancel_multi_orders/"), "cancel endpoint used")
    check(c["json"] == {"custom_order_ids": ["K_abc"]}, f"cancel by custom_order_id, got {c['json']}")
    ok()


def test_marketdata_and_fills_mapping():
    banner("bbo / cumulative map symbol<->leg correctly")
    app, sbl = _ctx()
    app.books["BTC-USDT.PERP"] = (49999.0, 50001.0)
    md = la.LiveMarketData(app, sbl)
    check(md.bbo(A) == (49999.0, 50001.0), "bbo(LEG_A) reads symbol1's book")

    app.ws["v1"] = _OI(1.5, 50000.0, 1500.0, 3000.0)
    fills = la.LiveFills(app, legs=(A, B))
    cum = fills.cumulative("v1")
    check(cum[A] == (1.5, 50000.0), "leg A <- executed_qty1/avg_price1")
    check(cum[B] == (1500.0, 3000.0), "leg B <- executed_qty2/avg_price2")
    check(fills.cumulative("missing") == {}, "unknown vid -> empty (no fills yet)")
    ok()


def test_clock():
    banner("LiveClock.now returns wall clock")
    check(isinstance(la.LiveClock().now(), dt.datetime), "now() is a datetime")
    ok()


def main():
    test_submit_combo_single_endpoint_and_duration_override()
    test_cancel_posts_custom_order_id()
    test_marketdata_and_fills_mapping()
    test_clock()
    print("\nStep 9b (live adapters): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
