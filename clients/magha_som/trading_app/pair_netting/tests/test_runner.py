"""Step 9d verification -- PairNettingRunner drives the engine from a fake app (no network).

Asserts:
  * an incoming VaisakhaSomOrderMleg-like order is built into an engine Order (horizon from the
    order_key's config duration; legs mapped to canonical LEG_A=sym_a/LEG_B=sym_b).
  * opposite-direction order_keys on the SAME pair (..._LONG / ..._SHORT) land in ONE pair engine
    and CROSS/net; the fully-crossed order COMPLETEs, the residual works on.
  * on a window tick, the runner resolves and submits ONE combo (single endpoint) with the residual
    legs and duration == the engine slice horizon.
  * off-tick (no new orders, before breakpoint) it does nothing.
"""

import datetime as dt
import time
from queue import Queue

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting import live_adapters as la  # noqa: E402
from clients.magha_som.trading_app.pair_netting.runner import PairNettingRunner  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
BTC, ETH = "BTC-USDT.PERP", "ETH-USDT.PERP"


class _Resp:
    def __init__(self, code=201, text="ok"):
        self.status_code, self.text = code, text


class _PostRec:
    def __init__(self):
        self.calls = []

    def __call__(self, url, json=None, headers=None, timeout=None):
        self.calls.append({"url": url, "json": json})
        return _Resp(201)


class FakeOrder:
    def __init__(self, s1, s2, q1, q2, side1, side2, account, order_key, model):
        self.symbol1, self.symbol2, self.qty1, self.qty2 = s1, s2, q1, q2
        self.side1, self.side2, self.account, self.order_key = side1, side2, account, order_key
        self.child_trading_model = model


class FakeApp:
    KEEP_GROUPING_THREAD_RUNNING = True

    def __init__(self):
        self.place_order_queue = Queue()
        self.mleg_params = {"BTC_ETH_5T_LONG": {"duration": 180}, "BTC_ETH_5T_SHORT": {"duration": 180}}
        self.CLIENT_PARAMS = {"grouping_order_params": {"grouping_order_interval": 180, "grouping_order_offset": 5}}
        self.SYMBOL_INFO_DICT = {BTC: {"min_order_size": 50.0, "oems_symbol": "BTC:PERP-USDT"},
                                 ETH: {"min_order_size": 20.0, "oems_symbol": "ETH:PERP-USDT"}}
        self.books = {BTC: (49999.0, 50001.0), ETH: (2999.0, 3001.0)}
        self.ws = {}

    def get_headers(self):
        return {}

    def dump_raw_parent_order_info(self, *a, **k):
        pass

    def get_mleg_place_order_payload(self, symbol1, side1, qty1, symbol2, side2, qty2,
                                     order_param_key, account, order_id):
        return {"duration": 999, "strategy": "TWAP", "accounts": [account], "custom_order_id": order_id,
                "child_orders": [
                    {"pair": symbol1, "side": "buy" if side1 == BUY else "sell", "base_asset_qty": qty1},
                    {"pair": symbol2, "side": "buy" if side2 == BUY else "sell", "base_asset_qty": qty2}]}

    def get_ws_order_info(self, vid):
        return self.ws.get(vid)

    def pn_bbo(self, symbol):
        return self.books.get(symbol)


def _tick_now(interval=180, offset=5):
    base = (int(time.time()) // interval) * interval + offset
    return dt.datetime.fromtimestamp(base)


def test_runner_pair_cross_and_combo_submit():
    banner("runner: LONG+SHORT net in one pair engine; residual -> one combo")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)

    # LONG = buy BTC / sell ETH; SHORT = sell BTC / buy ETH (opposite -> cross).
    o1 = FakeOrder(BTC, ETH, 0.01, 0.2, BUY, SELL, "IntegrationTesting", "BTC_ETH_5T_LONG", 1)
    o2 = FakeOrder(BTC, ETH, 0.006, 0.12, SELL, BUY, "IntegrationTesting", "BTC_ETH_5T_SHORT", 2)
    app.place_order_queue.put((o1, "c1"))
    app.place_order_queue.put((o2, "c2"))

    now = _tick_now()
    runner._drain_intake(now)
    check(len(runner.pairs) == 1, "both orders routed to ONE pair engine")
    st = next(iter(runner.pairs.values()))
    check(len(st.pending) == 2, "both orders pending the window tick")

    runner._maybe_resolve(now)                          # tick -> intake + resolve
    eng = st.engine
    check("c2" in eng.completed, "SHORT fully crossed on both legs -> COMPLETE")
    check("c1" in eng.active_orders, "LONG keeps the residual -> ACTIVE")

    check(len(rec.calls) == 1, "exactly one combo submitted")
    call = rec.calls[0]
    check(call["url"].endswith("/api/multi_orders/"), "single endpoint used")
    p = call["json"]
    check(p["duration"] == 180, f"duration == slice horizon (180), got {p['duration']}")
    check(p["accounts"] == ["IntegrationTesting"], "account passed through")
    co = {c["pair"]: c for c in p["child_orders"]}
    check(approx(co[BTC]["base_asset_qty"], 0.004, 1e-6) and co[BTC]["side"] == "buy",
          f"BTC residual BUY ~0.004, got {co[BTC]}")
    check(approx(co[ETH]["base_asset_qty"], 0.08, 1e-6) and co[ETH]["side"] == "sell",
          f"ETH residual SELL ~0.08, got {co[ETH]}")
    ok()


def test_runner_do_nothing_off_tick():
    banner("runner: off-tick with pending orders -> no resolve")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((FakeOrder(BTC, ETH, 0.01, 0.2, BUY, SELL, "IntegrationTesting", "BTC_ETH_5T_LONG", 1), "c1"))

    off = _tick_now() + dt.timedelta(seconds=37)        # not on the interval/offset grid
    runner._drain_intake(off)
    runner._maybe_resolve(off)
    check(len(rec.calls) == 0, "no submit off-tick")
    st = next(iter(runner.pairs.values()))
    check(len(st.pending) == 1, "order still pending (acted at the next tick)")
    ok()


def main():
    test_runner_pair_cross_and_combo_submit()
    test_runner_do_nothing_off_tick()
    print("\nStep 9d (runner): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
