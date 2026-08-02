"""Single-leg (sleg) runner verification -- the NEW runner code paths for single-asset
(MaghaSomOrder-shaped) intake, driven from a fake app (no network).

Asserts:
  * a single-asset order (no symbol2) builds a 1-leg engine Order: one engine per SYMBOL
    (pair_key = frozenset({symbol})), cfg.legs == (LEG_A,), horizon from sleg_params,
    CHILD_PARENT_EXITS marked, 1-tuple legmap.
  * opposing singles on the SAME symbol land in ONE engine and cross; the residual goes
    out as ONE 1-element-child_orders combo with duration == the engine slice horizon.
  * singles on different symbols get separate engines (no cross-asset netting).
  * a 1-leg engine and a 2-leg pair engine coexist without cross-engine netting.
  * unknown sleg order_key -> dropped + OrderInfo ERROR/REJECTED pushed (E4 parity).
  * off-tick -> nothing happens.
  * terminal push mirrors the single-leg order as OrderInfo (FILLED, blend vwap).
"""

import datetime as dt
import time
from queue import Queue

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting import live_adapters as la  # noqa: E402
from clients.magha_som.trading_app.pair_netting.domain import LegId  # noqa: E402
from clients.magha_som.trading_app.pair_netting.runner import PairNettingRunner  # noqa: E402
from utils.zmq_server_schema import (OrderExecType, OrderInfo, OrderStatusState, SideEnum,  # noqa: E402
                                     TradeObjectStatus)

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B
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


class _WsOI:
    """Minimal OrderInfoMleg stand-in for LiveFills (1-leg reads qty1/px1 + status)."""

    def __init__(self, e1, a1, status=OrderStatusState.CLOSED):
        self.executed_qty1, self.avg_price1 = e1, a1
        self.executed_qty2, self.avg_price2 = 0.0, 0.0
        self.raw_order_status = status


class FakeSlegOrder:
    """MaghaSomOrder field shape: single symbol/qty/side -- deliberately NO symbol2 attr."""

    def __init__(self, symbol, qty, side, account, order_key, model):
        self.symbol, self.qty, self.side = symbol, qty, side
        self.account, self.order_key = account, order_key
        self.child_trading_model = model


class FakeMlegOrder:
    def __init__(self, s1, s2, q1, q2, side1, side2, account, order_key, model):
        self.symbol1, self.symbol2, self.qty1, self.qty2 = s1, s2, q1, q2
        self.side1, self.side2, self.account, self.order_key = side1, side2, account, order_key
        self.child_trading_model = model


class FakeApp:
    KEEP_GROUPING_THREAD_RUNNING = True

    def __init__(self):
        self.place_order_queue = Queue()
        self.sleg_params = {"BTC": {"duration": 180}, "ETH": {"duration": 180}}
        self.mleg_params = {"BTC_ETH_5T_LONG": {"duration": 180}}
        self.CLIENT_PARAMS = {"grouping_order_params": {"grouping_order_interval": 180, "grouping_order_offset": 5}}
        self.SYMBOL_INFO_DICT = {BTC: {"min_order_size": 50.0, "oems_symbol": "BTC:PERP-USDT"},
                                 ETH: {"min_order_size": 20.0, "oems_symbol": "ETH:PERP-USDT"}}
        self.books = {BTC: (49999.0, 50001.0), ETH: (2999.0, 3001.0)}
        self.ws = {}
        self.CHILD_PARENT_EXITS = {}
        self.order_info_pushes = []          # (oid, order_info) from update_get_order_info

    def get_headers(self):
        return {}

    def dump_raw_parent_order_info(self, *a, **k):
        pass

    def update_get_order_info(self, child_order_id, order_info=None, type_=""):
        self.order_info_pushes.append((child_order_id, order_info))

    def get_sleg_place_order_payload(self, symbol, side, qty, order_param_key, account, order_id):
        return {"duration": 999, "strategy": "TWAP", "accounts": [account], "custom_order_id": order_id,
                "child_orders": [
                    {"pair": symbol, "side": "buy" if side == BUY else "sell", "base_asset_qty": qty}]}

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


def _sleg(symbol=BTC, qty=0.01, side=BUY, key="BTC", model=1):
    return FakeSlegOrder(symbol, qty, side, "IntegrationTesting", key, model)


def test_sleg_intake_builds_one_leg_order():
    banner("sleg intake: one engine per SYMBOL, 1-leg config, horizon from sleg params")
    app = FakeApp()
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(), "c1"))

    now = _tick_now()
    runner._drain_intake(now)
    check(len(runner.pairs) == 1 and frozenset((BTC,)) in runner.pairs,
          f"engine keyed by frozenset({{BTC}}), got {list(runner.pairs)}")
    st = runner.pairs[frozenset((BTC,))]
    check(st.engine.cfg.legs == (A,), f"1-leg engine config, got {st.engine.cfg.legs}")
    check(st.engine.cfg.symbols == {A: BTC}, "LEG_A bound to the single symbol")
    check(len(st.pending) == 1, "order pending the window tick")
    order = st.pending[0][0]
    check(order.horizon_s == 180, f"horizon from sleg_params duration, got {order.horizon_s}")
    check(set(order.legs) == {A}, "exactly one leg on the engine Order")
    check(runner._legmap["c1"] == (A,), f"1-tuple legmap, got {runner._legmap['c1']}")
    check(app.CHILD_PARENT_EXITS.get("c1") is True, "legacy no-parent timeout suppressed")
    ok()


def test_sleg_cross_and_single_submit():
    banner("sleg: opposing singles cross; residual -> ONE 1-child combo, duration=slice horizon")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(qty=0.01, side=BUY), "c1"))
    app.place_order_queue.put((_sleg(qty=0.006, side=SELL), "c2"))

    now = _tick_now()
    runner._drain_intake(now)
    check(len(runner.pairs) == 1, "both singles routed to the ONE BTC engine")
    runner._maybe_resolve(now)
    eng = runner.pairs[frozenset((BTC,))].engine

    check("c2" in eng.completed, "SELL fully crossed -> COMPLETE (zero venue footprint)")
    check("c1" in eng.active_orders, "BUY keeps the residual -> ACTIVE")
    check(len(rec.calls) == 1, f"exactly one combo submitted, got {len(rec.calls)}")
    call = rec.calls[0]
    check(call["url"].endswith("/api/multi_orders/"), "single endpoint used")
    p = call["json"]
    check(p["duration"] == 180, f"duration == engine slice horizon (180), got {p['duration']}")
    check(p["accounts"] == ["IntegrationTesting"], "account passed through")
    check(len(p["child_orders"]) == 1, f"ONE child order (no phantom leg), got {p['child_orders']}")
    co = p["child_orders"][0]
    check(co["pair"] == BTC and co["side"] == "buy" and approx(co["base_asset_qty"], 0.004, 1e-9),
          f"BTC residual BUY 0.004, got {co}")

    ## the crossed order's terminal mirror is a single-leg OrderInfo at the blend vwap (mid)
    term = [oi for oid, oi in app.order_info_pushes if oid == "c2"][-1]
    check(isinstance(term, OrderInfo), f"single-leg mirror is OrderInfo, got {type(term)}")
    check(term.exec_type == OrderExecType.FILLED and term.trd_obj_status == TradeObjectStatus.CLOSED,
          "terminal push FILLED/CLOSED")
    check(approx(term.executed_qty, 0.006) and approx(term.avg_price, 50000.0),
          f"executed 0.006 @ mid 50000, got {term.executed_qty}@{term.avg_price}")
    check(term.side == SELL and approx(term.remaining_qty, 0.0), "side + zero remaining")
    ok()


def test_sleg_two_assets_isolated():
    banner("sleg: BTC and ETH singles -> two engines, two submits, no cross-asset netting")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(BTC, 0.01, BUY, "BTC", 1), "c1"))
    app.place_order_queue.put((_sleg(ETH, 0.13, BUY, "ETH", 2), "c2"))

    now = _tick_now()
    runner._drain_intake(now)
    check(len(runner.pairs) == 2, "one engine per symbol")
    runner._maybe_resolve(now)
    check(len(rec.calls) == 2, "one combo per symbol")
    by_pair = {c["json"]["child_orders"][0]["pair"]: c["json"] for c in rec.calls}
    check(approx(by_pair[BTC]["child_orders"][0]["base_asset_qty"], 0.01, 1e-9), "BTC full qty (nothing netted)")
    check(approx(by_pair[ETH]["child_orders"][0]["base_asset_qty"], 0.13, 1e-9), "ETH full qty (nothing netted)")
    ok()


def test_sleg_no_cross_between_single_and_pair_engines():
    banner("sleg + mleg coexistence: BTC single and BTC-ETH pair never net across engines")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(BTC, 0.008, BUY, "BTC", 1), "c1"))
    app.place_order_queue.put(
        (FakeMlegOrder(BTC, ETH, 0.008, 0.128, SELL, BUY, "IntegrationTesting", "BTC_ETH_5T_LONG", 2), "c2"))

    now = _tick_now()
    runner._drain_intake(now)
    check(len(runner.pairs) == 2, f"single-asset and pair engines coexist, got {list(runner.pairs)}")
    check(frozenset((BTC,)) in runner.pairs and frozenset((BTC, ETH)) in runner.pairs,
          "keys: frozenset({BTC}) and frozenset({BTC, ETH})")
    runner._maybe_resolve(now)
    check(len(rec.calls) == 2, "each engine submits its own combo")
    n_children = sorted(len(c["json"]["child_orders"]) for c in rec.calls)
    check(n_children == [1, 2], f"one 1-child and one 2-child combo, got {n_children}")
    ## the opposing BTC flows were NOT netted across engines: both combos carry their full BTC qty
    for c in rec.calls:
        btc_children = [x for x in c["json"]["child_orders"] if x["pair"] == BTC]
        check(len(btc_children) == 1 and approx(btc_children[0]["base_asset_qty"], 0.008, 1e-9),
              f"full BTC qty in each combo (no cross-engine netting), got {btc_children}")
    eng_s = runner.pairs[frozenset((BTC,))].engine
    eng_p = runner.pairs[frozenset((BTC, ETH))].engine
    check(not eng_s.completed and not eng_p.completed, "nothing completed by netting")
    ok()


def test_sleg_unknown_key_rejected():
    banner("sleg E4: unknown order_key -> dropped + OrderInfo ERROR/REJECTED pushed")
    app = FakeApp()
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(key="XRP_TYPO"), "c1"))

    runner._drain_intake(_tick_now())
    check(len(runner.pairs) == 0, "order dropped, no engine created")
    pushes = [oi for oid, oi in app.order_info_pushes if oid == "c1"]
    check(len(pushes) == 1, "exactly one rejected-info push")
    oi = pushes[0]
    check(isinstance(oi, OrderInfo), f"single-leg reject mirror is OrderInfo, got {type(oi)}")
    check(oi.trd_obj_status == TradeObjectStatus.ERROR and oi.raw_order_status == OrderStatusState.REJECTED
          and oi.exec_type == OrderExecType.REJECTED, "ERROR/REJECTED/REJECTED")
    check(oi.raw_data.get("state") == "REJECTED_AT_INTAKE", "raw_data marks the intake rejection")
    check(approx(oi.sent_qty, 0.01) and oi.side == BUY, "qty/side mirrored from the order")
    ok()


def test_sleg_off_tick_no_action():
    banner("sleg: off-tick with a pending single -> no resolve, no submit")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(), "c1"))

    off = _tick_now() + dt.timedelta(seconds=37)
    runner._drain_intake(off)
    runner._maybe_resolve(off)
    check(len(rec.calls) == 0, "no submit off-tick")
    check(len(runner.pairs[frozenset((BTC,))].pending) == 1, "order still pending the next tick")
    ok()


def test_sleg_terminal_order_info_push():
    banner("sleg: venue order_completed sweep -> terminal OrderInfo (FILLED, venue vwap)")
    app = FakeApp()
    rec = _PostRec()
    la.requests.post = rec
    runner = PairNettingRunner(app)
    app.place_order_queue.put((_sleg(qty=0.01, side=BUY), "c1"))

    now = _tick_now()
    runner._drain_intake(now)
    runner._maybe_resolve(now)
    check(len(rec.calls) == 1, "trail submitted")
    vid = rec.calls[0]["json"]["custom_order_id"]

    ## venue fills the whole trail and reports order_completed
    app.ws[vid] = _WsOI(0.01, 50000.5, OrderStatusState.CLOSED)
    runner.notify_venue_complete(vid)
    runner._drain_venue_done(now + dt.timedelta(seconds=30))

    eng = runner.pairs[frozenset((BTC,))].engine
    check("c1" in eng.completed, "order settled via the early-completion sweep")
    term = [oi for oid, oi in app.order_info_pushes if oid == "c1"][-1]
    check(isinstance(term, OrderInfo), "terminal mirror is OrderInfo")
    check(term.exec_type == OrderExecType.FILLED and term.trd_obj_status == TradeObjectStatus.CLOSED,
          "FILLED/CLOSED at terminal")
    check(approx(term.executed_qty, 0.01) and approx(term.avg_price, 50000.5, 1e-6),
          f"executed 0.01 @ venue vwap 50000.5, got {term.executed_qty}@{term.avg_price}")
    check(approx(term.remaining_qty, 0.0), "zero remaining")
    ok()


def main():
    test_sleg_intake_builds_one_leg_order()
    test_sleg_cross_and_single_submit()
    test_sleg_two_assets_isolated()
    test_sleg_no_cross_between_single_and_pair_engines()
    test_sleg_unknown_key_rejected()
    test_sleg_off_tick_no_action()
    test_sleg_terminal_order_info_push()
    print("\nSingle-leg runner (sleg): ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
