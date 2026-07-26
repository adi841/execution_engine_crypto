"""PairNettingRunner -- drives the engine(s) from the live app (Step 9d).

Owns one PairNettingEngine per *pair* (so opposite-direction order_keys on the same symbols cross
and net). Drains ``app.place_order_queue``, builds engine Orders from the incoming
VaisakhaSomOrderMleg, and resolves on the spec's two triggers (SPEC Sec.8):
  * new-order window tick: ``floor(now) % grouping_order_interval == grouping_order_offset``
    (read from config -- the `:05`-style window is NOT hardcoded). New orders accumulated since the
    last tick are acted at the tick; their ``start_ts`` is the tick time.
  * breakpoint: ``now >= `` the engine's next breakpoint (a horizon-end), which generally falls
    between ticks -- the engine must re-pace there.

The engine + ports are pure; this runner + the live_adapters are the only live-facing glue. The
legacy grouping path is left intact but inactive (the runner replaces it on the grouping thread).
"""

import datetime as dt
import queue
import time
import traceback
from typing import Dict, List, Optional, Tuple

from config import configObject
from utils.zmq_server_schema import (OrderExecType, OrderInfo, OrderInfoMleg, OrderStatusState,
                                     SideEnum, TradeObjectStatus)

from .config import EngineConfig
from .domain import LegId, LegTarget, Order
from .engine import PairNettingEngine
from .live_adapters import LiveAlerts, LiveClock, LiveFills, LiveMarketData, LiveVenue

_LOG = "pair_netting"


def next_tick_after(now: dt.datetime, interval: int, offset: int) -> dt.datetime:
    """The first window tick strictly after ``now`` on the interval/offset grid (UTC-naive epoch)."""
    ts = int(now.timestamp())
    base = ts - (ts % interval) + (offset % interval)
    while base <= ts:
        base += interval
    return dt.datetime.fromtimestamp(base)


class _PairState:
    def __init__(self, engine: PairNettingEngine, symbol_by_leg: Dict[LegId, str]) -> None:
        self.engine = engine
        self.symbol_by_leg = symbol_by_leg
        self.pending: List[Tuple[Order, dt.datetime]] = []   # (order, arrival_ts) awaiting the next tick
        self.next_breakpoint: Optional[dt.datetime] = None
        self.resolve_deferred = False    # HOLD: a cancel awaits venue confirm; retry every loop


class PairNettingRunner:
    def __init__(self, app) -> None:
        self.app = app
        self.pairs: Dict[frozenset, _PairState] = {}
        self._seq = 0
        self._last_tick_sec: Optional[int] = None
        # order_id -> (leg holding the client's symbol1, leg holding symbol2); needed to map the
        # engine's canonical LEG_A/LEG_B attribution back onto the client's qty1/qty2 view.
        # Single-asset (sleg) orders store a 1-tuple (LEG_A,).
        self._legmap: Dict[str, Tuple[LegId, ...]] = {}
        # Combo vids the venue reported terminal (ws_order_handler.callback_order_completed,
        # WS thread) -> swept on the grouping thread (early completion; A5-gate decision).
        self._venue_done_q: "queue.Queue[str]" = queue.Queue()

    def notify_venue_complete(self, vid: str) -> None:
        """Called from the WS thread on the venue's ``order_completed`` event. Signal only --
        the engine is owned by the grouping thread; run_loop applies the sweep on its next
        iteration (<=~0.1s). Unknown vids (legacy combos) are ignored at dispatch."""
        self._venue_done_q.put(vid)

    # ------------------------------------------------------------------ #
    # Thread entry (replaces grouping_orders on the grouping thread)
    # ------------------------------------------------------------------ #
    def run_loop(self) -> None:
        last_hb = None
        while getattr(self.app, "KEEP_GROUPING_THREAD_RUNNING", True):
            try:
                now = dt.datetime.now()
                self._drain_intake(now)
                self._drain_venue_done(now)
                self._maybe_resolve(now)
                if last_hb is None or (now - last_hb).total_seconds() >= 60:
                    last_hb = now
                    bps = {"/".join(sorted(k)):
                           (st.next_breakpoint.strftime("%H:%M:%S") if st.next_breakpoint else None,
                            len(st.pending), len(st.engine.adopted))
                           for k, st in self.pairs.items()}
                    configObject.masterlog.get_logger(_LOG, "info")(
                        f"heartbeat {now:%H:%M:%S} pairs={bps} (bp, pending, adopted)")
            except Exception as e:
                tb = traceback.format_exc()
                configObject.masterlog.get_logger(_LOG, "critical")(f"runner loop error: {e}\n{tb}")
            time.sleep(0.1)

    def _bbo_ready(self, st: "_PairState") -> bool:
        for leg in st.engine.cfg.legs:
            try:
                if st.engine.md.bbo(leg) is None:
                    return False
            except Exception:
                return False
        return True

    # ------------------------------------------------------------------ #
    # Intake: drain the queue -> buffer partial Orders per pair (start_ts set at the tick)
    # ------------------------------------------------------------------ #
    def _drain_intake(self, now: dt.datetime) -> None:
        q = self.app.place_order_queue
        while not q.empty():
            op, client_order_id = q.get()
            try:
                order, pair_key = self._build_order(op, client_order_id)
            except Exception as e:
                configObject.masterlog.get_logger(_LOG, "critical")(
                    f"build_order failed for {client_order_id}: {e}")
                self._push_rejected_order_info(op, client_order_id)
                continue
            if order is None:
                self._push_rejected_order_info(op, client_order_id)
                continue
            st = self._ensure_pair(pair_key, op)
            st.pending.append((order, now))
            # One line per order with its full params, so the log shows exactly what is being
            # grouped at the next tick (user request, A2 approval gate 2026-07-08).
            try:
                if getattr(op, "symbol2", None) is None:
                    configObject.masterlog.get_logger(_LOG, "info")(
                        f"INTAKE {client_order_id} model={op.child_trading_model} key={op.order_key} "
                        f"account={op.account} horizon={order.horizon_s}s "
                        f"leg: {op.symbol} {op.side.name} {op.qty} "
                        f"(canonical LEG_A={order.legs[LegId.LEG_A].side.name} "
                        f"{order.legs[LegId.LEG_A].qty:.8f}) arrival={now:%H:%M:%S}")
                else:
                    configObject.masterlog.get_logger(_LOG, "info")(
                        f"INTAKE {client_order_id} model={op.child_trading_model} key={op.order_key} "
                        f"account={op.account} horizon={order.horizon_s}s "
                        f"legs: {op.symbol1} {op.side1.name} {op.qty1} / "
                        f"{op.symbol2} {op.side2.name} {op.qty2} "
                        f"(canonical LEG_A={order.legs[LegId.LEG_A].side.name} "
                        f"{order.legs[LegId.LEG_A].qty:.8f} "
                        f"LEG_B={order.legs[LegId.LEG_B].side.name} "
                        f"{order.legs[LegId.LEG_B].qty:.8f}) arrival={now:%H:%M:%S}")
            except Exception:
                pass
            # Engine-managed orders never get a legacy grouping parent -- mark them so
            # get_order_detail's "failed to be assigned to parent" timeout doesn't flip them
            # to ERROR mid-execution.
            try:
                self.app.CHILD_PARENT_EXITS[client_order_id] = True
            except Exception:
                pass

    def _build_order(self, op, client_order_id: str):
        order_key = op.order_key

        ## Single-asset (sleg) order: MaghaSomOrder has symbol/qty/side, no symbol2.
        ## One engine per symbol -> opposing single-asset signals net exactly like a leg.
        if getattr(op, "symbol2", None) is None:
            params = self.app.sleg_params.get(order_key)
            if params is None:
                configObject.masterlog.get_logger(_LOG, "critical")(
                    f"no sleg params for order_key={order_key} ({client_order_id})")
                return None, None
            horizon_s = int(params["duration"])
            model = str(op.child_trading_model)
            self._legmap[client_order_id] = (LegId.LEG_A,)
            order = Order(
                order_id=client_order_id, arrival_seq=0, arrival_ts=dt.datetime.now(),
                start_ts=dt.datetime.now(), horizon_s=horizon_s,
                legs={LegId.LEG_A: LegTarget(side=op.side, qty=float(op.qty))},
                member_models=[model],
                member_qty={model: {LegId.LEG_A: float(op.qty)}},
            )
            return order, frozenset((op.symbol,))

        params = self.app.mleg_params.get(order_key)
        if params is None:
            configObject.masterlog.get_logger(_LOG, "critical")(
                f"no mleg params for order_key={order_key} ({client_order_id})")
            return None, None
        horizon_s = int(params["duration"])
        sym_a, sym_b = self._canonical(op.symbol1, op.symbol2)
        # Map the order's legs onto canonical LEG_A=sym_a / LEG_B=sym_b (so swapped symbol orders net).
        if op.symbol1 == sym_a:
            (sa, qa), (sb, qb) = (op.side1, op.qty1), (op.side2, op.qty2)
        else:
            (sa, qa), (sb, qb) = (op.side2, op.qty2), (op.side1, op.qty1)
        model = str(op.child_trading_model)
        self._legmap[client_order_id] = (LegId.LEG_A, LegId.LEG_B) if op.symbol1 == sym_a \
            else (LegId.LEG_B, LegId.LEG_A)
        order = Order(
            order_id=client_order_id, arrival_seq=0, arrival_ts=dt.datetime.now(),
            start_ts=dt.datetime.now(), horizon_s=horizon_s,
            legs={LegId.LEG_A: LegTarget(side=sa, qty=float(qa)),
                  LegId.LEG_B: LegTarget(side=sb, qty=float(qb))},
            member_models=[model],
            member_qty={model: {LegId.LEG_A: float(qa), LegId.LEG_B: float(qb)}},
        )
        return order, frozenset((sym_a, sym_b))

    @staticmethod
    def _canonical(s1: str, s2: str) -> Tuple[str, str]:
        return tuple(sorted((s1, s2)))   # LEG_A = lexicographically-first symbol (stable per pair)

    # ------------------------------------------------------------------ #
    # Engine/adapters per pair
    # ------------------------------------------------------------------ #
    def _ensure_pair(self, pair_key: frozenset, op) -> _PairState:
        if pair_key in self.pairs:
            return self.pairs[pair_key]

        ## Single-asset (sleg) engine: one leg, keyed by the bare symbol.
        if getattr(op, "symbol2", None) is None:
            sym = op.symbol
            symbol_by_leg = {LegId.LEG_A: sym}
            cfg = EngineConfig(min_lot={LegId.LEG_A: self._min_lot(sym)}, legs=(LegId.LEG_A,),
                               symbols={LegId.LEG_A: sym})
            # Representative order_key/account (same v1 approximation as pairs): the first
            # single order pins the sleg param key + account for this symbol's engine.
            venue = LiveVenue(self.app, order_key=op.order_key, account=op.account, symbol_by_leg=symbol_by_leg)
            eng = PairNettingEngine(cfg, venue, LiveMarketData(self.app, symbol_by_leg),
                                    LiveFills(self.app, legs=cfg.legs), LiveClock(), LiveAlerts())
            st = _PairState(eng, symbol_by_leg)
            self.pairs[pair_key] = st
            configObject.masterlog.get_logger(_LOG, "info")(
                f"created single-asset engine for {sym} (key={op.order_key} account={op.account})")
            return st

        sym_a, sym_b = self._canonical(op.symbol1, op.symbol2)
        symbol_by_leg = {LegId.LEG_A: sym_a, LegId.LEG_B: sym_b}
        min_lot = {LegId.LEG_A: self._min_lot(sym_a), LegId.LEG_B: self._min_lot(sym_b)}
        cfg = EngineConfig(min_lot=min_lot, legs=(LegId.LEG_A, LegId.LEG_B),
                           symbols={LegId.LEG_A: sym_a, LegId.LEG_B: sym_b})
        # Representative order_key/account for combo exec-params (passiveness etc.); duration is
        # overridden per-resolve with the engine slice horizon, so the key choice is minor (v1).
        venue = LiveVenue(self.app, order_key=op.order_key, account=op.account, symbol_by_leg=symbol_by_leg)
        eng = PairNettingEngine(cfg, venue, LiveMarketData(self.app, symbol_by_leg),
                                LiveFills(self.app, legs=cfg.legs), LiveClock(), LiveAlerts())
        st = _PairState(eng, symbol_by_leg)
        self.pairs[pair_key] = st
        configObject.masterlog.get_logger(_LOG, "info")(f"created pair engine for {sym_a}/{sym_b}")
        return st

    def _min_lot(self, symbol: str) -> float:
        """min_lot (base qty). SYMBOL_INFO_DICT min_order_size now holds venue base-qty minimums
        (symbol_info units fixed from dollar-notional); use it directly.
        Fall back small so we never falsely dust a real residual."""
        try:
            info = self.app.SYMBOL_INFO_DICT.get(symbol, {})
            mos = float(info.get("min_order_size", 0.0))
            if mos > 0:
                return mos
        except Exception:
            pass
        return 1e-6

    # ------------------------------------------------------------------ #
    # Early completion: sweep venue-terminal combos (event-driven, no polling)
    # ------------------------------------------------------------------ #
    def _drain_venue_done(self, now: dt.datetime) -> None:
        while True:
            try:
                vid = self._venue_done_q.get_nowait()
            except queue.Empty:
                return
            for st in self.pairs.values():
                try:
                    done = st.engine.sweep_venue_complete(vid, now)
                except Exception as e:
                    tb = traceback.format_exc()
                    configObject.masterlog.get_logger(_LOG, "critical")(
                        f"sweep_venue_complete({vid}) failed: {e}\n{tb}")
                    continue
                if done is None:
                    continue                       # not this pair's combo
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"EARLY-COMPLETE {vid} -> {done or '[] (combo retired; residuals wait for breakpoint)'} "
                    f"(venue order_completed)")
                self._log_and_push_completed(st, done)
                # Orders the sweep filled but did not finish: refresh their client-facing state.
                for oid, o in st.engine.active_orders.items():
                    try:
                        self._push_order_info(st, oid, o, terminal=False)
                    except Exception:
                        pass
                if not st.engine.active_orders and not st.pending:
                    # Engine idle EXCEPT possibly adopted combos with a backstop deadline -- keep
                    # the earliest deadline armed so the backstop resolve still fires.
                    st.next_breakpoint = self._earliest_adopted_deadline(st)
                break                              # a vid belongs to exactly one pair

    @staticmethod
    def _earliest_adopted_deadline(st: "_PairState") -> Optional[dt.datetime]:
        dls = [ac.deadline for ac in st.engine.adopted if ac.deadline is not None]
        return min(dls) if dls else None

    def _log_and_push_completed(self, st: "_PairState", oids: List[str]) -> None:
        """ATTRIB log + terminal client-facing store push for newly-terminal orders. Shared by
        the resolve path and the early-completion sweep (same numbers, same audit trail)."""
        for oid in oids:
            try:
                o = st.engine.completed.get(oid) or st.engine.protected_orders.get(oid)
                fills = st.engine.attribution(oid)
                parts = []
                for leg in st.engine.cfg.legs:
                    if o is None or leg not in o.legs:
                        continue
                    lf = fills[leg]
                    parts.append(
                        f"{leg.name} side={o.legs[leg].side.name} target={o.legs[leg].qty:.8f} "
                        f"crossed={lf.crossed_qty:.8f}@{lf.cross_px:.2f} "
                        f"market={lf.market_qty:.8f}@{lf.market_px:.2f} "
                        f"total={lf.total_qty:.8f} vwap={lf.vwap:.2f}")
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"ATTRIB {oid} state={o.state.name if o else '?'} | " + " | ".join(parts))
            except Exception as e:
                configObject.masterlog.get_logger(_LOG, "warning")(f"ATTRIB {oid} failed: {e}")
            try:
                o = st.engine.completed.get(oid)
                if o is not None:
                    self._push_order_info(st, oid, o, terminal=True)
                else:
                    po = st.engine.protected_orders.get(oid)
                    if po is not None:
                        self._push_order_info(st, oid, po, terminal=False)
            except Exception as e:
                configObject.masterlog.get_logger(_LOG, "warning")(f"order-info push failed for {oid}: {e}")

    def _push_rejected_order_info(self, op, oid: str) -> None:
        """A dropped intake (unknown order_key / build failure) must not sit OPEN forever in the
        client-facing store (E4 gap): mark it ERROR/REJECTED so a polling client sees the truth.
        (The placement ack already returned SUCCESS -- documented v1 limitation, unchanged.)"""
        try:
            if getattr(op, "symbol2", None) is None:
                info = OrderInfo(
                    order_id=oid,
                    trd_obj_status=TradeObjectStatus.ERROR,
                    raw_order_status=OrderStatusState.REJECTED,
                    exec_type=OrderExecType.REJECTED,
                    updated_time=dt.datetime.now(),
                    sent_qty=float(op.qty),
                    executed_qty=0.0,
                    avg_price=0.0,
                    remaining_qty=float(op.qty),
                    side=op.side,
                    raw_data={"engine": "pair_netting", "state": "REJECTED_AT_INTAKE",
                              "order_key": str(getattr(op, "order_key", None))},
                )
            else:
                info = OrderInfoMleg(
                    order_id=oid,
                    trd_obj_status=TradeObjectStatus.ERROR,
                    raw_order_status=OrderStatusState.REJECTED,
                    exec_type=OrderExecType.REJECTED,
                    updated_time=dt.datetime.now(),
                    sent_qty1=float(op.qty1), sent_qty2=float(op.qty2),
                    executed_qty1=0.0, executed_qty2=0.0,
                    avg_price1=0.0, avg_price2=0.0,
                    remaining_qty1=float(op.qty1), remaining_qty2=float(op.qty2),
                    side1=op.side1,
                    raw_data={"engine": "pair_netting", "state": "REJECTED_AT_INTAKE",
                              "order_key": str(getattr(op, "order_key", None))},
                )
            self.app.update_get_order_info(oid, order_info=info, type_="update")
        except Exception as e:
            configObject.masterlog.get_logger(_LOG, "warning")(
                f"rejected-order info push failed for {oid}: {e}")

    def _push_order_info(self, st: "_PairState", oid: str, o, terminal: bool) -> None:
        """Keep the legacy GET_ORDER_DETAILS store truthful for engine-managed orders: executed
        qty/vwap from the attribution blend (same numbers as ATTRIB/INV2), refreshed each resolve;
        CLOSED at terminal. Without this, clients polling get_order_detail see the frozen init
        record (OPEN, executed 0) forever."""
        legmap = self._legmap.get(oid)
        if o is None or legmap is None:
            return
        fills = st.engine.attribution(oid)

        ## Single-asset (sleg) order: mirror as the singular OrderInfo the alpha side reads.
        if len(legmap) == 1:
            l1, = legmap
            f1 = fills[l1]
            q1 = o.legs[l1].qty
            if terminal:
                from .domain import OrderState as _OS
                exec_type = OrderExecType.FILLED if o.state == _OS.COMPLETE else OrderExecType.CLOSED
            else:
                exec_type = OrderExecType.PARTIALLY_FILLED if f1.total_qty else OrderExecType.OPEN
            info = OrderInfo(
                order_id=oid,
                trd_obj_status=TradeObjectStatus.CLOSED if terminal else TradeObjectStatus.OPEN,
                raw_order_status=OrderStatusState.CLOSED if terminal else OrderStatusState.OPEN,
                exec_type=exec_type,
                updated_time=dt.datetime.now(),
                sent_qty=q1,
                executed_qty=f1.total_qty,
                avg_price=f1.vwap,
                remaining_qty=max(q1 - f1.total_qty, 0.0),
                side=o.legs[l1].side,
                raw_data={"engine": "pair_netting", "state": o.state.name,
                          "crossed_qty": f1.crossed_qty},
            )
            self.app.update_get_order_info(oid, order_info=info, type_="update")
            return

        l1, l2 = legmap
        f1, f2 = fills[l1], fills[l2]
        q1, q2 = o.legs[l1].qty, o.legs[l2].qty
        if terminal:
            # FILLED only for true COMPLETE; DONE_WITH_SHORTFALL reports CLOSED (an all-dust
            # order would otherwise read "FILLED" with executed 0 -- misleading; A7 evidence).
            from .domain import OrderState as _OS
            exec_type = OrderExecType.FILLED if o.state == _OS.COMPLETE else OrderExecType.CLOSED
        else:
            exec_type = OrderExecType.PARTIALLY_FILLED if (f1.total_qty or f2.total_qty) else OrderExecType.OPEN
        info = OrderInfoMleg(
            order_id=oid,
            trd_obj_status=TradeObjectStatus.CLOSED if terminal else TradeObjectStatus.OPEN,
            raw_order_status=OrderStatusState.CLOSED if terminal else OrderStatusState.OPEN,
            exec_type=exec_type,
            updated_time=dt.datetime.now(),
            sent_qty1=q1, sent_qty2=q2,
            executed_qty1=f1.total_qty, executed_qty2=f2.total_qty,
            avg_price1=f1.vwap, avg_price2=f2.vwap,
            remaining_qty1=max(q1 - f1.total_qty, 0.0),
            remaining_qty2=max(q2 - f2.total_qty, 0.0),
            side1=o.legs[l1].side,
            raw_data={"engine": "pair_netting", "state": o.state.name,
                      "crossed_qty1": f1.crossed_qty, "crossed_qty2": f2.crossed_qty},
        )
        self.app.update_get_order_info(oid, order_info=info, type_="update")

    # ------------------------------------------------------------------ #
    # Resolve triggers: new-order window tick + breakpoints
    # ------------------------------------------------------------------ #
    def _grouping_params(self) -> Tuple[int, int]:
        try:
            gp = self.app.CLIENT_PARAMS.get("grouping_order_params", {})
            return int(gp.get("grouping_order_interval", 60)), int(gp.get("grouping_order_offset", 5))
        except Exception:
            return 60, 5

    def _maybe_resolve(self, now: dt.datetime) -> None:
        interval, offset = self._grouping_params()
        sec = int(now.timestamp())
        is_tick = (sec % interval == offset % interval) and (sec != self._last_tick_sec)
        if is_tick:
            self._last_tick_sec = sec

        for st in self.pairs.values():
            due_new = bool(st.pending) and is_tick
            due_bp = st.next_breakpoint is not None and now >= st.next_breakpoint
            if is_tick:
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"TICK {now:%H:%M:%S} pending={len(st.pending)} "
                    f"next_bp={st.next_breakpoint.strftime('%H:%M:%S') if st.next_breakpoint else None} "
                    f"due_new={due_new} due_bp={due_bp}")
            if not (due_new or due_bp or st.resolve_deferred):
                continue
            if not self._bbo_ready(st):                          # bbo/None guard: skip, retry next tick
                configObject.masterlog.get_logger(_LOG, "warning")(f"skip resolve {now:%H:%M:%S}: bbo unavailable")
                continue
            if due_new:
                for order, _arr in st.pending:
                    self._seq += 1
                    order.arrival_seq = self._seq
                    order.start_ts = now                 # execution starts at the window tick
                    st.engine.intake(order)
                st.pending = []
            snap = st.engine.resolve(now)
            if snap.deferred:
                # HOLD (behavior change #3): the trail's cancel awaits venue confirmation --
                # nothing was crossed/placed. Retry every loop iteration until confirmed; the
                # engine alerts CANCEL_CONFIRM_OVERDUE + re-POSTs on a 10s cadence meanwhile.
                if not st.resolve_deferred:
                    st.resolve_deferred = True
                    configObject.masterlog.get_logger(_LOG, "info")(
                        f"HOLD {now:%H:%M:%S} awaiting cancel-confirm before replace "
                        f"(never size on unconfirmed fills)")
                continue
            st.resolve_deferred = False
            # Re-arm the breakpoint only while orders are ACTIVE: with an idle engine the
            # engine's breakpoint falls back to now+1min, which would otherwise re-fire an
            # empty resolve every minute forever (spec Sec.8: quiet minutes do NOTHING).
            # Adopted-combo backstop deadlines still need a wake-up even with no actives.
            st.next_breakpoint = snap.breakpoint if snap.active_ids else self._earliest_adopted_deadline(st)
            for vid in snap.newly_adopted:
                ac = next((a for a in st.engine.adopted if a.venue_order_id == vid), None)
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"ADOPT {vid} owners={ac.protected_owner_ids if ac else '?'} "
                    f"co_riders={[i for i in ac.fifo_order if i not in ac.protected_owner_ids] if ac else '?'} "
                    f"deadline={ac.deadline.strftime('%H:%M:%S') if ac and ac.deadline else None} "
                    f"(combo left running -- never cancel protected qty)")
            for vid in snap.backstopped_vids:
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"BACKSTOP {vid} cancelled at deadline -- owners settled (shortfall+CRITICAL if short)")
            try:
                cross = {leg.name: round(q, 6) for leg, q in snap.cross_qty.items()}
                trail = {leg.name: (None if v is None else (v["side"].name, round(v["qty"], 6)))
                         for leg, v in snap.trail.items()}
                configObject.masterlog.get_logger(_LOG, "info")(
                    f"RESOLVE {now:%H:%M:%S} cross={cross} trail={trail} vid={snap.trail_vid} "
                    f"completed={snap.newly_completed} active={snap.active_ids} "
                    f"protected={len(snap.protected_vids)}")
            except Exception:
                pass
            # Per-order attribution at terminal transitions (SPEC Sec.8 blend) + client-facing
            # store mirror -- shared with the early-completion sweep path.
            self._log_and_push_completed(st, snap.newly_completed)
            try:
                for oid in snap.active_ids:
                    self._push_order_info(st, oid, st.engine.active_orders.get(oid), terminal=False)
                for oid, po in st.engine.protected_orders.items():
                    if oid not in snap.newly_completed:
                        self._push_order_info(st, oid, po, terminal=False)
            except Exception as e:
                configObject.masterlog.get_logger(_LOG, "warning")(f"order-info push failed: {e}")
