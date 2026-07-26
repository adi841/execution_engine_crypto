"""Single-leg (sleg) LIVE VERIFICATION harness (approval-gated, scaled quantities).

Runs ONE single-asset catalog case against the live testnet server and emits the same
6-block evidence set as retest_cases.py (which stays untouched as the approved mleg tool):
  1. narrated TICK/RESOLVE/ATTRIB log lines (RESOLVE regex generalized to 1-leg engines --
     the mleg regex requires LEG_B and silently misses every single-leg RESOLVE line),
  2. per-order fill accounting (target vs crossed+market, +- min_lot)  [INV2],
  3. venue-derived position delta vs expected (= net signed targets; internal crosses cancel),
  4. COMBINED chronological log dump (reused from retest_cases),
  5. GET_ORDER_DETAILS via the server's own ZMQ endpoint -- handles the SINGULAR OrderInfo
     the sleg path serves (executed_qty/avg_price, not executed_qty1/2),
  plus the H5 standing checklist (reused).

    conda run -n py_exec python .../sleg_retest_cases.py <CASE> [--scale 10]
    CASE in: SL-A1 SL-A2 SL-A3 SL-A4 SL-A7 SL-B1 SL-B2 SL-B3 SL-B4 SL-B5 SL-B6
             SL-C1 SL-C2 SL-E3 SL-E4 SL-F1 SL-F2 SL-G1 SL-H1

NOTE on the prod config (sleg duration 60s): the engine PROTECTS any order with <=1 min
remaining, so at 60s every single is carved out at its first resolve and executes as a
per-order venue TWAP -- netting cases (SL-A2/A3/A4, SL-B*, SL-C*) then degrade to
protected pass-through and their cross/consolidation expectations DO NOT apply. Run those
against a temporary sleg config with duration >= 120s (180s recommended); the pass-through
cases (SL-A1, SL-A7, SL-E3, SL-E4, SL-F1, SL-F2, SL-H1) are valid at 60s as-is.

Special cases: SL-A7 ignores --scale (must stay sub-min_lot); SL-E4 sends a bad order_key
(no venue order); SL-H1 kills the SHM feed, runs a perfect-offset pair on the stale book,
then restarts the feed. Each invocation runs ONE case and exits -- the approval gate lives
in chat.
"""

import argparse
import datetime as dt
import os
import pickle
import re
import subprocess
import sys
import time

import zmq

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4))))

from config import configObject
from shared_codes.utils.zmq_utils import get_dealer_socket
from utils.zmq_server_schema import (ExecPurpose, GetOrderDetailsRequestMsg, HeartBeatRequestMsg,
                                     MaghaSomOrder, PlaceOrderRequestMsg, SideEnum,
                                     ZmqServerReqMsgType)

## Reuse the approved mleg evidence infrastructure -- do NOT duplicate it.
from clients.magha_som.trading_app.pair_netting.retest_cases import (  # noqa: E402
    ACCT, ATTRIB_RE, ATTRIB_LEG_RE, INTERVAL, NOTIONAL_MIN, OFFSET, PN_LOG, TICK_RE,
    combined_log_dump, feed_pid, h5_checklist, hdr, make as make_mleg, next_tick,
    usdt_balance, venue_get,
)

BUY, SELL = SideEnum.BUY, SideEnum.SELL
BTC, ETH = "BTC-USDT.PERP", "ETH-USDT.PERP"
REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4)))

# --------------------------------------------------------------------------- #
# Case definitions at 1x. Sleg spec: (order_key, model, side, qty[, symbol]).
# Mleg spec (SL-F2 coexistence only): ("MLEG", order_key, model, s1, q1, s2, q2).
# batches: (offset_min, [spec, ...]) or the "STRADDLE"/"H1" sentinels.
# Cases marked [NETTING >=120s] need a temporary sleg duration >= 120s to show their
# cross/consolidation behavior -- at the prod 60s they run as protected pass-throughs.
# --------------------------------------------------------------------------- #
CASES = {
    "SL-A1": ("Single-asset baseline lifecycle", [(0, [("BTC", 600001, BUY, 0.01)])], 4.5,
              ["one 1-child venue order; COMPLETE at horizon/early-complete; INV2 diff 0",
               "venue BTC delta == +qty exactly; terminal OrderInfo CLOSED/FILLED at venue vwap"]),
    "SL-A2": ("3 same-side singles -> ONE combo [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.006), ("BTC", 600002, BUY, 0.010), ("BTC", 600003, BUY, 0.004)])], 4.5,
              ["ONE 1-child combo = sum of the three (x scale); all three COMPLETE together",
               "identical pro-rata vwap across the three models"]),
    "SL-A3": ("3 buys vs 2 sells FIFO cross [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.010), ("BTC", 600002, BUY, 0.020), ("BTC", 600003, BUY, 0.010),
                    ("BTC", 600004, SELL, 0.015), ("BTC", 600005, SELL, 0.005)])], 4.5,
              ["cross = 0.02 x scale at ONE mid; m1+m4+m5 COMPLETE zero-footprint",
               "residual BUY 0.02 x scale combo for m2+m3"]),
    "SL-A4": ("Perfect offset -> ZERO venue trade [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.008), ("BTC", 600002, SELL, 0.008)])], 2.5,
              ["full cross in one resolve; both COMPLETE; NO venue order (vid=None)",
               "venue BTC delta 0; USDT unchanged bar fees=0"]),
    "SL-A7": ("Sub-lot single -> immediate shortfall (NOT scaled)",
              [(0, [("BTC", 600001, BUY, 0.0003)])], 2.5,
              ["DONE_WITH_SHORTFALL at first resolve; NO venue order; OrderInfo CLOSED (not FILLED)"]),
    "SL-B1": ("Same-side +1m consolidation [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.1)]), (1, [("BTC", 600002, BUY, 0.02)])], 6.5,
              ["+1m: cancel(+confirm)+replace -> ONE combo, 2 contributors, combined rate off live true-up"]),
    "SL-B2": ("Opposite smaller +1m [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.1)]), (1, [("BTC", 600002, SELL, 0.02)])], 6.5,
              ["+1m: cross at one mid vs trued-up residual; SELL COMPLETE zero-footprint; residual BUY re-placed"]),
    "SL-B3": ("Opposite larger +1m net flip [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.06)]), (1, [("BTC", 600002, SELL, 0.06)])], 6.5,
              ["+1m: m1 residual fully crossed -> COMPLETE mid-flight; trail FLIPS to SELL"]),
    "SL-B4": ("Near-exact offset +1m [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.1)]), (1, [("BTC", 600002, SELL, 0.037)])], 6.5,
              ["cross wipes both (+- lot dust) OR residual re-placed per live fills (HC4)"]),
    "SL-B5": ("Rolling consolidation x3 [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.1)]), (1, [("BTC", 600002, BUY, 0.01)]),
               (2, [("BTC", 600003, BUY, 0.01)])], 6.5,
              ["two confirmed cancel-replace re-slices; <=1 live combo at any instant (INV1); no drift"]),
    "SL-B6": ("Flip-flop BUY/SELL/BUY [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.06)]), (1, [("BTC", 600002, SELL, 0.05)]),
               (2, [("BTC", 600003, BUY, 0.01)])], 6.5,
              ["+1m cross+flip to SELL; +2m cross-back toward BUY; one trail per resolve"]),
    "SL-C1": ("Protect + anti-netting 3-event [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.1)]), (1, [("BTC", 600003, BUY, 0.01)]),
               (4, [("BTC", 600002, SELL, 0.06)])], 8.5,
              ["+4m: m1 PROTECTED -> ADOPT/standalone (never cancelled); NO cross vs opposing arrival",
               "SELL trail coexists OPPOSITE the protected order"]),
    "SL-C2": ("Two protected in one resolve [NETTING >=120s]",
              [(0, [("BTC", 600001, BUY, 0.06), ("BTC", 600002, BUY, 0.04)]),
               (1, [("BTC", 600003, BUY, 0.01)])], 7.5,
              ["at the protect boundary BOTH big orders carved/adopted in ONE resolve (protected +2)"]),
    "SL-E3": ("Precision probe (10-dp qty)", [(0, [("BTC", 600001, BUY, 0.0123456789)])], 4.5,
              ["either venue accepts (lot-grid truncation recorded) or submit_combo FAILED CRITICAL surfaced"]),
    "SL-E4": ("Unknown sleg order_key rejected", [(0, [("BTC_TYPO", 600009, BUY, 0.01)])], 1.0,
              ["CRITICAL 'no sleg params'; order dropped; NO engine order, NO venue order",
               "GET_ORDER_DETAILS shows ERROR/REJECTED (REJECTED_AT_INTAKE), not stuck OPEN"]),
    "SL-F1": ("Two single-asset engines concurrently",
              [(0, [("BTC", 600001, BUY, 0.008), ("ETH", 600002, BUY, 0.13, ETH)])], 4.5,
              ["two engines resolve the same tick; separate 1-child combos; NO cross-asset netting"]),
    "SL-F2": ("Single BTC + mleg BTC_ETH coexistence (mleg regression proof)",
              [(0, [("BTC", 600001, BUY, 0.008),
                    ("MLEG", "BTC_ETH", 600002, BUY, 0.008, SELL, 0.128)])], 4.5,
              ["single-asset BTC engine and BTC-ETH pair engine resolve independently",
               "BTC flow NOT netted across engines: venue BTC delta == +0.016 x scale total"]),
    "SL-G1": ("Arrivals straddling the tick", "STRADDLE", 5.5,
              ["order#1 (T0-1.5s) acted at T0; order#2 (T0+1.5s) buffered to the +1m tick"]),
    "SL-H1": ("Feed outage: stale-BBO CRITICAL alert", "H1", 4.0,
              ["feed killed; after >60s the resolve logs CRITICAL 'STALE BBO' and CONTINUES",
               "singles execute on the (stale) book; feed restarted + fresh after"]),
}

ORDER = ["SL-A1", "SL-A2", "SL-A3", "SL-A4", "SL-A7", "SL-B1", "SL-B2", "SL-B3", "SL-B4",
         "SL-B5", "SL-B6", "SL-C1", "SL-C2", "SL-E3", "SL-E4", "SL-F1", "SL-F2", "SL-G1", "SL-H1"]

## Generalized to 1-leg engines: LEG_B parts optional (the mleg RESOLVE_RE requires LEG_B and
## silently drops every single-leg RESOLVE line). Matches both 1-leg and 2-leg lines.
RESOLVE_RE_SL = re.compile(
    r"RESOLVE (\S+) cross=\{'LEG_A': ([\d.e-]+)(?:, 'LEG_B': ([\d.e-]+))?\} "
    r"trail=\{'LEG_A': (None|\('\w+', [\d.e-]+\))(?:, 'LEG_B': (None|\('\w+', [\d.e-]+\)))?\} "
    r"vid=(\S+) completed=\[(.*?)\] active=\[(.*?)\] protected=(\d+)")


def make_sleg(order_key, model, side, qty, sig, symbol=BTC):
    o = MaghaSomOrder(client_id=1, symbol=symbol, qty=qty, side=side, exchange="binance",
                      current_price=0.0, signal_id=sig, account=ACCT, child_trading_model=model,
                      aggression=None, post_only=False, ex_destination="treadfi",
                      signal=None, signal_floor_time=dt.datetime.now(),
                      exec_purpose=ExecPurpose.SA_INIT_EXEC_ENTRY)
    o.sa_init_exec_1(order_key=order_key)
    return PlaceOrderRequestMsg(source=str(model), req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                child_trading_model=model, order_params=o)


def scaled(batches, scale):
    out = []
    for off, orders in batches:
        row = []
        for spec in orders:
            if spec[0] == "MLEG":
                _tag, key, model, s1, q1, s2, q2 = spec[:7]
                row.append(("MLEG", key, model, s1, round(q1 * scale, 10), s2, round(q2 * scale, 10)))
            else:
                key, model, side, qty = spec[:4]
                sym = spec[4] if len(spec) > 4 else BTC
                row.append((key, model, side, round(qty * scale, 10), sym))
        out.append((off, row))
    return out


def expected_delta(batches):
    """Expected venue net delta per symbol = net signed TARGETS (internal crosses cancel)."""
    d = {}
    for _off, orders in batches:
        for spec in orders:
            if spec[0] == "MLEG":
                _tag, _key, _model, s1, q1, s2, q2 = spec
                d["BTC"] = d.get("BTC", 0.0) + (q1 if s1 == BUY else -q1)
                d["ETH"] = d.get("ETH", 0.0) + (q2 if s2 == BUY else -q2)
            else:
                key, _model, side, qty, sym = spec
                if key.endswith("_TYPO"):
                    continue                       # rejected at intake: no venue footprint expected
                name = sym.split("-")[0]
                d[name] = d.get(name, 0.0) + (qty if side == BUY else -qty)
    return d


def send_order(client, spec, sig, my_ids):
    if spec[0] == "MLEG":
        _tag, key, model, s1, q1, s2, q2 = spec
        client.send_multipart([pickle.dumps(make_mleg(key, model, s1, q1, s2, q2, sig, ETH))])
        desc = f"{key} m{model}: {s1.name} {q1} BTC / {s2.name} {q2} ETH (mleg)"
    else:
        key, model, side, qty, sym = spec
        client.send_multipart([pickle.dumps(make_sleg(key, model, side, qty, sig, sym))])
        desc = f"{key} m{model}: {side.name} {qty} {sym.split('-')[0]} (sleg)"
    reply = pickle.loads(client.recv_multipart()[0])
    oid = str(getattr(reply, "order_id", None))
    my_ids[oid] = spec[2] if spec[0] == "MLEG" else spec[1]
    print(f"  sent {desc}  (order_id={oid}) @ {dt.datetime.now():%H:%M:%S}")


def narrate(line, seen_vids, attribs):
    m = RESOLVE_RE_SL.search(line)
    if m:
        ts, ca, cb, ta, tb, vid, completed, active, prot = m.groups()
        done = [x.strip(" '") for x in completed.split(",") if x.strip(" '")]
        act = [x.strip(" '") for x in active.split(",") if x.strip(" '")]
        print(f"\n  >> RESOLVE @ {ts}   (protected={prot})")
        if float(ca) > 0 or (cb is not None and float(cb) > 0):
            legs_txt = f"{ca}" + (f" / {cb}" if cb is not None else "")
            print(f"     CROSS at one mid: {legs_txt} -- INTERNAL, never sent to venue")
        for oid in done:
            print(f"     COMPLETE: {oid}")
        if vid != "None":
            seen_vids.add(vid)
            legs_txt = f"LEG_A={ta}" + (f"  LEG_B={tb}" if tb is not None else "  (single-leg)")
            print(f"     COMBO -> venue: {legs_txt}  (vid={vid})")
        elif not act:
            print("     no combo placed -- engine flat")
        if act:
            print(f"     still working: {act}")
        return set(done)
    m = ATTRIB_RE.search(line)
    if m:
        oid, state, rest = m.groups()
        attribs[oid] = (state, rest)
        print(f"     ATTRIB {oid} [{state}] {rest}")
        return {oid}
    m = TICK_RE.search(line)
    if m:
        ts, pending, bp, dn, db = m.groups()
        if dn == "False" and db == "False" and pending == "0":
            print(f"  .. {ts}: quiet minute (engine does nothing)")
        elif dn == "True":
            print(f"  .. {ts}: window tick -> acting on {pending} pending order(s)")
        elif db == "True":
            print(f"  .. {ts}: breakpoint reached -> resolving")
        return set()
    for marker, pfx in (("INTAKE ", "  ++ "), ("EARLY-COMPLETE ", "  >> "), ("ADOPT ", "  >> "),
                        ("BACKSTOP ", "  >> "), ("HOLD ", "  >> ")):
        if marker in line and "runner.py" in line:
            print(f"{pfx}{line.strip()[24:]}")
    for marker in ("CANCEL_CONFIRM_OVERDUE", "STALE BBO", "no sleg params", "no mleg params",
                   "submit_combo FAILED"):
        if marker in line:
            print(f"  !! {line.strip()[24:]}")
    return set()


def conservation_table(attribs, my_ids, case_symbol="BTC"):
    hdr("EVIDENCE 2: per-order fill accounting (INV2: target == crossed + market, +- min_lot)")
    if not attribs:
        print("  (no ATTRIB lines captured -- orders may not have reached terminal state)")
        return
    for oid, (state, rest) in attribs.items():
        mine = "" if oid in my_ids else " (not ours?)"
        print(f"  {oid} [{state}]{mine}")
        for lm in ATTRIB_LEG_RE.finditer(rest):
            leg, side, target, crossed, cpx, market, mpx, total, vwap = lm.groups()
            target, crossed, market, total = map(float, (target, crossed, market, total))
            vwap = float(vwap)
            ## sleg engines have LEG_A == the case symbol; 2-leg (SL-F2) LEG_B is the other one
            sym = case_symbol if leg == "LEG_A" else "ETH"
            min_lot = NOTIONAL_MIN.get(sym, 20.0) / vwap if vwap > 0 else 1e-4
            diff = target - total
            if abs(diff) <= max(min_lot, 1e-9):
                verdict = "PASS"
            elif state == "DONE_WITH_SHORTFALL":
                verdict = "SHORTFALL-AS-DECLARED"
            else:
                verdict = "FAIL"
            print(f"    {leg} {side:<4} target={target:.8f}  crossed={crossed:.8f}@{cpx}  "
                  f"market={market:.8f}@{mpx}  total={total:.8f}  diff={diff:+.8f}  [{verdict}]")


def position_delta_table(seen_vids, batches, bal_before, bal_after, t_start=None, t_end=None):
    hdr("EVIDENCE 3: position delta (venue-derived) vs expected (net signed targets)")
    actual = {}
    combos = []
    case_mos = []
    if t_start is not None and t_end is not None:
        try:
            mos = venue_get("/api/multi_orders/",
                            {"page_size": 50, "include_child_orders": True}).get("multi_orders", [])
            for mo in mos:
                try:
                    ts = dt.datetime.fromisoformat(
                        str(mo.get("created_at")).replace("Z", "+00:00")).replace(tzinfo=None)
                except Exception:
                    continue
                if t_start <= ts <= t_end:
                    case_mos.append(mo)
        except Exception as e:
            print(f"  (window combo fetch failed: {e} -- falling back to narrated vids)")
    if not case_mos:
        for vid in sorted(seen_vids):
            case_mos.extend(venue_get("/api/multi_orders/",
                            {"custom_order_ids": vid, "include_child_orders": True}).get("multi_orders", []))
    for mo in case_mos:
        vid = mo.get("custom_order_id")
        combos.append((vid, mo.get("status"), mo.get("pct_filled"), mo.get("is_active")))
        for c in (mo.get("child_orders") or []):
            sym = (c.get("pair") or "").split(":")[0]
            if not sym:
                continue
            qty = float(c.get("target_executed_qty") or 0.0)
            sign = 1.0 if (c.get("side") or "").lower() == "buy" else -1.0
            actual[sym] = actual.get(sym, 0.0) + sign * qty
    exp = expected_delta(batches)
    syms = sorted(set(list(exp.keys()) + list(actual.keys())))
    for s in syms:
        e, a = exp.get(s, 0.0), actual.get(s, 0.0)
        tol = NOTIONAL_MIN.get(s, 20.0) / 50000.0 if s == "BTC" else 0.05
        mark = "PASS" if abs(e - a) <= max(abs(e) * 0.02, tol) else "CHECK"
        print(f"  {s:>4}: expected {e:+.8f}   venue-executed {a:+.8f}   diff {e - a:+.8f}   [{mark}]")
    print("\n  venue combos this case:")
    for vid, st, pct, act in combos:
        print(f"    {vid}: status={st} filled={pct}% active={act}")
    if bal_before is not None and bal_after is not None:
        print(f"\n  USDT balance: before={bal_before:.2f} after={bal_after:.2f} "
              f"(moves with uPnL/fees -- informational)")


def query_order_details(client, my_ids, label, out, echo=False):
    """EVIDENCE 5 -- like retest_cases.query_order_details but echo handles BOTH shapes:
    the singular OrderInfo the sleg path serves AND OrderInfoMleg (SL-F2's pair order)."""
    out.append(f"\n  -- {label} @ {dt.datetime.now():%H:%M:%S} --")
    for oid, model in my_ids.items():
        req = GetOrderDetailsRequestMsg(source=str(model), req_type=ZmqServerReqMsgType.GET_ORDER_DETAILS,
                                        order_id=oid, child_trading_model=model)
        out.append(f"  >> request : {req!r}")
        try:
            client.send_multipart([pickle.dumps(req)])
            reply = pickle.loads(client.recv_multipart()[0])
            out.append(f"  << response: {reply!r}")
            if echo:
                oi = getattr(reply, "order_info", None)
                if oi is None:
                    print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: "
                          f"status={getattr(reply, 'status', None)} order_info=None")
                elif hasattr(oi, "executed_qty"):        # singular OrderInfo (sleg)
                    print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: {oi.trd_obj_status.name}"
                          f" exec {oi.executed_qty} avg {oi.avg_price:.2f}"
                          f" remaining {oi.remaining_qty}")
                else:                                    # OrderInfoMleg (SL-F2 pair order)
                    print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: {oi.trd_obj_status.name}"
                          f" exec {oi.executed_qty1}/{oi.executed_qty2}"
                          f" avg {oi.avg_price1:.2f}/{oi.avg_price2:.2f}")
        except Exception as e:
            out.append(f"  << response ERROR: {e!r}")
            if echo:
                print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: ERROR {e!r}")


def run_case(case_id, scale):
    title, batches, deadline_min, expected = CASES[case_id]
    hdr(f"SLEG VERIFY {case_id} -- {title}   (scale={scale}x)")
    for e in expected:
        print(f"  expect: {e}")
    if "[NETTING >=120s]" in title:
        print("  !! NOTE: with the prod sleg duration (60s) this case degrades to protected")
        print("  !! pass-through -- run it against a temporary sleg config with duration >= 120s.")

    ctx = zmq.Context()
    client, ctx = get_dealer_socket("sleg_retest", ctx, configObject.zmq_server, recv_timeout=10)
    try:
        client.send_multipart([pickle.dumps(HeartBeatRequestMsg(
            source="sleg_retest", req_type=ZmqServerReqMsgType.HEARTBEAT, sent_time=dt.datetime.now()))])
        pickle.loads(client.recv_multipart()[0])
        print("  server heartbeat OK")
    except Exception as e:
        print(f"  ABORT: server not responding ({e})")
        return 1

    active = [m.get("custom_order_id") for m in
              venue_get("/api/multi_orders/", {"page_size": 30}).get("multi_orders", []) if m.get("is_active")]
    if active:
        print(f"  ABORT: venue has active combos {active} -- previous case not finished")
        return 1

    bal_before = usdt_balance()
    log = open(PN_LOG, "a+")
    log.seek(0, 2)
    start_pos = log.tell()

    eff_scale = 1 if case_id in ("SL-A7", "SL-E4") else scale

    killed_feed = []
    if batches == "H1":
        pids = feed_pid()
        print(f"  SL-H1: killing SHM feed pid(s) {pids} (standing permission)")
        for p in pids:
            subprocess.run(["kill", "-9", p])
        killed_feed = pids
        print("  waiting 70s for the book to go stale (>60s threshold)...")
        time.sleep(70)
        batches_eff = scaled([(0, [("BTC", 600001, BUY, 0.008), ("BTC", 600002, SELL, 0.008)])], eff_scale)
    elif batches == "STRADDLE":
        batches_eff = scaled([(0, [("BTC", 600001, BUY, 0.006)]),
                              (0, [("BTC", 600002, BUY, 0.004)])], eff_scale)
    else:
        batches_eff = scaled(batches, eff_scale)

    exp = expected_delta(batches_eff)
    print(f"  expected net delta: { {k: round(v, 8) for k, v in exp.items()} }")

    while int(time.time()) % INTERVAL in (OFFSET - 1, OFFSET, OFFSET + 1):
        time.sleep(0.5)
    t0 = next_tick(time.time())
    print(f"  T0 tick = {dt.datetime.fromtimestamp(t0):%H:%M:%S}")

    my_ids, sig = {}, int(time.time()) % 1000000
    t_start = dt.datetime.now()
    if batches == "STRADDLE":
        time.sleep(max(0, t0 - 1.5 - time.time()))
        send_order(client, batches_eff[0][1][0], sig, my_ids); sig += 1
        time.sleep(max(0, t0 + 1.5 - time.time()))
        send_order(client, batches_eff[1][1][0], sig, my_ids); sig += 1
    else:
        for off, orders in batches_eff:
            send_at = time.time() if off == 0 else t0 + (off - 1) * 60 + 20
            if send_at - time.time() > 0:
                time.sleep(send_at - time.time())
            for spec in orders:
                send_order(client, spec, sig, my_ids); sig += 1

    hdr("EVIDENCE 1: live narration (TICK / RESOLVE / ATTRIB / 15s status polls)")
    seen_vids, attribs, done_ids, ev5 = set(), {}, set(), []
    next_poll = time.time() + 15
    deadline = t0 + deadline_min * 60
    while time.time() < deadline:
        if my_ids and time.time() >= next_poll:
            next_poll = time.time() + 15
            query_order_details(client, my_ids, "15s poll", ev5, echo=True)
        line = log.readline()
        if not line:
            time.sleep(0.5)
            continue
        done_ids |= narrate(line, seen_vids, attribs)
        if case_id == "SL-E4" and "no sleg params" in line:
            print("  (SL-E4 rejection observed -- ending narration)")
            break
        if my_ids and set(my_ids).issubset(done_ids):
            print("\n  all case orders terminal.")
            time.sleep(2)
            for line in log.readlines():
                done_ids |= narrate(line, seen_vids, attribs)
            break

    if killed_feed:
        print("\n  SL-H1: restarting the SHM feed...")
        subprocess.Popen(["conda", "run", "-n", "py_exec", "--no-capture-output", "python",
                          "data/binance_data/websocket_data.py", "--mode", "live"],
                         cwd=REPO, stdout=open(os.devnull, "w"), stderr=subprocess.STDOUT)
        time.sleep(12)
        print(f"  feed pid(s) now: {feed_pid()}")

    query_order_details(client, my_ids, "terminal (all case orders done)", ev5)
    time.sleep(2)
    t_end = dt.datetime.now()

    conservation_table(attribs, my_ids)
    bal_after = usdt_balance()
    position_delta_table(seen_vids, batches_eff, bal_before, bal_after, t_start, t_end)
    combined_log_dump(t_start, t_end)
    hdr("EVIDENCE 5: GET_ORDER_DETAILS (trading_client.get_order_detail via ZMQ) -- payload + response")
    for l in ev5:
        print(l)
    h5_checklist(PN_LOG, start_pos)
    hdr(f"CASE {case_id} EVIDENCE COMPLETE -- awaiting manual approval")
    return 0


def main():
    p = argparse.ArgumentParser()
    p.add_argument("case", choices=ORDER)
    p.add_argument("--scale", type=int, default=10)
    a = p.parse_args()
    sys.exit(run_case(a.case, a.scale))


if __name__ == "__main__":
    main()
