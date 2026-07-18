"""Pair-Netting Engine -- DEMO driver.

Runs ONE catalog scenario end-to-end against the live testnet server and narrates the engine's
behavior (internal cross, consolidation, cancel+replace, completion) from the pair_netting log.

    conda run -n py_exec python clients/magha_som/trading_app/pair_netting/demo_cases.py <case 1-7>
    (optional: --no-wait   send orders + print what to watch, then exit)

Cases (see LIVE_TEST_SCENARIOS.md for the full catalog; all recipes verified 2026-07-02):
    1  L-A1  single order baseline lifecycle
    2  L-A2  3 same-side models -> ONE consolidated combo
    3  L-A3  3 buys vs 2 sells -> internal cross at mid, 3 models never touch the venue
    4  L-A6  two horizons (180s+300s) -> slice to nearest breakpoint, tail re-paced
    5  L-B1  same-side arrival mid-flight -> cancel+replace consolidation
    6  L-B2  opposite (smaller) arrival -> mid-flight cross, zero-footprint completion
    7  L-B3  opposite (larger) arrival -> cross + NET FLIP of the working combo

Prerequisites: ZMQ_SERVER running (run_destination=magha_som_execution), SHM market-data feed
live, grouping_order_params interval=60/offset=5, durations as configured (180s; 5T_SHORT=300s).
Each case takes ~4-7 minutes of wall-clock (real TWAP horizons).
"""

import argparse
import datetime as dt
import os
import pickle
import re
import sys
import time

import requests
import zmq

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4))))

from config import configObject
from shared_codes.utils.zmq_utils import get_dealer_socket
from utils.zmq_server_schema import (ExecPurpose, HeartBeatRequestMsg, PlaceOrderRequestMsg,
                                     SideEnum, VaisakhaSomOrderMleg, ZmqServerReqMsgType)

BUY, SELL = SideEnum.BUY, SideEnum.SELL
BTC, ETH = "BTC-USDT.PERP", "ETH-USDT.PERP"
ACCT = "IntegrationTesting"
INTERVAL, OFFSET = 60, 5

# The runner logs TICK/RESOLVE lines via masterlog origin "pair_netting" -> one file per origin.
try:
    _LOGDIR = configObject.masterlog.logging_config["logfile_path"]
except Exception:
    _LOGDIR = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4))),
                           "logging_files")
PN_LOG = os.path.join(_LOGDIR, "pair_netting.log")

# --------------------------------------------------------------------------- #
# Case definitions: (catalog_id, title, [(offset_min, [(key, model, s1, q1, s2, q2)...])...],
#                    deadline_min, expected_lines)
# --------------------------------------------------------------------------- #
CASES = {
    1: ("L-A1", "Single order -- baseline lifecycle",
        [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.01, SELL, 0.16)])], 4.5,
        ["ONE combo placed (BUY 0.01 BTC / SELL 0.16 ETH, 180s TWAP)",
         "two quiet minutes (engine does NOTHING between events)",
         "breakpoint resolve at +3min: true-up -> order COMPLETE, no re-trade (vid=None)"]),
    2: ("L-A2", "3 same-side models -> ONE consolidated venue order",
        [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.006, SELL, 0.096),
              ("BTC_ETH_5T_LONG", 600002, BUY, 0.010, SELL, 0.160),
              ("BTC_ETH_5T_LONG", 600003, BUY, 0.004, SELL, 0.064)])], 4.5,
        ["ONE combo for all three models: BUY 0.02 BTC / SELL 0.32 ETH (0.006+0.010+0.004)",
         "open-order count: 3 model orders -> 1 venue order",
         "all three COMPLETE together at the +3min breakpoint (pro-rata fills)"]),
    3: ("L-A3", "3 buys vs 2 sells -- internal cross at mid",
        [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.010, SELL, 0.160),
              ("BTC_ETH_5T_LONG", 600002, BUY, 0.020, SELL, 0.320),
              ("BTC_ETH_5T_LONG", 600003, BUY, 0.010, SELL, 0.160),
              ("BTC_ETH_15T_SHORT", 600004, SELL, 0.015, BUY, 0.240),
              ("BTC_ETH_15T_SHORT", 600005, SELL, 0.005, BUY, 0.080)])], 4.5,
        ["internal cross at ONE mid: 0.02 BTC / 0.32 ETH -- this flow NEVER touches the venue",
         "3 of 5 models COMPLETE instantly at mid (m600001 by FIFO + both sells) -- zero venue footprint",
         "residual combo BUY 0.02 / SELL 0.32 for the remaining two buyers",
         "=> 5 model orders, 1 venue order, 50% of the flow never traded"]),
    4: ("L-A6", "Two horizons in one window -- slice & tail",
        [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.006, SELL, 0.096),
              ("BTC_ETH_5T_SHORT", 600002, BUY, 0.005, SELL, 0.080)])], 6.5,
        ["(note: the '5T_SHORT' key only supplies the 300s duration -- both orders BUY)",
         "combo 0.009 BTC / 0.144 ETH = summed per-minute paces (0.006/3 + 0.005/5) x 3min slice",
         "+3min breakpoint: 180s order COMPLETE; 300s order's tail (0.002/0.032) re-paced to +5min",
         "horizons end at TRUE wall-clock times (:05 offset preserved, never snapped)"]),
    5: ("L-B1", "Same-side arrival mid-flight -- cancel+replace consolidation",
        [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
         (1, [("BTC_ETH_5T_LONG", 600002, BUY, 0.02, SELL, 0.32)])], 6.5,
        ["T0: combo BUY 0.1 / SELL 1.6 (300s TWAP) starts working",
         "+1min: new same-side order -> the working combo is CANCELLED (atomic both legs)",
         "ONE replacement combo at the COMBINED rate, 2 contributing orders (INV1: one trail)",
         "fills split back pro-rata by scheduled participation"]),
    6: ("L-B2", "Opposite (smaller) arrival -- mid-flight cross, zero-footprint completion",
        [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
         (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.02, BUY, 0.32)])], 6.5,
        ["T0: combo BUY 0.1 / SELL 1.6 starts working; partially fills over the first minute",
         "+1min: opposite SELL 0.02 arrives -> crossed INTERNALLY at one mid",
         "the SELL order COMPLETEs with ZERO venue footprint (its price = the mid)",
         "residual BUY combo re-placed for the remainder (target - actual, no drift)"]),
    7: ("L-B3", "Opposite (larger) arrival -- cross + NET FLIP",
        [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.06, SELL, 0.96)]),
         (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.06, BUY, 0.96)])], 6.5,
        ["T0: combo BUY 0.06 / SELL 0.96 starts working; partially fills",
         "+1min: larger opposite order -> the BUY's entire residual is crossed at one mid",
         "the ORIGINAL order COMPLETEs mid-flight (blend: market fills + cross @ mid)",
         "the net FLIPS: new combo on the SELL side for the newcomer's leftover"]),
}

RESOLVE_RE = re.compile(r"RESOLVE (\S+) cross=\{'LEG_A': ([\d.e-]+), 'LEG_B': ([\d.e-]+)\} "
                        r"trail=\{'LEG_A': (.*?), 'LEG_B': (.*?)\} vid=(\S+) "
                        r"completed=\[(.*?)\] active=\[(.*?)\]")
TICK_RE = re.compile(r"TICK (\S+) pending=(\d+) next_bp=(\S+) due_new=(\S+) due_bp=(\S+)")


def banner(num, case):
    cid, title, batches, deadline, expected = case
    print("=" * 78)
    print(f"  DEMO CASE {num}: {cid} -- {title}")
    print("=" * 78)
    print("  Orders to send:")
    for off, orders in batches:
        when = "same window (acted at the next :05 tick)" if off == 0 else f"+{off} min window"
        for key, model, s1, q1, s2, q2 in orders:
            print(f"    [{when}] model {model}: {s1.name} {q1} BTC / {s2.name} {q2} ETH  (key={key})")
    print("  Expected behavior:")
    for line in expected:
        print(f"    - {line}")
    print(f"  Wall-clock: ~{deadline:.0f} min. Watching: {PN_LOG}")
    print("=" * 78)


def heartbeat(client):
    msg = HeartBeatRequestMsg(source="pn_demo", req_type=ZmqServerReqMsgType.HEARTBEAT,
                              sent_time=dt.datetime.now())
    client.send_multipart([pickle.dumps(msg)])
    reply = pickle.loads(client.recv_multipart()[0])
    return reply


def venue_get(params):
    h = {"Authorization": f"Token {os.environ['TREADFI_API_KEY']}"}
    r = requests.get(f"{configObject.base_rest_url}/api/multi_orders/", headers=h,
                     params=params, timeout=20)
    return r.json().get("multi_orders", [])


def check_flat():
    active = [m.get("custom_order_id") for m in venue_get({"page_size": 30}) if m.get("is_active")]
    return active


def next_tick(after, margin=10.0):
    ts = int(after + margin)
    base = ts - (ts % INTERVAL) + OFFSET
    while base <= after + margin:
        base += INTERVAL
    return float(base)


def make(order_key, model, s1, q1, s2, q2, sig):
    o = VaisakhaSomOrderMleg(client_id=1, symbol1=BTC, symbol2=ETH, qty1=q1, qty2=q2,
                             side1=s1, side2=s2, exchange="binance", current_price=0.0,
                             signal_id=sig, account=ACCT, child_trading_model=model,
                             signal=None, signal_floor_time=dt.datetime.now(),
                             exec_purpose=ExecPurpose.PAIRS_INIT_EXEC_ENTRY, order_tag="pn_demo")
    o.pairs_init_exec_1(order_key=order_key)
    return PlaceOrderRequestMsg(source=str(model), req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                child_trading_model=model, order_params=o)


def narrate_line(line, my_ids, seen_vids):
    m = RESOLVE_RE.search(line)
    if m:
        ts, ca, cb, ta, tb, vid, completed, active = m.groups()
        ca, cb = float(ca), float(cb)
        done = [x.strip(" '") for x in completed.split(",") if x.strip(" '")]
        act = [x.strip(" '") for x in active.split(",") if x.strip(" '")]
        print(f"\n  >> RESOLVE @ {ts}")
        if ca > 0 or cb > 0:
            print(f"     CROSS at one mid: {ca} BTC / {cb} ETH  -- matched INTERNALLY, never sent to the venue")
        for oid in done:
            mine = " (our order)" if oid in my_ids else ""
            print(f"     COMPLETE: {oid}{mine}")
        if vid != "None":
            seen_vids.add(vid)
            side_a = ta if ta != "None" else "-"
            side_b = tb if tb != "None" else "-"
            print(f"     COMBO PLACED -> venue: LEG_A={side_a}  LEG_B={side_b}  (custom_order_id={vid})")
        elif not act:
            print("     no combo placed -- engine flat (nothing left to work)")
        if act:
            print(f"     still working: {act}")
        return set(done)
    m = TICK_RE.search(line)
    if m:
        ts, pending, bp, dn, db = m.groups()
        if dn == "False" and db == "False" and pending == "0":
            print(f"  .. {ts}: quiet minute -- engine does nothing (existing combo keeps working)")
        elif dn == "True":
            print(f"  .. {ts}: new-order window tick -> resolving {pending} pending order(s)")
        elif db == "True":
            print(f"  .. {ts}: breakpoint (horizon-end) reached -> resolving")
        return set()
    if "STALE BBO" in line:
        print(f"  !! {line.strip()}")
    return set()


def run_case(num, no_wait):
    case = CASES[num]
    cid, title, batches, deadline_min, expected = case
    banner(num, case)

    ctx = zmq.Context()
    client, ctx = get_dealer_socket("pn_demo", ctx, configObject.zmq_server, recv_timeout=10)
    try:
        hb = heartbeat(client)
        print(f"  server OK ({hb})")
    except Exception as e:
        print(f"  ERROR: server not responding to heartbeat ({e}). Start ZMQ_SERVER first.")
        return 1

    active = check_flat()
    if active:
        print(f"  ERROR: venue still has ACTIVE combos {active} -- wait for the previous case to finish.")
        return 1

    log = open(PN_LOG, "a+")            # a+ creates it if missing; seek to end for tailing
    log.seek(0, 2)

    # tick-race guard + schedule
    while int(time.time()) % INTERVAL in (OFFSET - 1, OFFSET, OFFSET + 1):
        time.sleep(0.5)
    t0 = next_tick(time.time())
    print(f"\n  T0 (first action tick) = {dt.datetime.fromtimestamp(t0):%H:%M:%S}")

    my_ids, sig = set(), int(time.time()) % 1000000
    for off, orders in batches:
        send_at = time.time() if off == 0 else t0 + (off - 1) * 60 + 20
        if send_at - time.time() > 0:
            print(f"  (waiting {send_at - time.time():.0f}s to send the +{off}min batch...)")
            time.sleep(send_at - time.time())
        for key, model, s1, q1, s2, q2 in orders:
            client.send_multipart([pickle.dumps(make(key, model, s1, q1, s2, q2, sig))]); sig += 1
            reply = pickle.loads(client.recv_multipart()[0])
            oid = getattr(reply, "order_id", None)
            my_ids.add(str(oid))
            print(f"  sent -> {s1.name} {q1} BTC / {s2.name} {q2} ETH  (order_id={oid})")

    if no_wait:
        print(f"\n  --no-wait: orders sent. Watch with:\n"
              f"    tail -f {PN_LOG} | grep -E 'TICK |RESOLVE '")
        return 0

    print("\n  --- live narration (engine log) ---")
    seen_vids, done_ids = set(), set()
    deadline = t0 + deadline_min * 60
    while time.time() < deadline:
        line = log.readline()
        if not line:
            time.sleep(0.5)
            continue
        done_ids |= narrate_line(line, my_ids, seen_vids)
        if my_ids and my_ids.issubset(done_ids):
            print("\n  ALL DEMO ORDERS TERMINAL.")
            break

    # venue epilogue
    if seen_vids:
        print("\n  --- venue epilogue (what the exchange saw) ---")
        for m in venue_get({"custom_order_ids": ",".join(seen_vids), "page_size": 20}):
            print(f"    {m.get('custom_order_id')}: status={m.get('status')} "
                  f"filled={m.get('pct_filled')}% active={m.get('is_active')}")
        print(f"    ({len(my_ids)} model orders -> {len(seen_vids)} venue order(s))")
    else:
        print("\n  --- venue epilogue: NO venue orders were needed (fully crossed internally) ---")
    print("\n  DEMO CASE COMPLETE.")
    return 0


def main():
    p = argparse.ArgumentParser(description="Pair-netting demo driver (cases 1-7)")
    p.add_argument("--case", type=int, choices=sorted(CASES), help="demo case number")
    p.add_argument("--no-wait", action="store_true", help="send orders and exit (no narration)")
    a = p.parse_args()
    sys.exit(run_case(a.case, a.no_wait))


if __name__ == "__main__":
    main()
