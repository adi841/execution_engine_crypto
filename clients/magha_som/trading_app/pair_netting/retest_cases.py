"""Pair-Netting RE-VERIFICATION harness (approval-gated, scaled quantities).

Re-runs ONE catalog case from LIVE_TEST_SCENARIOS.md against the live testnet server and emits a
full evidence block for manual approval:
  1. narrated TICK/RESOLVE/ATTRIB log lines,
  2. per-order fill accounting (target vs crossed+market, +- min_lot)  [INV2],
  3. venue-derived position delta vs expected (= net signed targets; internal crosses cancel),
  4. COMBINED log dump: every logging_files/*.log merged chronologically for the case window
     (send -> all orders terminal); noisy feed logs print head/tail with an explicit
     suppression marker, execution-path logs print in full,
  5. GET_ORDER_DETAILS via the server's own ZMQ endpoint (trading_client.get_order_detail):
     full request payload + full response repr, in-flight (~20s after first combo) + terminal,
  plus venue combo states + H5 standing checklist (runner errors / submit failures / legacy path).

    conda run -n py_exec python .../retest_cases.py <CASE> [--scale 10]
    CASE in: A1 A2 A3 A4 A5 A6 A7 B1 B2 B3 B4 B5 B6 C1 C2 E3 E4 F1 G1 H1

Special cases: A7 ignores --scale (must stay sub-min_lot); E4 sends a bad order_key (no venue);
H1 kills the SHM feed (websocket_data.py), runs a perfect-offset pair on the stale book (expects
the STALE BBO CRITICAL alert), then restarts the feed. Each invocation runs ONE case and exits --
the approval gate lives in chat.
"""

import argparse
import datetime as dt
import os
import pickle
import re
import subprocess
import sys
import time

import requests
import zmq

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4))))

from config import configObject
from shared_codes.utils.zmq_utils import get_dealer_socket
from utils.zmq_server_schema import (ExecPurpose, GetOrderDetailsRequestMsg, HeartBeatRequestMsg,
                                     PlaceOrderRequestMsg, SideEnum, VaisakhaSomOrderMleg,
                                     ZmqServerReqMsgType)

BUY, SELL = SideEnum.BUY, SideEnum.SELL
BTC, ETH, BNB = "BTC-USDT.PERP", "ETH-USDT.PERP", "BNB-USDT.PERP"
ACCT = "IntegrationTesting"
INTERVAL, OFFSET = 60, 5
REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 4)))
try:
    _LOGDIR = configObject.masterlog.logging_config["logfile_path"]
except Exception:
    _LOGDIR = os.path.join(REPO, "logging_files")
PN_LOG = os.path.join(_LOGDIR, "pair_netting.log")
NOTIONAL_MIN = {"BTC": 50.0, "ETH": 20.0, "BNB": 5.0}   # venue min_order_size (notional-ish)

# --------------------------------------------------------------------------- #
# Case definitions at 1x (the PROVEN recipes). qty scaled by --scale at runtime.
# batches: (offset_min, [(key, model, side1, qty1_btc, side2, qty2, [symbol2])...]) or "STRADDLE"/"H1"
# --------------------------------------------------------------------------- #
CASES = {
    "A1": ("Single order baseline", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.01, SELL, 0.16)])], 4.5,
           ["one combo; 2 quiet minutes; breakpoint COMPLETE with vid=None (no re-trade)"]),
    "A2": ("3 same-side -> ONE combo", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.006, SELL, 0.096),
                                             ("BTC_ETH_5T_LONG", 600002, BUY, 0.010, SELL, 0.160),
                                             ("BTC_ETH_5T_LONG", 600003, BUY, 0.004, SELL, 0.064)])], 4.5,
           ["ONE combo = sum of the three (x scale); all three COMPLETE together at +3m"]),
    "A3": ("3 buys vs 2 sells cross", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.010, SELL, 0.160),
                                            ("BTC_ETH_5T_LONG", 600002, BUY, 0.020, SELL, 0.320),
                                            ("BTC_ETH_5T_LONG", 600003, BUY, 0.010, SELL, 0.160),
                                            ("BTC_ETH_15T_SHORT", 600004, SELL, 0.015, BUY, 0.240),
                                            ("BTC_ETH_15T_SHORT", 600005, SELL, 0.005, BUY, 0.080)])], 4.5,
           ["cross = 0.02/0.32 x scale at ONE mid; m1+m4+m5 COMPLETE at mid (zero venue footprint)",
            "residual combo 0.02/0.32 x scale for m2+m3"]),
    "A4": ("Perfect offset -> zero venue trade", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.008, SELL, 0.128),
                                                       ("BTC_ETH_15T_SHORT", 600002, SELL, 0.008, BUY, 0.128)])], 2.5,
           ["full cross both legs; both COMPLETE in one resolve; NO venue order (vid=None)"]),
    "A5": ("Mixed ratios -> naked leg", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.008, SELL, 0.128),
                                              ("BTC_ETH_15T_SHORT", 600002, SELL, 0.008, BUY, 0.096)])], 4.5,
           ["BTC fully crossed (net 0); ETH cross 0.096 x scale; NAKED ETH SELL 0.032 x scale residual",
            "m2 COMPLETE at mid; combo has dust BTC leg"]),
    "A6": ("Two horizons same window", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.006, SELL, 0.096),
                                             ("BTC_ETH_5T_SHORT", 600002, BUY, 0.005, SELL, 0.080)])], 6.5,
           ["combo 0.009/0.144 x scale (summed paces x 3min); +3m: m1 COMPLETE + tail 0.002/0.032 x scale to +5m"]),
    "A7": ("Sub-lot -> immediate shortfall (NOT scaled)", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.0003, SELL, 0.003)])], 2.5,
           ["terminal at first resolve; NO combo placed"]),
    "B1": ("Same-side +1m consolidation", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
                                           (1, [("BTC_ETH_5T_LONG", 600002, BUY, 0.02, SELL, 0.32)])], 6.5,
           ["+1m: cancel+replace -> ONE combo, 2 contributors, combined rate"]),
    "B2": ("Opposite smaller +1m", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
                                    (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.02, BUY, 0.32)])], 6.5,
           ["+1m: cross at one mid; SELL order COMPLETE zero-footprint; residual BUY combo"]),
    "B3": ("Opposite larger +1m net flip", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.06, SELL, 0.96)]),
                                            (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.06, BUY, 0.96)])], 6.5,
           ["+1m: m1 residual fully crossed -> COMPLETE mid-flight; net FLIPS to SELL combo"]),
    "B4": ("Near-exact offset +1m", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
                                     (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.037, BUY, 0.59)])], 6.5,
           ["cross wipes both (+-dust); vid=None (no replacement combo)"]),
    "B5": ("Rolling consolidation x3", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
                                        (1, [("BTC_ETH_5T_LONG", 600002, BUY, 0.01, SELL, 0.16)]),
                                        (2, [("BTC_ETH_5T_LONG", 600003, BUY, 0.01, SELL, 0.16)])], 6.5,
           ["two cancel+replace re-slices; ONE combo at any instant (INV1); no drift"]),
    "B6": ("Flip-flop BUY/SELL/BUY", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.06, SELL, 0.96)]),
                                      (1, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.05, BUY, 0.80)]),
                                      (2, [("BTC_ETH_5T_LONG", 600003, BUY, 0.01, SELL, 0.16)])], 6.5,
           ["+1m cross+flip to SELL; +2m cross-back toward BUY; one combo per resolve"]),
    "C1": ("Protect + anti-netting (3-event)", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.1, SELL, 1.6)]),
                                                (1, [("BTC_ETH_5T_LONG", 600003, BUY, 0.01, SELL, 0.16)]),
                                                (4, [("BTC_ETH_15T_SHORT", 600002, SELL, 0.06, BUY, 0.96)])], 8.5,
           ["+1m re-slice pins m1 to linear pace; +4m: m1 PROTECTED -> standalone (never cancelled)",
            "NO cross vs opposing arrival (freeze unconditional); trail placed OPPOSITE the standalone",
            "also demonstrates G2 (breakpoint+intake+protect in ONE resolve)"]),
    "C2": ("Two protected in one resolve", [(0, [("BTC_ETH_5T_SHORT", 600001, BUY, 0.06, SELL, 0.96),
                                                 ("BTC_ETH_5T_SHORT", 600002, BUY, 0.04, SELL, 0.64)]),
                                            (1, [("BTC_ETH_5T_LONG", 600003, BUY, 0.01, SELL, 0.16)])], 7.5,
           ["at +4m (re-slicer's bp): BOTH big orders carved into their OWN standalones (protected +2)"]),
    "E3": ("Precision probe (10-dp qty)", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.0123456789, SELL, 0.16)])], 4.5,
           ["either venue accepts (tolerance recorded) or submit_combo FAILED CRITICAL is surfaced"]),
    "E4": ("Unknown order_key rejected", [(0, [("BTC_ETH_5T_TYPO", 600009, BUY, 0.01, SELL, 0.16)])], 1.0,
           ["CRITICAL 'no mleg params'; order dropped; NO engine order, NO venue order"]),
    "F1": ("Two pairs concurrently", [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.008, SELL, 0.128),
                                           ("BTC_BNB_5T_LONG", 600002, BUY, 0.008, SELL, 0.80, BNB)])], 4.5,
           ["two engines resolve the same tick; separate combos; NO cross-pair netting"]),
    "G1": ("Arrivals straddling the tick", "STRADDLE", 5.5,
           ["order#1 (T0-1.5s) acted at T0; order#2 (T0+1.5s) buffered to the +1m tick"]),
    "H1": ("Feed outage: stale-BBO CRITICAL alert", "H1", 4.0,
           ["feed killed; after >60s the resolve logs CRITICAL 'STALE BBO' per symbol and CONTINUES",
            "perfect-offset pair crosses at the (stale) mid; feed restarted + fresh after"]),
}

ORDER = ["A1", "A2", "A3", "A4", "A5", "A6", "A7", "B1", "B2", "B3", "B4", "B5", "B6",
         "C1", "C2", "E3", "E4", "F1", "G1", "H1"]

RESOLVE_RE = re.compile(r"RESOLVE (\S+) cross=\{'LEG_A': ([\d.e-]+), 'LEG_B': ([\d.e-]+)\} "
                        r"trail=\{'LEG_A': (.*?), 'LEG_B': (.*?)\} vid=(\S+) "
                        r"completed=\[(.*?)\] active=\[(.*?)\] protected=(\d+)")
TICK_RE = re.compile(r"TICK (\S+) pending=(\d+) next_bp=(\S+) due_new=(\S+) due_bp=(\S+)")
ATTRIB_RE = re.compile(r"ATTRIB (\S+) state=(\S+) \| (.*)$")
ATTRIB_LEG_RE = re.compile(r"(LEG_[AB]) side=(\S+) target=([\d.]+) crossed=([\d.]+)@([\d.]+) "
                           r"market=([\d.]+)@([\d.]+) total=([\d.]+) vwap=([\d.]+)")
LOG_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})")

# Combined-dump caps: execution-path logs print IN FULL (up to a runaway backstop); everything
# else (market-data feed plumbing) is capped with an explicit head/tail suppression marker.
# Market-data feed logs excluded entirely per user decision at the A1 approval gate (2026-07-08).
FULL_LOGS = ("pair_netting", "pair_netting_alert", "place_order", "server_log", "ws",
             "treadfi_ws", "trade_reconciler", "get_order_detail", "SocketPurpose",
             "order_grouping_timeout")
EXCLUDE_LOGS = ("oracle", "shm_creator")
NOISY_CAP, FULL_CAP = 120, 500


def _full_log(fname):
    stem = fname[:-4]  # strip ".log"
    return any(stem == p or stem.startswith(p) for p in FULL_LOGS) or stem.isdigit() \
        or (stem.startswith("ws_") and stem[3:].isdigit())


def hdr(title):
    print("\n" + "=" * 78 + f"\n  {title}\n" + "=" * 78)


def venue_get(path, params=None):
    h = {"Authorization": f"Token {os.environ['TREADFI_API_KEY']}"}
    r = requests.get(f"{configObject.base_rest_url}{path}", headers=h, params=params or {}, timeout=20)
    return r.json()


def usdt_balance():
    try:
        assets = venue_get("/api/balances/")[ACCT]["assets"]
        return next((a["size"] for a in assets if a["symbol"] == "USDT"), None)
    except Exception:
        return None


def scaled(cases_batches, scale):
    out = []
    for off, orders in cases_batches:
        row = []
        for spec in orders:
            key, model, s1, q1, s2, q2 = spec[:6]
            sym2 = spec[6] if len(spec) > 6 else ETH
            row.append((key, model, s1, round(q1 * scale, 10), s2, round(q2 * scale, 10), sym2))
        out.append((off, row))
    return out


def expected_delta(batches):
    """Expected venue net delta per symbol = net signed TARGETS (internal crosses cancel)."""
    d = {}
    for _off, orders in batches:
        for key, model, s1, q1, s2, q2, sym2 in orders:
            d["BTC"] = d.get("BTC", 0.0) + (q1 if s1 == BUY else -q1)
            s2name = sym2.split("-")[0]
            d[s2name] = d.get(s2name, 0.0) + (q2 if s2 == BUY else -q2)
    return d


def next_tick(after, margin=10.0):
    ts = int(after + margin)
    base = ts - (ts % INTERVAL) + OFFSET
    while base <= after + margin:
        base += INTERVAL
    return float(base)


def make(order_key, model, s1, q1, s2, q2, sig, symbol2=ETH):
    o = VaisakhaSomOrderMleg(client_id=1, symbol1=BTC, symbol2=symbol2, qty1=q1, qty2=q2,
                             side1=s1, side2=s2, exchange="binance", current_price=0.0,
                             signal_id=sig, account=ACCT, child_trading_model=model,
                             signal=None, signal_floor_time=dt.datetime.now(),
                             exec_purpose=ExecPurpose.PAIRS_INIT_EXEC_ENTRY, order_tag="pn_retest")
    o.pairs_init_exec_1(order_key=order_key)
    return PlaceOrderRequestMsg(source=str(model), req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                child_trading_model=model, order_params=o)


def send_order(client, spec, sig, my_ids):
    key, model, s1, q1, s2, q2, sym2 = spec
    client.send_multipart([pickle.dumps(make(key, model, s1, q1, s2, q2, sig, sym2))])
    reply = pickle.loads(client.recv_multipart()[0])
    oid = str(getattr(reply, "order_id", None))
    my_ids[oid] = model
    print(f"  sent {key} m{model}: {s1.name} {q1} BTC / {s2.name} {q2} {sym2.split('-')[0]}"
          f"  (order_id={oid}) @ {dt.datetime.now():%H:%M:%S}")


def feed_pid():
    out = subprocess.run(["pgrep", "-f", "websocket_data.py --mode live"], capture_output=True, text=True)
    pids = [p for p in out.stdout.split() if p.strip()]
    return pids


def narrate(line, seen_vids, attribs):
    m = RESOLVE_RE.search(line)
    if m:
        ts, ca, cb, ta, tb, vid, completed, active, prot = m.groups()
        done = [x.strip(" '") for x in completed.split(",") if x.strip(" '")]
        act = [x.strip(" '") for x in active.split(",") if x.strip(" '")]
        print(f"\n  >> RESOLVE @ {ts}   (protected={prot})")
        if float(ca) > 0 or float(cb) > 0:
            print(f"     CROSS at one mid: {ca} BTC-leg / {cb} other-leg -- INTERNAL, never sent to venue")
        for oid in done:
            print(f"     COMPLETE: {oid}")
        if vid != "None":
            seen_vids.add(vid)
            print(f"     COMBO -> venue: LEG_A={ta}  LEG_B={tb}  (vid={vid})")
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
        # ATTRIB is only emitted at terminal transitions (resolve OR early-complete sweep), so
        # it marks the order done -- essential since early completions never appear in a
        # RESOLVE completed=[...] list.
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
    if "INTAKE " in line and "runner.py" in line:
        print(f"  ++ {line.strip()[24:]}")
    if "EARLY-COMPLETE " in line and "runner.py" in line:
        print(f"  >> {line.strip()[24:]}")
    if ("ADOPT " in line or "BACKSTOP " in line or "HOLD " in line) and "runner.py" in line:
        print(f"  >> {line.strip()[24:]}")
    if "CANCEL_CONFIRM_OVERDUE" in line:
        print(f"  !! {line.strip()[24:]}")
    if "STALE BBO" in line:
        print(f"  !! {line.strip()[24:]}")
    if "no mleg params" in line:
        print(f"  !! {line.strip()[24:]}")
    if "submit_combo FAILED" in line:
        print(f"  !! {line.strip()[24:]}")
    return set()


def conservation_table(attribs, my_ids):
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
            sym = "BTC" if leg == "LEG_A" else "ETH/other"
            min_lot = (NOTIONAL_MIN["BTC"] if leg == "LEG_A" else NOTIONAL_MIN["ETH"]) / vwap if vwap > 0 else 1e-4
            diff = target - total
            if abs(diff) <= max(min_lot, 1e-9):
                verdict = "PASS"
            elif state == "DONE_WITH_SHORTFALL":
                # Declared shortfall: the engine says qty was knowingly left unexecuted (sub-lot
                # dust or forced settle). The vwap-derived min_lot here can't validate it (vwap
                # may be 0), so label it rather than mislabel it FAIL.
                verdict = "SHORTFALL-AS-DECLARED"
            else:
                verdict = "FAIL"
            print(f"    {leg} {side:<4} target={target:.8f}  crossed={crossed:.8f}@{cpx}  "
                  f"market={market:.8f}@{mpx}  total={total:.8f}  diff={diff:+.8f}  [{verdict}]")


def position_delta_table(seen_vids, batches, bal_before, bal_after, t_start=None, t_end=None):
    hdr("EVIDENCE 3: position delta (venue-derived) vs expected (net signed targets)")
    actual = {}
    combos = []
    # Fetch EVERY combo created in the case window -- narration COMBO lines miss fallback
    # standalones and adopted vids (B1 gap: standalone fills undercounted the delta).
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
            # include_child_orders=True returns full child arrays inline (pair/side/
            # target_executed_qty in BASE units) -- same source the WS handler parses.
            case_mos.extend(venue_get("/api/multi_orders/",
                            {"custom_order_ids": vid, "include_child_orders": True}).get("multi_orders", []))
    for mo in case_mos:
        if True:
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
        tol = NOTIONAL_MIN.get(s, 20.0) / 50000.0 if s == "BTC" else 0.05   # coarse; printed for judgment
        mark = "PASS" if abs(e - a) <= max(abs(e) * 0.02, tol) else "CHECK"
        print(f"  {s:>4}: expected {e:+.8f}   venue-executed {a:+.8f}   diff {e - a:+.8f}   [{mark}]")
    print("\n  venue combos this case:")
    for vid, st, pct, act in combos:
        print(f"    {vid}: status={st} filled={pct}% active={act}")
    if bal_before is not None and bal_after is not None:
        print(f"\n  USDT balance: before={bal_before:.2f} after={bal_after:.2f} "
              f"(moves with uPnL/fees -- informational)")


def combined_log_dump(t_start, t_end):
    """EVIDENCE 4: every current logging_files/*.log merged chronologically for the case window.

    Timestamp-less lines (tracebacks / multi-line messages) attach to the previous entry from the
    same file. Nothing is silently dropped: over-cap files print head 10 + tail 10 around an
    explicit '... N lines suppressed ...' marker.
    """
    lo = f"{t_start:%Y-%m-%d %H:%M:%S},{t_start.microsecond // 1000:03d}"
    hi = f"{t_end:%Y-%m-%d %H:%M:%S},{t_end.microsecond // 1000:03d}"
    hdr(f"EVIDENCE 4: COMBINED log dump ({os.path.join(_LOGDIR, '*.log')}, {lo} -> {hi})")
    per_file = {}
    for fname in sorted(os.listdir(_LOGDIR)):
        if not fname.endswith(".log"):
            continue   # rotated files (*.log.YYYY-MM-DD) can't contain today's window
        if fname.startswith(EXCLUDE_LOGS):
            continue   # market-data feed noise, excluded per user decision
        path = os.path.join(_LOGDIR, fname)
        try:
            if os.path.getmtime(path) < t_start.timestamp():
                continue   # not written since before the window
            ents, cur = [], None
            with open(path, errors="replace") as f:
                for raw in f:
                    line = raw.rstrip("\n")
                    m = LOG_TS_RE.match(line)
                    if m:
                        cur = None
                        if lo <= m.group(1) <= hi:
                            cur = (m.group(1), [line])
                            ents.append(cur)
                    elif cur is not None:
                        cur[1].append(line)
            if ents:
                per_file[fname] = ents
        except OSError:
            continue
    merged = []
    for fname, ents in per_file.items():
        cap = FULL_CAP if _full_log(fname) else NOISY_CAP
        if len(ents) > cap:
            head, tail = ents[:10], ents[-10:]
            marker = (head[-1][0], [f"... {len(ents) - 20} lines suppressed [{fname}] "
                                    f"(over {cap}-line cap; head 10 + tail 10 shown) ..."])
            ents = head + [marker] + tail
        for ts, lines in ents:
            for line in lines:
                merged.append((ts, fname, line))
    merged.sort(key=lambda x: (x[0], x[1]))   # stable sort keeps within-file order on ts ties
    if not merged:
        print("  (no log lines in window)")
        return
    w = max(len(f) for _, f, _ in merged)
    print(f"  files in window: {', '.join(sorted(per_file))}\n")
    for ts, fname, line in merged:
        # feed-plumbing lines can run ~1500 chars (full multi-symbol dicts) -- truncate those
        # with an explicit marker; execution-path lines print verbatim.
        if not _full_log(fname) and len(line) > 240:
            line = line[:240] + f" ...(+{len(line) - 240} chars truncated)"
        print(f"  [{fname:<{w}}] {line}")


def query_order_details(client, my_ids, label, out, echo=False):
    """EVIDENCE 5: hit the server's own GET_ORDER_DETAILS endpoint (trading_client.get_order_detail)
    for each case order -- full request payload + full response repr, no field cherry-picking.
    With echo=True also prints a compact per-order state line into the live narration."""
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
                if oi is not None:
                    print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: {oi.trd_obj_status.name}"
                          f" exec {oi.executed_qty1}/{oi.executed_qty2}"
                          f" avg {oi.avg_price1:.2f}/{oi.avg_price2:.2f}")
                else:
                    print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: "
                          f"status={getattr(reply, 'status', None)} order_info=None")
        except Exception as e:
            out.append(f"  << response ERROR: {e!r}")
            if echo:
                print(f"  .. poll {dt.datetime.now():%H:%M:%S} {oid}: ERROR {e!r}")


def h5_checklist(log_path, start_pos):
    hdr("H5 STANDING CHECK (this case's log window)")
    with open(log_path) as f:
        f.seek(start_pos)
        content = f.read()
    for pat, label in [("runner loop error", "runner errors"), ("submit_combo FAILED", "submit failures"),
                       ("Sending all mleg", "LEGACY grouping submissions"),
                       ("Error in on_message", "WS handler errors")]:
        n = content.count(pat)
        print(f"  {label}: {n} {'OK' if n == 0 else '<-- INSPECT'}")
    act = [m.get("custom_order_id") for m in
           venue_get("/api/multi_orders/", {"page_size": 30}).get("multi_orders", []) if m.get("is_active")]
    print(f"  venue active combos at end: {act or 'NONE (flat)'}")


def run_case(case_id, scale):
    title, batches, deadline_min, expected = CASES[case_id]
    hdr(f"RE-VERIFY {case_id} -- {title}   (scale={scale}x)")
    for e in expected:
        print(f"  expect: {e}")

    ctx = zmq.Context()
    client, ctx = get_dealer_socket("pn_retest", ctx, configObject.zmq_server, recv_timeout=10)
    try:
        client.send_multipart([pickle.dumps(HeartBeatRequestMsg(
            source="pn_retest", req_type=ZmqServerReqMsgType.HEARTBEAT, sent_time=dt.datetime.now()))])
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

    # special handling: A7/E4 never scale is wrong -- A7 must stay sub-lot; E4 content irrelevant
    eff_scale = 1 if case_id in ("A7", "E4") else scale

    killed_feed = []
    if batches == "H1":
        pids = feed_pid()
        print(f"  H1: killing SHM feed pid(s) {pids} (standing permission)")
        for p in pids:
            subprocess.run(["kill", "-9", p])
        killed_feed = pids
        print("  waiting 70s for the book to go stale (>60s threshold)...")
        time.sleep(70)
        batches_eff = [(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.008, SELL, 0.128),
                            ("BTC_ETH_15T_SHORT", 600002, SELL, 0.008, BUY, 0.128)])]
        batches_eff = scaled(batches_eff, eff_scale)
    elif batches == "STRADDLE":
        batches_eff = scaled([(0, [("BTC_ETH_5T_LONG", 600001, BUY, 0.006, SELL, 0.096)]),
                              (0, [("BTC_ETH_5T_LONG", 600002, BUY, 0.004, SELL, 0.064)])], eff_scale)
    else:
        batches_eff = scaled(batches, eff_scale)

    # notional preview
    exp = expected_delta(batches_eff)
    gross_btc = sum(q1 for _o, orders in batches_eff for (_k, _m, _s1, q1, _s2, _q2, _y) in orders)
    print(f"  gross BTC-leg qty this case: {gross_btc} | expected net delta: "
          f"{ {k: round(v, 8) for k, v in exp.items()} }")

    while int(time.time()) % INTERVAL in (OFFSET - 1, OFFSET, OFFSET + 1):
        time.sleep(0.5)
    t0 = next_tick(time.time())
    print(f"  T0 tick = {dt.datetime.fromtimestamp(t0):%H:%M:%S}")

    my_ids, sig = {}, int(time.time()) % 1000000
    t_start = dt.datetime.now()   # combined-dump window opens at send time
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
    next_poll = time.time() + 15   # poll GET_ORDER_DETAILS every 15s (user request, A1 gate)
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
        if case_id == "E4" and "no mleg params" in line:
            print("  (E4 rejection observed -- ending narration)")
            break
        if my_ids and set(my_ids).issubset(done_ids):
            print("\n  all case orders terminal.")
            time.sleep(2)   # let trailing ATTRIB lines land
            for line in log.readlines():
                done_ids |= narrate(line, seen_vids, attribs)
            break

    if killed_feed:
        print("\n  H1: restarting the SHM feed...")
        subprocess.Popen(["conda", "run", "-n", "py_exec", "--no-capture-output", "python",
                          "data/binance_data/websocket_data.py", "--mode", "live"],
                         cwd=REPO, stdout=open(os.devnull, "w"), stderr=subprocess.STDOUT)
        time.sleep(12)
        print(f"  feed pid(s) now: {feed_pid()}")

    # Terminal GET_ORDER_DETAILS queries run BEFORE the dump window closes, so their server-side
    # get_order_detail log lines land inside EVIDENCE 4 (cross-corroboration).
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
