"""
Test-signal injector: pair-momentum (crypto pairs, exec_type 2) sleeve.

Sends a pickled DataFrame frame to ipc://@trades_receiver_<lane>, mimicking the
exact 21-column wire format of signal_generation_crypto/pair_momentum/live.py
(exec_type carried in the frame, value 2).

Entry:      per-parent signals [0, 0, S]  -> receiver diff opens the mleg trade.
Square-off: --square-off sends [S, S, 0]  -> receiver publishes the exit.
            Before sending, polls execution_logs_crypto until the entry order for
            every child is 'closed' with ~zero remaining on BOTH legs
            (--fill-timeout, default 300s). 'cancelled'/'error' aborts.
            --no-wait-filled skips the gate.

Caveats: same as inject_signals_dm.py (sent_trades_dict re-entry, >=3 min gap
between square-off and next entry).

Usage (from repo root):
  conda run -n py_exec python misc_scripts/inject_signals_pair.py --parents 40000161
  conda run -n py_exec python misc_scripts/inject_signals_pair.py --parents 40000161 --square-off

Exit codes: 0 = ACK + execution rows; 1 = ACK only; 2 = no ACK;
3 = fill-gate failed — square-off frame NOT sent.
"""
import sys
sys.path.append(".")

import argparse
import datetime as dt
import os
import pickle
import re
import time

import pandas as pd
import psycopg2
import psycopg2.extras
import zmq

from shared_codes.utils.dataclass_utils import StrategyType

SYMBOL1 = "BTC-USDT.PERP"
SYMBOL2 = "ETH-USDT.PERP"
ACK_EXPECTED = b"ACK_SOM"


def db_conn():
    return psycopg2.connect(user="tsdbadmin", password=os.environ["POSTGRES_PASSWORD"],
                            host="127.0.0.1", port=6432, database="tsdb")


def latest_close(symbol):
    with db_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT close FROM ohlcv_data WHERE symbol=%s ORDER BY start_time DESC LIMIT 1", (symbol,))
        row = cur.fetchone()
    if row is None:
        raise SystemExit(f"no ohlcv_data rows for {symbol}; pass a --price override")
    return float(row[0])


PAIR_NETTING_LOG = "logging_files/pair_netting.log"
TERMINAL_STATES = {"COMPLETE", "DONE_WITH_SHORTFALL"}


def attrib_states(children, since_offset=0):
    """Last ATTRIB line per child from pair_netting.log (order ids end in _<child>).
    ATTRIB lines are only written at attribution time, i.e. when the combo is terminal."""
    states = {}
    try:
        with open(PAIR_NETTING_LOG) as f:
            f.seek(since_offset)
            for line in f:
                m = re.search(r"ATTRIB (\S+_(\d+)) state=(\S+) \| (.*)", line)
                if m and int(m.group(2)) in children:
                    states[int(m.group(2))] = (m.group(3), m.group(1), m.group(4).strip())
    except FileNotFoundError:
        pass
    return states


def wait_until_filled(children, timeout_s, since_offset=0):
    """Poll pair_netting.log until every child's entry has a terminal ATTRIB line.
    Returns (ok, states_by_child)."""
    deadline = time.time() + timeout_s
    while True:
        states = attrib_states(set(children), since_offset)
        pending = [c for c in children if c not in states or states[c][0] not in TERMINAL_STATES]
        if not pending:
            return True, states
        if time.time() >= deadline:
            return False, states
        print(f"[injector-pair] waiting for entry attribution... pending children: {sorted(pending)}")
        time.sleep(10)


def build_frame(parents, signal, price1, price2, square_off):
    now = dt.datetime.utcnow().replace(second=0, microsecond=0)
    floors = [now - dt.timedelta(minutes=2), now - dt.timedelta(minutes=1), now]
    signals = [signal, signal, 0] if square_off else [0, 0, signal]

    rows = []
    for parent in parents:
        for floor_ts, sig in zip(floors, signals):
            rows.append({
                "signal_time": dt.datetime.utcnow(),
                "signal_floor_time": floor_ts,
                "parent_trading_model": parent,
                "signal_id": int(floor_ts.timestamp()),
                "signal": sig,
                "price": price1 / price2,
                "price_l1": price1,
                "price_l2": price2,
                "pft_take": None,
                "stop_loss": None,
                "second_entry_perc_away": None,
                "second_entry_sl": None,
                "strategy_type": StrategyType.BREAKOUT,
                "exec_type": 2,
                "trading_symbol1": SYMBOL1,
                "trading_symbol2": SYMBOL2,
                "is_pb_sl": 0,
                "second_entry_signal": 0,
                "init_order_tag": f"{floor_ts.strftime('%Y%m%d%H%M%S')}_{parent}_{sig}",
                "se_order_tag": None,
            })
    return pd.DataFrame(rows)


def send_frame(lane, df):
    ctx = zmq.Context()
    sock = ctx.socket(zmq.DEALER)
    identity = f"injector_{lane}_{dt.datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
    sock.setsockopt_string(zmq.IDENTITY, identity)
    sock.setsockopt(zmq.RCVTIMEO, 10_000)
    sock.setsockopt(zmq.SNDTIMEO, 5_000)
    sock.setsockopt(zmq.LINGER, 0)
    sock.connect(f"ipc://@trades_receiver_{lane}")
    sock.send(pickle.dumps(df, protocol=pickle.HIGHEST_PROTOCOL))
    try:
        ack = sock.recv()
    except zmq.Again:
        ack = None
    finally:
        sock.close()
        ctx.term()
    return ack


def new_db_rows(baseline_row_id):
    """Supplementary evidence: execution_logs_crypto rows written since baseline.
    (order_id here is the VENUE order id, so no per-child attribution.)"""
    with db_conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT row_id, timestamp, order_state, order_id, sent_quantity1, sent_quantity2, "
                    "executed_quantity1, executed_quantity2, avg_price1, avg_price2, side1 "
                    "FROM execution_logs_crypto WHERE row_id > %s ORDER BY row_id", (baseline_row_id,))
        return cur.fetchall()


def verify_execution(children, log_offset, timeout_s):
    """Poll pair_netting.log for a terminal ATTRIB line per child after log_offset."""
    deadline = time.time() + timeout_s
    while True:
        states = attrib_states(set(children), log_offset)
        done = {c: s for c, s in states.items() if s[0] in TERMINAL_STATES}
        if len(done) == len(children) or time.time() >= deadline:
            return states
        time.sleep(5)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lane", default="11")
    ap.add_argument("--parents", default="40000161,40000163,40000165,40000167,40000169",
                    help="comma-separated parent_trading_model ids")
    ap.add_argument("--signal", type=int, default=1, choices=[1, -1])
    ap.add_argument("--price1", type=float, default=None)
    ap.add_argument("--price2", type=float, default=None)
    ap.add_argument("--square-off", action="store_true")
    ap.add_argument("--no-wait-filled", action="store_true",
                    help="skip the entry-filled gate before a square-off send")
    ap.add_argument("--fill-timeout", type=int, default=300,
                    help="seconds to wait for entry fills before aborting a square-off")
    ap.add_argument("--verify-timeout", type=int, default=60)
    args = ap.parse_args()

    parents = [int(p) for p in args.parents.split(",")]
    children = [p - 39600000 for p in parents]  # 40000161 -> 400161
    price1 = args.price1 if args.price1 is not None else latest_close(SYMBOL1)
    price2 = args.price2 if args.price2 is not None else latest_close(SYMBOL2)

    if args.square_off and not args.no_wait_filled:
        print(f"[injector-pair] fill-gate: waiting up to {args.fill_timeout}s for terminal entry ATTRIB of {children}")
        ok, states = wait_until_filled(children, args.fill_timeout)
        for c in sorted(children):
            s = states.get(c)
            print(f"   child {c}: " + ("no ATTRIB line found" if s is None else
                  f"state={s[0]} order={s[1]} detail={s[2][:120]}"))
        if not ok:
            print("[injector-pair] ABORT: entries not confirmed terminal. Square-off frame NOT sent. "
                  "Investigate (pair_netting.log / venue) before flattening.")
            sys.exit(3)
        print("[injector-pair] fill-gate passed: all entries attributed terminal")

    with db_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT coalesce(max(row_id),0) FROM execution_logs_crypto")
        baseline = cur.fetchone()[0]
    try:
        log_offset = os.path.getsize(PAIR_NETTING_LOG)
    except OSError:
        log_offset = 0

    df = build_frame(parents, args.signal, price1, price2, args.square_off)
    mode = "SQUARE-OFF" if args.square_off else "ENTRY"
    print(f"[injector-pair] {mode} lane={args.lane} price1={price1} price2={price2} parents={parents}")
    print(df.to_string())

    ack = send_frame(args.lane, df)
    if ack is None:
        print("[injector-pair] FAIL: no ACK within 10s — receiver likely aborted pre-ACK "
              "(missing child_id_params merge row?) or lane not running")
        sys.exit(2)
    print(f"[injector-pair] ACK received: {ack!r} (expected {ACK_EXPECTED!r})")
    if ack != ACK_EXPECTED:
        sys.exit(2)

    states = verify_execution(children, log_offset, args.verify_timeout)
    for r in new_db_rows(baseline):
        print("    db:", {k: str(v) for k, v in r.items()})
    done = {c: s for c, s in states.items() if s[0] in TERMINAL_STATES}
    for c in sorted(children):
        s = states.get(c)
        print(f"    child {c}: " + ("no ATTRIB yet" if s is None else f"state={s[0]} order={s[1]} {s[2][:120]}"))
    if len(done) == len(children):
        print(f"[injector-pair] PASS: all {len(children)} children attributed terminal")
        sys.exit(0)
    print(f"[injector-pair] WARN: ACK ok but only {len(done)}/{len(children)} children terminal within "
          f"{args.verify_timeout}s. Check logging_files/trades_receiver_{args.lane}.log and pair_netting.log.")
    sys.exit(1)


if __name__ == "__main__":
    main()
