"""Binance USD-M Futures market-data collector (entrypoint).

Ingestion runs on the async, multi-IP-redundant oracle
(`data.oracle_crypto.RedundantBinanceOracle`); the pipeline (SHM publish, OHLCV ZMQ
server, ohlcv_data DB writer, REST gap-fill) lives in `data.binance_data.oracle_ingest`.
This module is just argparse + path bootstrap + `asyncio.run(app.main(args))`.

Streams per symbol (live):  <sym>@trade, <sym>@depth5@100ms, <sym>@kline_1m
  * @trade   -> SHM LTP (price + size)
  * @depth5  -> SHM top-5 book
  * @kline_1m-> ohlcv_data DB + OHLCV ZMQ server (kline no longer writes LTP)

Run:  python data/binance_data/websocket_data.py --mode live [--num_connections 4]
"""
import argparse
import asyncio
import os
import sys
import warnings

warnings.filterwarnings("ignore")

# Repo root = three levels up (<root>/data/binance_data/websocket_data.py) so that
# `from config import ...` and `from data... import ...` resolve when run as a script.
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", type=str, choices=["live", "record"], required=True)
    parser.add_argument("--init_sleep_time", type=float, default=61.0, help="Seconds to wait before the initial historical load")
    parser.add_argument("--td_days", type=float, default=0.1, help="Number of days of historical data to (back)fill")
    parser.add_argument("--run_init_data", type=int, default=0, choices=[0, 1], help="Run an initial historical OHLCV load on startup")
    parser.add_argument("--stall_timeout", type=float, default=10.0, help="Global watchdog: seconds of total data silence before a full reconnect of all sockets")
    parser.add_argument("--max_failed_restarts", type=int, default=4, help="Exit (for supervisor restart) after this many consecutive full reconnects without data resuming")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    if args.mode == "live":
        from base_checks import BASE_CHECKS
        BASE_CHECKS('binance_ws')

    from data.binance_data.oracle_ingest.app import main
    asyncio.run(main(args))
