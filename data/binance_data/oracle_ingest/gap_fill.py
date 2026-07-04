"""REST gap-fill: on an OHLCVRequest for a bar not in the cache, the ROUTER enqueues
the missing minute; this consumer back-fills via REST into the unified kline cache.

`dump_historical_data` already offloads its blocking REST+DB work via asyncio.to_thread
and upserts the DB itself, so back-filled bars are NOT re-enqueued to the DB writer
(avoids double-write).
"""
import asyncio
import queue as _queue
import traceback

import pytz

from config import configObject
from data.binance_data.hist_data import dump_historical_data
from data.binance_data.ws_utils import OHLCV_DATA

UTC = pytz.utc


def parse_kline_df_into_cache(state, df_dict):
    """REST DataFrame dict {symbol: df[start_time,end_time,symbol,o,h,l,c,v]} -> cache.
    Back-filled bars are always is_complete=True (mirrors legacy `_parse_kline_df`)."""
    if not df_dict:
        return
    for symbol, df in df_dict.items():
        if df is None or len(df) == 0:
            continue
        bucket = state.kline_bucket(symbol)
        for tup in df.itertuples():
            st_naive = tup.start_time.replace(tzinfo=None)
            start_time = tup.start_time.replace(tzinfo=UTC)
            end_time = tup.end_time.replace(tzinfo=UTC)
            bucket[(st_naive, symbol)] = OHLCV_DATA(start_time=start_time, end_time=end_time, symbol=symbol,
                                        open=tup.open, high=tup.high, low=tup.low, close=tup.close, volume=tup.volume, is_complete=True)
                                        
            state.all_kline[symbol] = (start_time, end_time, symbol, tup.open, tup.high, tup.low, tup.close, tup.volume)


async def gap_fill_consumer(state, base_symbols, shutdown_event, td_days=0.005):
    q = state.gap_fill_q
    base_symbols = list(base_symbols)
    while not shutdown_event.is_set():
        try:
            await asyncio.wait_for(q.get(), timeout=1.0)
        except asyncio.TimeoutError:
            continue
        except asyncio.CancelledError:
            raise
        # coalesce any burst of missing-bar requests into one REST sweep
        while not q.empty():
            try:
                q.get_nowait()
            except _queue.Empty:
                break
        try:
            df_dict = await dump_historical_data(None, None, base_symbols, "1m", init_sleep_time=0.0, td_days=td_days, max_concurrency=15, return_data=True)
            parse_kline_df_into_cache(state, df_dict)
        except asyncio.CancelledError:
            raise
        except Exception:
            configObject.masterlog.get_logger("oracle_ingest_gapfill", 'error')(f"gap-fill error: {traceback.format_exc()}")
