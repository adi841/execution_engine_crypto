"""Oracle callbacks. These receive ALREADY-DEDUPED single-copy events from the
RedundantBinanceOracle (cross-connection dedup happens upstream), so they only stage
or cache -- no second dedup.

  * trade -> SHM LTP staging (price + size)
  * depth5 book -> SHM book staging (top-5)
  * kline_1m -> unified kline cache + ALL_OHLCV tuple + ohlcv_data DB queue
                (kline NO LONGER writes LTP)
"""
import time
import traceback

from data.binance_data.ws_utils import OHLCV_DATA, AGGTRADE_DATA
from data.binance_data.oracle_ingest.state import us_to_utc
from config import configObject

def make_handlers(state, exch2int):
    """Build (on_trade, on_book, on_kline) bound to `state` and the
    Binance-ticker -> internal-symbol map `exch2int`."""
    SHM_STAGE = state.SHM_STAGE
    LOG_INTERVAL = 5  # seconds between throttled logs per handler
    _last_log = {"trade": 0.0, "book": 0.0, "kline": 0.0}  # throttle state per handler

    def _should_log(kind):
        now = time.monotonic()
        if now - _last_log[kind] >= LOG_INTERVAL:
            _last_log[kind] = now
            return True
        return False

    async def on_trade(t):
        try:
            internal_symbol = exch2int.get(t.symbol.upper())
            if internal_symbol is None:
                configObject.masterlog.get_logger("oracle_trade", "error")(f"Symbol not found: {t.symbol}")
                return
            s = SHM_STAGE[internal_symbol]
            s.trade = (t.price, t.quantity, t.recv_time_ns)
            s.dirty_trade = True
            # latest-trade record for the ALL_TRADE serving endpoint
            state.agg_data[internal_symbol] = AGGTRADE_DATA(timestamp=t.trade_timestamp, symbol=internal_symbol, price=t.price, volume=t.quantity, agg_trade_id=t.tid)
            if _should_log("trade"):
                configObject.masterlog.get_logger("oracle_trade", "info")(f"agg_data: {state.agg_data}")
        
        except Exception:
            configObject.masterlog.get_logger("oracle_trade", 'error')(f"on_trade error: {traceback.format_exc()}")

    async def on_book(ob):
        try:
            internal_symbol = exch2int.get(ob.symbol.upper())
            if internal_symbol is None:
                configObject.masterlog.get_logger("oracle_book", "error")(f"Symbol not found: {ob.symbol}")
                return
            s = SHM_STAGE[internal_symbol]
            s.book = (ob.bids, ob.asks, ob.recv_time_ns)
            s.dirty_book = True

            ##
            if _should_log("book"):
                configObject.masterlog.get_logger("oracle_book", "info")(f"Book: {ob}")

        except Exception:
            configObject.masterlog.get_logger("oracle_book", 'error')(f"on_book error: {traceback.format_exc()}")

    async def on_kline(k):
        try:
            internal_symbol = exch2int.get(k.symbol.upper())
            if internal_symbol is None:
                configObject.masterlog.get_logger("oracle_kline", "error")(f"Symbol not found: {k.symbol}")
                return
            start_dt = us_to_utc(k.start_time)
            end_dt = us_to_utc(k.end_time)
            st_naive = start_dt.replace(tzinfo=None)
            key = (st_naive, internal_symbol)
            bucket = state.kline_bucket(internal_symbol)
            prev = bucket.get(key)
            # Latest-wins guard: drop stale/duplicate in-bar frames. Never regress a bar
            # already marked complete; for an open bar accept only non-decreasing volume.
            # The closing (is_closed) frame is always applied.
            if prev is not None and not k.is_closed:
                if prev.is_complete or k.volume < prev.volume:
                    return
            rec = OHLCV_DATA(start_time=start_dt, end_time=end_dt, symbol=internal_symbol,
                            open=k.open, high=k.high, low=k.low, close=k.close, volume=k.volume, is_complete=k.is_closed)

            bucket[key] = rec
            tup8 = (start_dt, end_dt, internal_symbol, k.open, k.high, k.low, k.close, k.volume)
            state.all_kline[internal_symbol] = tup8
            state.db_queue.put(tup8)

            ##
            if _should_log("kline"):
                configObject.masterlog.get_logger("oracle_kline", "info")(f"Kline: {k}")
        
        except Exception:
            configObject.masterlog.get_logger("oracle_kline", 'error')(f"on_kline error: {traceback.format_exc()}")

    return on_trade, on_book, on_kline
