"""Shared in-process state for the oracle ingestion app.

Everything here (except `db_queue`, the one cross-thread boundary) is mutated only on
the asyncio loop thread, preserving the SHM single-writer invariant.
"""
import datetime as dt
import queue

import pytz

from data.binance_data.ws_utils import SizeLimitDict

UTC = pytz.utc

# Fixed integer scale applied to trade/book SIZES before they are written to SHM.
# The SHM size slot is int64 and `update_ltp` does `int(ltp_size)`, which would
# truncate fractional crypto quantities (0.001 BTC -> 0). No reader in the repo
# consumes size today (all use price * 10**price_exponent), so 1e8 is consequence-free
# now and future-proof. A consumer that ever reads size must divide by SIZE_SCALE.
SIZE_SCALE = 100_000_000  # 1e8

DICT_SIZE = 100_000  # per-symbol kline-cache bound (matches legacy dict_size)


def us_to_utc(ts_us: int) -> dt.datetime:
    """Microsecond epoch -> tz-aware UTC datetime."""
    return dt.datetime.fromtimestamp(ts_us / 1_000_000, tz=UTC)


class StageRow:
    """Latest trade + latest top-5 book for one symbol, awaiting the 50ms flush."""
    __slots__ = ("trade", "dirty_trade", "book", "dirty_book")

    def __init__(self):
        self.trade = None         # (price: float, qty: float, recv_ns: int)
        self.dirty_trade = False
        self.book = None          # (bids[:5], asks[:5], recv_ns)
        self.dirty_book = False


class SharedState:
    def __init__(self, internal_symbols):
        self.internal_symbols = list(dict.fromkeys(internal_symbols))
        # Pre-populate staging for every symbol so the flush never KeyErrors and can
        # publish trade-only or book-only symbols.
        self.SHM_STAGE = {s: StageRow() for s in self.internal_symbols}
        # internal_symbol -> SizeLimitDict[(start_naive, symbol) -> OHLCV_DATA]
        self.kline_cache = {}
        # internal_symbol -> 8-tuple (start,end,symbol,o,h,l,c,v) for ALL_OHLCV
        self.all_kline = {}
        # internal_symbol -> latest AGGTRADE_DATA for ALL_TRADE
        self.agg_data = {}
        # cross-thread: kline 8-tuples -> ohlcv_db_writer thread
        self.db_queue = queue.Queue()
        # set in app.main once the event loop is running
        self.gap_fill_q = None

    def kline_bucket(self, internal_symbol) -> SizeLimitDict:
        bucket = self.kline_cache.get(internal_symbol)
        if bucket is None:
            bucket = SizeLimitDict(size_limit=DICT_SIZE)
            self.kline_cache[internal_symbol] = bucket
        return bucket
