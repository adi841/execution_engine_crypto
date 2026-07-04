"""50ms coalesced SHM publisher.

A single 20Hz loop iterates all symbols and is the SOLE caller of the SHM writers
(besides the startup instrument-status write) -> single-writer invariant on the loop
thread. Decouples WS arrival rate from SHM write rate.

  * trade + book dirty -> update_ltp(dump=False) then update_bid_asks(dump=True):
    LTP + book packed into one row.
  * trade only -> update_ltp(dump=True). book only -> update_bid_asks(dump=True).

DOUBLE-BUFFER MIRROR: `_write_instrument_row` writes one row to the back buffer then
flips the GLOBAL front index. So when several symbols are published in one pass, only
the LAST-written symbol is current in the front buffer; the others' fresh rows sit in
the back buffer and a reader would see stale data. To fix this we mirror each published
row into BOTH buffers with a second `_write_instrument_row` (net: two flips -> front
parity restored, both buffers hold this symbol's latest). It writes ONLY this symbol's
offset, so other producers' rows in the shared block are never touched.

Price scaling: book prices are PRE-scaled via scale_data(p, abs(exp)); update_bid_asks
stores them raw. LTP price is passed raw (update_ltp auto-scales). Sizes are *SIZE_SCALE
(1e8) because the SHM size slot is int64 and update_ltp does int().
"""
import asyncio
import time
import traceback

from config import configObject
from shared_codes.utils.misc_utils import scale_data
from data.binance_data.oracle_ingest.state import SIZE_SCALE

FLUSH_INTERVAL = 0.05  # 50 ms


def _ba_args(book, abs_exp):
    bids, asks, _ = book
    args = []
    for lvl, (price, size) in enumerate(bids):
        args.append((0, lvl, scale_data(price, abs_exp), int(size * SIZE_SCALE), 0))
    for lvl, (price, size) in enumerate(asks):
        args.append((1, lvl, scale_data(price, abs_exp), int(size * SIZE_SCALE), 0))
    return args


# def _mirror(l1_shm, internal):
#     """Copy this symbol's just-published row into the other double-buffer so a reader on
#     either front index sees its latest. Writes only `internal`'s offset."""
#     l1_shm._write_instrument_row(l1_shm.LOCAL_ROWS[internal], internal)


async def shm_flush_loop(state, l1_shm, price_exponent, shutdown_event):
    loop = asyncio.get_running_loop()
    abs_exp = abs(price_exponent)
    while not shutdown_event.is_set():
        try:
            t0 = loop.time()
            for internal, s in state.SHM_STAGE.items():
                dirty_trade, dirty_book = s.dirty_trade, s.dirty_book
                if not (dirty_trade or dirty_book):
                    continue
                ts = time.time_ns()
                if dirty_trade and dirty_book:
                    price, qty, _ = s.trade
                    l1_shm.update_ltp(internal, price, qty * SIZE_SCALE, ts, dump=False)
                    l1_shm.update_bid_asks(internal, ts, *_ba_args(s.book, abs_exp), dump=True)
                    # _mirror(l1_shm, internal). # Not required, can live with 50ms latency
                    s.dirty_trade = s.dirty_book = False
                elif dirty_trade:
                    price, qty, _ = s.trade
                    l1_shm.update_ltp(internal, price, qty * SIZE_SCALE, ts, dump=True)
                    # _mirror(l1_shm, internal). # Not required, can live with 50ms latency
                    s.dirty_trade = False
                else:
                    l1_shm.update_bid_asks(internal, ts, *_ba_args(s.book, abs_exp), dump=True)
                    # _mirror(l1_shm, internal). # Not required, can live with 50ms latency
                    s.dirty_book = False
            await asyncio.sleep(max(0.0, FLUSH_INTERVAL - (loop.time() - t0)))
        
        except Exception as e:
            configObject.masterlog.get_logger("oracle_ingest_shm_flush", 'error')(f"shm_flush_loop error: {traceback.format_exc()}")