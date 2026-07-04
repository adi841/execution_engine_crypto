"""Async Binance ingestion app built on the redundant oracle.

`websocket_data.py` is the thin entrypoint; the pipeline lives here:
  * handlers.py   -- oracle callbacks: trade/book -> SHM staging, kline -> cache + DB
  * shm_flush.py  -- 50ms coalesced SHM publisher (trade -> LTP, depth5 -> book)
  * ohlcv_server.py -- zmq.asyncio ROUTER serving OHLCV (PING / ALL_OHLCV / OHLCVRequest)
  * db_writer.py  -- ohlcv_data TimescaleDB upsert thread
  * gap_fill.py   -- REST gap-fill into the kline cache
  * app.py        -- task graph + symbol gate (main())
"""
