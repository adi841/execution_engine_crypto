
BINANCE_SPOT_WS_URL = "wss://stream.binance.com:9443"
# USD-M futures market streams were split across two endpoint paths when Binance
# decommissioned the legacy /ws path for some categories (2026-04-23):
#   /ws         -> @trade, @depth* (raw/individual streams)
#   /market/ws  -> @kline_*, @aggTrade, @markPrice* (market-category streams)
# A single socket is bound to one path, so the perp oracle opens both and routes
# each subscription to the correct path (see BinanceOracle._stream_category).
BINANCE_PERP_WS_URL = "wss://fstream.binance.com/ws"            # raw: @trade, @depth*
BINANCE_PERP_WS_MARKET_URL = "wss://fstream.binance.com/market/ws"  # market: @kline, @aggTrade, @markPrice
