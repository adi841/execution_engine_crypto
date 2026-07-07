from enum import Enum
from typing import Any, NamedTuple

class SymbolType(Enum):
    SPOT = "spot"
    PERPETUAL = "perpetual"
    FUTURES = "futures"

class SymbolInfo(NamedTuple):
    symbol: str
    tick_size: float
    tick_precision: int
    qty_size: float
    qty_precision: int

class OracleState(Enum):
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"


class EventType(Enum):
    BOOK_TICKER = "bookTicker" # top of book
    AGGREGATE_TRADE = "aggTrade"
    TRADE = "trade"
    KLINE = "kline"
    ORDER_BOOK = "orderBook"
    L4_BOOK = "l4Book"
    FUNDING_RATE = "fundingRate" # Mark Price Stream(Binance), Ticker Stream(Bybit)
    ERROR = "error"
    MESSAGE = "message"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    STALE_DATA = "staleData" # No data received within timeout threshold
    RECONNECTING = "reconnecting"

class Exchange(Enum):
    BINANCE = "binance"
    BYBIT = "bybit"
    HYPERLIQUID = "hyperliquid"
    DATABENTO_CME = "databento_cme"

class TakerSide(Enum):
    BUY = "buy"
    SELL = "sell"

class BookTicker(NamedTuple):
    """BookTicker Info"""
    exchange_timestamp: int # Exchange Timestamp. (In microseconds)
    symbol: str
    bid0: float
    ask0: float
    bid_size: float
    ask_size: float
    exchange: Exchange
    recv_time_ns: int = None # Local time.time_ns() stamped the instant the WS frame was received (before parse/dispatch). Diagnostic.

    def __str__(self):
        return f"BookTicker(timestamp={self.exchange_timestamp}, symbol={self.symbol}, bid0={self.bid0}, ask0={self.ask0}, bid_size={self.bid_size}, ask_size={self.ask_size}, exchange={self.exchange})"
    
    def __eq__(self, other):
        assert isinstance(other, BookTicker), "other must be a BookTicker"
        return self.symbol == other.symbol and self.bid0 == other.bid0 and self.ask0 == other.ask0 and self.bid_size == other.bid_size and self.ask_size == other.ask_size and self.exchange == other.exchange

    def __ne__(self, other):
        return not self.__eq__(other)

class Trade(NamedTuple):
    """Trade Info. AggTrade or Trade"""
    exchange_timestamp: int # Exchange Event Timestamp. (In microseconds)
    trade_timestamp: int # Trade Timestamp. (In microseconds)
    symbol: str
    price: float
    quantity: float
    taker_side: TakerSide
    exchange: Exchange
    tid: int = None
    first_tid: int = None
    last_tid: int = None
    is_aggregrate: bool = None#is this a aggregrate trade or individual trade!
    matched_makers: list[tuple[int, float, float]] = None # List of (maker_oid, price, qty) for each maker that was matched
    recv_time_ns: int = None # Local time.time_ns() stamped the instant the WS frame was received (before parse/dispatch). Diagnostic.

    def __str__(self):
        return f"Trade(exchange_timestamp={self.exchange_timestamp}, trade_timestamp={self.trade_timestamp}, symbol={self.symbol}, price={self.price}, quantity={self.quantity}, taker_side={self.taker_side}, exchange={self.exchange})"

class OrderBook(NamedTuple):
    """Order Book Info"""
    exchange_timestamp: int # Exchange Event Timestamp. (In microseconds)
    symbol: str
    levels: int # Determine how many levels of the order book in bids and asks. If different, then the min of the two is used.
    bids: list[tuple[float, float]]
    asks: list[tuple[float, float]]
    exchange: Exchange
    recv_time_ns: int = None # Local time.time_ns() stamped the instant the WS frame was received (before parse/dispatch). Diagnostic.
    update_id: int = None # Exchange final update id ('u'). Precise per-push dedup key across redundant connections.

class Kline(NamedTuple):
    """Kline / candlestick bar — OHLCV + closed flag (mirrors legacy ws_utils.OHLCV_DATA)."""
    symbol: str
    start_time: int # Bar open time.  k['t'] (In microseconds)
    end_time: int # Bar close time. k['T'] (In microseconds)
    open: float
    high: float
    low: float
    close: float
    volume: float # Base-asset volume. k['v']
    is_closed: bool # k['x'] candle-closed flag
    exchange: Exchange
    recv_time_ns: int = None # Local time.time_ns() stamped the instant the WS frame was received (before parse/dispatch). Diagnostic.
    event_time: int = None # Event time ('E', us). Per-push dedup discriminator (klines refresh many times per bar).

class Message(NamedTuple):
    event_type: EventType
    data_obj: Any

class Error(NamedTuple):
    error: str
    exchange: Exchange
    traceback: str = None
    
    def __str__(self):
        return f"Error(error={self.error}, exchange={self.exchange}, traceback={self.traceback})"

class FundingRateInfo(NamedTuple):
    """Perpetual Ticker Info"""
    exchange_timestamp: int # Exchange Timestamp. (In microseconds)
    symbol: str
    exchange: Exchange
    funding_rate: float
    next_funding_time: int # Next funding time. (In microseconds)
    mark_price: float
    index_price: float

