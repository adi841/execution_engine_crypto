import asyncio
import json
import ssl
import time
import traceback
from typing import Any, Dict, Optional, Set
from urllib.parse import urlsplit
import websockets
from websockets.client import WebSocketClientProtocol
from .base import Oracle
from .schemas import EventType, Exchange, BookTicker, Trade, OrderBook, OracleState, Message, Error, TakerSide, SymbolType, SymbolInfo, FundingRateInfo, Kline
from .constants import BINANCE_SPOT_WS_URL, BINANCE_PERP_WS_URL, BINANCE_PERP_WS_MARKET_URL
from .symbol_fetcher import ExchangeSymbolFetcher
from .utils import round_decimal


class _Channel:
    """One websocket path within a BinanceOracle.

    USD-M futures streams are split across two paths on the same host (raw `/ws` for
    trade/depth, `/market/ws` for kline/aggTrade/markPrice), so a perp oracle owns two
    channels; spot owns one. Each channel has its own socket, receive loop, stale
    monitor, subscription set, reconnect backoff and state, but all channels of an
    oracle share the same pinned IP/host and the same callback/cache/dispatch.
    """
    __slots__ = ('category', 'uri', 'ws', 'subscriptions', 'recv_task',
                 'stale_task', 'last_message_time', 'reconnect_delay', 'state',
                 'stale_timeout_ms')

    def __init__(self, category: str, uri: str, stale_timeout_ms: float):
        self.category = category
        self.uri = uri
        self.ws: Optional[WebSocketClientProtocol] = None
        self.subscriptions: Set[str] = set()
        self.recv_task: Optional[asyncio.Task] = None
        self.stale_task: Optional[asyncio.Task] = None
        self.last_message_time = 0.0
        self.reconnect_delay = 1
        self.state = OracleState.DISCONNECTED
        self.stale_timeout_ms = stale_timeout_ms


class BinanceOracle(Oracle):
    """High-performance Binance WebSocket oracle implementation"""
    
    __slots__ = ('_hostname', '_target_ip', '_ping_task', '_max_reconnect_delay',
                 '_symbol_type', '_symbol_info', '_channels')

    def __init__(self, symbol_type: SymbolType = None, stale_timeout_ms: int = 500, receive_timeout: float = 5.0,
                 target_ip: Optional[str] = None, symbol_info: Optional[Dict[str, SymbolInfo]] = None):
        super().__init__(stale_timeout_ms=stale_timeout_ms, receive_timeout=receive_timeout)
        self._exchange = Exchange.BINANCE
        self._ping_task: Optional[asyncio.Task] = None
        self._max_reconnect_delay = 60
        self._symbol_type = symbol_type
        # Pinned destination IP for multi-connection redundancy. The TCP layer dials
        # this IP while TLS SNI / cert validation still use the real hostname. A
        # transient drop re-pins the SAME IP (reconnect reuses this attr), keeping
        # per-connection first-arrival stats coherent. None => normal DNS resolution.
        self._target_ip = target_ip
        # Allow the exchangeInfo payload to be injected so N redundant instances do
        # not each hit the REST endpoint at startup (it is not read on the hot path).
        self._symbol_info: Dict[str, SymbolInfo] = {}
        if symbol_info is not None:
            self._symbol_info = symbol_info
        else:
            self._init_symbol_info()

        # Build the per-path channel(s). Spot is a single combined-stream channel
        # ({stream,data}-wrapped); perp splits raw (trade/depth) and market
        # (kline/aggTrade/markPrice) across two raw paths on the same host. The market
        # channel carries only lower-cadence streams (no trade/depth), so it gets a
        # higher stale floor than the 500ms tuned for the combined trade/depth cadence.
        if symbol_type == SymbolType.SPOT:
            self._channels: Dict[str, _Channel] = {
                'spot': _Channel('spot', f"{BINANCE_SPOT_WS_URL}/stream", stale_timeout_ms),
            }
        elif symbol_type == SymbolType.PERPETUAL:
            self._channels = {
                'raw': _Channel('raw', BINANCE_PERP_WS_URL, stale_timeout_ms),
                'market': _Channel('market', BINANCE_PERP_WS_MARKET_URL, max(stale_timeout_ms, 3000)),
            }
        else:
            raise ValueError(f"Invalid symbol type: {symbol_type}")
        # All channels of an oracle share one host (perp: fstream for both paths) ->
        # one hostname suffices for TLS SNI / cert validation under IP pinning.
        self._hostname = urlsplit(next(iter(self._channels.values())).uri).hostname

    def _init_symbol_info(self) -> None:
        if self._symbol_type == SymbolType.SPOT:
            symbols_info_payload = ExchangeSymbolFetcher().fetch_binance_spot_symbol_info()
        elif self._symbol_type == SymbolType.PERPETUAL:
            symbols_info_payload = ExchangeSymbolFetcher().fetch_binance_perp_symbol_info()
        else:
            raise ValueError(f"Invalid symbol type: {self._symbol_type}")

        ##
        tick_size, tick_precision = None, None
        qty_size, qty_precision = None, None
        for symbol_info in symbols_info_payload:
            symbol = symbol_info['symbol']
            for filter in symbol_info['filters']:
                if filter['filterType'].lower() == 'price_filter':
                    tick_size_str = filter['tickSize']
                    tick_precision = round_decimal(tick_size_str)
                    tick_size = round(float(tick_size_str), tick_precision)
                
                elif filter['filterType'].lower() == 'lot_size':
                    qty_size_str = filter["stepSize"]
                    qty_precision = round_decimal(qty_size_str)
                    qty_size = round(float(qty_size_str), qty_precision)
            
            if (not tick_size and not tick_precision) or (not qty_size and not qty_precision):
                raise ValueError(f"No price filter or lot size filter found for symbol: {symbol}. Tick size: {tick_size}, Tick precision: {tick_precision}, Qty size: {qty_size}, Qty precision: {qty_precision}")
            
            ##
            symbol_info = SymbolInfo(symbol=symbol, tick_size=tick_size, tick_precision=tick_precision, qty_size=qty_size, qty_precision=qty_precision)
            self._symbol_info[symbol] = symbol_info

    async def connect(self) -> None:
        """Open every channel (perp: raw + market; spot: one) and mark CONNECTED only
        once ALL are up. All-or-nothing at initial connect: if any channel fails we tear
        the rest down and re-raise, preserving the contract the redundant manager relies
        on (it cools the IP and retries the whole spawn). Runtime single-channel drops
        self-heal per channel without taking down the peer (see _reconnect_channel)."""
        if self._state == OracleState.CONNECTED:
            return

        self._state = OracleState.CONNECTING

        results = await asyncio.gather(
            *(self._connect_channel(ch) for ch in self._channels.values()),
            return_exceptions=True,
        )
        failure = next((r for r in results if isinstance(r, BaseException)), None)
        if failure is not None:
            for ch in self._channels.values():  # don't leak half-open sockets/tasks
                await self._teardown_channel(ch)
            self._state = OracleState.DISCONNECTED
            tb = "".join(traceback.format_exception(type(failure), failure, failure.__traceback__))
            self._emit(EventType.ERROR, Error(error=f"connect failed: {failure}",
                                              exchange=self._exchange, traceback=tb))
            raise failure

        self._recompute_state()
        self._emit(EventType.CONNECTED, None)

    async def _connect_channel(self, channel: _Channel) -> None:
        """Open ONE channel's socket + receive loop and (re)subscribe its streams.
        Does NOT emit CONNECTED -- connect()/_reconnect_channel own that emit, so the
        two-channel perp case emits CONNECTED exactly once."""
        connect_kwargs = dict(
            ping_interval=20,   # keep-alive ping every 20s
            ping_timeout=60,    # wait up to 60s for pong
            max_size=2**20,     # 1MB max message size
            compression=None,   # disable compression for lower latency
        )
        if self._target_ip:
            # Pin the TCP connection to a specific resolved IP, but keep TLS SNI and
            # cert validation against the real hostname (shared by both perp paths).
            connect_kwargs.update(
                host=self._target_ip,
                server_hostname=self._hostname,
                ssl=ssl.create_default_context(),
            )
        channel.ws = await websockets.connect(channel.uri, **connect_kwargs)
        channel.state = OracleState.CONNECTED
        channel.reconnect_delay = 1
        channel.recv_task = asyncio.create_task(self._receive_loop(channel))

        # Resubscribe ONLY this channel's streams (never replay kline params onto /ws
        # or trade/depth onto /market/ws). Stale monitor starts only once it has subs.
        if channel.subscriptions:
            self._reset_stale_timer_for(channel)
            self._start_stale_monitor_for(channel)
            await self._send_subscribe(channel, list(channel.subscriptions))

    async def _teardown_channel(self, channel: _Channel) -> None:
        """Cancel a channel's tasks and close its socket (no DISCONNECTED emit)."""
        self._stop_stale_monitor_for(channel)
        if channel.recv_task:
            channel.recv_task.cancel()
            try:
                await channel.recv_task
            except (asyncio.CancelledError, Exception):
                pass
            channel.recv_task = None
        if channel.ws:
            try:
                await channel.ws.close()
            except Exception:
                pass
            channel.ws = None
        channel.state = OracleState.DISCONNECTED

    async def disconnect(self) -> None:
        """Close ALL channels and emit DISCONNECTED once."""
        self._state = OracleState.DISCONNECTED
        for ch in self._channels.values():
            await self._teardown_channel(ch)
        self._emit(EventType.DISCONNECTED, None)

    def _recompute_state(self) -> None:
        """Fold per-channel states into the oracle state. CONNECTED only when ALL
        channels are connected, so is_connected gates correctly for the manager."""
        states = [ch.state for ch in self._channels.values()]
        if all(s == OracleState.CONNECTED for s in states):
            self._state = OracleState.CONNECTED
        elif any(s in (OracleState.CONNECTING, OracleState.RECONNECTING) for s in states):
            self._state = OracleState.RECONNECTING
        else:
            self._state = OracleState.DISCONNECTED

    async def stop(self) -> None:
        """Permanently stop this oracle: clear the _running flag (so the receive,
        stale-monitor and reconnect loops all exit) BEFORE disconnecting, then close.

        A bare disconnect() leaves _running == True, so a reconnect already queued
        (e.g. from a ConnectionClosed) could resurrect the connection. The redundant
        manager calls stop() (not disconnect()) when retiring/rotating a child so the
        child stays down.
        """
        self._running = False
        await self.disconnect()

    @staticmethod
    def _stream_category(stream: str) -> str:
        """Route a stream name to its endpoint-path category. 'market' streams live on
        /market/ws (kline/aggTrade/markPrice/indexPrice/ticker/...); everything else
        ('raw': trade, depth*, bookTicker) lives on /ws. Unknown suffixes default to
        'raw' -- whitelist new market-category streams here when Binance adds them."""
        s = stream.lower()
        if s.startswith('!'):
            head = s.split('@', 1)[0]              # '!ticker', '!markPrice@arr' -> '!markprice'
        else:
            _, _, rest = s.partition('@')          # 'btcusdt@depth5@0ms' -> 'depth5@0ms'
            head = (rest or s).split('@', 1)[0]     # -> 'depth5'  (or whole s if no '@')
        token = head[1:] if head.startswith('!') else head
        if (token.startswith('kline') or token.startswith('continuouskline')
                or token == 'aggtrade'
                or token.startswith('markprice') or token.startswith('indexprice')
                or token in ('ticker', 'miniticker', 'forceorder')):
            return 'market'
        return 'raw'

    def _channel_for(self, stream: str) -> _Channel:
        if self._symbol_type == SymbolType.SPOT:
            return self._channels['spot']
        return self._channels[self._stream_category(stream)]

    async def subscribe(self, *streams: str) -> None:
        """Subscribe to Binance streams, routed to the correct endpoint path.

        Examples:
            await oracle.subscribe('btcusdt@trade', 'btcusdt@kline_1m')
            await oracle.subscribe('btcusdt@depth5@0ms')
        """
        if not streams:
            return
        # Partition not-yet-subscribed streams per channel (names kept as-is: Binance
        # stream names are case-sensitive).
        new_by_channel: Dict[str, list] = {}
        for s in streams:
            ch = self._channel_for(s)
            if s in ch.subscriptions:
                continue
            ch.subscriptions.add(s)
            new_by_channel.setdefault(ch.category, []).append(s)

        for category, new_streams in new_by_channel.items():
            ch = self._channels[category]
            # Gate PER CHANNEL (not aggregate is_connected): a market sub must not be
            # skipped just because the raw channel is momentarily reconnecting.
            if ch.state == OracleState.CONNECTED and ch.ws:
                self._reset_stale_timer_for(ch)
                self._start_stale_monitor_for(ch)
                await self._send_subscribe(ch, new_streams)
            # If the channel is mid-reconnect/disconnected, the streams sit in
            # ch.subscriptions and _connect_channel resubscribes them on (re)connect.

    async def unsubscribe(self, *streams: str) -> None:
        """Unsubscribe from Binance streams (routed per channel)."""
        if not streams:
            return
        rm_by_channel: Dict[str, list] = {}
        for s in streams:
            ch = self._channel_for(s)
            if s not in ch.subscriptions:
                continue
            ch.subscriptions.discard(s)
            rm_by_channel.setdefault(ch.category, []).append(s)

        for category, rm_streams in rm_by_channel.items():
            ch = self._channels[category]
            if ch.state == OracleState.CONNECTED and ch.ws:
                await self._send_unsubscribe(ch, rm_streams)
            if not ch.subscriptions:  # idle socket must not be flagged stale
                self._stop_stale_monitor_for(ch)

    async def _send_subscribe(self, channel: _Channel, streams: list) -> None:
        """Send a SUBSCRIBE control message on a channel's socket."""
        if not channel.ws:
            return
        msg = {"method": "SUBSCRIBE", "params": streams, "id": int(time.time() * 1000)}
        await channel.ws.send(json.dumps(msg))

    async def _send_unsubscribe(self, channel: _Channel, streams: list) -> None:
        """Send an UNSUBSCRIBE control message on a channel's socket."""
        if not channel.ws:
            return
        msg = {"method": "UNSUBSCRIBE", "params": streams, "id": int(time.time() * 1000)}
        await channel.ws.send(json.dumps(msg))

    # ---- per-channel stale monitor (base single-channel monitor is unused here) ----
    def _reset_stale_timer_for(self, channel: _Channel) -> None:
        # +15s grace: subscription -> first data can lag right after (re)connect.
        channel.last_message_time = time.time() + 15

    def _start_stale_monitor_for(self, channel: _Channel) -> None:
        if not channel.subscriptions:
            return  # idle socket: nothing expected, don't flag stale
        if channel.stale_task is None or channel.stale_task.done():
            channel.stale_task = asyncio.create_task(self._stale_check_loop_for(channel))

    def _stop_stale_monitor_for(self, channel: _Channel) -> None:
        if channel.stale_task and not channel.stale_task.done():
            channel.stale_task.cancel()
        channel.stale_task = None

    async def _stale_check_loop_for(self, channel: _Channel) -> None:
        """Per-channel staleness watch: if a channel goes silent past ITS timeout,
        reconnect ONLY that channel (the peer keeps streaming)."""
        timeout_s = channel.stale_timeout_ms / 1000
        check_interval = timeout_s / 5
        grace_period = 0.2
        try:
            while channel.state == OracleState.CONNECTED and self._running:
                await asyncio.sleep(check_interval)
                if channel.last_message_time == 0.0:
                    continue
                elapsed = time.time() - channel.last_message_time
                if elapsed > timeout_s:
                    self._emit(EventType.STALE_DATA,
                               {"elapsed_ms": elapsed * 1000, "channel": channel.category})
                    await asyncio.sleep(grace_period)
                    if time.time() - channel.last_message_time > timeout_s:
                        await self._reconnect_channel(channel)
                        break
        except asyncio.CancelledError:
            pass
        except Exception as e:
            tb_str = traceback.format_exc()
            self._emit(EventType.ERROR, Error(error=f"Stale check error: {e}",
                                              exchange=self._exchange, traceback=tb_str))

    def ws_msg_to_event_spot(self, ws_msg: Dict[str, Any]) -> EventType:
        data = ws_msg['data']
        stream = ws_msg.get('stream', None)
        event_str = data.get('e', None)

        if event_str == "aggTrade":
            event = EventType.AGGREGATE_TRADE
            symbol = data["s"]
            data_obj = Trade(
                exchange_timestamp=data["E"]*1000, # converting to microseconds
                trade_timestamp=data["T"]*1000, # converting to microseconds
                symbol=symbol,
                price=float(data["p"]),
                quantity=float(data["q"]),
                taker_side=TakerSide.SELL if bool(data["m"]) else TakerSide.BUY,
                exchange=self._exchange,
                tid  = int(data['a']),
                first_tid = int(data['f']),
                last_tid = int(data['l']),
                is_aggregrate = True
            )
            return event, data_obj, symbol
        
        elif event_str == "trade":
            event = EventType.TRADE
            symbol = data["s"]
            data_obj = Trade(
                exchange_timestamp=data["E"]*1000, # converting to microseconds
                trade_timestamp=data["T"]*1000, # converting to microseconds
                symbol=symbol,
                price=float(data["p"]),
                quantity=float(data["q"]),
                taker_side=TakerSide.SELL if bool(data["m"]) else TakerSide.BUY,
                exchange=self._exchange,
                tid  = int(data['t']),
                first_tid = None,
                last_tid = None,
                is_aggregrate = False
            )

            return event, data_obj, symbol
        
        elif event_str == "kline":
            event = EventType.KLINE
            symbol = data["s"]
            k = data["k"]
            data_obj = Kline(
                symbol=symbol,
                start_time=k["t"] * 1000, # ms -> us
                end_time=k["T"] * 1000, # ms -> us
                open=float(k["o"]),
                high=float(k["h"]),
                low=float(k["l"]),
                close=float(k["c"]),
                volume=float(k["v"]),
                is_closed=bool(k["x"]),
                exchange=self._exchange,
                event_time=data["E"] * 1000,  # event time (us) - per-push dedup discriminator
            )
            return event, data_obj, symbol

        elif event_str is None and stream.endswith("@bookTicker"):
            event = EventType.BOOK_TICKER
            symbol = data["s"]
            data_obj = BookTicker(
                exchange_timestamp=None,
                symbol=symbol,
                bid0=float(data["b"]),
                ask0=float(data["a"]),
                bid_size=float(data["B"]),
                ask_size=float(data["A"]),
                exchange=self._exchange
            )
            return event, data_obj, symbol
        
        elif event_str is None and "@depth" in stream:
            event = EventType.ORDER_BOOK
            symbol = stream.split("@")[0]
            levels_str = stream.split("@depth")[1].split("@")[0]
            bids = [(float(price), float(qty)) for price, qty in data.get("bids", [])]
            asks = [(float(price), float(qty)) for price, qty in data.get("asks", [])]
            levels = int(levels_str) if levels_str else min(len(bids), len(asks))
            data_obj = OrderBook(
                exchange_timestamp=None,
                symbol=symbol,
                levels=levels,
                bids=bids,
                asks=asks,
                exchange=self._exchange
            )
            return event, data_obj, symbol
        
        else:
            raise ValueError(f"Unknown event: {event_str} and stream: {stream}")
        
    def ws_msg_to_event_perpetual(self, data: Dict[str, Any]) -> EventType:
        event_str = data["e"]
        if event_str == "depthUpdate":
            event = EventType.ORDER_BOOK
            symbol = data["s"]
            bids = [(float(price), float(qty)) for price, qty in data.get("b", [])]
            asks = [(float(price), float(qty)) for price, qty in data.get("a", [])]
            levels = min(len(bids), len(asks))
            exchange_timestamp = data["E"]*1000 # converting to microseconds
            data_obj = OrderBook(
                exchange_timestamp=exchange_timestamp,
                symbol=symbol,
                levels=levels,
                bids=bids,
                asks=asks,
                exchange=self._exchange,
                update_id=data.get("u"),  # final update id - precise per-push dedup key
            )
            return event, data_obj, symbol
        
        elif event_str == "aggTrade":
            event = EventType.AGGREGATE_TRADE
            symbol = data["s"]
            data_obj = Trade(
                exchange_timestamp=data["E"]*1000, # converting to microseconds
                trade_timestamp=data["T"]*1000, # converting to microseconds
                symbol=symbol,
                price=float(data["p"]),
                quantity=float(data["q"]),
                taker_side=TakerSide.SELL if bool(data["m"]) else TakerSide.BUY,
                exchange=self._exchange,
                tid  = int(data['a']),
                first_tid = int(data['f']),
                last_tid = int(data['l']),
                is_aggregrate = True
            )
            return event, data_obj, symbol
        
        elif event_str == "bookTicker":
            event = EventType.BOOK_TICKER
            symbol = data["s"]
            exchange_timestamp = data["E"]*1000 # converting to microseconds
            data_obj = BookTicker(
                exchange_timestamp=exchange_timestamp,
                symbol=symbol,
                bid0=float(data["b"]),
                ask0=float(data["a"]),
                bid_size=float(data["B"]),
                ask_size=float(data["A"]),
                exchange=self._exchange
            )

            return event, data_obj, symbol
        
        elif event_str == "markPrice" or event_str == "markPriceUpdate":
            event = EventType.FUNDING_RATE
            symbol = data["s"]
            data_obj = FundingRateInfo(
                exchange_timestamp=data["E"]*1000, # converting to microseconds
                symbol=symbol,
                exchange=self._exchange,
                funding_rate=float(data["r"]),
                next_funding_time=data["T"]*1000, # converting to microseconds
                mark_price=float(data["p"]),
                index_price=float(data["i"]),
            )

            return event, data_obj, symbol
        
        elif event_str == "trade":
            event = EventType.TRADE
            symbol = data["s"]
            data_obj = Trade(
                exchange_timestamp=data["E"]*1000, # converting to microseconds
                trade_timestamp=data["T"]*1000, # converting to microseconds
                symbol=symbol,
                price=float(data["p"]),
                quantity=float(data["q"]),
                taker_side=TakerSide.SELL if bool(data["m"]) else TakerSide.BUY,
                exchange=self._exchange,
                tid=int(data['t']),  # trade id - dedup key across redundant connections
                first_tid=None,
                last_tid=None,
                is_aggregrate=False,
            )

            return event, data_obj, symbol
        
        elif event_str == "kline":
            event = EventType.KLINE
            symbol = data["s"]
            k = data["k"]
            data_obj = Kline(
                symbol=symbol,
                start_time=k["t"] * 1000, # ms -> us
                end_time=k["T"] * 1000, # ms -> us
                open=float(k["o"]),
                high=float(k["h"]),
                low=float(k["l"]),
                close=float(k["c"]),
                volume=float(k["v"]),
                is_closed=bool(k["x"]),
                exchange=self._exchange,
                event_time=data["E"] * 1000,  # event time (us) - per-push dedup discriminator
            )
            return event, data_obj, symbol

        else:
            raise ValueError(f"Unknown event: {event_str}")
    
    async def _receive_loop(self, channel: _Channel) -> None:
        """Per-channel receive loop - optimized for low latency. Loops on the CHANNEL's
        state (not aggregate is_connected, which may be False while the peer channel
        reconnects). A silent socket is caught by this channel's stale monitor."""
        try:
            while channel.state == OracleState.CONNECTED and channel.ws and self._running:
                try:
                    # Plain recv() (no per-message asyncio.wait_for wrapper, which
                    # allocates a timer/future every frame).
                    msg = await channel.ws.recv()
                    # Stamp the local receive time the instant the frame arrives, BEFORE
                    # json parse / dispatch (clean network-side timestamp). Diagnostic.
                    recv_time_ns = time.time_ns()

                    if isinstance(msg, bytes):
                        continue  # should not receive raw bytes in normal operation

                    ws_data = json.loads(msg)

                    # Reset THIS channel's stale timer on any valid message.
                    self._reset_stale_timer_for(channel)

                    # Subscription responses (id present, no stream).
                    if 'id' in ws_data and 'stream' not in ws_data:
                        if 'error' in ws_data:
                            self._emit(EventType.ERROR, Error(error=f"subscribe error: {ws_data['error']}", exchange=self._exchange))
                        continue

                    # Stream data. Both perp channels deliver raw frames (top-level 'e').
                    data_obj = None
                    if self._symbol_type == SymbolType.SPOT:
                        if 'stream' in ws_data:
                            event_type, data_obj, symbol = self.ws_msg_to_event_spot(ws_data)
                    elif self._symbol_type == SymbolType.PERPETUAL:
                        if "e" in ws_data:
                            event_type, data_obj, symbol = self.ws_msg_to_event_perpetual(ws_data)

                    if data_obj is not None:
                        # Attach recv-time on payloads that carry the field.
                        if 'recv_time_ns' in data_obj._fields:
                            data_obj = data_obj._replace(recv_time_ns=recv_time_ns)

                        cache_key = (symbol, event_type)
                        self._data[cache_key] = data_obj

                        # Dispatch inline (await), no per-message create_task overhead.
                        await self._dispatch(event_type, data_obj)
                        if EventType.MESSAGE in self._callbacks:
                            await self._dispatch(EventType.MESSAGE, Message(event_type=event_type, data_obj=data_obj))

                except json.JSONDecodeError:
                    continue

                except websockets.exceptions.ConnectionClosed:
                    await self._reconnect_channel(channel)
                    return  # Exit loop, reconnect handles restart

        except asyncio.CancelledError:
            raise
        except Exception as e:
            tb_str = traceback.format_exc()
            self._emit(EventType.ERROR, Error(error=str(e), exchange=self._exchange, traceback=tb_str))
            await self._reconnect_channel(channel)

    async def _reconnect_channel(self, channel: _Channel) -> None:
        """Reconnect ONE channel with exponential backoff. Runs inline in the driving
        recv/stale task (never spawns orphan tasks); the peer channel keeps streaming."""
        if channel.state == OracleState.DISCONNECTED:
            return
        # Idempotency: the stale-monitor and the recv-loop (ConnectionClosed) can both
        # trigger a reconnect for the same drop; bail if one is already in progress.
        if channel.state == OracleState.RECONNECTING:
            return

        channel.state = OracleState.RECONNECTING
        self._recompute_state()
        self._stop_stale_monitor_for(channel)
        self._emit(EventType.RECONNECTING, {"delay": channel.reconnect_delay, "channel": channel.category})

        if channel.ws:
            try:
                await channel.ws.close()
            except Exception:
                pass
            channel.ws = None

        # RETRY LOOP - never spawn fire-and-forget tasks
        while channel.state == OracleState.RECONNECTING and self._running:
            await asyncio.sleep(channel.reconnect_delay)
            channel.reconnect_delay = min(channel.reconnect_delay * 2, self._max_reconnect_delay)
            try:
                was_connected = self._state == OracleState.CONNECTED
                await self._connect_channel(channel)
                self._recompute_state()
                # Emit CONNECTED once, when the LAST down channel restores the aggregate.
                if self._state == OracleState.CONNECTED and not was_connected:
                    self._emit(EventType.CONNECTED, None)
                return  # Success - exit retry loop
            except Exception as e:
                tb_str = traceback.format_exc()
                self._emit(EventType.ERROR, Error(error=str(e), exchange=self._exchange, traceback=tb_str))
                # Loop continues - no fire-and-forget task

    async def _reconnect(self) -> None:
        """ABC-satisfying fallback. Runtime reconnects use _reconnect_channel directly;
        this reconnects every non-connected channel (not on any hot path)."""
        for ch in self._channels.values():
            if ch.state != OracleState.CONNECTED:
                await self._reconnect_channel(ch)

    def get_orderbook(self, symbol: str, depth: int = 20) -> Optional[dict[str, Any]]:
        """Get latest orderbook snapshot for symbol"""
        cache_key = (symbol, EventType.ORDER_BOOK)
        return self._data.get(cache_key)
    
    def get_ticker(self, symbol: str) -> Optional[dict[str, Any]]:
        """Get latest ticker data for symbol"""
        cache_key = (symbol, EventType.TICKER)
        return self._data.get(cache_key)
    
    def get_trade(self, symbol: str) -> Optional[dict[str, Any]]:
        """Get latest trade data for symbol"""
        cache_key = (symbol, EventType.AGGREGATE_TRADE)
        return self._data.get(cache_key)
    
    def get_book_ticker(self, symbol: str) -> Optional[dict[str, Any]]:
        """Get latest best bid/ask for symbol"""
        cache_key = (symbol, EventType.BOOK_TICKER)
        # Book ticker doesn't have event type in the same way
        return self._data.get(cache_key)

    def get_kline(self, symbol: str) -> Optional[Kline]:
        """Get latest kline bar for symbol"""
        cache_key = (symbol, EventType.KLINE)
        return self._data.get(cache_key)

