"""Multi-IP redundant Binance oracle.

`RedundantBinanceOracle` owns N child `BinanceOracle` instances, each pinned to a
DISTINCT resolved IP of the same exchange hostname, all subscribed to the SAME
streams. Every update therefore arrives N times. The manager:

  * keeps only the FIRST copy of each update ("first-arrival wins"); duplicates from
    slower connections are dropped (first-arrival dedup);
  * counts, per connection, how many updates it delivered first (its "wins");
  * every `rotation_interval_s` retires the connection with the FEWEST wins (the
    slowest) and replaces it with a fresh connection on a different IP;
  * additionally force-replaces any connection that is down or silent
    (connected but delivering no data — e.g. a geo/throttle-blocked IP).

It is a drop-in for a single `BinanceOracle`: same `on()/connect()/subscribe()/
disconnect()` surface and `get_trade/get_orderbook/get_kline` accessors. Downstream
consumers register callbacks on the manager and receive each update exactly once.

First-arrival is compared using only LOCAL receive ordering across the N connections,
so it is immune to host<->exchange clock skew (unlike latency-to-exchange-timestamp).
All children run on ONE asyncio event loop, so the dedup/win critical section is
atomic (no await within it) and needs no lock.
"""
import asyncio
import socket
import time
import traceback
from collections import deque
from typing import Any, Dict, List, Optional, Set

from .base import Oracle
from .binance import BinanceOracle
from .schemas import EventType, Exchange, OracleState, Error, SymbolType

# Streams whose first-arrivals are SCORED for the rotation metric. Trades + depth are
# the latency-sensitive, comparable-cadence streams. Klines are low-cadence and refresh
# many times per bar, so their "first arrival" is noisy -> still deduped+forwarded, but
# not scored.
SCORED_TYPES = frozenset({EventType.TRADE, EventType.ORDER_BOOK})

# Event types the manager registers on each child and forwards downstream.
FORWARDED_TYPES = (EventType.TRADE, EventType.AGGREGATE_TRADE,
                   EventType.ORDER_BOOK, EventType.KLINE)


class DedupWindow:
    """Time-windowed, bounded first-arrival set for one event type.

    `first_arrival(key, now_ns)` returns True the first time a key is seen and False
    for any duplicate arriving within `window_ns` (a slower connection's copy). Memory
    self-bounds to ~rate*window; `hard_cap` is a burst backstop.
    """
    __slots__ = ("_seen", "_order", "_window_ns", "_cap")

    def __init__(self, window_ns: int = 5_000_000_000, hard_cap: int = 65_536):
        self._seen: Set = set()
        self._order: deque = deque()  # (ts_ns, key) in arrival order
        self._window_ns = window_ns
        self._cap = hard_cap

    def first_arrival(self, key, now_ns: int) -> bool:
        cutoff = now_ns - self._window_ns
        order, seen = self._order, self._seen
        while order and (order[0][0] < cutoff or len(order) > self._cap):
            _, old = order.popleft()
            seen.discard(old)
        if key in seen:
            return False
        order.append((now_ns, key))
        seen.add(key)
        return True


class ConnState:
    """Per-connection bookkeeping."""
    __slots__ = ("conn_id", "oracle", "ip", "created_ns", "win_count",
                 "dup_count", "last_msg_ns")

    def __init__(self, conn_id: int, oracle: BinanceOracle, ip: Optional[str], created_ns: int):
        self.conn_id = conn_id
        self.oracle = oracle
        self.ip = ip
        self.created_ns = created_ns
        self.win_count = 0
        self.dup_count = 0
        self.last_msg_ns = created_ns


class RedundantBinanceOracle(Oracle):
    """N IP-pinned BinanceOracle connections with first-arrival dedup + rotation."""

    def __init__(self, symbol_type: SymbolType = SymbolType.PERPETUAL,
                 num_connections: int = 4, rotation_interval_s: float = 900,
                 health_interval_s: float = 30, warmup_s: float = 120,
                 silent_timeout_s: float = 20, cooldown_s: float = 1800,
                 allow_duplicate_ips: bool = True,
                 symbol_info: Optional[Dict[str, Any]] = None,
                 stale_timeout_ms: int = 500):
        super().__init__(stale_timeout_ms=stale_timeout_ms)
        self._exchange = Exchange.BINANCE
        self._symbol_type = symbol_type
        self._n = max(1, int(num_connections))
        self._rotation_interval_s = rotation_interval_s
        self._health_interval_s = health_interval_s
        self._warmup_ns = int(warmup_s * 1e9)
        self._silent_ns = int(silent_timeout_s * 1e9)
        self._cooldown_s = cooldown_s
        self._allow_duplicate_ips = allow_duplicate_ips
        # `_symbol_info` is never read on the ingestion hot path, so default {} avoids N
        # redundant exchangeInfo REST calls (and a startup failure mode) entirely.
        self._symbol_info = symbol_info if symbol_info is not None else {}

        if symbol_type == SymbolType.PERPETUAL:
            self._hostname, self._port = "fstream.binance.com", 443
        elif symbol_type == SymbolType.SPOT:
            self._hostname, self._port = "stream.binance.com", 9443
        else:
            raise ValueError(f"Invalid symbol type: {symbol_type}")

        self._streams: List[str] = []
        self._conns: Dict[int, ConnState] = {}
        self._next_id = 0
        self._seen: Dict[EventType, DedupWindow] = {et: DedupWindow() for et in FORWARDED_TYPES}
        self._event_counts: Dict[EventType, int] = {}  # cumulative received-per-type (incl dups)
        self._ip_pool: List[str] = []
        self._last_good_ips: List[str] = []
        self._cooldown: Dict[str, float] = {}  # ip -> monotonic ts until quarantined
        self._supervisor_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ IP pool
    async def _resolve_ips(self) -> List[str]:
        try:
            loop = asyncio.get_running_loop()
            infos = await loop.getaddrinfo(self._hostname, self._port,
                                           family=socket.AF_INET, type=socket.SOCK_STREAM)
            ips: List[str] = []
            for entry in infos:
                ip = entry[4][0]
                if ip not in ips:
                    ips.append(ip)
            if ips:
                self._ip_pool = ips
                self._last_good_ips = ips
            return ips
        except Exception as e:
            self._emit(EventType.ERROR, Error(error=f"getaddrinfo failed: {e}",
                                              exchange=self._exchange, traceback=traceback.format_exc()))
            self._ip_pool = list(self._last_good_ips)
            return self._ip_pool

    def _used_ips(self) -> Set[str]:
        return {cs.ip for cs in self._conns.values() if cs.ip is not None}

    def _pick_free_ip(self, exclude: Optional[Set[str]] = None) -> Optional[str]:
        now = time.monotonic()
        exclude = exclude or set()
        used = self._used_ips() | exclude
        # Prefer a fresh, distinct, non-quarantined IP.
        for ip in self._ip_pool:
            if ip in used or self._cooldown.get(ip, 0) > now:
                continue
            return ip
        # No distinct IP left: reuse one (still avoiding `exclude` and cooldown) so we
        # keep N connection-level redundancies even without path diversity.
        if self._allow_duplicate_ips:
            for ip in self._ip_pool:
                if ip in exclude or self._cooldown.get(ip, 0) > now:
                    continue
                return ip
        return None

    def reset_ip_cooldowns(self) -> None:
        """Clear IP quarantines. Meant for a global-stall restart: when EVERY connection
        went silent the fault is almost always local/network-wide, not the IPs', and the
        30-min cooldowns accumulated during the outage would only hobble the reconnect."""
        self._cooldown.clear()

    # ------------------------------------------------------------------ children
    def _make_cb(self, conn_id: int, event_type: EventType):
        async def _cb(data_obj, _cid=conn_id, _et=event_type):
            await self._on_event(_cid, _et, data_obj)
        return _cb

    def _make_status_cb(self, conn_id: int, event_type: EventType):
        async def _cb(data, _cid=conn_id, _et=event_type):
            await self._on_status(_cid, _et, data)
        return _cb

    async def _on_status(self, conn_id: int, event_type: EventType, data: Any) -> None:
        """Forward a child connection event (ERROR / STALE_DATA / RECONNECTING) up to the
        manager's listeners, annotated with which connection/IP it came from."""
        cs = self._conns.get(conn_id)
        await self._dispatch(event_type, {"conn_id": conn_id,
                                          "ip": cs.ip if cs else None,
                                          "event": event_type, "data": data})

    async def _spawn_conn(self, ip: Optional[str]) -> ConnState:
        oracle = BinanceOracle(symbol_type=self._symbol_type, symbol_info=self._symbol_info,
                               target_ip=ip, stale_timeout_ms=self._stale_timeout_ms)
        conn_id = self._next_id
        self._next_id += 1
        cs = ConnState(conn_id, oracle, ip, time.monotonic_ns())
        for et in FORWARDED_TYPES:
            oracle.on(et, self._make_cb(conn_id, et))
        # Surface connection health upstream (these are NOT deduped/scored).
        for et in (EventType.ERROR, EventType.STALE_DATA, EventType.RECONNECTING):
            oracle.on(et, self._make_status_cb(conn_id, et))
        self._conns[conn_id] = cs
        await oracle.connect()
        if self._streams:
            await oracle.subscribe(*self._streams)
        return cs

    async def _teardown(self, cs: ConnState) -> None:
        self._conns.pop(cs.conn_id, None)
        try:
            await cs.oracle.stop()  # clears _running BEFORE disconnect -> no zombie reconnect
        except Exception:
            pass

    async def _await_warmup(self, cs: ConnState, timeout_s: float = 10.0) -> bool:
        """Wait until a freshly-spawned connection actually delivers data."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if cs.conn_id not in self._conns:  # torn down underneath us
                return False
            if cs.last_msg_ns > cs.created_ns:
                return True
            await asyncio.sleep(0.1)
        return False

    # ------------------------------------------------------------------ hot path
    async def _on_event(self, conn_id: int, event_type: EventType, data_obj: Any) -> None:
        cs = self._conns.get(conn_id)
        if cs is None:  # late frame from a torn-down connection
            return
        now_ns = getattr(data_obj, "recv_time_ns", None) or time.time_ns()
        cs.last_msg_ns = time.monotonic_ns()  # liveness heartbeat (silent-IP detection)
        # Count every received event per type (incl. duplicates) so a starved stream
        # (e.g. kline=0) is visible in the heartbeat.
        self._event_counts[event_type] = self._event_counts.get(event_type, 0) + 1

        key = self._dedup_key(event_type, data_obj)
        if not self._seen[event_type].first_arrival(key, now_ns):
            cs.dup_count += 1  # duplicate copy from a slower connection -> drop
            return

        # First arrival: this connection delivered this update first.
        if event_type in SCORED_TYPES:
            cs.win_count += 1
        self._data[(data_obj.symbol, event_type)] = data_obj
        await self._dispatch(event_type, data_obj)  # forward exactly once downstream

    @staticmethod
    def _dedup_key(event_type: EventType, o: Any):
        if event_type in (EventType.TRADE, EventType.AGGREGATE_TRADE):
            return (o.symbol, event_type, o.tid)
        if event_type == EventType.ORDER_BOOK:
            return (o.symbol, event_type, o.update_id if o.update_id is not None else o.exchange_timestamp)
        if event_type == EventType.KLINE:
            return (o.symbol, event_type, o.event_time, o.is_closed)
        return (o.symbol, event_type, getattr(o, "exchange_timestamp", None))

    # ------------------------------------------------------------------ public API
    async def connect(self) -> None:
        if self._state == OracleState.CONNECTED:
            return
        self._state = OracleState.CONNECTING
        self._running = True
        ips = await self._resolve_ips()

        # Assign a distinct IP per connection where possible.
        chosen: List[Optional[str]] = []
        fresh = [ip for ip in ips if self._cooldown.get(ip, 0) <= time.monotonic()]
        for i in range(self._n):
            if i < len(fresh):
                chosen.append(fresh[i])
            elif fresh and self._allow_duplicate_ips:
                chosen.append(fresh[i % len(fresh)])
            else:
                chosen.append(None)  # fall back to normal DNS resolution for this child

        # Spawn children concurrently but stagger slightly to avoid a thundering subscribe.
        async def _spawn_staggered(idx, ip):
            await asyncio.sleep(0.15 * idx)
            try:
                await self._spawn_conn(ip)
            except Exception as e:
                self._emit(EventType.ERROR, Error(error=f"spawn on {ip} failed: {e}",
                                                  exchange=self._exchange, traceback=traceback.format_exc()))
        await asyncio.gather(*[_spawn_staggered(i, ip) for i, ip in enumerate(chosen)])

        self._state = OracleState.CONNECTED if self._connected_count() else OracleState.DISCONNECTED
        if self._supervisor_task is None or self._supervisor_task.done():
            self._supervisor_task = asyncio.create_task(self._supervisor_loop())

    def _connected_count(self) -> int:
        return sum(1 for cs in self._conns.values() if cs.oracle.is_connected)

    async def subscribe(self, *streams: str) -> None:
        new = [s for s in streams if s not in self._streams]
        if not new:
            return
        self._streams.extend(new)
        await asyncio.gather(*[cs.oracle.subscribe(*new) for cs in list(self._conns.values())],
                             return_exceptions=True)

    async def unsubscribe(self, *streams: str) -> None:
        self._streams = [s for s in self._streams if s not in streams]
        await asyncio.gather(*[cs.oracle.unsubscribe(*streams) for cs in list(self._conns.values())],
                             return_exceptions=True)

    async def disconnect(self) -> None:
        self._running = False
        self._state = OracleState.DISCONNECTED
        if self._supervisor_task and not self._supervisor_task.done():
            self._supervisor_task.cancel()
            try:
                await self._supervisor_task
            except asyncio.CancelledError:
                pass
            self._supervisor_task = None
        await asyncio.gather(*[self._teardown(cs) for cs in list(self._conns.values())],
                             return_exceptions=True)
        self._conns.clear()

    async def _reconnect(self) -> None:
        # Per-connection reconnect is handled by each child (same pinned IP). IP-level
        # replacement is the supervisor's job; nothing to do at the manager level.
        return

    # ------------------------------------------------------------------ supervisor
    async def _supervisor_loop(self) -> None:
        last_rotation = time.monotonic()
        try:
            while self._running:
                await asyncio.sleep(self._health_interval_s)
                if not self._running:
                    break
                try:
                    await self._evict_unhealthy()
                    if time.monotonic() - last_rotation >= self._rotation_interval_s:
                        await self._rotate_slowest()
                        self._reset_wins()
                        last_rotation = time.monotonic()
                    # keep manager state in sync with the children
                    self._state = (OracleState.CONNECTED if self._connected_count()
                                   else OracleState.DISCONNECTED)
                except Exception as e:
                    self._emit(EventType.ERROR, Error(error=f"supervisor: {e}",
                                                      exchange=self._exchange, traceback=traceback.format_exc()))
        except asyncio.CancelledError:
            pass

    def _warmed(self, cs: ConnState, now_ns: int) -> bool:
        return (now_ns - cs.created_ns) > self._warmup_ns

    async def _replace(self, loser: ConnState, reason: str) -> bool:
        """Make-before-break: spin up a replacement on a fresh IP, confirm it delivers
        data, THEN retire the loser. Returns True if the swap happened."""
        new_ip = self._pick_free_ip(exclude={loser.ip} if loser.ip else set())
        if new_ip is None:
            return False
        try:
            new_cs = await self._spawn_conn(new_ip)
        except Exception:
            self._cooldown[new_ip] = time.monotonic() + self._cooldown_s
            return False
        if not await self._await_warmup(new_cs):
            await self._teardown(new_cs)
            self._cooldown[new_ip] = time.monotonic() + self._cooldown_s
            return False
        if loser.ip:
            self._cooldown[loser.ip] = time.monotonic() + self._cooldown_s
        await self._teardown(loser)
        self._emit(EventType.MESSAGE, Error(error=f"rotated conn {loser.conn_id} ({loser.ip}) -> {new_ip}: {reason}",
                                            exchange=self._exchange))
        return True

    async def _evict_unhealthy(self) -> None:
        now_ns = time.monotonic_ns()
        if len(self._conns) <= 1:
            return  # never drop the sole survivor
        for cs in list(self._conns.values()):
            if not self._warmed(cs, now_ns):
                continue
            silent = (now_ns - cs.last_msg_ns) > self._silent_ns
            down = not cs.oracle.is_connected
            if (silent or down) and len(self._conns) > 1:
                if await self._replace(cs, "down" if down else "silent"):
                    return  # at most one eviction per cycle

    async def _rotate_slowest(self) -> None:
        now_ns = time.monotonic_ns()
        eligible = [cs for cs in self._conns.values()
                    if cs.oracle.is_connected and self._warmed(cs, now_ns)]
        if len(self._conns) <= 1 or len(eligible) < 2:
            return  # need a survivor + at least one warmed-up peer
        loser = min(eligible, key=lambda c: c.win_count)
        await self._replace(loser, f"fewest wins ({loser.win_count})")

    def _reset_wins(self) -> None:
        for cs in self._conns.values():
            cs.win_count = 0
            cs.dup_count = 0

    # ------------------------------------------------------------------ accessors
    def get_trade(self, symbol: str):
        return self._data.get((symbol, EventType.TRADE))

    def get_aggtrade(self, symbol: str):
        return self._data.get((symbol, EventType.AGGREGATE_TRADE))

    def get_orderbook(self, symbol: str):
        return self._data.get((symbol, EventType.ORDER_BOOK))

    def get_kline(self, symbol: str):
        return self._data.get((symbol, EventType.KLINE))

    def connection_stats(self) -> List[dict]:
        """Snapshot for logging: per-connection ip / wins / dups / connected."""
        return [{"conn_id": cs.conn_id, "ip": cs.ip, "wins": cs.win_count,
                 "dups": cs.dup_count, "connected": cs.oracle.is_connected}
                for cs in sorted(self._conns.values(), key=lambda c: c.conn_id)]

    def event_counts(self) -> Dict[str, int]:
        """Cumulative received-event counts keyed by event-type value (e.g. {'trade': N,
        'orderBook': N, 'kline': N}). Diff successive snapshots for per-interval rates."""
        return {et.value: n for et, n in self._event_counts.items()}
