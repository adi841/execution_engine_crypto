from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, Optional
from enum import Enum
import asyncio
import time
from .schemas import OracleState, EventType, Exchange, Error
import traceback

class Oracle(ABC):
    """Generic oracle interface for unified market data access"""
    
    __slots__ = ('_state', '_callbacks', '_data', '_lock', '_exchange',
                 '_stale_timeout_ms', '_last_message_time', '_stale_check_task',
                 '_receive_timeout', '_running')
    
    def __init__(self, stale_timeout_ms: int = 500, receive_timeout: float = 10.0):
        self._state: OracleState = OracleState.DISCONNECTED
        self._callbacks: Dict[str, list[Callable]] = {}
        self._data: Dict[str, Any] = {}
        self._lock = asyncio.Lock()
        self._exchange: Optional[Exchange] = None
        self._stale_timeout_ms = stale_timeout_ms
        self._last_message_time: float = 0.0
        self._stale_check_task: Optional[asyncio.Task] = None
        self._receive_timeout = receive_timeout
        self._running = True
    
    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to oracle"""
        pass
    
    @abstractmethod
    async def disconnect(self) -> None:
        """Close connection to oracle"""
        pass
    
    @abstractmethod
    async def subscribe(self, *streams: str) -> None:
        """Subscribe to data streams"""
        pass
    
    @abstractmethod
    async def unsubscribe(self, *streams: str) -> None:
        """Unsubscribe from data streams"""
        pass

    @abstractmethod
    async def _reconnect(self) -> None:
        """Reconnect to oracle after connection loss"""
        pass

    def on(self, event: EventType, callback: Callable) -> None:
        """Register callback for event"""
        assert isinstance(event, EventType), "Event must be an instance of EventType"
        assert asyncio.iscoroutinefunction(callback), "Callback must be a coroutine function"
        if event not in self._callbacks:
            self._callbacks[event] = []
        self._callbacks[event].append(callback)
    
    def _emit(self, event: EventType, data: Any) -> None:
        """Emit event to registered callbacks"""
        if event in self._callbacks:
            for callback in self._callbacks[event]:
                try:
                    task = asyncio.create_task(callback(data))
                    def handle_task_result(t):
                        try:
                            t.result()
                        except Exception as e:
                            tb_str = traceback.format_exc()
                            error_obj = Error(error=str(e), exchange=self._exchange, traceback=tb_str)
                            self._emit(EventType.ERROR, error_obj)
                    task.add_done_callback(handle_task_result)
                except Exception as e:
                    tb_str = traceback.format_exc()
                    error_obj = Error(error=str(e), exchange=self._exchange, traceback=tb_str)
                    self._emit(EventType.ERROR, error_obj)
    
    async def _dispatch(self, event: EventType, data: Any) -> None:
        """Await registered callbacks inline (hot-path alternative to _emit).

        _emit schedules each callback via asyncio.create_task plus a per-call
        done-callback closure — measurable per-message overhead in the WS receive
        loop. For the receive path the callbacks are tiny (queue.put), so awaiting
        them directly is cheaper AND preserves message ordering. Errors are routed
        to the ERROR event just like _emit.
        """
        callbacks = self._callbacks.get(event)
        if not callbacks:
            return
        for callback in callbacks:
            try:
                await callback(data)
            except Exception as e:
                tb_str = traceback.format_exc()
                error_obj = Error(error=str(e), exchange=self._exchange, traceback=tb_str)
                self._emit(EventType.ERROR, error_obj)

    def get(self, key: str, default: Any = None) -> Any:
        """Get cached data by key"""
        return self._data.get(key, default)
    
    def set(self, key: str, value: Any) -> None:
        """Set cached data by key"""
        self._data[key] = value
    
    @property
    def state(self) -> OracleState:
        """Get current connection state"""
        return self._state
    
    @property
    def is_connected(self) -> bool:
        """Check if oracle is connected"""
        return self._state == OracleState.CONNECTED

    def _reset_stale_timer(self) -> None:
        """Reset the stale data timer - call on each message received"""
        self._last_message_time = time.time() + 15 # Adding 10 seconds since subscription to data might take some time

    def _start_stale_monitor(self) -> None:
        """Start the stale data monitoring task"""
        if self._stale_check_task is None or self._stale_check_task.done():
            self._stale_check_task = asyncio.create_task(self._stale_check_loop())

    def _stop_stale_monitor(self) -> None:
        """Stop the stale data monitoring task"""
        if self._stale_check_task and not self._stale_check_task.done():
            self._stale_check_task.cancel()
            self._stale_check_task = None

    async def _stale_check_loop(self) -> None:
        """Background loop checking for stale data"""
        check_interval = self._stale_timeout_ms / 1000 / 5  # Check 5x per timeout
        grace_period = 0.2  # 200ms grace after warning

        try:
            while self._state == OracleState.CONNECTED and self._running:
                await asyncio.sleep(check_interval)

                if self._last_message_time == 0.0:  # No messages yet
                    continue

                elapsed = time.time() - self._last_message_time
                if elapsed > (self._stale_timeout_ms / 1000):
                    self._emit(EventType.STALE_DATA, {"elapsed_ms": elapsed * 1000})
                    await asyncio.sleep(grace_period)

                    # Check again after grace period
                    if time.time() - self._last_message_time > (self._stale_timeout_ms / 1000):
                        await self._reconnect()
                        break
        except asyncio.CancelledError:
            pass
        except Exception as e:
            # Log but don't crash - reconnect will restart this task
            tb_str = traceback.format_exc()
            error_obj = Error(error=f"Stale check error: {e}", exchange=self._exchange, traceback=tb_str)
            self._emit(EventType.ERROR, error_obj)

