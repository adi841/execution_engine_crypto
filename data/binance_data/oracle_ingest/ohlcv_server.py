"""zmq.asyncio ROUTER server preserving the legacy OHLCV serving contract.

Handles (against the single UNIFIED kline cache, replacing the legacy dual-WS reconcile):
  * b'PING'      -> b'PONG_<ASSET>'             (parametrized; legacy hardcoded PONG_SOM)
  * b'ALL_OHLCV' -> pickled {symbol: 8-tuple}   (8-tuple satisfies OHLCV(*tup) consumer)
  * b'ALL_TRADE' -> pickled {symbol: AGGTRADE_DATA}
  * else OHLCVRequest -> OHLCVResponse
"""
import asyncio
import datetime as dt
import pickle
import traceback

import numpy as np
import pandas as pd
import zmq
import zmq.asyncio

from config import configObject
from shared_codes.utils.config_utils import get_global_settings
from shared_codes.utils.zmq_utils import set_router_socketopt, async_event_monitoring
from shared_codes.utils.dataclass_utils import OHLCVResponse

def _nan_response(coin, start_time, end_time, reconnect_socket):
    return OHLCVResponse(coin=coin, start_time=start_time, end_time=end_time,
                         open=np.nan, high=np.nan, low=np.nan, close=np.nan, volume=0,
                         is_complete=False, reconnect_socket=reconnect_socket)


def handle_request(state, message, asset_class):
    """Build the pickled reply for one request frame (pure; reads cache only)."""
    try:
        if message == b'PING':
            return b"PONG_" + asset_class.upper().encode()
        if message == b'ALL_OHLCV':
            return pickle.dumps(state.all_kline)
        if message == b'ALL_TRADE':
            return pickle.dumps(state.agg_data)

        req = pickle.loads(message)
        symbol, dt_, force = req.coin, req.time, req.force_complete
        if isinstance(dt_, pd.Timestamp):
            dt_ = dt_.to_pydatetime()
        if dt_.tzinfo is not None:
            dt_ = dt_.replace(tzinfo=None)

        now_time = dt.datetime.utcnow()
        if (now_time - req.sent_time).total_seconds() > configObject.max_data_missing:
            return pickle.dumps(_nan_response(symbol, dt_, dt_, reconnect_socket=True))

        bucket = state.kline_cache.get(symbol)
        rec = bucket.get((dt_, symbol)) if bucket is not None else None

        if rec is not None and (rec.is_complete or force):
            reply = OHLCVResponse(coin=symbol, start_time=rec.start_time, end_time=rec.end_time,
                                open=rec.open, high=rec.high, low=rec.low, close=rec.close,
                                volume=rec.volume, is_complete=rec.is_complete, reconnect_socket=False)
        elif rec is not None:
            reply = None  # present but incomplete and not forced -> withhold (legacy behavior)
        else:
            start_time = dt_.replace(tzinfo=dt.timezone.utc)
            end_time = (dt_ + dt.timedelta(seconds=60) - dt.timedelta(microseconds=1000)).replace(tzinfo=dt.timezone.utc)
            reply = _nan_response(symbol, start_time, end_time, reconnect_socket=False)
            try:
                state.gap_fill_q.put_nowait(dt_)  # trigger REST back-fill
            except Exception:
                pass

        return pickle.dumps(reply)
    
    except Exception:
        configObject.masterlog.get_logger("oracle_ingest_server", 'error')(f"handle_request error: {traceback.format_exc()}")


async def ohlcv_router_server(state, shutdown_event, asset_class):
    ctx = zmq.asyncio.Context()
    srv = set_router_socketopt(ctx.socket(zmq.ROUTER))
    srv.bind(get_global_settings()["data_server_config"]["data_router"])
    mon = srv.get_monitor_socket()
    poller = zmq.asyncio.Poller()
    poller.register(srv, zmq.POLLIN)
    poller.register(mon, zmq.POLLIN)
    try:
        while not shutdown_event.is_set():
            socks = dict(await poller.poll(timeout=1000))
            if mon in socks:
                await async_event_monitoring(mon, configObject)
            if srv in socks:
                ident, message = await srv.recv_multipart()
                try:
                    reply = handle_request(state, message, asset_class)
                except Exception:
                    configObject.masterlog.get_logger("oracle_ingest_server", 'error')(f"handle_request error: {traceback.format_exc()}")
                    reply = pickle.dumps(None)
                try:
                    # ROUTER_MANDATORY=1: send to an unknown/disconnected identity raises.
                    await srv.send_multipart([ident, reply])
                except zmq.ZMQError:
                    pass
                except:
                    configObject.masterlog.get_logger("oracle_ingest_server", 'error')(f"handle_request error: {traceback.format_exc()}")
                    
    except asyncio.CancelledError:
        raise
    except Exception:
        configObject.masterlog.get_logger("oracle_ingest_server", 'error')(f"oracle_ingest_server error: {traceback.format_exc()}")
    finally:
        srv.close(0)
        mon.close(0)
        ctx.term()
