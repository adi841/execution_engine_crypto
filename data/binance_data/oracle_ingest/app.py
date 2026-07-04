"""Oracle ingestion app: the asyncio task graph.

One event loop runs N IP-pinned Binance connections (RedundantBinanceOracle), the
50ms SHM flush, the zmq.asyncio OHLCV ROUTER server, the REST gap-fill, and (on a
dedicated thread) the ohlcv_data DB writer. The loop thread is the only writer to SHM
and the kline cache.
"""
import asyncio
import signal
import threading
import time

import hjson

from config import configObject, get_s3_config
from data.oracle_crypto import RedundantBinanceOracle
from data.oracle_crypto.schemas import EventType, SymbolType
from data.binance_data.ws_utils import DbnShmDataHandler, DbnInstStatusHandler
from data.binance_data.hist_data import dump_historical_data
from shared_codes.utils.shm_utils import get_shm_symbol_df

from data.binance_data.oracle_ingest.state import SharedState
from data.binance_data.oracle_ingest.handlers import make_handlers
from data.binance_data.oracle_ingest.shm_flush import shm_flush_loop
from data.binance_data.oracle_ingest.ohlcv_server import ohlcv_router_server
from data.binance_data.oracle_ingest.db_writer import ohlcv_db_writer
from data.binance_data.oracle_ingest.gap_fill import gap_fill_consumer, parse_kline_df_into_cache


def load_symbol_mapping():
    """{'BTCUSDT': 'BTC-USDT.PERP', ...} read directly from the binance_config hjson
    (bypassing get_sub_unsub_symbols' param_check, which rejects @depth streams)."""
    hjson_data, _ = get_s3_config("binance_config", None)
    binance_dict = hjson.loads(hjson_data)
    return dict(binance_dict["symbol_mapping"])


def validate_symbols(symbol_mapping):
    """Fail-fast gate: every internal symbol must exist in the SHM symbol CSV, else the
    SHM writers would KeyError. Returns the Binance-ticker(upper) -> internal map."""
    csv_symbols = set(get_shm_symbol_df()["Symbol"].values)
    exch2int, missing = {}, []
    for raw, internal in symbol_mapping.items():
        exch2int[raw.upper()] = internal
        if internal not in csv_symbols:
            missing.append((raw, internal))
    if missing:
        raise ValueError(
            f"Symbols missing from SHM symbol CSV (shm_tradefi_symbols_indx): {missing}")
    return exch2int


def build_streams(symbol_mapping, mode):
    """Per-symbol streams. live: trade + depth5@100ms + kline_1m. record: trade only."""
    streams = []
    for raw in symbol_mapping:
        t = raw.lower()
        if mode == "record":
            streams.append(f"{t}@kline_1m")
        else:
            streams += [f"{t}@trade", f"{t}@depth5@0ms", f"{t}@kline_1m"]
    return streams


def build_shm_writers():
    create, force_create, track = 0, 0, 0  # attach to existing blocks (created by shm_main)
    l1_shm = DbnShmDataHandler(
        name=configObject.shm_l2_trade_parameters["name"],
        num_instruments=configObject.shm_l2_trade_parameters["num_instruments"],
        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=create, force_create=force_create, config_object=configObject,
        logger_name="oracle_shm_ba_writer", track=track, price_exponent=configObject.shm_l2_trade_price_exponent)

    inst_status_shm = DbnInstStatusHandler(
        name=configObject.shm_inst_status_parameters["name"],
        num_instruments=configObject.shm_inst_status_parameters["num_instruments"],
        create=create, force_create=force_create, config_object=configObject, logger_name="oracle_shm_inst_status_writer", track=track)
        
    return l1_shm, inst_status_shm


def write_init_inst_status(inst_status_shm, internal_symbols):
    # SHM redundancy: write the initial status a few times to ensure it propagates.
    for _ in range(5):
        nano_ts = int(time.time_ns())
        for s in internal_symbols:
            inst_status_shm.dbn_status_writer(s, nano_ts, 1)


async def _initial_load(state, internal_symbols, args):
    await asyncio.sleep(args.init_sleep_time)
    try:
        df = await dump_historical_data(None, None, internal_symbols, "1m",
                                        init_sleep_time=0.0, td_days=args.td_days,
                                        max_concurrency=15, return_data=True)
        parse_kline_df_into_cache(state, df)
        configObject.masterlog.get_logger("oracle_ingest", "info")(f"initial historical load complete ({len(internal_symbols)} symbols)")
    except asyncio.CancelledError:
        raise
    except Exception:
        import traceback
        configObject.masterlog.get_logger("oracle_ingest", "critical")(f"initial load failed: {traceback.format_exc()}")


async def on_ws_error(evt):
    # evt = {conn_id, ip, event, data} forwarded by RedundantBinanceOracle
    configObject.masterlog.get_logger("oracle_ws_error", "error")(f"ws ERROR conn={evt.get('conn_id')} ip={evt.get('ip')}: {evt.get('data')}")


async def on_ws_status(evt):
    configObject.masterlog.get_logger("oracle_ws_status", "error")(f"ws {getattr(evt.get('event'), 'name', evt.get('event'))} "
              f"conn={evt.get('conn_id')} ip={evt.get('ip')}: {evt.get('data')}")


async def heartbeat_loop(manager, shutdown_event, interval=30.0):
    """Periodically log per-stream event deltas + per-connection stats, so a starved
    stream (e.g. kline=0) or a dead connection is immediately visible."""
    prev = {}
    while not shutdown_event.is_set():
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        if shutdown_event.is_set():
            break
        counts = manager.event_counts()
        delta = {k: counts.get(k, 0) - prev.get(k, 0) for k in (set(counts) | set(prev))}
        prev = counts
        configObject.masterlog.get_logger("oracle_ingest", "info")(f"heartbeat events/{int(interval)}s: {delta} | conns: {manager.connection_stats()}")


async def stall_watchdog_loop(manager, shutdown_event, fatal, stall_timeout=10.0,
                              max_failed_restarts=4, poll_interval=1.0,
                              warmup_grace=15.0, backoff_cap=40.0):
    """Last-resort hammer for a TOTAL stall (every connection silent at once): if no
    event arrives from any connection for > stall_timeout, disconnect ALL sockets,
    clear IP cooldowns and reconnect. Complements (does not replace) the per-channel
    500ms/3s stale monitors and the per-connection 20s silent eviction, which own all
    partial-failure recovery; 10s < 20s so a total stall is handled here first.

    If data never resumes after max_failed_restarts consecutive reconnects, sets
    fatal["exit"] and trips shutdown_event so main() exits non-zero for the external
    supervisor to restart the whole process."""
    def log(level, msg):
        configObject.masterlog.get_logger("oracle_watchdog", level)(msg)

    def total():
        return sum(manager.event_counts().values())

    last_total = total()
    last_change_t = time.monotonic() + warmup_grace  # boot grace: subscribe -> first data can lag
    failed_restarts = 0
    backoff = stall_timeout

    while not shutdown_event.is_set():
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=poll_interval)
        except asyncio.TimeoutError:
            pass
        if shutdown_event.is_set():
            break

        t = total()
        if t != last_total:  # data is flowing -> healthy; re-arm everything
            last_total, last_change_t = t, time.monotonic()
            if failed_restarts:
                log("error", f"data resumed after {failed_restarts} full reconnect(s)")
            failed_restarts, backoff = 0, stall_timeout
            continue
        if time.monotonic() - last_change_t <= backoff:
            continue

        # --- total stall confirmed: no event from ANY connection past the threshold ---
        if failed_restarts >= max_failed_restarts:
            log("critical", f"no data after {failed_restarts} consecutive full reconnects -> "
                            f"exiting for supervisor restart")
            fatal["exit"] = True
            shutdown_event.set()
            return
        failed_restarts += 1
        log("critical", f"no data on any connection for >{backoff:.0f}s "
                        f"-> full reconnect {failed_restarts}/{max_failed_restarts}")
        try:
            await manager.disconnect()
            manager.reset_ip_cooldowns()
            await manager.connect()  # re-resolves DNS, respawns children, auto-resubscribes
            log("error", "full reconnect done; watching for data")
        except Exception:
            import traceback
            log("critical", f"full reconnect failed: {traceback.format_exc()}")
        last_total = total()
        last_change_t = time.monotonic() + warmup_grace
        backoff = min(backoff * 2, backoff_cap)


async def main(args):
    symbol_mapping = load_symbol_mapping()
    exch2int = validate_symbols(symbol_mapping)
    internal_symbols = list(dict.fromkeys(symbol_mapping.values()))
    streams = build_streams(symbol_mapping, args.mode)

    state = SharedState(internal_symbols)
    state.gap_fill_q = asyncio.Queue()

    l1_shm, inst_status_shm = build_shm_writers()
    write_init_inst_status(inst_status_shm, internal_symbols)

    stop_event = threading.Event()
    db_thread = None
    if args.mode == "live":
        db_thread = threading.Thread(target=ohlcv_db_writer, args=(state.db_queue, stop_event), daemon=True)
        db_thread.start()

    manager = RedundantBinanceOracle(symbol_type=SymbolType.PERPETUAL, num_connections=configObject.num_binance_websockets)
    on_trade, on_book, on_kline = make_handlers(state, exch2int)
    manager.on(EventType.TRADE, on_trade)
    manager.on(EventType.ORDER_BOOK, on_book)
    manager.on(EventType.KLINE, on_kline)
    manager.on(EventType.ERROR, on_ws_error)
    manager.on(EventType.STALE_DATA, on_ws_status)
    manager.on(EventType.RECONNECTING, on_ws_status)

    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGQUIT):
        try:
            loop.add_signal_handler(sig, shutdown_event.set)
        except (NotImplementedError, RuntimeError):
            pass

    await manager.connect()
    await manager.subscribe(*streams)

    fatal = {"exit": False}
    tasks = [asyncio.create_task(shm_flush_loop(state, l1_shm, configObject.shm_l2_trade_price_exponent, shutdown_event)),
             asyncio.create_task(heartbeat_loop(manager, shutdown_event)),
             asyncio.create_task(stall_watchdog_loop(manager, shutdown_event, fatal,
                                                     stall_timeout=args.stall_timeout,
                                                     max_failed_restarts=args.max_failed_restarts))]
    if args.mode == "live":
        tasks.append(asyncio.create_task(ohlcv_router_server(state, shutdown_event, configObject.asset_class)))
        tasks.append(asyncio.create_task(gap_fill_consumer(state, internal_symbols, shutdown_event)))
        if args.run_init_data:
            tasks.append(asyncio.create_task(_initial_load(state, internal_symbols, args)))

    configObject.masterlog.get_logger("oracle_ingest", "info")(f"oracle_ingest started: mode={args.mode} conns={configObject.num_binance_websockets} "
        f"symbols={len(internal_symbols)} streams={len(streams)}")

    try:
        await shutdown_event.wait()
    finally:
        configObject.masterlog.get_logger("oracle_ingest", "info")("oracle_ingest shutting down")
        await manager.disconnect()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        stop_event.set()
        state.db_queue.put(None)
        if db_thread is not None:
            db_thread.join(timeout=5)

    if fatal["exit"]:
        # Watchdog gave up (no data after max consecutive full reconnects): exit non-zero
        # so the external supervisor restarts the whole process from a clean slate.
        raise SystemExit(1)
