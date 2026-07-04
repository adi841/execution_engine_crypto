"""ohlcv_data TimescaleDB upsert writer (dedicated thread).

Drains kline 8-tuples (start_time, end_time, symbol, open, high, low, close, volume)
from a thread-safe queue, dedupes by (start_time, symbol) per batch, and upserts. Owns
its own connection pool + reconnect-on-error. Never touches SHM. Lifted from the legacy
`dump_ohlcv_data`.
"""
import queue
import traceback

import psycopg2
from psycopg2 import pool  # noqa: F401  (registers psycopg2.pool)
from psycopg2.extras import execute_values

from config import configObject
from shared_codes.utils.config_utils import get_db_params

DB_PARAMS = get_db_params()

UPSERT_SQL = """
        INSERT INTO ohlcv_data(start_time, end_time, symbol, open, high, low, close, volume)
        VALUES %s
        ON CONFLICT (start_time, symbol)
        DO UPDATE SET
            end_time = EXCLUDED.end_time,
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume;
    """


def get_db_pool():
    """Connection pool for the OHLCV writer (single-thread use)."""
    return psycopg2.pool.SimpleConnectionPool(
        4, 6,
        host=DB_PARAMS.host,
        database=DB_PARAMS.database,
        user="live_data_writer",
        password=DB_PARAMS.password,
        port=DB_PARAMS.port,
    )


def ohlcv_db_writer(db_queue, stop_event, logger_name="oracle_ingest_db"):
    db_pool = get_db_pool()
    count = 0
    while not stop_event.is_set():
        try:
            try:
                first = db_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            if first is None:  # shutdown sentinel
                break

            batch = {(first[0], first[2]): first}  # (start_time, symbol) -> 8-tuple
            while not db_queue.empty():
                try:
                    item = db_queue.get_nowait()
                except queue.Empty:
                    break
                if item is None:
                    stop_event.set()
                    break
                batch[(item[0], item[2])] = item

            conn = db_pool.getconn()
            put_conn = True
            try:
                with conn.cursor() as cur:
                    execute_values(cur, UPSERT_SQL, list(batch.values()))
                conn.commit()
                count += 1
                if count % 300 == 0:
                    configObject.masterlog.get_logger("oracle_ingest_db", "info")(f"oracle_ingest dump {len(batch)} queue {db_queue.qsize()}")
            except psycopg2.OperationalError:
                db_pool.putconn(conn, close=True)
                put_conn = False
            if put_conn:
                db_pool.putconn(conn)

        except Exception:
            try:
                configObject.masterlog.get_logger(logger_name, 'critical')(f"Error in dumping ohlcv data: {traceback.format_exc()}")
                db_pool.closeall()
                db_pool = get_db_pool()
            except Exception:
                pass

    try:
        db_pool.closeall()
    except Exception:
        pass
