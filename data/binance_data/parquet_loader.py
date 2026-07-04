"""Bulk-load local 1-minute OHLCV parquet files into the TimescaleDB `ohlcv_data` hypertable.

Companion to hist_data.py: that one fetches from binance.vision / the REST API for
recent data, this one ingests the long historical parquet archive kept in
/home/rocky/crypto_sims/crypto_data/ ({TICKER}PERP-1m-data.parquet).

Both write the same table with the same conventions -- internal symbol names from the
binance_config `symbol_mapping`, end_time = start_time + 1min - 1ms, and the same
ON CONFLICT (start_time, symbol) DO UPDATE upsert -- so the two paths are interchangeable
and re-running either is safe.

Two deliberate differences from hist_data.write_tsdb_data, both required at this volume
(~36M rows):
  * rows are streamed to the server with COPY into a TEMP staging table and upserted with
    a single INSERT ... SELECT, instead of materialising `[tuple(x) for x in df.to_numpy()]`
    (~2 GB of Python objects per symbol) and pushing it through execute_values at its
    default page_size of 100 (~363k round trips).
  * it connects straight to postgres rather than pgbouncer, which runs pool_mode=transaction
    and therefore cannot be relied on to keep a TEMP table alive across statements.

    python data/binance_data/parquet_loader.py --dry_run
    python data/binance_data/parquet_loader.py --coin UNI-USDT.PERP
    python data/binance_data/parquet_loader.py
"""
import argparse
import datetime as dt
import glob
import io
import os
import sys
import time
from os.path import abspath, basename, dirname, join

import hjson
import pandas as pd

file_path = dirname(abspath(__file__))
while True:
    # Match the repo root by directory name, same bootstrap hist_data.py uses.
    if basename(file_path).startswith("execution_engine"):
        break

    parent = dirname(file_path)
    if parent == file_path:
        break
    file_path = parent

sys.path.append(file_path)


# NOTE: psycopg2 / config imports are done lazily inside the functions that use them,
# mirroring hist_data.py, so the parquet-side helpers stay importable without psycopg2
# or the config import-time side effects (config_utils runs check_sync_with_origin()
# and check_db_host() at import).

DEFAULT_DATA_DIR = "/home/rocky/crypto_sims/crypto_data"
PARQUET_SUFFIX = "PERP-1m-data.parquet"

# Column order is load-bearing: it must match the COPY column list and the INSERT below.
OHLCV_COLS = ["start_time", "end_time", "symbol", "open", "high", "low", "close", "volume"]
PARQUET_COLS = ["Open", "High", "Low", "Close", "Volume"]

STAGING_TABLE = "stg_ohlcv_load"

CREATE_STAGING_SQL = f"CREATE TEMP TABLE {STAGING_TABLE} (LIKE ohlcv_data) ON COMMIT DROP;"

COPY_SQL = (
    f"COPY {STAGING_TABLE} (start_time, end_time, symbol, open, high, low, close, volume) "
    "FROM STDIN WITH (FORMAT csv)"
)

# Identical conflict handling to hist_data.write_tsdb_data -- the parquet row wins.
UPSERT_SQL = f"""
            INSERT INTO ohlcv_data(start_time, end_time, symbol, open, high, low, close, volume)
            SELECT start_time, end_time, symbol, open, high, low, close, volume FROM {STAGING_TABLE}
            ON CONFLICT (start_time, symbol)
            DO UPDATE SET
                end_time = EXCLUDED.end_time,
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume;
        """


def load_symbol_mapping():
    """{'BTCUSDT': 'BTC-USDT.PERP', ...} from the binance_config hjson on S3.

    Used in its natural direction here: a parquet filename gives us the exchange ticker
    directly, so unlike hist_data.dump_historical_data there is nothing to reverse.
    """
    from config import get_s3_config

    hjson_data, _ = get_s3_config("binance_config")
    return hjson.loads(hjson_data)["symbol_mapping"]


def discover_parquets(data_dir, symbol_mapping, requested=None):
    """Resolve [(ticker, internal_symbol, path)] for every mapped coin with a 1m parquet.

    `requested` accepts either naming convention (BTCUSDT or BTC-USDT.PERP). Anything
    requested that cannot be resolved raises -- unlike hist_data.py, where an unmapped
    coin is swallowed by a bare `except Exception` and the process still exits 0.
    """
    available = {}
    for path in sorted(glob.glob(join(data_dir, f"*{PARQUET_SUFFIX}"))):
        ticker = basename(path)[: -len(PARQUET_SUFFIX)]
        available[ticker] = path

    internal_to_ticker = {v: k for k, v in symbol_mapping.items()}

    if requested:
        tickers = []
        for name in requested:
            ticker = name if name in symbol_mapping else internal_to_ticker.get(name)
            if ticker is None:
                raise KeyError(
                    f"{name!r} is not in the binance_config symbol_mapping "
                    f"({len(symbol_mapping)} entries: {sorted(symbol_mapping)})"
                )
            if ticker not in available:
                raise FileNotFoundError(
                    f"no {ticker}{PARQUET_SUFFIX} in {data_dir} for requested coin {name!r}"
                )
            tickers.append(ticker)
    else:
        tickers = [t for t in symbol_mapping if t in available]

    return [(t, symbol_mapping[t], available[t]) for t in tickers]


def read_parquet_frame(path, internal_symbol, start=None, end=None):
    """Parquet file -> a frame shaped exactly like hist_data.GetDataFrame's output.

    The parquet index is tz-naive but is UTC (verified against the Binance-sourced rows
    already in ohlcv_data), so it is localised rather than converted. Date/Time string
    columns are redundant with the index and are not read.
    """
    df = pd.read_parquet(path, columns=PARQUET_COLS)

    # One known all-NaN row exists (BTC 2019-09-08 19:00, the first hour of trading).
    n_before = len(df)
    df = df.dropna(how="all")
    dropped_all_nan = n_before - len(df)

    # Anything still carrying a NaN price cannot be represented as a bar; drop and report
    # rather than letting COPY turn it into a NULL open/high/low/close.
    n_before = len(df)
    df = df.dropna(subset=["Open", "High", "Low", "Close"])
    dropped_partial_nan = n_before - len(df)

    df.index = df.index.tz_localize("UTC")

    if start is not None:
        df = df[df.index >= start]
    if end is not None:
        df = df[df.index < end]

    out = pd.DataFrame(
        {
            "start_time": df.index,
            "end_time": df.index + pd.Timedelta(minutes=1) - pd.Timedelta(milliseconds=1),
            "symbol": internal_symbol,
            "open": df["Open"].values,
            "high": df["High"].values,
            "low": df["Low"].values,
            "close": df["Close"].values,
            "volume": df["Volume"].values,
        },
        columns=OHLCV_COLS,
    )
    return out, dropped_all_nan, dropped_partial_nan


def connect(pg_port):
    """Direct postgres connection, bypassing pgbouncer's transaction pooling."""
    import psycopg2
    from shared_codes.utils.config_utils import get_db_params

    db_params = get_db_params()
    # Deliberately not printing db_params -- it carries POSTGRES_PASSWORD in plaintext.
    print(f"Connecting to {db_params.user}@{db_params.host}:{pg_port}/{db_params.database}")
    return psycopg2.connect(
        user=db_params.user,
        password=db_params.password,
        host=db_params.host,
        port=pg_port,
        database=db_params.database,
    )


def write_batch(conn, batch):
    """COPY one batch into a TEMP staging table and upsert it, in a single transaction."""
    buf = io.StringIO()
    batch.to_csv(buf, index=False, header=False)
    buf.seek(0)

    with conn.cursor() as cur:
        cur.execute(CREATE_STAGING_SQL)
        cur.copy_expert(COPY_SQL, buf)
        cur.execute(UPSERT_SQL)
    conn.commit()  # ON COMMIT DROP disposes of the staging table


def load_symbol(conn, ticker, internal_symbol, path, start, end, batch_rows, dry_run):
    t0 = time.time()
    df, dropped_all_nan, dropped_partial_nan = read_parquet_frame(path, internal_symbol, start, end)

    if dropped_all_nan or dropped_partial_nan:
        print(f"  dropped {dropped_all_nan} all-NaN and {dropped_partial_nan} partial-NaN rows")

    if df.empty:
        print(f"  {ticker}: no rows in range, skipping")
        return 0

    print(
        f"  {ticker} -> {internal_symbol}: {len(df):,} rows  "
        f"{df['start_time'].iloc[0]} -> {df['start_time'].iloc[-1]}"
    )

    if dry_run:
        return len(df)

    written = 0
    for lo in range(0, len(df), batch_rows):
        batch = df.iloc[lo : lo + batch_rows]
        write_batch(conn, batch)
        written += len(batch)
        print(
            f"    {written:>10,}/{len(df):,} rows  "
            f"(through {batch['start_time'].iloc[-1]})  {time.time() - t0:6.1f}s",
            flush=True,
        )

    print(f"  {ticker} done: {written:,} rows in {time.time() - t0:.1f}s")
    return written


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--data_dir", type=str, default=DEFAULT_DATA_DIR,
                        help=f"Directory holding *{PARQUET_SUFFIX}. Default: {DEFAULT_DATA_DIR}")
    parser.add_argument("--coin", type=str, nargs="+", default=None,
                        help="Coins to load, as BTC-USDT.PERP or BTCUSDT. Default: every mapped "
                             "ticker with a matching parquet.")
    parser.add_argument("--start_date", type=str, default=None,
                        help="Inclusive lower bound, YYYY-MM-DD UTC. Default: start of file.")
    parser.add_argument("--end_date", type=str, default=None,
                        help="Exclusive upper bound, YYYY-MM-DD UTC. Default: end of file.")
    parser.add_argument("--pg_port", type=int, default=5432,
                        help="Postgres port. Default 5432 (direct); 6432 is pgbouncer and its "
                             "transaction pooling breaks the TEMP staging table.")
    parser.add_argument("--batch_rows", type=int, default=500_000,
                        help="Rows per COPY+upsert transaction. Default 500000.")
    parser.add_argument("--dry_run", action="store_true",
                        help="Read and transform but do not write; report per-symbol counts.")
    args = parser.parse_args()

    start = pd.Timestamp(args.start_date, tz="UTC") if args.start_date else None
    end = pd.Timestamp(args.end_date, tz="UTC") if args.end_date else None
    if start is not None and end is not None:
        assert start < end, f"Start date must be before end date: {start} < {end}"

    symbol_mapping = load_symbol_mapping()
    targets = discover_parquets(args.data_dir, symbol_mapping, args.coin)
    print(f"Loading {len(targets)} symbol(s) from {args.data_dir}"
          f"{' [DRY RUN]' if args.dry_run else ''}\n")

    conn = None if args.dry_run else connect(args.pg_port)
    t0 = time.time()
    total = 0
    failed = []
    try:
        for i, (ticker, internal_symbol, path) in enumerate(targets, 1):
            print(f"[{i}/{len(targets)}] {basename(path)}")
            try:
                total += load_symbol(conn, ticker, internal_symbol, path, start, end,
                                     args.batch_rows, args.dry_run)
            except Exception as e:
                # Keep going so one bad symbol does not strand the rest, but remember it
                # and exit non-zero -- a silent exit 0 on failure is what makes hist_data.py
                # hard to supervise.
                if conn is not None:
                    conn.rollback()
                print(f"  FAILED {ticker}: {type(e).__name__}: {e}")
                failed.append(ticker)
    finally:
        if conn is not None:
            conn.close()

    print(f"\n{'Would load' if args.dry_run else 'Loaded'} {total:,} rows across "
          f"{len(targets) - len(failed)}/{len(targets)} symbols in {time.time() - t0:.1f}s")
    if failed:
        print(f"FAILED symbols: {failed}")
        sys.exit(1)


if __name__ == "__main__":
    main()
