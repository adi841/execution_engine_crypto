import datetime as dt
import pandas as pd
import requests
from typing import *
import time
import os
from os.path import dirname, abspath
import sys
import hjson
import asyncio

file_path = dirname(abspath(__file__))
while True:
    # Match the repo root by directory name (handles both "execution_engine" and
    # the renamed "execution_engine_crypto"); stop at the filesystem root so a
    # non-matching path can never spin forever.
    if os.path.basename(file_path).startswith("execution_engine"):
        break

    parent = dirname(file_path)
    if parent == file_path:
        break
    file_path = parent

sys.path.append(file_path)

from data.binance_data import binance_vision  # data.binance.vision zip backfill for old klines

# Historical klines older than this many days are fetched from the binance.vision
# zip archive (fast CDN bulk download) instead of the rate-limited REST API.
VISION_MIN_AGE_DAYS = 3


# NOTE: psycopg2 / config imports are done lazily inside the functions that use
# them (write_tsdb_data, dump_historical_data) so the REST fetch classes below
# (BinanceClient, GetHistoricalData, GetDataFrame) can be imported without a
# working psycopg2 or the config import-time side effects.

class BinanceClient:
    def __init__(self, futures=True):
        self.futures = futures

        if self.futures:
            self._base_url = "https://fapi.binance.com"
        else:
            self._base_url = "https://api.binance.com"

        self.symbols = self._get_symbols()

    def _make_request(self, endpoint: str, query_parameters: Dict):
        try:
            response = requests.get(self._base_url + endpoint, params=query_parameters)
        except Exception as e:
            print("Connection error while making request to %s: %s", endpoint, e)
            return None

        if response.status_code == 200:
            return response.json()
        else:
            print("Error while making request to %s: %s (status code = %s)",
                         endpoint, response.json(), response.status_code)
            return None

    def _get_symbols(self) -> List[str]:

        params = dict()

        endpoint = "/fapi/v1/exchangeInfo" if self.futures else "/api/v3/exchangeInfo"
        data = self._make_request(endpoint, params)

        symbols = [x["symbol"] for x in data["symbols"]]

        return symbols

    def get_historical_data(self, symbol: str, interval: Optional[str] = "1m", start_time: Optional[int] = None, end_time: Optional[int] = None, limit: Optional[int] = 1500):

        params = dict()

        params["symbol"] = symbol
        params["interval"] = interval
        params["limit"] = limit

        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time

        endpoint = "/fapi/v1/klines" if self.futures else "/api/v3/klines"
        raw_candles = self._make_request(endpoint, params)

        candles = []

        if raw_candles is not None:
            for c in raw_candles:
                candles.append((float(c[0]), float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5]),))
            return candles
        else:
            return None

def ms_to_dt_utc(ms: int) -> dt.datetime:
    return  dt.datetime.fromtimestamp(ms / 1000, dt.UTC).replace(tzinfo=None)

def GetDataFrame(data, coin):
    
    df = pd.DataFrame(data, columns=['start_time', "open", "high", "low", "close", "volume"])
    df["start_time"] = df["start_time"].apply(lambda x: ms_to_dt_utc(x))
    df['start_time'] = df['start_time'].dt.tz_localize("UTC")
    df['end_time'] = df['start_time'] + pd.Timedelta(minutes=1)
    df['end_time'] = df['end_time'] - pd.Timedelta(milliseconds=1)
    df['symbol'] = coin
    df['symbol'] = df['symbol'].astype(str)
    
    cols = ['start_time', 'end_time', 'symbol', 'open', 'high', 'low', 'close', 'volume']
    df = df.reindex(columns=cols)
    
    return df

def GetHistoricalData(client, symbol, interval, start_time, end_time, limit=1500):
    collection = []

    while start_time < end_time:
        data = client.get_historical_data(symbol, interval = interval, start_time=start_time, end_time=end_time, limit=limit)
        if not len(data):
            break
        
        start_time = int(data[-1][0] + 1000)
        collection +=data
        print("Fetched %s rows of data for %s" % (len(data), symbol), start_time, end_time)

        time.sleep(1.1)

    return collection


def _cutoff_ms(now=None):
    """UTC-midnight boundary (ms) splitting vision (older) from REST (recent).

    Days on/before (today - VISION_MIN_AGE_DAYS) come from binance.vision; the
    boundary returned is 00:00 UTC of the first REST day. With today=2026-06-26
    and VISION_MIN_AGE_DAYS=2 this is 2026-06-25 00:00 UTC, so vision covers
    everything <= 2026-06-24 23:59 and REST covers 2026-06-25 00:00 onward."""
    if now is None:
        now = dt.datetime.now(dt.timezone.utc)
    first_rest_day = now.date() - dt.timedelta(days=VISION_MIN_AGE_DAYS - 1)
    boundary = dt.datetime(first_rest_day.year, first_rest_day.month, first_rest_day.day,
                           tzinfo=dt.timezone.utc)
    return int(boundary.timestamp() * 1000)


def fetch_klines(client, symbol, interval, start_ms, end_ms):
    """Fetch [start_ms, end_ms) klines, routing the older portion through the
    binance.vision zip archive and the recent (<= VISION_MIN_AGE_DAYS old) portion
    through the REST API. Returns rows as (open_time_ms, o, h, l, c, v) float tuples,
    in the same shape GetHistoricalData returns."""
    split = _cutoff_ms()
    vision_end = min(end_ms, split)
    rest_start = max(start_ms, split)

    rows = []
    missing_dates = []
    if start_ms < vision_end:
        vrows, missing_dates = binance_vision.get_vision_klines(symbol, interval, start_ms, vision_end)
        rows.extend(vrows)

    # REST for the recent window ...
    if rest_start < end_ms:
        rows.extend(GetHistoricalData(client, symbol, interval, rest_start, end_ms))
    # ... plus any days the vision archive was missing (fall back to REST so the
    # range stays complete).
    for day in missing_dates:
        d0 = dt.datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
        d_start = max(int(d0.timestamp() * 1000), start_ms)
        d_end = min(int((d0 + dt.timedelta(days=1)).timestamp() * 1000), vision_end)
        if d_start < d_end:
            print(f"  [vision->REST] backfilling missing day {day} via REST")
            rows.extend(GetHistoricalData(client, symbol, interval, d_start, d_end))

    # Dedup on open_time, clip to window, sort.
    by_ts = {}
    for row in rows:
        t = row[0]
        if start_ms <= t < end_ms:
            by_ts[t] = row
    return [by_ts[t] for t in sorted(by_ts)]


def write_tsdb_data(df):
    import psycopg2
    import psycopg2.extras as psycopg2_e
    from shared_codes.utils.config_utils import get_db_params

    db_params = get_db_params()
    print("DB Params", db_params)
    conn = psycopg2.connect(user=db_params.user, password=db_params.password, host=db_params.host, port=db_params.port, database=db_params.database)
    cur = conn.cursor(cursor_factory=psycopg2_e.RealDictCursor)

    ##
    tuples = [tuple(x) for x in df.to_numpy()]

    # SQL query template
    query = """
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
    
    # Use execute_values from the psycopg2.extras module
    psycopg2_e.execute_values(cur, query, tuples)

    # Commit the transaction
    conn.commit()

    cur.close()
    conn.close()

    print("Data written to TSDB", df.shape, df.tail())


def _fetch_and_write_for_symbol(client, base_binance_mapping, coin, interval, start_ms, end_ms, return_data: bool = False):
    print("Fetching data for", coin)
    binance_coin = base_binance_mapping[coin]
    data = fetch_klines(client, binance_coin, interval, start_ms, end_ms)
    if data is None or len(data) == 0:
        print("No data fetched for", coin, "(", binance_coin, ")")
        return
    df = GetDataFrame(data, binance_coin)
    # Drop only the current (incomplete) minute if present; fully-historical bars
    # are complete and must be kept.
    if not df.empty:
        now_floor = pd.Timestamp.now(tz="UTC").floor("min")
        df = df[df["start_time"] < now_floor]
    df["symbol"] = coin
    print("writing data tsdb exchange symbol", binance_coin, coin, "\n", df.tail(10))
    write_tsdb_data(df)
    if return_data:
        return df


async def dump_historical_data(start, end, coin_ls, interval, init_sleep_time=0.0, td_days=None, max_concurrency: int = 15, return_data: bool = False):

    print("Dumping historical data for", coin_ls, interval, start, end, init_sleep_time, td_days)
    await asyncio.sleep(init_sleep_time) # Used when updateing the DB in case of websocket disconnect

    client = BinanceClient(futures=True)
    
    from config import get_s3_config

    hjson_data, _ = get_s3_config("binance_config")
    binance_dict = hjson.loads(hjson_data)
    binance_base_mapping = binance_dict["symbol_mapping"]
    base_binance_mapping = {v: k for k, v in binance_base_mapping.items()}

    print("Binance base mapping", binance_base_mapping)
    print("Base binance mapping", base_binance_mapping)

    #
    if td_days is not None:
        base_dt = dt.datetime.now().replace(second=0, microsecond=0)
        start = base_dt - pd.Timedelta(days=td_days)
        end = base_dt + pd.Timedelta(days=1)
    else:
        start = pd.to_datetime(start, format="%Y-%m-%d").to_pydatetime()
        end = pd.to_datetime(end, format="%Y-%m-%d").to_pydatetime()

    assert start < end, f"Start date must be before end date: {start} < {end}"
    
    start = int(start.timestamp() * 1000)
    end = int(end.timestamp() * 1000)
    
    semaphore = asyncio.Semaphore(max_concurrency)
    results_by_symbol: Dict[str, pd.DataFrame] = {} if return_data else None  # type: ignore

    async def process_one_symbol(coin: str):
        async with semaphore:
            try:
                df = await asyncio.to_thread(_fetch_and_write_for_symbol, client, base_binance_mapping, coin, interval, start, end, return_data)
                if return_data:
                    # Store even if df is None to reflect that the symbol was processed
                    results_by_symbol[coin] = df if df is not None else pd.DataFrame()
            except Exception as e:
                print("Error processing", coin, ":", e)

    tasks = [asyncio.create_task(process_one_symbol(coin)) for coin in coin_ls]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for coin, result in zip(coin_ls, results):
        if isinstance(result, Exception):
            print("Unhandled exception for", coin, ":", repr(result))

    if return_data:
        return results_by_symbol


##
if __name__ == "__main__":    
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--coin", type=str, nargs="+", required=True, help="Coin to fetch data for. Eg. BTC-USDT.PERP")
    parser.add_argument("--interval", type=str, required=True, help="Interval to fetch data for. Eg. 1m")
    parser.add_argument("--start_date", type=str, required=True, help="Start date to fetch data for. Eg. 2024-01-01")
    parser.add_argument("--end_date", type=str, required=True, help="End date to fetch data for. Eg. 2024-01-02")
    parser.add_argument("--max_concurrency", type=int, default=15, help="Max number of symbols to process concurrently (async semaphore)")
    args = parser.parse_args()

    # python data/binance_data/hist_data.py --coin BTC-USDT.PERP ETH-USDT.PERP SOL-USDT.PERP XRP-USDT.PERP DOGE-USDT.PERP --interval 1m --start_date 2025-10-10 --end_date 2028-10-02
    asyncio.run(dump_historical_data(args.start_date, args.end_date, args.coin, args.interval, max_concurrency=args.max_concurrency))


