"""
binance_vision.py — fetch Binance USD-M (futures) 1m klines from the
data.binance.vision daily/monthly zip archive.

This is the fast path for *historical* klines: instead of paginating the REST
API (1500 candles/request, rate-limited), it downloads pre-aggregated CSV zips
from Binance's CDN, parses them, and returns rows in the SAME shape that
hist_data.BinanceClient.get_historical_data returns:

    (open_time_ms: float, open, high, low, close, volume)   # all float

so the existing GetDataFrame()/write_tsdb_data() path can consume them unchanged.

Zips are downloaded into a temp dir under $TMPDIR and deleted immediately after
parsing (and the temp dir is removed on exit, even on error).

Self-contained — depends only on requests + pandas (both already in py_exec).
Mirrors the proven download/parse logic in /home/rocky/binance/build_um_dataset.py
without importing it (that file is out-of-repo and not part of the deploy).
"""
import calendar
import datetime as dt
import io
import os
import shutil
import tempfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
import requests

VISION_BASE = "https://data.binance.vision/data/futures/um"
USER_AGENT = "execution-engine/hist_data (+binance.vision backfill)"

# Binance UM kline CSV layout; we only keep the first 6 columns.
KLINE_COLS = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_volume", "count", "taker_buy_volume", "taker_buy_quote_volume", "ignore",
]

_thread_local = threading.local()


def _session() -> requests.Session:
    s = getattr(_thread_local, "session", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": USER_AGENT})
        _thread_local.session = s
    return s


# --------------------------------------------------------------------------- #
# Date helpers
# --------------------------------------------------------------------------- #
def _ms_to_date(ms: int) -> dt.date:
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).date()


def _month_last_day(year: int, month: int) -> dt.date:
    return dt.date(year, month, calendar.monthrange(year, month)[1])


def _month_iter(start_date: dt.date, end_date: dt.date):
    """Yield (year, month) from start_date's month through end_date's month."""
    y, m = start_date.year, start_date.month
    while (y, m) <= (end_date.year, end_date.month):
        yield y, m
        m += 1
        if m > 12:
            m, y = 1, y + 1


def _monthly_job(symbol: str, interval: str, year: int, month: int):
    tag = f"{year:04d}-{month:02d}"
    fname = f"{symbol}-{interval}-{tag}.zip"
    url = f"{VISION_BASE}/monthly/klines/{symbol}/{interval}/{fname}"
    return url, "monthly", fname, tag


def _daily_job(symbol: str, interval: str, day: dt.date):
    tag = day.isoformat()
    fname = f"{symbol}-{interval}-{tag}.zip"
    url = f"{VISION_BASE}/daily/klines/{symbol}/{interval}/{fname}"
    return url, "daily", fname, tag


def _daily_jobs_for_month(symbol, interval, year, month, start_date, end_date):
    """Daily jobs for `year-month`, clipped to [start_date, end_date]."""
    d = max(start_date, dt.date(year, month, 1))
    last = min(end_date, _month_last_day(year, month))
    jobs = []
    while d <= last:
        jobs.append(_daily_job(symbol, interval, d))
        d += dt.timedelta(days=1)
    return jobs


def plan_vision_files(symbol, interval, start_date, end_date, today=None):
    """Plan zip downloads for [start_date, end_date] (inclusive).

    Whole past calendar months -> one monthly zip (filtered after parsing);
    the current (not-yet-archived) calendar month -> daily zips for in-range days.
    Returns list of (url, kind, fname, tag).
    """
    if today is None:
        today = dt.datetime.now(dt.timezone.utc).date()
    cur = (today.year, today.month)
    jobs = []
    for (y, m) in _month_iter(start_date, end_date):
        if (y, m) < cur:
            jobs.append(_monthly_job(symbol, interval, y, m))
        else:
            jobs.extend(_daily_jobs_for_month(symbol, interval, y, m, start_date, end_date))
    return jobs


# --------------------------------------------------------------------------- #
# Download + parse
# --------------------------------------------------------------------------- #
def download_zip(url: str, dest: str, max_tries: int = 6, timeout: int = 120) -> str:
    """Stream a zip to `dest` (atomic via .tmp + os.replace). Backoff on
    418/429/5xx honoring Retry-After. Returns 'ok' or 'missing' (404)."""
    s = _session()
    delay = 1.0
    for attempt in range(max_tries):
        try:
            r = s.get(url, timeout=timeout, stream=True)
        except requests.RequestException:
            time.sleep(delay)
            delay = min(delay * 2, 30)
            continue
        if r.status_code == 200:
            tmp = dest + ".tmp"
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(chunk_size=1 << 20):
                    if chunk:
                        f.write(chunk)
            os.replace(tmp, dest)
            return "ok"
        if r.status_code == 404:
            return "missing"
        if r.status_code in (418, 429) or r.status_code >= 500:
            ra = r.headers.get("Retry-After")
            wait = float(ra) if (ra and ra.isdigit()) else delay
            if r.status_code == 418:
                wait = max(wait, 10.0)
            time.sleep(wait)
            delay = min(delay * 2, 60)
            continue
        r.raise_for_status()
    raise RuntimeError(f"download failed after {max_tries} tries: {url}")


def parse_klines_zip(path: str) -> list:
    """Parse a klines zip -> list of (open_time_ms, open, high, low, close, volume)
    float tuples. Handles both header and headerless (older) CSVs."""
    rows = []
    with zipfile.ZipFile(path) as zf:
        for name in zf.namelist():
            if not name.endswith(".csv"):
                continue
            raw = zf.read(name)
            first = raw[:32].split(b",", 1)[0].strip().lower()
            header = 0 if first == b"open_time" else None
            df = pd.read_csv(
                io.BytesIO(raw), header=header, names=KLINE_COLS, usecols=range(12),
                dtype={"open": "float64", "high": "float64", "low": "float64",
                       "close": "float64", "volume": "float64"},
            )
            sub = df[["open_time", "open", "high", "low", "close", "volume"]].astype("float64")
            rows.extend(map(tuple, sub.to_numpy()))
    return rows


def _download_parse_delete(jobs, tmproot, workers):
    """Download each job, parse it, delete the zip immediately. Concurrent.
    Returns (rows, missing) where missing is a list of (kind, tag) for 404s."""
    rows, missing = [], []

    def work(job):
        url, kind, fname, tag = job
        dest = os.path.join(tmproot, fname)
        status = download_zip(url, dest)
        if status == "missing":
            return "missing", kind, tag
        try:
            parsed = parse_klines_zip(dest)
        finally:
            try:
                os.remove(dest)
            except OSError:
                pass
        return "ok", parsed, tag

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(work, j) for j in jobs]
        for fut in as_completed(futs):
            res = fut.result()
            if res[0] == "ok":
                rows.extend(res[1])
            else:
                missing.append((res[1], res[2]))
    return rows, missing


def get_vision_klines(symbol, interval, start_ms, end_ms, tmp_root=None, workers=8):
    """Fetch 1m klines for [start_ms, end_ms) from binance.vision.

    Returns (rows, missing_dates):
      rows         - sorted, deduped list of (open_time_ms, o, h, l, c, v) floats
                     within [start_ms, end_ms)
      missing_dates- ISO date strings the archive had no data for (caller can
                     fall back to REST for these).
    """
    start_date = _ms_to_date(start_ms)
    end_date = _ms_to_date(end_ms - 1)          # end_ms exclusive
    plan = plan_vision_files(symbol, interval, start_date, end_date)

    created_tmp = tmp_root is None
    tmproot = tempfile.mkdtemp(prefix="binance_vision_", dir=os.environ.get("TMPDIR", "/tmp")) \
        if created_tmp else tmp_root
    print(f"  [vision] {symbol}: {len(plan)} zip(s) planned -> {tmproot}")

    try:
        rows, missing = _download_parse_delete(plan, tmproot, workers)

        # A missing monthly archive (rare, e.g. just-ended month) -> retry as dailies.
        daily_jobs = []
        for kind, tag in missing:
            if kind == "monthly":
                y, m = (int(x) for x in tag.split("-"))
                daily_jobs.extend(_daily_jobs_for_month(symbol, interval, y, m, start_date, end_date))
        if daily_jobs:
            print(f"  [vision] {symbol}: {len(set(t for k, t in missing if k=='monthly'))} "
                  f"monthly archive(s) absent -> {len(daily_jobs)} daily fallback(s)")
            rows2, missing2 = _download_parse_delete(daily_jobs, tmproot, workers)
            rows.extend(rows2)
            missing = [x for x in missing if x[0] != "monthly"] + missing2
    finally:
        if created_tmp:
            shutil.rmtree(tmproot, ignore_errors=True)

    # Filter to window, dedup on open_time (keep last), sort.
    by_ts = {}
    for row in rows:
        t = row[0]
        if start_ms <= t < end_ms:
            by_ts[t] = row
    out = [by_ts[t] for t in sorted(by_ts)]
    missing_dates = sorted({tag for kind, tag in missing if kind == "daily"})
    print(f"  [vision] {symbol}: {len(out):,} rows "
          f"({start_date} -> {end_date}); {len(missing_dates)} missing day(s)")
    return out, missing_dates
