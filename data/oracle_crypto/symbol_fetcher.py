"""
symbol_fetcher.py
===================

Features
--------

* **Modular design:** Each exchange has its own helper methods making it easy
  to extend to additional exchanges in the future.
* **Spot and Perpetual support:** Separate entry points exist for retrieving
  spot trading pairs and perpetual futures (``perps``).
* **Pagination handling:** Bybit's linear and inverse instruments can exceed
  500 entries, so the code transparently walks through paginated responses
  using the ``cursor`` field.
* **Robust retry logic:** Network requests are wrapped in a small retry loop
  with exponential backoff to reduce the chance of transient network errors
  bubbling up to the caller.

Example
-------

The snippet below demonstrates how to fetch the spot and perpetual instruments
for each supported exchange and print a handful of resulting symbols:

```python
from symbol_fetcher import ExchangeSymbolFetcher

fetcher = ExchangeSymbolFetcher()

# Fetch Bybit spot and perpetual symbols
bybit_spot = fetcher.fetch_bybit_spot_symbols()
bybit_perps = fetcher.fetch_bybit_perp_symbols()

# Fetch Binance spot and perpetual symbols
binance_spot = fetcher.fetch_binance_spot_symbols()
binance_perps = fetcher.fetch_binance_perp_symbols()

print(f"Bybit spot symbols: {bybit_spot[:10]}")
print(f"Bybit perpetual symbols: {bybit_perps[:10]}")
print(f"Binance spot symbols: {binance_spot[:10]}")
print(f"Binance perpetual symbols: {binance_perps[:10]}")
```

In the event that any network calls fail repeatedly, the fetcher will raise
``RuntimeError`` with details of the last response.  See the class docstring
for further usage details.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple, Sequence

import requests

logger = logging.getLogger(__name__)


@dataclass
class ExchangeSymbolFetcher:
    """Fetch trading symbol information from Bybit and Binance.

    The exchange APIs exposed here require no authentication for symbol
    discovery and therefore can be used directly with the :mod:`requests`
    library.  All public endpoints used in this class were pulled from the
    official documentation (Bybit v5 and Binance REST APIs) and correspond to
    the URLs summarised below:

    Bybit endpoints (V5 Market Instruments Info)
        - Spot:    ``GET /v5/market/instruments-info?category=spot``  (no pagination)
        - Linear:  ``GET /v5/market/instruments-info?category=linear`` (paginated)
        - Inverse: ``GET /v5/market/instruments-info?category=inverse`` (paginated)

      According to the docs, spot symbols only return `Trading` status and do not
      expose a ``contractType``.  Linear and inverse categories can include
      perpetual, dated futures and options; we filter the combined list for
      instruments whose ``contractType`` contains ``"perpetual"`` (case-insensitive)
      and ``status`` equals ``"Trading"``.

      The Bybit documentation also notes that spot endpoints ignore the
      ``limit`` and ``cursor`` parameters and always return all pairs in a single
      response【154822459844818†L98-L114】.  Linear and inverse endpoints default to
      returning up to 500 entries and require the ``cursor`` token to fetch
      subsequent pages【154822459844818†L98-L114】.  We set ``limit`` to its maximum
      (1000) to reduce the number of round trips.

    Binance endpoints
        - Spot:    ``GET /api/v3/exchangeInfo``
        - USDT-M:  ``GET /fapi/v1/exchangeInfo`` (USD‑Ⓢ margined futures)
        - COIN-M:  ``GET /dapi/v1/exchangeInfo`` (coin‑margined futures)

      For spot, the response contains a ``symbols`` array where each entry
      includes fields like ``symbol``, ``status`` and a boolean ``isSpotTradingAllowed``.
      We retain only those entries where ``status`` is ``"TRADING"`` and spot
      trading is allowed【631045720985736†L87-L139】.  Perpetual futures are located
      under both USDT- and coin‑margined endpoints in their respective ``symbols``
      arrays.  We keep only entries with ``contractType`` equal to ``"PERPETUAL"``
      and a status field of ``"TRADING"`` (``contractStatus`` for COIN-M)【449635313974551†L150-L204】【433500203798503†L4-L19】.

    The class exposes separate methods for fetching full instrument dictionaries
    (``*_instruments``) and just the list of symbol strings (``*_symbols``).

    """

    bybit_base_url: str = "https://api.bybit.com"
    binance_spot_base_url: str = "https://api.binance.com"
    binance_usdt_base_url: str = "https://fapi.binance.com"
    binance_coin_base_url: str = "https://dapi.binance.com"
    timeout: float = 15.0
    max_retries: int = 5

    # ---------------------------------------------------------------------
    # Low‑level HTTP helpers
    # ---------------------------------------------------------------------

    def _get(self, url: str, params: Optional[Dict[str, str]] = None) -> Dict:
        """Perform an HTTP GET with retries and return the JSON payload.

        This helper wraps :func:`requests.get` and implements a simple
        exponential backoff strategy when encountering network errors or HTTP
        responses that do not contain a 200 status or a valid JSON body.  The
        "retCode" check required for Bybit is performed in the caller.

        :param url: Fully qualified request URL.
        :param params: Optional query string parameters.
        :raises RuntimeError: if the request repeatedly fails.
        :returns: Parsed JSON body (``dict``).
        """
        session = requests.Session()
        last_exception: Optional[Exception] = None
        for attempt in range(self.max_retries):
            try:
                response = session.get(url, params=params, timeout=self.timeout)
                # Use status_code as first filter
                if response.status_code == 200:
                    try:
                        return response.json()
                    except Exception as exc:
                        last_exception = exc
                        logger.debug("Failed to decode JSON response from %s: %s", url, exc)
                else:
                    last_exception = RuntimeError(f"HTTP {response.status_code}: {response.text[:200]}")
            except Exception as exc:
                last_exception = exc
                logger.debug("Error performing GET request to %s: %s", url, exc)
            # Exponential backoff up to 8 seconds
            sleep_s = min(2.0 * (2 ** attempt), 8.0)
            time.sleep(sleep_s)
        raise RuntimeError(f"Failed GET {url} after {self.max_retries} retries: {last_exception}")

    # ---------------------------------------------------------------------
    # Bybit helpers
    # ---------------------------------------------------------------------

    def _get_bybit_category(self, category: str, limit: int = 1000) -> List[Dict]:
        """Return the raw instrument list for a given Bybit category.

        For ``spot`` the result is returned as a single page; for other categories
        (``linear`` and ``inverse``) the method transparently paginates through
        all available entries using the ``nextPageCursor`` token.  Only "Trading"
        symbols are returned by default according to the API docs【154822459844818†L98-L114】.

        :param category: One of ``spot``, ``linear`` or ``inverse``.
        :param limit: Page size for paginated requests (ignored for spot).
        :returns: List of instrument dictionaries.
        """
        endpoint = f"{self.bybit_base_url}/v5/market/instruments-info"
        params: Dict[str, str] = {"category": category}
        # Spot endpoints ignore limit and cursor – the docs explicitly state that
        # pagination is not supported for spot【154822459844818†L98-L114】.
        if category in {"linear", "inverse"}:
            params["limit"] = str(limit)

        out: List[Dict] = []
        cursor: Optional[str] = None
        while True:
            if cursor:
                params["cursor"] = cursor
            # fetch page
            data = self._get(endpoint, params)
            # The Bybit API uses ``retCode`` to indicate success
            if data.get("retCode") != 0:
                raise RuntimeError(f"Bybit returned error {data.get('retCode')}: {data.get('retMsg')}")
            result = data.get("result") or {}
            entries: Sequence[Dict] = result.get("list") or []
            out.extend(entries)
            # spot has no pagination, so break after first iteration
            if category == "spot":
                break
            cursor = result.get("nextPageCursor")
            if not cursor:
                break
        return out

    def fetch_bybit_spot_instruments(self) -> List[Dict]:
        """Return Bybit spot instrument dictionaries.

        The response contains trading pair specifications such as ``symbol``,
        ``baseCoin``, ``quoteCoin``, and several filter objects.  There is no
        ``contractType`` field in spot results.
        """
        return self._get_bybit_category("spot")

    def fetch_bybit_perp_instruments(self) -> List[Dict]:
        """Return Bybit perpetual instrument dictionaries (USDT, USDC & inverse).

        This method merges results from both the ``linear`` and ``inverse``
        categories and filters to only include entries whose ``contractType``
        contains the substring ``"perpetual"`` (case-insensitive) and whose
        ``status`` equals ``"Trading"``.  According to the API docs, the
        ``status`` value for active derivatives symbols is ``"Trading"``【154822459844818†L128-L133】.
        """
        linear = self._get_bybit_category("linear")
        inverse = self._get_bybit_category("inverse")
        raw = linear + inverse
        perps: List[Dict] = []
        for item in raw:
            ctype = str(item.get("contractType", "")).lower()
            status = str(item.get("status", "")).lower()
            # For Bybit, perpetual types include "LinearPerpetual", "InversePerpetual", etc.
            if "perpetual" in ctype and status == "trading":
                perps.append(item)
        return perps

    def fetch_bybit_spot_symbol_info(self) -> List[Dict]:
        """Return Bybit spot trading symbol info dictionary.
        """
        instruments_payload = self.fetch_bybit_spot_instruments()
        return instruments_payload

    def fetch_bybit_perp_symbol_info(self) -> List[Dict]:
        """Return Bybit perpetual trading symbol info dictionary.
        """
        instruments_payload = self.fetch_bybit_perp_instruments()
        return instruments_payload

    # ---------------------------------------------------------------------
    # Binance helpers
    # ---------------------------------------------------------------------

    def fetch_binance_spot_instruments(self) -> List[Dict]:
        """Return Binance spot instrument dictionaries.

        Calls ``/api/v3/exchangeInfo`` and filters the returned ``symbols``
        array to include only entries where ``status`` is ``"TRADING"`` and
        ``isSpotTradingAllowed`` is ``True``【631045720985736†L87-L139】.  Symbols that
        have margin or leveraged permission only are excluded by this filter.
        """
        url = f"{self.binance_spot_base_url}/api/v3/exchangeInfo"
        data = self._get(url)
        symbols: Sequence[Dict] = data.get("symbols") or []
        out: List[Dict] = []
        for item in symbols:
            if item.get("status") == "TRADING" and item.get("isSpotTradingAllowed", False):
                out.append(item)
        return out

    def fetch_binance_spot_symbol_info(self) -> List[Dict]:
        """Return Binance spot symbol strings.

        The list includes only trading spot pairs (as defined in
        :meth:`fetch_binance_spot_instruments`).
        """
        instruments_info = self.fetch_binance_spot_instruments()
        return instruments_info

    def _fetch_binance_futures_instruments(self, base_url: str) -> List[Dict]:
        """Return instrument dictionaries from a given Binance futures endpoint.

        The ``base_url`` should be either the USDT-M or COIN-M base.  The
        response JSON contains a ``symbols`` array whose entries differ
        slightly between the two categories.  This helper normalises the
        filtering to include only perpetual contracts in trading status.

        :param base_url: Base URL (``https://fapi.binance.com`` or
          ``https://dapi.binance.com``).
        :returns: List of instrument dictionaries for PERPETUAL contracts.
        """
        url = f"{base_url}/fapi/v1/exchangeInfo" if "fapi" in base_url else f"{base_url}/dapi/v1/exchangeInfo"
        data = self._get(url)
        symbols: Sequence[Dict] = data.get("symbols") or []
        out: List[Dict] = []
        for item in symbols:
            # contractType is present on both endpoints; status field differs
            ctype = item.get("contractType")
            if ctype != "PERPETUAL":
                continue
            # USDT-M uses 'status', COIN-M uses 'contractStatus'
            status_field = item.get("status") or item.get("contractStatus")
            if status_field != "TRADING":
                continue
            out.append(item)
        return out

    def fetch_binance_perp_symbol_info(self) -> List[Dict]:
        """Return Binance perpetual instrument dictionaries from both USDT and COIN margined markets.

        Combines results from the USDT‑margined and coin‑margined endpoints.
        """
        usdt = self._fetch_binance_futures_instruments(self.binance_usdt_base_url)
        coin = self._fetch_binance_futures_instruments(self.binance_coin_base_url)
        return usdt + coin

    # def fetch_binance_perp_symbols_info(self) -> List[str]:
    #     """Return Binance perpetual trading symbol strings.
    #     """
    #     instruments = self.fetch_binance_perp_instruments()
    #     return [entry.get("symbol") for entry in instruments if entry.get("symbol")]

