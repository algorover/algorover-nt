"""HTTP client for Bithumb public v1 and the legacy HMAC private API.

The key issued for this adapter is a  legacy ``Api-Key``. The newer JWT private API
rejects it as ``invalid_access_key``. Public candles, markets and the websocket are the
current v1 surface and do not need that key.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import time
from collections.abc import Callable
from collections.abc import Mapping
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler
from urllib.request import Request
from urllib.request import build_opener

from nautilus_trader.adapters._urllib_proxy import tls_proxy_opener
from nautilus_trader.adapters._urllib_proxy import urlopen
from nautilus_trader.adapters.bithumb.constants import BITHUMB_HTTP_URL
from nautilus_trader.adapters.bithumb.constants import NO_OPEN_ORDERS_STATUS
from nautilus_trader.adapters.bithumb.constants import OK_STATUS


class BithumbError(RuntimeError):
    """A REST failure. ``status`` is the venue code when the body had one."""

    def __init__(self, message: str, *, status: str | None = None, http_status: int | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.http_status = http_status


class BithumbRequestError(BithumbError):
    """The venue answered and refused. Sending the same request again gets the same answer."""


class BithumbNotFoundError(BithumbRequestError):
    """The order or market is not there. An empty open-order list is not this error."""


class BithumbTransportError(BithumbError):
    """No usable answer. A write may or may not have been accepted."""


def legacy_signature(secret: str, endpoint: str, params: Mapping[str, Any], nonce: str) -> str:
    """Base64 of the hex HMAC-SHA512. The raw digest is rejected with status 5100."""
    query = urlencode([(key, params[key]) for key in params])
    message = f"{endpoint}\0{query}\0{nonce}"
    digest = hmac.new(secret.encode(), message.encode(), hashlib.sha512).hexdigest()
    return base64.b64encode(digest.encode()).decode()


class BithumbHttpClient:
    """Blocking REST calls run on a worker thread. ``proxy_url`` is explicit; otherwise the process proxy is used."""

    def __init__(
        self,
        base_url: str = BITHUMB_HTTP_URL,
        api_key: str | None = None,
        api_secret: str | None = None,
        proxy_url: str | None = None,
        timeout_secs: float = 15.0,
        opener: Callable[..., Any] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key or None
        self._api_secret = api_secret or None
        self._timeout_secs = timeout_secs
        self._clock = clock
        if opener is not None:
            self._open = opener
        elif proxy_url and proxy_url.lower().startswith("https://"):
            self._open = tls_proxy_opener(proxy_url).open
        elif proxy_url:
            self._open = build_opener(ProxyHandler({"http": proxy_url, "https": proxy_url})).open
        else:
            self._open = urlopen

    @property
    def has_credentials(self) -> bool:
        return bool(self._api_key and self._api_secret)

    async def public_get(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        return await asyncio.to_thread(self.public_get_blocking, path, params)

    async def private_post(self, endpoint: str, params: Mapping[str, Any] | None = None) -> Any:
        return await asyncio.to_thread(self.private_post_blocking, endpoint, params)

    def public_get_blocking(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        query = {key: value for key, value in (params or {}).items() if value is not None}
        url = self._base_url + path + (f"?{urlencode(query)}" if query else "")
        request = Request(url, headers={"Accept": "application/json", "User-Agent": "algorover-bithumb/1"})
        return _read(self._open, request, self._timeout_secs, "GET", path)

    def private_post_blocking(self, endpoint: str, params: Mapping[str, Any] | None = None) -> Any:
        if not self.has_credentials:
            raise BithumbRequestError("Bithumb private request needs api_key and api_secret")
        body_params = {key: value for key, value in (params or {}).items() if value is not None}
        nonce = str(int(self._clock() * 1000))
        signature = legacy_signature(self._api_secret or "", endpoint, body_params, nonce)
        request = Request(
            self._base_url + endpoint,
            data=urlencode(body_params).encode(),
            method="POST",
            headers={
                "Accept": "application/json",
                "Api-Key": self._api_key or "",
                "Api-Nonce": nonce,
                "Api-Sign": signature,
                "Content-Type": "application/x-www-form-urlencoded",
                "User-Agent": "algorover-bithumb/1",
            },
        )
        payload = _read(self._open, request, self._timeout_secs, "POST", endpoint)
        return _private_payload(endpoint, payload)

    def balances_blocking(self) -> dict[str, Any]:
        payload = self.private_post_blocking("/info/balance", {"currency": "ALL"})
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BithumbRequestError("Bithumb balance response has no data object", status=str(payload.get("status")))
        return data

    def open_orders_blocking(self, order_currency: str, payment_currency: str) -> list[dict[str, Any]]:
        try:
            payload = self.private_post_blocking("/info/orders", {
                "order_currency": order_currency,
                "payment_currency": payment_currency,
                "count": 100,
            })
        except BithumbNotFoundError as exc:
            if exc.status == NO_OPEN_ORDERS_STATUS:
                return []
            raise
        data = payload.get("data")
        if data is None:
            return []
        if not isinstance(data, list):
            raise BithumbRequestError("Bithumb open orders were not a list", status=str(payload.get("status")))
        return [row for row in data if isinstance(row, dict)]

    def order_detail_blocking(self, order_id: str, order_currency: str, payment_currency: str) -> dict[str, Any] | None:
        try:
            payload = self.private_post_blocking("/info/order_detail", {
                "order_id": order_id,
                "order_currency": order_currency,
                "payment_currency": payment_currency,
            })
        except BithumbNotFoundError:
            return None
        except BithumbRequestError as exc:
            # A well-formed detail query uses this status when the id is not an order.
            if exc.status == "5500":
                return None
            raise
        data = payload.get("data")
        if data is None:
            return None
        if isinstance(data, list):
            return next((row for row in data if isinstance(row, dict)), None)
        if isinstance(data, dict):
            return data
        raise BithumbRequestError("Bithumb order detail was not an object", status=str(payload.get("status")))

    def transactions_blocking(self, order_currency: str, payment_currency: str, count: int = 50) -> list[dict[str, Any]]:
        payload = self.private_post_blocking("/info/user_transactions", {
            "order_currency": order_currency,
            "payment_currency": payment_currency,
            "searchGb": "0",
            "count": count,
        })
        data = payload.get("data")
        if not isinstance(data, list):
            raise BithumbRequestError("Bithumb transactions were not a list", status=str(payload.get("status")))
        return [row for row in data if isinstance(row, dict)]

    def place_limit_blocking(
        self,
        *,
        order_currency: str,
        payment_currency: str,
        side: str,
        units: str,
        price: str,
    ) -> str:
        payload = self.private_post_blocking("/trade/place", {
            "order_currency": order_currency,
            "payment_currency": payment_currency,
            "type": side,
            "units": units,
            "price": price,
        })
        return _order_id(payload)

    def market_sell_blocking(self, *, order_currency: str, payment_currency: str, units: str) -> str:
        payload = self.private_post_blocking("/trade/market_sell", {
            "order_currency": order_currency,
            "payment_currency": payment_currency,
            "units": units,
        })
        return _order_id(payload)

    def cancel_blocking(self, *, order_id: str, side: str, order_currency: str, payment_currency: str) -> None:
        self.private_post_blocking("/trade/cancel", {
            "order_id": order_id,
            "type": side,
            "order_currency": order_currency,
            "payment_currency": payment_currency,
        })


def _order_id(payload: Mapping[str, Any]) -> str:
    order_id = payload.get("order_id")
    data = payload.get("data")
    if not order_id and isinstance(data, dict):
        order_id = data.get("order_id")
    if not order_id and isinstance(data, str):
        order_id = data
    if not order_id:
        raise BithumbRequestError("Bithumb accepted the order without an order id", status=str(payload.get("status")))
    return str(order_id)


def _private_payload(endpoint: str, payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise BithumbRequestError(f"Bithumb {endpoint} did not return an object")
    status = str(payload.get("status") or "")
    if status == OK_STATUS:
        return payload
    message = str(payload.get("message") or "")
    text = f"Bithumb {endpoint} returned {status}: {message}".strip()
    if status == NO_OPEN_ORDERS_STATUS:
        raise BithumbNotFoundError(text, status=status)
    if status in {"5100", "5200", "5300"}:
        raise BithumbRequestError(text, status=status)
    raise BithumbRequestError(text, status=status)


def _read(opener: Callable[..., Any], request: Request, timeout: float, method: str, path: str) -> Any:
    try:
        with opener(request, timeout=timeout) as response:
            raw = response.read()
    except HTTPError as exc:
        raise _http_failure(method, path, exc.code, exc.read()) from None
    except OSError as exc:
        raise BithumbTransportError(f"Bithumb {method} {path} failed: {exc}") from exc
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise BithumbRequestError(f"Bithumb {method} {path} returned non-JSON") from exc


def _http_failure(method: str, path: str, status: int, raw: bytes) -> BithumbError:
    message = raw[:200].decode(errors="replace")
    text = f"Bithumb {method} {path} returned HTTP {status}: {message}"
    if status == 429 or status >= 500:
        return BithumbTransportError(text, http_status=status)
    if status == 404:
        return BithumbNotFoundError(text, http_status=status)
    return BithumbRequestError(text, http_status=status)
