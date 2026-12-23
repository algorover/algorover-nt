"""HTTP client for Upbit public quotation and JWT private exchange calls.

A lost order response is not retried here. ``place_order_blocking`` sends one request.
The caller looks the identifier up; sending the place again would be a second order,
and the venue also rejects a reused identifier.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import uuid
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
from nautilus_trader.adapters.upbit.constants import ORDER_PAGE_LIMIT
from nautilus_trader.adapters.upbit.constants import UPBIT_HTTP_URL


_AUTH_NAMES = frozenset({
    "invalid_access_key",
    "jwt_verification",
    "invalid_query_payload",
    "nonce_used",
    "expired_jwt",
})
_NOT_FOUND_NAMES = frozenset({"order_not_found"})


class UpbitError(RuntimeError):
    """A REST failure. ``status`` is the venue's ``error.name`` when the body had one."""

    def __init__(self, message: str, *, status: str | None = None, http_status: int | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.http_status = http_status


class UpbitRequestError(UpbitError):
    """The venue answered and refused. The same write was not accepted."""


class UpbitNotFoundError(UpbitRequestError):
    """The order is not there. An empty order list is not this error."""


class UpbitTransportError(UpbitError):
    """No usable answer. A write may or may not have been accepted."""


def encode_params(params: Mapping[str, Any]) -> str:
    """The query string that is both sent and hashed. Insertion order is significant."""
    pairs: list[tuple[str, str]] = []
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            pairs.extend((str(key), str(item)) for item in value)
        else:
            pairs.append((str(key), str(value)))
    return urlencode(pairs)


def jwt_token(access_key: str, secret: str, query: str | None = None) -> str:
    """HS256 bearer token. A query hash is included only when the request has parameters."""
    payload: dict[str, str] = {"access_key": access_key, "nonce": str(uuid.uuid4())}
    if query:
        digest = hashlib.sha512(query.encode()).hexdigest()
        payload["query_hash"] = digest
        payload["query_hash_alg"] = "SHA512"
    return _hs256(payload, secret)


def _hs256(payload: Mapping[str, str], secret: str) -> str:
    header = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64(json.dumps(payload, separators=(",", ":")).encode())
    signature = hmac.new(secret.encode(), f"{header}.{body}".encode(), hashlib.sha256).digest()
    return f"{header}.{body}.{_b64(signature)}"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class UpbitHttpClient:
    """Blocking REST calls run on a worker thread. ``proxy_url`` is explicit; otherwise the process proxy is used."""

    def __init__(
        self,
        base_url: str = UPBIT_HTTP_URL,
        api_key: str | None = None,
        api_secret: str | None = None,
        proxy_url: str | None = None,
        timeout_secs: float = 15.0,
        opener: Callable[..., Any] | None = None,
        token_factory: Callable[[str, str, str | None], str] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key or None
        self._api_secret = api_secret or None
        self._timeout_secs = timeout_secs
        self._token_factory = token_factory or jwt_token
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

    def public_get_blocking(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        query = encode_params(params or {})
        url = self._base_url + path + (f"?{query}" if query else "")
        request = Request(url, headers={"Accept": "application/json", "User-Agent": "algorover-upbit/1"})
        return _read(self._open, request, self._timeout_secs, "GET", path)

    def private_json(self, method: str, path: str, params: Mapping[str, Any] | None = None) -> Any:
        """One signed call. POST sends a JSON body; GET and DELETE put the same bytes in the query string."""
        if not self.has_credentials:
            raise UpbitRequestError("Upbit private request needs api_key and api_secret")
        query = encode_params(params or {})
        token = self._token_factory(self._api_key or "", self._api_secret or "", query or None)
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {token}",
            "User-Agent": "algorover-upbit/1",
        }
        if method == "POST":
            headers["Content-Type"] = "application/json"
            data = json.dumps({key: value for key, value in (params or {}).items() if value is not None}, separators=(",", ":")).encode()
            url = self._base_url + path
        else:
            data = None
            url = self._base_url + path + (f"?{query}" if query else "")
        request = Request(url, data=data, method=method, headers=headers)
        return _read(self._open, request, self._timeout_secs, method, path)

    def accounts_blocking(self) -> list[dict[str, Any]]:
        payload = self.private_json("GET", "/v1/accounts")
        if not isinstance(payload, list):
            raise UpbitRequestError("Upbit accounts response was not a list")
        return [row for row in payload if isinstance(row, dict)]

    def chance_blocking(self, market: str) -> dict[str, Any]:
        payload = self.private_json("GET", "/v1/orders/chance", {"market": market})
        if not isinstance(payload, dict) or "bid_fee" not in payload:
            raise UpbitRequestError(f"Upbit chance for {market} was not an order-chance object")
        return payload

    def order_blocking(self, *, uuid_value: str | None = None, identifier: str | None = None) -> dict[str, Any] | None:
        """One order, or None when the venue says it is not there."""
        params: dict[str, str] = {}
        if uuid_value:
            params["uuid"] = uuid_value
        elif identifier:
            params["identifier"] = identifier
        else:
            raise UpbitRequestError("Upbit order lookup needs a uuid or an identifier")
        try:
            payload = self.private_json("GET", "/v1/order", params)
        except UpbitNotFoundError:
            return None
        if not isinstance(payload, dict) or not payload.get("uuid"):
            raise UpbitRequestError("Upbit order response was not an order")
        return payload

    def open_orders_blocking(self, market: str | None = None) -> list[dict[str, Any]]:
        """Every open order. A short page ends the list; a repeated page is an error, not a partial book."""
        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        for page in range(1, 51):
            params: dict[str, Any] = {"limit": ORDER_PAGE_LIMIT, "page": page, "order_by": "asc"}
            if market:
                params["market"] = market
            payload = self.private_json("GET", "/v1/orders/open", params)
            if not isinstance(payload, list):
                raise UpbitRequestError("Upbit open orders were not a list")
            batch = [row for row in payload if isinstance(row, dict)]
            fresh = [row for row in batch if str(row.get("uuid") or "") not in seen]
            if batch and not fresh:
                raise UpbitRequestError(f"Upbit open-order page {page} repeated")
            for row in fresh:
                seen.add(str(row.get("uuid") or ""))
                rows.append(row)
            if len(batch) < ORDER_PAGE_LIMIT:
                return rows
        raise UpbitRequestError("Upbit open orders did not finish within the page limit")

    def closed_orders_blocking(
        self,
        market: str,
        state: str,
        *,
        limit: int = ORDER_PAGE_LIMIT,
        page: int = 1,
    ) -> list[dict[str, Any]]:
        payload = self.private_json("GET", "/v1/orders/closed", {
            "market": market,
            "state": state,
            "limit": limit,
            "page": page,
            "order_by": "desc",
        })
        if not isinstance(payload, list):
            raise UpbitRequestError("Upbit closed orders were not a list")
        return [row for row in payload if isinstance(row, dict)]

    def place_order_blocking(self, params: Mapping[str, Any], *, test: bool = False) -> dict[str, Any]:
        """Place once. ``test`` hits the venue's no-order validation route and still does not retry."""
        path = "/v1/orders/test" if test else "/v1/orders"
        payload = self.private_json("POST", path, params)
        if not isinstance(payload, dict) or not payload.get("uuid"):
            raise UpbitRequestError("Upbit accepted the order without a uuid")
        return payload

    def cancel_blocking(self, *, uuid_value: str | None = None, identifier: str | None = None) -> dict[str, Any]:
        params: dict[str, str] = {}
        if uuid_value:
            params["uuid"] = uuid_value
        elif identifier:
            params["identifier"] = identifier
        else:
            raise UpbitRequestError("Upbit cancel needs a uuid or an identifier")
        payload = self.private_json("DELETE", "/v1/order", params)
        if not isinstance(payload, dict) or not payload.get("uuid"):
            raise UpbitRequestError("Upbit cancel response was not an order")
        return payload

    def authorization_header(self) -> str:
        """A private-websocket bearer token. It carries no query hash and is not reused."""
        if not self.has_credentials:
            raise UpbitRequestError("Upbit private websocket needs api_key and api_secret")
        return "Bearer " + self._token_factory(self._api_key or "", self._api_secret or "", None)


def _read(opener: Callable[..., Any], request: Request, timeout: float, method: str, path: str) -> Any:
    try:
        with opener(request, timeout=timeout) as response:
            raw = response.read()
    except HTTPError as exc:
        raise _http_failure(method, path, exc.code, exc.read()) from None
    except OSError as exc:
        raise UpbitTransportError(f"Upbit {method} {path} failed: {exc}") from exc
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise UpbitRequestError(f"Upbit {method} {path} returned non-JSON") from exc
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        raise _error_payload(method, path, payload, None)
    return payload


def _http_failure(method: str, path: str, status: int, raw: bytes) -> UpbitError:
    try:
        payload = json.loads(raw) if raw else None
    except ValueError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        error = _error_payload(method, path, payload, status)
    else:
        message = raw[:200].decode(errors="replace")
        error = UpbitRequestError(f"Upbit {method} {path} returned HTTP {status}: {message}", http_status=status)
    if status == 429 or status >= 500:
        return UpbitTransportError(str(error), status=error.status, http_status=status)
    if status == 404 or error.status in _NOT_FOUND_NAMES:
        return UpbitNotFoundError(str(error), status=error.status, http_status=status)
    return error


def _error_payload(method: str, path: str, payload: Mapping[str, Any], http_status: int | None) -> UpbitRequestError:
    error = payload.get("error")
    name = str(error.get("name") or "") if isinstance(error, dict) else ""
    message = str(error.get("message") or "") if isinstance(error, dict) else ""
    text = f"Upbit {method} {path} returned {name}: {message}".strip()
    if name in _NOT_FOUND_NAMES:
        return UpbitNotFoundError(text, status=name or None, http_status=http_status)
    return UpbitRequestError(text, status=name or None, http_status=http_status)
