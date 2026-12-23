"""Gate.io futures price-triggered orders and order amendment.

Official futures API, read 2026-10-31:

- ``POST /futures/{settle}/price_orders`` creates a trigger order.
  ``price`` ``0`` is a market execution; a positive price is a limit execution.
  ``rule`` ``1`` fires when the price is greater than or equal to the trigger,
  ``rule`` ``2`` when it is less than or equal.
- ``PUT /futures/{settle}/orders/{order_id}`` amends a resting limit order.
- ``PUT /futures/{settle}/price_orders/amend`` amends a pending trigger order.
- ``GET /futures/{settle}/price_orders`` lists trigger orders by status.
- ``GET /futures/{settle}/price_orders/{order_id}`` reads one trigger order.
- ``DELETE /futures/{settle}/price_orders/{order_id}`` cancels a trigger order.

A trailing stop is not a field on these endpoints.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from decimal import Decimal
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.parse import urlparse
from urllib.request import Request
from urllib.request import urlopen

from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderType


_STOP_TYPES = frozenset({OrderType.STOP_MARKET, OrderType.STOP_LIMIT})
_TOUCH_TYPES = frozenset({OrderType.MARKET_IF_TOUCHED, OrderType.LIMIT_IF_TOUCHED})
TRIGGER_ORDER_TYPES = _STOP_TYPES | _TOUCH_TYPES
# A price order waits this long for its trigger, then Gate cancels it.
TRIGGER_EXPIRATION_SECONDS = 30 * 24 * 60 * 60


def trigger_rule(order_type: OrderType, side: OrderSide) -> int:
    """1 is price >= trigger. A stop buy and a sell-if-touched use that direction."""
    rises = (order_type in _STOP_TYPES) == (side == OrderSide.BUY)
    return 1 if rises else 2


def format_size(size: Decimal) -> str:
    """Plain decimal text of a contract size, without exponent or trailing zeros."""
    return format(size.normalize(), "f")


def size_json(size: Decimal) -> int | str:
    """A whole size stays a JSON integer; a fractional one is a decimal string, never rounded."""
    if size == size.to_integral_value():
        return int(size)
    return format_size(size)


def price_order_body(
    *,
    contract: str,
    size: Decimal,
    price: str,
    trigger_price: str,
    rule: int,
    reduce_only: bool,
    text: str,
    tif: str,
) -> dict[str, Any]:
    return {
        "initial": {
            "contract": contract,
            "size": size_json(size),
            "price": price,
            "close": False,
            "tif": tif,
            "text": text,
            "reduce_only": reduce_only,
        },
        "trigger": {
            "strategy_type": 0,
            "price_type": 0,
            "price": trigger_price,
            "rule": rule,
            "expiration": TRIGGER_EXPIRATION_SECONDS,
        },
    }


def sign(secret: str, method: str, url: str, query: str, body: str, timestamp: str) -> str:
    """HMAC-SHA512 hex of ``METHOD\\nurl\\nquery\\nsha512(body)\\ntimestamp``."""
    payload = hashlib.sha512(body.encode()).hexdigest()
    prehash = f"{method.upper()}\n{url}\n{query}\n{payload}\n{timestamp}"
    return hmac.new(secret.encode(), prehash.encode(), hashlib.sha512).hexdigest()


def signed_request(
    *,
    api_key: str,
    api_secret: str,
    base_url: str,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    query: dict[str, str | int] | None = None,
    channel_id: str | None = None,
    timeout: float = 20.0,
) -> Any:
    raw = "" if body is None else json.dumps(body, separators=(",", ":"))
    prefix = urlparse(base_url).path.rstrip("/")
    timestamp = str(int(__import__("time").time()))
    # Gate 要求签名和请求 URL 使用同一份编码后的查询字符串。
    query_string = urlencode(query or {})
    signature = sign(api_secret, method, f"{prefix}{path}", query_string, raw, timestamp)
    headers = {
        "KEY": api_key,
        "Timestamp": timestamp,
        "SIGN": signature,
        "Content-Type": "application/json",
        "X-Gate-Size-Decimal": "1",
    }
    if channel_id:
        headers["X-Gate-Channel-Id"] = channel_id
    request = Request(
        f"{base_url.rstrip('/')}{path}" + (f"?{query_string}" if query_string else ""),
        data=raw.encode() if raw else None,
        headers=headers,
        method=method.upper(),
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            payload = response.read()
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {path} failed: {exc.code} {detail}") from exc
    if not payload:
        return None
    return json.loads(payload.decode())


async def request(
    client: Any,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    query: dict[str, str | int] | None = None,
) -> Any:
    config = client._config
    if not config.api_key or not config.api_secret:
        raise RuntimeError("Gate.io signed request requires credentials")
    base_url = config.base_url_http or _client_base_url(client)
    return await asyncio.to_thread(
        signed_request,
        api_key=config.api_key,
        api_secret=config.api_secret,
        base_url=base_url,
        method=method,
        path=path,
        body=body,
        query=query,
        channel_id=getattr(config, "broker_id", None),
    )


def _client_base_url(client: Any) -> str:
    base = getattr(client._http_client, "base_url", None)
    if callable(base):
        base = base()
    if base:
        return str(base)
    return "https://api-testnet.gateapi.io/api/v4" if client._environment.is_demo else "https://api.gateio.ws/api/v4"
