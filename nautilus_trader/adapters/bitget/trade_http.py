"""Bitget UTA orders the private trade channel does not accept.

Official references, read 2026-10-31:

- ``POST /api/v3/trade/place-order`` preset take-profit and stop-loss
- ``POST /api/v3/trade/modify-order``
- ``POST /api/v3/trade/place-strategy-order`` (``type=trigger`` and ``type=trailing_stop``)
- ``POST /api/v3/trade/modify-strategy-order``
- ``POST /api/v3/trade/cancel-strategy-order``

``place-order`` ``orderType`` is only ``limit`` or ``market``. A stop is a strategy
trigger order. A bracket is one ``place-order`` with preset protection, which is the
futures form: OCO strategy orders are spot and margin only.

A strategy order has its own id and its own read endpoints; ``strategy_orders.py`` reads
its state.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
from decimal import Decimal
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request
from urllib.request import urlopen

from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TrailingOffsetType
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.orders import Order


BITGET_HTTP_URL = "https://api.bitget.com"

# Changelog for ``type=trigger`` added ``triggerPrice``. ``triggerOrderPrice`` is the
# limit execution price and is omitted for a market trigger.
_TRIGGER_ORDER_TYPES = frozenset({
    OrderType.STOP_MARKET,
    OrderType.STOP_LIMIT,
    OrderType.MARKET_IF_TOUCHED,
    OrderType.LIMIT_IF_TOUCHED,
})
_TRAILING_ORDER_TYPES = frozenset({
    OrderType.TRAILING_STOP_MARKET,
    OrderType.TRAILING_STOP_LIMIT,
})
_LIMIT_TRIGGER_TYPES = frozenset({OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED})
# Trailing stops are documented for these categories only.
_TRAILING_CATEGORIES = frozenset({"SPOT", "USDT-FUTURES", "USDC-FUTURES"})

_ORDER_TYPES: dict[OrderType, str] = {
    OrderType.MARKET: "market",
    OrderType.LIMIT: "limit",
    OrderType.STOP_MARKET: "trigger",
    OrderType.STOP_LIMIT: "trigger",
    OrderType.MARKET_IF_TOUCHED: "trigger",
    OrderType.LIMIT_IF_TOUCHED: "trigger",
    OrderType.TRAILING_STOP_MARKET: "trailing_stop",
    OrderType.TRAILING_STOP_LIMIT: "trailing_stop",
}


def sign(secret: str, timestamp: str, method: str, path: str, query: str, body: str) -> str:
    """HMAC-SHA256 of ``timestamp + METHOD + path + ?query + body``, Base64."""
    prehash = f"{timestamp}{method.upper()}{path}"
    if query:
        prehash = f"{prehash}?{query}"
    prehash = f"{prehash}{body}"
    digest = hmac.new(secret.encode(), prehash.encode(), hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def is_official_strategy(order_type: OrderType) -> bool:
    return order_type in _TRIGGER_ORDER_TYPES or order_type in _TRAILING_ORDER_TYPES


def strategy_rejection(order: Order, category: str) -> str | None:
    """A reason to deny the order before a request, or None when the body can be built."""
    if order.order_type in _TRIGGER_ORDER_TYPES and order.trigger_price is None:
        return "TRIGGER_PRICE_REQUIRED"
    if order.order_type in _LIMIT_TRIGGER_TYPES and not order.has_price:
        return "LIMIT_PRICE_REQUIRED"
    if order.order_type not in _TRAILING_ORDER_TYPES:
        return None
    if category not in _TRAILING_CATEGORIES:
        return f"TRAILING_STOP_NOT_SUPPORTED_FOR: {category}"
    if _activation_price(order) is None:
        return "ACTIVATION_PRICE_REQUIRED"
    if order.trailing_offset_type == TrailingOffsetType.NO_TRAILING_OFFSET:
        return "TRAILING_OFFSET_REQUIRED"
    if order.order_type == OrderType.TRAILING_STOP_LIMIT and not order.has_price:
        return "LIMIT_PRICE_REQUIRED"
    return None


def trigger_order_body(
    *,
    category: str,
    symbol: str,
    side: str,
    qty: str,
    order_type: OrderType,
    trigger_price: str,
    limit_price: str | None,
    reduce_only: bool,
    pos_side: str | None,
    client_oid: str | None = None,
) -> dict[str, Any]:
    """``POST /api/v3/trade/place-strategy-order`` with ``type=trigger``.

    ``clientOid`` takes effect for every strategy type since the 2026-11-19 changelog. The
    strategy order lists echo it, which is how an order is recognised after a restart.
    """
    body: dict[str, Any] = {
        "category": category,
        "symbol": symbol.upper(),
        "type": "trigger",
        "side": side,
        "qty": qty,
        "triggerBy": "market",
        "triggerPrice": trigger_price,
        "triggerOrderType": "limit" if order_type in _LIMIT_TRIGGER_TYPES else "market",
    }
    if order_type in _LIMIT_TRIGGER_TYPES and limit_price:
        body["triggerOrderPrice"] = limit_price
    if client_oid:
        body["clientOid"] = client_oid
    _apply_position(body, reduce_only=reduce_only, pos_side=pos_side)
    return body


def trailing_order_body(
    *,
    category: str,
    symbol: str,
    side: str,
    qty: str,
    order_type: OrderType,
    activation_price: str,
    trail_type: str,
    trail_variance: str,
    limit_price: str | None,
    reduce_only: bool,
    pos_side: str | None,
    client_oid: str | None = None,
) -> dict[str, Any]:
    """``POST /api/v3/trade/place-strategy-order`` with ``type=trailing_stop``."""
    params: dict[str, str] = {
        "activationPrice": activation_price,
        "activationType": "market",
        "trailType": trail_type,
        "trailVariance": trail_variance,
        "preOrderType": "limit" if order_type == OrderType.TRAILING_STOP_LIMIT else "market",
    }
    if order_type == OrderType.TRAILING_STOP_LIMIT and limit_price:
        params["preOrderPrice"] = limit_price
    body: dict[str, Any] = {
        "category": category,
        "symbol": symbol.upper(),
        "type": "trailing_stop",
        "side": side,
        "qty": qty,
        "trailingStopParams": [params],
    }
    if client_oid:
        body["clientOid"] = client_oid
    _apply_position(body, reduce_only=reduce_only, pos_side=pos_side)
    return body


def modify_order_body(
    *,
    category: str,
    symbol: str,
    order_id: str,
    price: str | None = None,
    qty: str | None = None,
    take_profit: str | None = None,
    stop_loss: str | None = None,
    stop_limit: str | None = None,
) -> dict[str, Any]:
    """``POST /api/v3/trade/modify-order``. ``"0"`` clears a preset take-profit or stop."""
    body: dict[str, Any] = {
        "category": category,
        "symbol": symbol.upper(),
        "orderId": order_id,
    }
    if price:
        body["price"] = price
    if qty:
        body["qty"] = qty
    if take_profit is not None:
        body["takeProfit"] = take_profit
        if take_profit != "0":
            body["tpOrderType"] = "limit"
            body["tpLimitPrice"] = take_profit
    if stop_loss is not None:
        body["stopLoss"] = stop_loss
        if stop_loss != "0":
            body["slOrderType"] = "limit" if stop_limit else "market"
            if stop_limit:
                body["slLimitPrice"] = stop_limit
    return body


def modify_trigger_body(
    *,
    order_id: str,
    trigger_price: str | None,
    limit_price: str | None,
    qty: str | None,
) -> dict[str, Any]:
    """``POST /api/v3/trade/modify-strategy-order`` for a trigger order."""
    body: dict[str, Any] = {"orderId": order_id}
    if qty:
        body["qty"] = qty
    if trigger_price:
        body["triggerPrice"] = trigger_price
    if limit_price:
        body["triggerOrderType"] = "limit"
        body["triggerOrderPrice"] = limit_price
    return body


def book_order_body(
    *,
    category: str,
    symbol: str,
    side: str,
    order_type: str,
    qty: str,
    time_in_force: str,
    client_oid: str,
    price: str | None,
    reduce_only: bool,
    pos_side: str | None,
    margin_mode: str | None,
) -> dict[str, Any]:
    """REST ``POST /api/v3/trade/place-order`` body. ``reduceOnly`` is lowercase."""
    body: dict[str, Any] = {
        "category": category,
        "symbol": symbol.upper(),
        "side": side,
        "orderType": order_type,
        "qty": qty,
        "timeInForce": time_in_force,
        "clientOid": client_oid,
    }
    if price:
        body["price"] = price
    if pos_side:
        body["posSide"] = pos_side
    elif reduce_only:
        body["reduceOnly"] = "yes"
    if margin_mode == "isolated":
        body["marginMode"] = "isolated"
    return body


def attach_preset_protection(
    body: dict[str, Any],
    *,
    take_profit: str,
    stop_loss: str,
    stop_limit: str | None,
) -> None:
    """Preset take-profit and stop-loss fields on ``POST /api/v3/trade/place-order``."""
    body["takeProfit"] = take_profit
    body["tpOrderType"] = "limit"
    body["tpLimitPrice"] = take_profit
    body["stopLoss"] = stop_loss
    body["slOrderType"] = "limit" if stop_limit else "market"
    if stop_limit:
        body["slLimitPrice"] = stop_limit


def bracket_legs(orders: list[Order]) -> tuple[Order, Order, Order] | None:
    """Entry, limit take-profit, and stop from a three-order bracket, or None."""
    if len(orders) != 3:
        return None
    entry, take_profit, stop = orders
    if entry.order_type not in {OrderType.MARKET, OrderType.LIMIT}:
        return None
    if take_profit.order_type != OrderType.LIMIT:
        return None
    if stop.order_type not in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
        return None
    return entry, take_profit, stop


def refuses_client_oid(error: str) -> bool:
    """Whether a place-strategy-order refusal is about the ``clientOid`` field itself.

    A server that still takes ``clientOid`` for ``tpsl`` only refuses the field; the order was
    not placed, so it can be sent once more without it. 25212 (duplicate ``clientOid``) is the
    opposite case, an order that already exists, and must never be sent again.
    """
    text = error.lower()
    if "clientoid" not in text:
        return False
    return not (text.startswith("25212") or "duplicate" in text or "exist" in text)


def order_id_of(payload: Any) -> str | None:
    if not isinstance(payload, dict):
        return None
    data = payload.get("data")
    if isinstance(data, dict):
        payload = data
    value = payload.get("orderId") or payload.get("order_id")
    return str(value) if value else None


def post_trade(
    *,
    api_key: str,
    api_secret: str,
    api_passphrase: str,
    path: str,
    body: dict[str, Any],
    base_url: str = BITGET_HTTP_URL,
    demo: bool = False,
    channel_api_code: str | None = None,
    timeout: float = 20.0,
) -> dict[str, Any]:
    """Signed ``POST``. Raises ``RuntimeError`` when Bitget rejects the call."""
    raw = json.dumps(body, separators=(",", ":"))
    return _signed_call(
        "POST", path, "", raw, api_key, api_secret, api_passphrase, base_url, demo, channel_api_code, timeout,
    )


def get_trade(
    *,
    api_key: str,
    api_secret: str,
    api_passphrase: str,
    path: str,
    params: dict[str, Any],
    base_url: str = BITGET_HTTP_URL,
    demo: bool = False,
    timeout: float = 20.0,
) -> dict[str, Any]:
    """Signed ``GET``. Parameters that are None are left out. Raises ``RuntimeError`` on a refusal."""
    query = urlencode([(name, str(value)) for name, value in params.items() if value is not None])
    return _signed_call(
        "GET", path, query, "", api_key, api_secret, api_passphrase, base_url, demo, None, timeout,
    )


def _signed_call(
    method: str,
    path: str,
    query: str,
    raw: str,
    api_key: str,
    api_secret: str,
    api_passphrase: str,
    base_url: str,
    demo: bool,
    channel_api_code: str | None,
    timeout: float,
) -> dict[str, Any]:
    timestamp = str(int(asyncio_time_ms()))
    headers = {
        "ACCESS-KEY": api_key,
        "ACCESS-SIGN": sign(api_secret, timestamp, method, path, query, raw),
        "ACCESS-TIMESTAMP": timestamp,
        "ACCESS-PASSPHRASE": api_passphrase,
        "Content-Type": "application/json",
        "locale": "en-US",
    }
    if demo:
        headers["paptrading"] = "1"
    if channel_api_code:
        headers["X-CHANNEL-API-CODE"] = channel_api_code
    url = f"{base_url.rstrip('/')}{path}" + (f"?{query}" if query else "")
    request = Request(url, data=raw.encode() if method == "POST" else None, headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode())
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {path} failed: {exc.code} {detail}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"{method} {path} returned {payload!r}")
    code = str(payload.get("code", ""))
    if code != "00000":
        raise RuntimeError(f"{code} {payload.get('msg', '')}".strip())
    return payload


class BitgetOfficialTrade:
    """Strategy orders, preset brackets, and modify/cancel for those orders."""

    def _official_orders(self) -> dict[str, str]:
        orders = getattr(self, "_official_strategy_orders", None)
        if orders is None:
            orders = {}
            self._official_strategy_orders = orders
        return orders

    async def _post_official(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        config = self._config
        if not config.api_key or not config.api_secret or not config.api_passphrase:
            raise RuntimeError("Bitget signed request requires credentials")
        return await asyncio.to_thread(
            post_trade,
            api_key=config.api_key,
            api_secret=config.api_secret,
            api_passphrase=config.api_passphrase,
            path=path,
            body=body,
            base_url=config.base_url_http or BITGET_HTTP_URL,
            demo=self._environment.is_demo,
            channel_api_code=config.broker_id,
        )

    async def _get_official(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        config = self._config
        if not config.api_key or not config.api_secret or not config.api_passphrase:
            raise RuntimeError("Bitget signed request requires credentials")
        return await asyncio.to_thread(
            get_trade,
            api_key=config.api_key,
            api_secret=config.api_secret,
            api_passphrase=config.api_passphrase,
            path=path,
            params=params,
            base_url=config.base_url_http or BITGET_HTTP_URL,
            demo=self._environment.is_demo,
        )

    async def _place_strategy_order(self, body: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._post_official("/api/v3/trade/place-strategy-order", body)
        except RuntimeError as exc:
            if "clientOid" not in body or not refuses_client_oid(str(exc)):
                raise
            self._log.warning(f"Bitget refused clientOid on a strategy order ({exc}); sending it without")
            return await self._post_official(
                "/api/v3/trade/place-strategy-order",
                {name: value for name, value in body.items() if name != "clientOid"},
            )

    async def _submit_strategy_order(
        self,
        order: Order,
        product_type: Any,
        raw_symbol: str,
        pos_side: str | None,
        reduce_only: bool,
    ) -> None:
        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        try:
            body = self._strategy_body(order, product_type.value, raw_symbol, pos_side, reduce_only)
            payload = await self._place_strategy_order(body)
        except Exception as exc:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        venue_order_id = order_id_of(payload)
        if not venue_order_id:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Bitget strategy order returned no order id: {payload}",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        kind = "trailing" if order.order_type in _TRAILING_ORDER_TYPES else "trigger"
        self._official_orders()[venue_order_id] = kind
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId(venue_order_id),
            ts_event=self._clock.timestamp_ns(),
        )

    def _strategy_body(
        self,
        order: Order,
        category: str,
        raw_symbol: str,
        pos_side: str | None,
        reduce_only: bool,
    ) -> dict[str, Any]:
        side = "buy" if order.side == OrderSide.BUY else "sell"
        if order.order_type in _TRAILING_ORDER_TYPES:
            trail_type, variance = self._trail(order)
            return trailing_order_body(
                category=category,
                symbol=raw_symbol,
                side=side,
                qty=str(order.quantity),
                order_type=order.order_type,
                activation_price=str(_activation_price(order)),
                trail_type=trail_type,
                trail_variance=variance,
                limit_price=str(order.price) if order.has_price else None,
                reduce_only=reduce_only,
                pos_side=pos_side,
                client_oid=order.client_order_id.value,
            )
        return trigger_order_body(
            category=category,
            symbol=raw_symbol,
            side=side,
            qty=str(order.quantity),
            order_type=order.order_type,
            trigger_price=str(order.trigger_price),
            limit_price=str(order.price) if order.has_price else None,
            reduce_only=reduce_only,
            pos_side=pos_side,
            client_oid=order.client_order_id.value,
        )

    def _submit_context(self, order: Order) -> dict[str, Any]:
        from nautilus_trader.adapters.bitget import execution as execution_module
        from nautilus_trader.adapters.bitget.symbol import has_positions
        from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id
        from nautilus_trader.adapters.oms import hedge_leg
        from nautilus_trader.model.enums import OmsType

        raw_symbol, product_type = parse_bitget_instrument_id(order.instrument_id)
        pos_side = None
        reduce_only = order.is_reduce_only
        if self.oms_type == OmsType.HEDGING and has_positions(product_type):
            pos_side = hedge_leg(
                None if order.position_id is None else str(order.position_id),
                "buy" if order.side == OrderSide.BUY else "sell",
                order.is_reduce_only,
            )
            if pos_side is None:
                return {"reason": "hedge order has no long or short leg"}
            reduce_only = False
        margin_mode = None
        margin = getattr(execution_module, "symbol_margin_mode", None)
        if margin is not None:
            margin_mode = margin(getattr(self, "_account_settings", None), product_type.value, raw_symbol)
        return {
            "reason": None,
            "category": product_type.value,
            "symbol": raw_symbol,
            "pos_side": pos_side,
            "reduce_only": reduce_only,
            "margin_mode": margin_mode,
        }

    def _trail(self, order: Order) -> tuple[str, str]:
        offset = Decimal(str(order.trailing_offset))
        if order.trailing_offset_type == TrailingOffsetType.BASIS_POINTS:
            # 100 basis points is 1 percent. Futures trailVariance is a percent in [0.1, 10].
            return "ratio", format(offset / Decimal(100), "f")
        if order.trailing_offset_type == TrailingOffsetType.TICKS:
            instrument = self._find_instrument(order.instrument_id)
            increment = getattr(instrument, "price_increment", None) if instrument is not None else None
            if increment is None:
                raise RuntimeError("TRAILING_TICKS_REQUIRE_AN_INSTRUMENT")
            return "spread", format(offset * Decimal(str(increment)), "f")
        return "spread", format(offset, "f")

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        orders = list(command.order_list.orders)
        bracket = bracket_legs(orders)
        if bracket is not None:
            await self._submit_bracket(*bracket)
            return
        for order in orders:
            await self._submit_order(SubmitOrder(
                trader_id=command.trader_id,
                strategy_id=command.strategy_id,
                order=order,
                command_id=command.id,
                ts_init=command.ts_init,
                params=command.params,
            ))

    async def _submit_bracket(self, entry: Order, take_profit: Order, stop: Order) -> None:
        """One place-order carrying the limit target and the stop. Futures have no OCO type."""
        for order in (entry, take_profit, stop):
            self.generate_order_submitted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                ts_event=self._clock.timestamp_ns(),
            )
        try:
            context = self._submit_context(entry)
            if context["reason"] is not None:
                raise RuntimeError(context["reason"])
            body = book_order_body(
                category=context["category"],
                symbol=context["symbol"],
                side="buy" if entry.side == OrderSide.BUY else "sell",
                order_type="market" if entry.order_type == OrderType.MARKET else "limit",
                qty=str(entry.quantity),
                time_in_force="ioc" if entry.order_type == OrderType.MARKET else "gtc",
                client_oid=entry.client_order_id.value,
                price=str(entry.price) if entry.has_price else None,
                reduce_only=context["reduce_only"],
                pos_side=context["pos_side"],
                margin_mode=context["margin_mode"],
            )
            stop_limit = str(stop.price) if stop.order_type == OrderType.STOP_LIMIT and stop.has_price else None
            attach_preset_protection(
                body,
                take_profit=str(take_profit.price),
                stop_loss=str(stop.trigger_price),
                stop_limit=stop_limit,
            )
            payload = await self._post_official("/api/v3/trade/place-order", body)
        except Exception as exc:
            for order in (entry, take_profit, stop):
                self.generate_order_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason=str(exc),
                    ts_event=self._clock.timestamp_ns(),
                )
            return
        venue_order_id = order_id_of(payload)
        if not venue_order_id:
            for order in (entry, take_profit, stop):
                self.generate_order_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason=f"Bitget place-order returned no order id: {payload}",
                    ts_event=self._clock.timestamp_ns(),
                )
            return
        self._accept_bracket(entry, take_profit, stop, venue_order_id)

    def _accept_bracket(self, entry: Order, take_profit: Order, stop: Order, venue_order_id: str) -> None:
        orders = self._official_orders()
        orders[f"{venue_order_id}:tp"] = "tp"
        orders[f"{venue_order_id}:sl"] = "sl"
        for order, venue_id in (
            (entry, venue_order_id),
            (take_profit, f"{venue_order_id}:tp"),
            (stop, f"{venue_order_id}:sl"),
        ):
            self.generate_order_accepted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=VenueOrderId(venue_id),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _modify_order(self, command: Any) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or (order.venue_order_id if order is not None else None)
        if order is None or venue_order_id is None:
            self._log.error(f"Cannot modify {command.client_order_id}: order is not in the cache")
            return
        if order.is_closed:
            return
        kind = self._official_orders().get(venue_order_id.value)
        parent, role = _parent_role(venue_order_id.value, kind)
        try:
            from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id

            raw_symbol, product_type = parse_bitget_instrument_id(order.instrument_id)
            if role == "trigger":
                body = modify_trigger_body(
                    order_id=parent,
                    trigger_price=_text(command.trigger_price),
                    limit_price=_text(command.price),
                    qty=_text(command.quantity),
                )
                await self._post_official("/api/v3/trade/modify-strategy-order", body)
            elif role in {"tp", "sl"}:
                body = modify_order_body(
                    category=product_type.value,
                    symbol=raw_symbol,
                    order_id=parent,
                    take_profit=_text(command.price) if role == "tp" else None,
                    stop_loss=_text(command.trigger_price) if role == "sl" else None,
                    stop_limit=_text(command.price) if role == "sl" else None,
                )
                await self._post_official("/api/v3/trade/modify-order", body)
            elif kind == "trailing":
                raise RuntimeError(
                    "Bitget modify-strategy-order does not document trailing-stop fields",
                )
            else:
                body = modify_order_body(
                    category=product_type.value,
                    symbol=raw_symbol,
                    order_id=parent,
                    price=_text(command.price),
                    qty=_text(command.quantity),
                )
                if "price" not in body and "qty" not in body:
                    raise RuntimeError("Bitget modify-order requires a price or a quantity")
                await self._post_official("/api/v3/trade/modify-order", body)
        except Exception as exc:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        self.generate_order_updated(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            quantity=command.quantity or order.quantity,
            price=command.price if command.price is not None else (order.price if order.has_price else None),
            trigger_price=(
                command.trigger_price
                if command.trigger_price is not None
                else (order.trigger_price if order.has_trigger_price else None)
            ),
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_official_order(
        self,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: VenueOrderId | None,
        strategy_id: Any,
    ) -> bool:
        """Cancel a strategy order or clear one preset leg. False leaves the normal cancel path."""
        if venue_order_id is None:
            return False
        kind = self._official_orders().get(venue_order_id.value)
        if kind not in {"tp", "sl", "trigger", "trailing"}:
            return False
        parent, role = _parent_role(venue_order_id.value, kind)
        try:
            if role in {"trigger", "trailing"}:
                await self._post_official("/api/v3/trade/cancel-strategy-order", {"orderId": parent})
            else:
                from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id

                raw_symbol, product_type = parse_bitget_instrument_id(instrument_id)
                body = modify_order_body(
                    category=product_type.value,
                    symbol=raw_symbol,
                    order_id=parent,
                    take_profit="0" if role == "tp" else None,
                    stop_loss="0" if role == "sl" else None,
                )
                await self._post_official("/api/v3/trade/modify-order", body)
        except Exception as exc:
            self._reject_cancel(instrument_id, client_order_id, venue_order_id, strategy_id, str(exc))
            return True
        self.generate_order_canceled(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        return True


def _apply_position(body: dict[str, Any], *, reduce_only: bool, pos_side: str | None) -> None:
    if pos_side:
        body["posSide"] = pos_side
    elif reduce_only:
        body["reduceOnly"] = "yes"


def _activation_price(order: Order) -> Any:
    activation = getattr(order, "activation_price", None)
    if activation not in (None, 0):
        return activation
    return order.trigger_price


def _parent_role(venue_order_id: str, kind: str | None) -> tuple[str, str]:
    if kind in {"tp", "sl"} and ":" in venue_order_id:
        parent, role = venue_order_id.rsplit(":", 1)
        return parent, role
    if kind in {"trigger", "trailing"}:
        return venue_order_id, kind or "trigger"
    return venue_order_id, kind or "book"


def _text(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def asyncio_time_ms() -> int:
    import time
    return int(time.time() * 1000)
