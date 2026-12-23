"""Lazy, credential-explicit wrapper around the official Longbridge Python SDK."""

from __future__ import annotations

import asyncio
from importlib import import_module
from typing import Any
from urllib.parse import quote

from nautilus_trader.adapters.longbridge.config import LongbridgeDataClientConfig
from nautilus_trader.adapters.longbridge.config import LongbridgeExecClientConfig
from nautilus_trader.adapters.longbridge.enums import resolve_longbridge_api_credentials


class LongbridgeQuoteClient:
    """Expose stable string-based quote operations without importing the SDK eagerly."""

    def __init__(self, context: Any, http_client: Any, openapi: Any) -> None:
        self._context = context
        self._http_client = http_client
        self._openapi = openapi

    @classmethod
    def create(
        cls,
        config: LongbridgeDataClientConfig,
        loop: asyncio.AbstractEventLoop,
    ) -> LongbridgeQuoteClient:
        """Create SDK contexts from explicit credentials, never a working-directory env file."""
        environment = config.resolved_environment()
        app_key, app_secret, access_token = resolve_longbridge_api_credentials(
            config.app_key,
            config.app_secret,
            config.access_token,
            demo=environment.is_demo,
        )
        if not app_key or not app_secret or not access_token:
            raise ValueError(
                "Longbridge requires app_key, app_secret, and access_token for market data",
            )
        try:
            openapi = import_module("longbridge.openapi")
        except ImportError as exc:
            raise RuntimeError("Longbridge SDK is not installed in this runtime") from exc
        sdk_config = openapi.Config.from_apikey(
            app_key,
            app_secret,
            access_token,
            http_url=config.http_url,
            quote_ws_url=config.quote_ws_url,
            enable_overnight=config.enable_overnight,
            push_candlestick_mode=openapi.PushCandlestickMode.Confirmed,
            enable_print_quote_packages=False,
            enable_papertrading=environment.is_demo,
        )
        context = openapi.AsyncQuoteContext.create(sdk_config, loop)
        http_client = openapi.HttpClient.from_apikey(
            app_key,
            app_secret,
            access_token,
            http_url=config.http_url,
        )
        return cls(context, http_client, openapi)

    async def static_info(self, symbols: list[str]) -> list[Any]:
        return await self._context.static_info(symbols)

    async def grid_info(self, symbol: str) -> Any:
        payload = await self._http_client.request_async(
            "get",
            f"/v1/orders/info?symbol={quote(symbol, safe='')}",
        )
        if isinstance(payload, dict) and "data" in payload:
            return payload["data"]
        return payload

    def set_on_depth(self, callback: Any) -> None:
        self._context.set_on_depth(callback)

    def set_on_trades(self, callback: Any) -> None:
        self._context.set_on_trades(callback)

    def set_on_candlestick(self, callback: Any) -> None:
        self._context.set_on_candlestick(callback)

    async def subscribe(self, symbols: list[str], kinds: list[str]) -> None:
        await self._context.subscribe(
            symbols,
            [getattr(self._openapi.SubType, kind) for kind in kinds],
        )

    async def unsubscribe(self, symbols: list[str], kinds: list[str]) -> None:
        await self._context.unsubscribe(
            symbols,
            [getattr(self._openapi.SubType, kind) for kind in kinds],
        )

    async def subscribe_candlesticks(self, symbol: str, period: str) -> list[Any]:
        return await self._context.subscribe_candlesticks(
            symbol,
            getattr(self._openapi.Period, period),
            self._openapi.TradeSessions.Intraday,
        )

    async def unsubscribe_candlesticks(self, symbol: str, period: str) -> None:
        await self._context.unsubscribe_candlesticks(
            symbol,
            getattr(self._openapi.Period, period),
        )

    async def history_candlesticks(
        self,
        symbol: str,
        period: str,
        *,
        count: int,
        end: Any,
    ) -> list[Any]:
        return await self._context.history_candlesticks_by_offset(
            symbol,
            getattr(self._openapi.Period, period),
            self._openapi.AdjustType.NoAdjust,
            False,
            count,
            end,
            self._openapi.TradeSessions.Intraday,
        )


class LongbridgeTradeClient:
    """Expose the supported stock execution subset through stable Python values."""

    def __init__(self, context: Any, openapi: Any) -> None:
        self._context = context
        self._openapi = openapi

    @classmethod
    def create(
        cls,
        config: LongbridgeExecClientConfig,
        loop: asyncio.AbstractEventLoop,
    ) -> LongbridgeTradeClient:
        environment = config.resolved_environment()
        app_key, app_secret, access_token = resolve_longbridge_api_credentials(
            config.app_key,
            config.app_secret,
            config.access_token,
            demo=environment.is_demo,
        )
        if not app_key or not app_secret or not access_token:
            raise ValueError(
                "Longbridge requires app_key, app_secret, and access_token for execution",
            )
        try:
            openapi = import_module("longbridge.openapi")
        except ImportError as exc:
            raise RuntimeError("Longbridge SDK is not installed in this runtime") from exc
        sdk_config = openapi.Config.from_apikey(
            app_key,
            app_secret,
            access_token,
            http_url=config.http_url,
            quote_ws_url=config.quote_ws_url,
            trade_ws_url=config.trade_ws_url,
            enable_overnight=config.enable_overnight,
            enable_print_quote_packages=False,
            enable_papertrading=environment.is_demo,
        )
        return cls(openapi.AsyncTradeContext.create(sdk_config, loop), openapi)

    def set_on_order_changed(self, callback: Any) -> None:
        self._context.set_on_order_changed(callback)

    async def subscribe_private(self) -> None:
        await self._context.subscribe([self._openapi.TopicType.Private])

    async def unsubscribe_private(self) -> None:
        await self._context.unsubscribe([self._openapi.TopicType.Private])

    async def account_balance(self) -> list[Any]:
        return await self._context.account_balance()

    async def stock_positions(self, symbols: list[str] | None = None) -> Any:
        return await self._context.stock_positions(symbols=symbols)

    async def today_orders(
        self,
        *,
        symbol: str | None = None,
        order_id: str | None = None,
    ) -> list[Any]:
        return await self._context.today_orders(symbol=symbol, order_id=order_id)

    async def history_orders(
        self,
        *,
        symbol: str | None = None,
        start_at: Any = None,
        end_at: Any = None,
    ) -> list[Any]:
        return await self._context.history_orders(
            symbol=symbol,
            start_at=start_at,
            end_at=end_at,
        )

    async def today_executions(
        self,
        *,
        symbol: str | None = None,
        order_id: str | None = None,
    ) -> list[Any]:
        return await self._context.today_executions(symbol=symbol, order_id=order_id)

    async def history_executions(
        self,
        *,
        symbol: str | None = None,
        start_at: Any = None,
        end_at: Any = None,
    ) -> list[Any]:
        return await self._context.history_executions(
            symbol=symbol,
            start_at=start_at,
            end_at=end_at,
        )

    async def submit_order(
        self,
        *,
        symbol: str,
        order_type: str,
        side: str,
        quantity: Any,
        time_in_force: str,
        price: Any = None,
        remark: str,
        request_id: str,
    ) -> Any:
        return await self._context.submit_order(
            symbol=symbol,
            order_type=getattr(self._openapi.OrderType, order_type),
            side=getattr(self._openapi.OrderSide, side),
            submitted_quantity=quantity,
            time_in_force=getattr(self._openapi.TimeInForceType, time_in_force),
            submitted_price=price,
            remark=remark,
            client_request_id=request_id,
        )

    async def replace_order(
        self,
        order_id: str,
        *,
        quantity: Any,
        price: Any = None,
        remark: str | None = None,
    ) -> None:
        await self._context.replace_order(
            order_id=order_id,
            quantity=quantity,
            price=price,
            remark=remark,
        )

    async def cancel_order(self, order_id: str) -> None:
        await self._context.cancel_order(order_id)
