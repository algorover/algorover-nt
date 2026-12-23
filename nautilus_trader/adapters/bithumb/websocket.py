"""Public Bithumb websocket. Private order streams need a JWT key this adapter does not use."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import suppress
from typing import Any

from nautilus_trader.core.nautilus_pyo3 import WebSocketClient
from nautilus_trader.core.nautilus_pyo3 import WebSocketConfig


_HEARTBEAT_SECS = 30
_WATCH_INTERVAL_SECS = 1.0
_RECONNECT_DELAY_SECS = 2.0


class BithumbWebSocketClient:
    """One public connection. A reconnect signs nothing and sends the subscription again."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        url: str,
        handler: Callable[[dict[str, Any]], None],
        proxy_url: str | None = None,
        logger: Any | None = None,
        connector: Callable[..., Awaitable[Any]] = WebSocketClient.connect,
    ) -> None:
        self._loop = loop
        self._url = url
        self._handler = handler
        # urllib already follows https_proxy. The websocket must use the same proxy or it connects directly.
        self._proxy_url = proxy_url or os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
        self._log = logger
        self._connector = connector
        self._client: Any | None = None
        self._watcher: asyncio.Task[None] | None = None
        self._closing = False
        self._trades: set[str] = set()
        self._books: set[str] = set()

    @property
    def is_connected(self) -> bool:
        return self._client is not None and self._client.is_active()

    async def connect(self) -> None:
        self._closing = False
        await self._open()
        if self._watcher is None:
            self._watcher = self._loop.create_task(self._watch())

    async def disconnect(self) -> None:
        self._closing = True
        if self._watcher is not None:
            self._watcher.cancel()
            with suppress(asyncio.CancelledError):
                await self._watcher
            self._watcher = None
        if self._client is not None:
            with suppress(Exception):
                await self._client.disconnect()
            self._client = None

    async def subscribe_trades(self, market: str) -> None:
        self._trades.add(market)
        await self._send_subscription()

    async def subscribe_orderbook(self, market: str) -> None:
        self._books.add(market)
        await self._send_subscription()

    async def unsubscribe_trades(self, market: str) -> None:
        self._trades.discard(market)
        await self._send_subscription()

    async def unsubscribe_orderbook(self, market: str) -> None:
        self._books.discard(market)
        await self._send_subscription()

    async def _open(self) -> None:
        config = WebSocketConfig(
            url=self._url,
            headers=[],
            heartbeat=_HEARTBEAT_SECS,
            reconnect_max_attempts=0,
            proxy_url=self._proxy_url,
        )
        self._client = await self._connector(loop_=self._loop, config=config, handler=self._handle_raw)
        await self._send_subscription()

    async def _watch(self) -> None:
        while not self._closing:
            await asyncio.sleep(_WATCH_INTERVAL_SECS)
            if self.is_connected:
                continue
            if self._log is not None:
                self._log.warning("Bithumb public WebSocket dropped; reconnecting")
            if self._client is not None:
                with suppress(Exception):
                    await self._client.disconnect()
                self._client = None
            try:
                await self._open()
            except Exception as exc:
                if self._log is not None:
                    self._log.warning(f"Bithumb public WebSocket reconnect failed: {exc}")
                await asyncio.sleep(_RECONNECT_DELAY_SECS)

    async def _send_subscription(self) -> None:
        if not self.is_connected:
            return
        body: list[dict[str, Any]] = [{"ticket": f"algorover-{uuid.uuid4()}"}]
        if self._trades:
            body.append({"type": "trade", "codes": sorted(self._trades), "isOnlyRealtime": True})
        if self._books:
            body.append({"type": "orderbook", "codes": sorted(self._books)})
        body.append({"format": "DEFAULT"})
        if len(body) == 2:
            return
        await self._client.send_text(json.dumps(body).encode())

    def _handle_raw(self, raw: bytes) -> None:
        if raw in {b"PING", b"PONG"}:
            return
        try:
            message = json.loads(raw)
        except ValueError:
            if self._log is not None:
                self._log.warning(f"Ignoring a Bithumb frame that is not JSON: {raw[:120]!r}")
            return
        if isinstance(message, dict):
            self._handler(message)
