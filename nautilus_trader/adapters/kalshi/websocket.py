"""Kalshi margin WebSocket transport: signed handshake, subscriptions, reconnect."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import suppress
from typing import Any
from urllib.parse import urlsplit

from nautilus_trader.adapters.kalshi.http import KalshiSigner
from nautilus_trader.core.nautilus_pyo3 import WebSocketClient
from nautilus_trader.core.nautilus_pyo3 import WebSocketConfig


# Client ping frames keep a quiet private connection open: pings from the venue were not seen in practice.
_HEARTBEAT_SECS = 20
_WATCH_INTERVAL_SECS = 1.0
_RECONNECT_DELAY_SECS = 2.0


class KalshiWebSocketClient:
    """
    One authenticated connection and the channels it should carry.

    The signature in the handshake headers carries a timestamp, so a reconnect has to sign again
    and the native client cannot reconnect on its own. A watcher opens a fresh connection when
    the current one drops, restores every subscription, then calls ``on_reconnect`` so the owner
    can catch up on what it missed.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        url: str,
        signer: KalshiSigner,
        handler: Callable[[dict[str, Any]], None],
        on_reconnect: Callable[[], None] | None = None,
        proxy_url: str | None = None,
        logger: Any | None = None,
        connector: Callable[..., Awaitable[Any]] = WebSocketClient.connect,
        on_subscribed: Callable[[], None] | None = None,
    ) -> None:
        self._loop = loop
        self._url = url
        self._signer = signer
        self._handler = handler
        self._on_reconnect = on_reconnect
        self._proxy_url = proxy_url
        self._log = logger
        self._connector = connector
        self._on_subscribed = on_subscribed
        self._client: Any | None = None
        self._watcher: asyncio.Task[None] | None = None
        self._closing = False
        self._next_id = 0
        # channel -> subscribed tickers (empty for the private channels, which take none)
        self._channels: dict[str, set[str]] = {}
        self._sids: dict[str, int] = {}
        self._request_channels: dict[int, str] = {}

    @property
    def is_connected(self) -> bool:
        return self._client is not None and self._client.is_active()

    async def connect(self) -> None:
        self._closing = False
        await self._open()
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

    async def subscribe(self, channel: str, ticker: str | None = None) -> None:
        tickers = self._channels.get(channel)
        if tickers is not None and (ticker is None or ticker in tickers):
            return
        if tickers is None:
            self._channels[channel] = {ticker} if ticker else set()
            if self.is_connected:
                await self._send_subscribe(channel, self._channels[channel])
        else:
            tickers.add(ticker)
            if self.is_connected:
                await self._send_update(channel, "add_markets", [ticker])

    async def unsubscribe(self, channel: str, ticker: str) -> None:
        tickers = self._channels.get(channel)
        if tickers is None or ticker not in tickers:
            return
        tickers.discard(ticker)
        if self.is_connected:
            await self._send_update(channel, "delete_markets", [ticker])

    async def request_snapshot(self, ticker: str) -> None:
        """Ask for a fresh order book snapshot; ``seq`` keeps counting on the same subscription."""
        if self.is_connected:
            await self._send_update("orderbook_delta", "get_snapshot", [ticker])

    async def _open(self) -> None:
        path = urlsplit(self._url).path
        config = WebSocketConfig(
            url=self._url,
            headers=list(self._signer.headers("GET", path).items()),
            heartbeat=_HEARTBEAT_SECS,
            reconnect_max_attempts=0,
            proxy_url=self._proxy_url,
        )
        self._sids.clear()
        self._request_channels.clear()
        self._client = await self._connector(loop_=self._loop, config=config, handler=self._handle_raw)
        for channel, tickers in self._channels.items():
            await self._send_subscribe(channel, tickers)

    async def _watch(self) -> None:
        while not self._closing:
            await asyncio.sleep(_WATCH_INTERVAL_SECS)
            if self.is_connected:
                continue
            self._warn("Kalshi WebSocket dropped; reconnecting")
            if self._client is not None:
                with suppress(Exception):
                    await self._client.disconnect()
                self._client = None
            try:
                await self._open()
            except Exception as exc:
                self._warn(f"Kalshi WebSocket reconnect failed: {exc}")
                await asyncio.sleep(_RECONNECT_DELAY_SECS)
                continue
            if self._on_reconnect is not None:
                self._on_reconnect()

    async def _send_subscribe(self, channel: str, tickers: set[str]) -> None:
        params: dict[str, Any] = {"channels": [channel]}
        if tickers:
            params["market_tickers"] = sorted(tickers)
        request_id = await self._send("subscribe", params)
        self._request_channels[request_id] = channel

    async def _send_update(self, channel: str, action: str, tickers: list[str]) -> None:
        sid = self._sids.get(channel)
        if sid is None:
            self._warn(f"Kalshi {action} for {tickers} skipped: {channel} is not subscribed yet")
            return
        await self._send("update_subscription", {"sids": [sid], "market_tickers": tickers, "action": action})

    async def _send(self, command: str, params: dict[str, Any]) -> int:
        self._next_id += 1
        payload = {"id": self._next_id, "cmd": command, "params": params}
        await self._client.send_text(json.dumps(payload).encode())
        return self._next_id

    def _handle_raw(self, raw: bytes) -> None:
        try:
            message = json.loads(raw)
        except ValueError:
            self._warn(f"Ignoring a Kalshi WebSocket frame that is not JSON: {raw[:120]!r}")
            return
        kind = message.get("type")
        if kind == "subscribed":
            body = message.get("msg") or {}
            self._sids[str(body.get("channel"))] = int(body.get("sid"))
            if self._on_subscribed is not None:
                self._on_subscribed()
            return
        if kind == "error":
            self._warn(f"Kalshi WebSocket error: {message.get('msg')}")
            return
        self._handler(message)

    def _warn(self, text: str) -> None:
        if self._log is not None:
            self._log.warning(text)
