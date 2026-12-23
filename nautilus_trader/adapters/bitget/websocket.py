"""Bitget Unified Trading Account public WebSocket."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import suppress
from typing import Any

from nautilus_trader.core.nautilus_pyo3 import WebSocketClient
from nautilus_trader.core.nautilus_pyo3 import WebSocketConfig


TOPIC_TICKER = "ticker"
TOPIC_PUBLIC_TRADE = "publicTrade"
TOPIC_BOOKS5 = "books5"
TOPIC_KLINE = "kline"

_PING_INTERVAL_SECS = 15
_PING_TEXT = "ping"
_PONG_TEXT = "pong"


class BitgetWebSocketError(RuntimeError):
    """A Bitget public WebSocket connection failed."""


class BitgetSubscriptionError(BitgetWebSocketError):
    """A Bitget public subscription was rejected or not acknowledged."""


async def _connect_websocket(
    *,
    loop_: asyncio.AbstractEventLoop,
    config: WebSocketConfig,
    handler: Callable[[bytes], None],
    post_reconnection: Callable[[], None],
) -> Any:
    return await WebSocketClient.connect(
        loop_=loop_,
        config=config,
        handler=handler,
        post_reconnection=post_reconnection,
    )


def subscription_key(arg: dict[str, Any]) -> tuple[str, str, str, str]:
    """Identity of one public subscription, including the kline interval when present."""
    return (
        str(arg.get("instType") or ""),
        str(arg.get("topic") or ""),
        str(arg.get("symbol") or ""),
        str(arg.get("interval") or ""),
    )


class BitgetPublicWebSocketClient:
    """One UTA public connection and its market-data subscriptions."""

    def __init__(
        self,
        *,
        loop: asyncio.AbstractEventLoop,
        url: str,
        handler: Callable[[dict[str, Any]], None],
        heartbeat_secs: int = _PING_INTERVAL_SECS,
        subscription_timeout_secs: float = 10.0,
        connector: Callable[..., Awaitable[Any]] = _connect_websocket,
        logger: Any | None = None,
        proxy_url: str | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if heartbeat_secs <= 0:
            raise ValueError("Bitget heartbeat_secs must be positive")
        if subscription_timeout_secs <= 0:
            raise ValueError("Bitget subscription_timeout_secs must be positive")

        self._loop = loop
        self._url = url
        self._handler = handler
        self._heartbeat_secs = heartbeat_secs
        self._subscription_timeout_secs = subscription_timeout_secs
        self._connector = connector
        self._log = logger
        self._proxy_url = proxy_url
        self._clock = clock

        self._subscriptions: dict[tuple[str, str, str, str], dict[str, str]] = {}
        self._pending: dict[
            tuple[str, tuple[str, str, str, str]],
            asyncio.Future[dict[str, Any]],
        ] = {}
        self._client: Any | None = None
        self._lock = asyncio.Lock()
        self._closing = False

    @property
    def url(self) -> str:
        return self._url

    @property
    def is_connected(self) -> bool:
        client = self._client
        return client is not None and client.is_active()

    async def connect(self) -> None:
        async with self._lock:
            if self._client is not None and self._client.is_active():
                return
            self._closing = False
            self._client = await self._connector(
                loop_=self._loop,
                config=WebSocketConfig(
                    url=self._url,
                    headers=[],
                    heartbeat=self._heartbeat_secs,
                    heartbeat_msg=_PING_TEXT,
                    reconnect_max_attempts=None,
                    idle_timeout_ms=60_000,
                    proxy_url=self._proxy_url,
                ),
                handler=self._handle_raw,
                post_reconnection=self._handle_reconnect,
            )

    async def disconnect(self) -> None:
        self._closing = True
        async with self._lock:
            for future in self._pending.values():
                if not future.done():
                    future.cancel()
            self._pending.clear()
            client = self._client
            self._client = None
            if client is not None and not client.is_disconnecting() and not client.is_closed():
                await client.disconnect()

    async def subscribe(self, arg: dict[str, str]) -> None:
        """Subscribe once. A repeated argument is ignored."""
        key = subscription_key(arg)
        async with self._lock:
            if key in self._subscriptions:
                return
            stored = {name: str(value) for name, value in arg.items() if value}
            self._subscriptions[key] = stored
            try:
                await self._send_and_wait("subscribe", stored)
            except Exception:
                self._subscriptions.pop(key, None)
                raise

    async def unsubscribe(self, arg: dict[str, str]) -> None:
        key = subscription_key(arg)
        async with self._lock:
            stored = self._subscriptions.pop(key, None)
            if stored is None:
                return
            try:
                await self._send_and_wait("unsubscribe", stored)
            except Exception:
                self._subscriptions[key] = stored
                raise

    async def _send_and_wait(self, operation: str, arg: dict[str, str]) -> None:
        client = self._client
        if client is None:
            raise BitgetWebSocketError("Bitget public WebSocket is not connected")

        message = {"op": operation, "args": [arg]}
        future: asyncio.Future[dict[str, Any]] = self._loop.create_future()
        pending_key = (operation, subscription_key(arg))
        self._pending[pending_key] = future
        try:
            await client.send_text(json.dumps(message, separators=(",", ":")).encode())
            response = await asyncio.wait_for(future, timeout=self._subscription_timeout_secs)
        except TimeoutError as exc:
            raise BitgetSubscriptionError(
                f"Bitget {arg.get('topic')} {operation} was not acknowledged within "
                f"{self._subscription_timeout_secs:g}s",
            ) from exc
        finally:
            self._pending.pop(pending_key, None)

        if response.get("event") == "error" or response.get("code") not in {None, "0", 0}:
            raise BitgetSubscriptionError(
                f"Bitget {arg.get('topic')} {operation} failed: {response.get('msg') or response}",
            )

    def _handle_raw(self, raw: bytes | str) -> None:
        try:
            text = raw.decode() if isinstance(raw, bytes) else raw
        except UnicodeDecodeError as exc:
            self._log_error(f"Failed to decode Bitget WebSocket message: {exc}")
            return

        stripped = text.strip()
        if stripped in {_PING_TEXT, _PONG_TEXT}:
            if stripped == _PING_TEXT:
                self._loop.call_soon_threadsafe(self._schedule_pong)
            return

        try:
            message = json.loads(stripped)
            if not isinstance(message, dict):
                raise ValueError("response was not an object")
        except (json.JSONDecodeError, ValueError) as exc:
            self._log_error(f"Failed to decode Bitget WebSocket message: {exc}")
            return

        event = str(message.get("event") or "")
        if event in {"subscribe", "unsubscribe", "error"}:
            self._complete_pending(event, message)
            return

        if message.get("data") is not None and self._handler is not None:
            self._handler(message)

    def _complete_pending(self, event: str, message: dict[str, Any]) -> None:
        if event == "error":
            for future in self._pending.values():
                if not future.done():
                    future.set_result(message)
            return

        arg = message.get("arg") if isinstance(message.get("arg"), dict) else {}
        future = self._pending.get((event, subscription_key(arg)))
        if future is None and "interval" not in arg:
            matches = [
                key
                for key in self._pending
                if key[0] == event and key[1][:3] == subscription_key(arg)[:3]
            ]
            if len(matches) == 1:
                future = self._pending.get(matches[0])
        if future is not None and not future.done():
            future.set_result(message)

    def _schedule_pong(self) -> None:
        self._loop.create_task(self._send_pong())

    async def _send_pong(self) -> None:
        async with self._lock:
            client = self._client
            if self._closing or client is None or not client.is_active():
                return
            with suppress(Exception):
                await client.send_text(_PONG_TEXT.encode())

    def _handle_reconnect(self) -> None:
        if self._closing:
            return
        task = self._loop.create_task(self._resubscribe())
        task.add_done_callback(self._on_background_task_done)

    async def _resubscribe(self) -> None:
        async with self._lock:
            if self._closing or self._client is None:
                return
            for arg in list(self._subscriptions.values()):
                await self._send_and_wait("subscribe", arg)
            self._log_info(
                f"Restored {len(self._subscriptions)} Bitget public subscriptions after reconnect",
            )

    def _on_background_task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        if exc := task.exception():
            self._log_error(f"Bitget public resubscription failed: {exc}")

    def _log_info(self, message: str) -> None:
        if self._log is not None:
            self._log.info(message)

    def _log_error(self, message: str) -> None:
        if self._log is not None:
            self._log.error(message)
