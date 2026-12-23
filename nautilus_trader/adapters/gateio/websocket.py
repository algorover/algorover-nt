"""Gate.io USDT futures public WebSocket."""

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


CHANNEL_BOOK_TICKER = "futures.book_ticker"
CHANNEL_TRADES = "futures.trades"
CHANNEL_ORDER_BOOK = "futures.order_book"
CHANNEL_CANDLESTICKS = "futures.candlesticks"
CHANNEL_TICKERS = "futures.tickers"
CHANNEL_PING = "futures.ping"
CHANNEL_PONG = "futures.pong"

# Channels that push while the market is alive. A candlestick subscription alone can sit
# quiet for the whole bar, so it does not prove the socket is still delivering prices.
_FREQUENT_CHANNELS = frozenset({
    CHANNEL_BOOK_TICKER,
    CHANNEL_TRADES,
    CHANNEL_ORDER_BOOK,
    CHANNEL_TICKERS,
})
_MARKET_SILENCE_SECS = 20.0

# Gate returns contract sizes as decimals instead of integers when this header is set.
_SIZE_DECIMAL_HEADER = ("X-Gate-Size-Decimal", "1")
_PING_INTERVAL_SECS = 15


class GateioWebSocketError(RuntimeError):
    """A Gate.io public WebSocket connection failed."""


class GateioSubscriptionError(GateioWebSocketError):
    """A Gate.io public subscription was rejected or not acknowledged."""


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


class GateioPublicWebSocketClient:
    """One public USDT futures connection and its market-data subscriptions."""

    def __init__(
        self,
        *,
        loop: asyncio.AbstractEventLoop,
        url: str,
        handler: Callable[[dict[str, Any]], None],
        heartbeat_secs: int = _PING_INTERVAL_SECS,
        ping_interval_secs: float | None = None,
        subscription_timeout_secs: float = 10.0,
        silence_seconds: float = _MARKET_SILENCE_SECS,
        connector: Callable[..., Awaitable[Any]] = _connect_websocket,
        logger: Any | None = None,
        proxy_url: str | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if heartbeat_secs <= 0:
            raise ValueError("Gate.io heartbeat_secs must be positive")
        if ping_interval_secs is not None and ping_interval_secs <= 0:
            raise ValueError("Gate.io ping_interval_secs must be positive")
        if subscription_timeout_secs <= 0:
            raise ValueError("Gate.io subscription_timeout_secs must be positive")
        if silence_seconds <= 0:
            raise ValueError("Gate.io silence_seconds must be positive")

        self._loop = loop
        self._url = url
        self._handler = handler
        self._heartbeat_secs = heartbeat_secs
        self._ping_interval_secs = float(heartbeat_secs if ping_interval_secs is None else ping_interval_secs)
        self._subscription_timeout_secs = subscription_timeout_secs
        self._silence_seconds = silence_seconds
        self._connector = connector
        self._log = logger
        self._proxy_url = proxy_url
        self._clock = clock
        self._monotonic = monotonic

        self._subscriptions: dict[tuple[str, tuple[str, ...]], list[str]] = {}
        self._pending: dict[tuple[str, str, tuple[str, ...]], asyncio.Future[dict[str, Any]]] = {}
        self._client: Any | None = None
        self._lock = asyncio.Lock()
        self._ping_task: asyncio.Task[None] | None = None
        self._watch_task: asyncio.Task[None] | None = None
        self._pong_wait: asyncio.Future[dict[str, Any]] | None = None
        self._last_market_at = 0.0
        self._quiet_resubscribed = False
        self._reconnecting = False
        self._suppress_reconnect = False
        self._disconnecting = False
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
            if self._disconnecting or (self._client is not None and self._client.is_active()):
                return
            self._closing = False
            self._client = await self._connector(
                loop_=self._loop,
                config=WebSocketConfig(
                    url=self._url,
                    headers=[_SIZE_DECIMAL_HEADER],
                    heartbeat=self._heartbeat_secs,
                    reconnect_max_attempts=None,
                    idle_timeout_ms=60_000,
                    proxy_url=self._proxy_url,
                ),
                handler=self._handle_raw,
                post_reconnection=self._handle_reconnect,
            )
            self._last_market_at = self._monotonic()
        self._ensure_background()

    def _ensure_background(self) -> None:
        if self._ping_task is None or self._ping_task.done():
            self._ping_task = self._loop.create_task(self._ping_loop())
        if self._watch_task is None or self._watch_task.done():
            self._watch_task = self._loop.create_task(self._watch_silence())

    async def disconnect(self) -> None:
        self._closing = True
        self._disconnecting = True
        try:
            self._fail_pong(GateioWebSocketError("Gate.io public WebSocket is closing"))
            for task in (self._ping_task, self._watch_task):
                if task is not None:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
            self._ping_task = None
            self._watch_task = None

            async with self._lock:
                for future in self._pending.values():
                    if not future.done():
                        future.cancel()
                self._pending.clear()
                client = self._client
                self._client = None
                if client is not None and not client.is_disconnecting() and not client.is_closed():
                    await client.disconnect()
        finally:
            self._disconnecting = False

    async def subscribe(self, channel: str, payload: list[str]) -> None:
        """Subscribe once. A repeated payload for the same channel is ignored."""
        key = (channel, tuple(payload))
        async with self._lock:
            if key in self._subscriptions:
                return
            self._subscriptions[key] = list(payload)
            try:
                await self._send_and_wait(channel, "subscribe", payload)
            except Exception:
                self._subscriptions.pop(key, None)
                raise
            # The first push may take a moment. Silence is measured from the ack, not from
            # process start, so a new subscription is not treated as an already-dead stream.
            self._last_market_at = self._monotonic()

    async def unsubscribe(self, channel: str, payload: list[str]) -> None:
        key = (channel, tuple(payload))
        async with self._lock:
            if key not in self._subscriptions:
                return
            self._subscriptions.pop(key)
            try:
                await self._send_and_wait(channel, "unsubscribe", payload)
            except Exception:
                self._subscriptions[key] = list(payload)
                raise

    async def _send_and_wait(self, channel: str, event: str, payload: list[str]) -> None:
        client = self._client
        if client is None:
            raise GateioWebSocketError("Gate.io public WebSocket is not connected")

        message = {
            "time": int(self._clock()),
            "channel": channel,
            "event": event,
            "payload": list(payload),
        }
        future: asyncio.Future[dict[str, Any]] = self._loop.create_future()
        pending_key = (channel, event, tuple(payload))
        self._pending[pending_key] = future
        try:
            await client.send_text(json.dumps(message, separators=(",", ":")).encode())
            response = await asyncio.wait_for(future, timeout=self._subscription_timeout_secs)
        except TimeoutError as exc:
            raise GateioSubscriptionError(
                f"Gate.io {channel} {event} was not acknowledged within "
                f"{self._subscription_timeout_secs:g}s",
            ) from exc
        finally:
            self._pending.pop(pending_key, None)

        error = response.get("error")
        result = response.get("result") if isinstance(response.get("result"), dict) else {}
        status = str(result.get("status") or "")
        if error or status.lower() != "success":
            raise GateioSubscriptionError(
                f"Gate.io {channel} {event} failed: status={status or 'missing'} error={error!r}",
            )

    async def _ping_loop(self) -> None:
        while not self._closing:
            try:
                await asyncio.sleep(self._ping_interval_secs)
                await self._send_ping()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                self._log_error(f"Gate.io public WebSocket ping failed: {exc}")
                await self.force_reconnect()

    async def _send_ping(self) -> None:
        """Send ``futures.ping`` and wait for ``futures.pong``.

        Gate closes a futures socket that stays silent. A protocol Ping is not this keepalive.
        """
        future: asyncio.Future[dict[str, Any]] = self._loop.create_future()
        async with self._lock:
            client = self._client
            if self._closing or client is None or not client.is_active():
                return
            self._pong_wait = future
            payload = json.dumps(
                {"time": int(self._clock()), "channel": CHANNEL_PING},
                separators=(",", ":"),
            ).encode()
            try:
                await client.send_text(payload)
            except Exception:
                self._fail_pong(GateioWebSocketError("Gate.io public WebSocket ping was not sent"))
                raise
        try:
            await asyncio.wait_for(future, timeout=self._subscription_timeout_secs)
        except TimeoutError as exc:
            raise GateioWebSocketError(
                f"Gate.io futures.pong did not arrive within {self._subscription_timeout_secs:g}s",
            ) from exc
        finally:
            if self._pong_wait is future:
                self._pong_wait = None

    async def _watch_silence(self) -> None:
        """Resubscribe when a live channel goes quiet, then reconnect if it stays quiet."""
        while not self._closing:
            try:
                await asyncio.sleep(self._silence_seconds)
                if self._closing or not self._expects_frequent_updates():
                    self._quiet_resubscribed = False
                    continue
                last = self._last_market_at
                age = self._monotonic() - last if last else self._silence_seconds
                if age < self._silence_seconds:
                    self._quiet_resubscribed = False
                    continue
                if not self._quiet_resubscribed:
                    self._quiet_resubscribed = True
                    self._log_error("Gate.io public market data went quiet; resubscribing")
                    try:
                        await self._resubscribe()
                    except Exception as exc:
                        self._log_error(f"Gate.io public resubscription failed: {exc}")
                    continue
                self._log_error("Gate.io public market data still quiet; reconnecting")
                await self.force_reconnect()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                self._log_error(f"Gate.io public market-data watchdog failed: {exc}")

    def _expects_frequent_updates(self) -> bool:
        return any(channel in _FREQUENT_CHANNELS for channel, _payload in self._subscriptions)

    async def force_reconnect(self) -> None:
        """Drop the socket and subscribe again. A quiet stream can stay open on pings alone."""
        if self._closing or self._reconnecting:
            return
        self._reconnecting = True
        self._suppress_reconnect = True
        try:
            async with self._lock:
                client = self._client
                self._client = None
                self._fail_pong(GateioWebSocketError("Gate.io public WebSocket is reconnecting"))
                for future in self._pending.values():
                    if not future.done():
                        future.cancel()
                self._pending.clear()
            if client is not None and not client.is_disconnecting() and not client.is_closed():
                await client.disconnect()
            if self._closing:
                return
            await self.connect()
            await self._resubscribe()
            self._last_market_at = self._monotonic()
            self._quiet_resubscribed = False
        finally:
            self._suppress_reconnect = False
            self._reconnecting = False

    def _fail_pong(self, error: BaseException) -> None:
        future = self._pong_wait
        self._pong_wait = None
        if future is None or future.done():
            return
        future.add_done_callback(self._consume_future)
        future.set_exception(error)

    @staticmethod
    def _consume_future(future: asyncio.Future[Any]) -> None:
        if not future.cancelled():
            future.exception()

    def _handle_raw(self, raw: bytes | str) -> None:
        try:
            text = raw.decode() if isinstance(raw, bytes) else raw
            message = json.loads(text)
            if not isinstance(message, dict):
                raise ValueError("response was not an object")
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            self._log_error(f"Failed to decode Gate.io WebSocket message: {exc}")
            return

        channel = str(message.get("channel") or "")
        event = str(message.get("event") or "")
        if channel == CHANNEL_PING or event == "ping":
            self._loop.create_task(self._reply_pong(message.get("time")))
            return
        if channel == CHANNEL_PONG or event == "pong":
            future = self._pong_wait
            if future is not None and not future.done():
                future.set_result(message)
            return

        if event in {"subscribe", "unsubscribe"}:
            payload = tuple(str(item) for item in message.get("payload") or [])
            future = self._pending.get((channel, event, payload))
            if future is not None and not future.done():
                future.set_result(message)
            return

        error = message.get("error")
        if error:
            self._log_error(f"Gate.io WebSocket error on {channel}: {error}")
            return

        if event in {"update", "all"} and self._handler is not None:
            self._last_market_at = self._monotonic()
            self._quiet_resubscribed = False
            self._handler(message)

    async def _reply_pong(self, echoed_time: Any) -> None:
        try:
            async with self._lock:
                client = self._client
                if self._closing or client is None or not client.is_active():
                    return
                payload = json.dumps(
                    {
                        "time": int(echoed_time) if echoed_time is not None else int(self._clock()),
                        "channel": CHANNEL_PONG,
                    },
                    separators=(",", ":"),
                ).encode()
                await client.send_text(payload)
        except Exception as exc:
            self._log_error(f"Gate.io public WebSocket pong failed: {exc}")

    def _handle_reconnect(self) -> None:
        if self._closing or self._suppress_reconnect:
            return
        task = self._loop.create_task(self._resubscribe())
        task.add_done_callback(self._on_background_task_done)

    async def _resubscribe(self) -> None:
        async with self._lock:
            if self._closing or self._client is None:
                return
            for (channel, payload), _stored in list(self._subscriptions.items()):
                await self._send_and_wait(channel, "subscribe", list(payload))
            self._log_info(
                f"Restored {len(self._subscriptions)} Gate.io public subscriptions after reconnect",
            )

    def _on_background_task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        if exc := task.exception():
            self._log_error(f"Gate.io public resubscription failed: {exc}")

    def _log_info(self, message: str) -> None:
        if self._log is not None:
            self._log.info(message)

    def _log_error(self, message: str) -> None:
        if self._log is not None:
            self._log.error(message)
