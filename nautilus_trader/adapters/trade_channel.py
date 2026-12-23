"""Keepalive and recovery for a private trade WebSocket.

The public market socket already sends its own ping and reconnects. A trade
socket that only writes when an order is sent goes idle, and the venue closes
it. REST account queries keep succeeding on the other connection, so a healthy
reconciliation must not be taken as proof that this socket is usable.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import suppress
from typing import Any


# Shorter than the two-minute Bitget idle limit, and the same cadence as the
# public Bitget and Gate.io sockets.
TRADE_PING_INTERVAL_SECS = 15.0


class TradeResultUnconfirmed(Exception):
    """The request may have reached the venue, and a lookup did not settle it."""


def is_websocket_transport_error(error: BaseException) -> bool:
    """True when the failure is the socket, not an order the venue refused."""
    text = str(error).lower()
    return any(
        marker in text
        for marker in (
            "websocket transport error",
            "closed connection",
            "connection reset",
            "websocket closed",
            "is not connected",
        )
    )


def trade_socket_ready(owner: Any) -> bool:
    """True when the private trade socket exists and has not been marked down."""
    guard = getattr(owner, "_trade_channel", None)
    client = getattr(owner, "_ws_client", None)
    if guard is None:
        return client is not None
    return bool(guard.connected and client is not None)


def is_uncertain_trade_result(error: BaseException) -> bool:
    """True when the request was sent, or the socket died, and the outcome is unknown."""
    text = str(error).lower()
    return is_websocket_transport_error(error) or "timed out" in text or "timeout" in text


class TradeChannelGuard:
    """Pings one private trade socket and replaces it after it dies.

    Parameters
    ----------
    owner
        Execution client. Reads and replaces ``_ws_client``, logs, and calls
        ``_connect_ws_trade_client`` to log in again.
    """

    def __init__(self, owner: Any, *, ping_interval: float = TRADE_PING_INTERVAL_SECS) -> None:
        self._owner = owner
        self.ping_interval = ping_interval
        self.connected = False
        self.announced = False
        self._lock: asyncio.Lock | None = None
        self._task: asyncio.Task[None] | None = None
        self._missing_ping_logged = False

    def note(self, connected: bool) -> None:
        """Record the trade socket. After startup this is the client's connected flag."""
        self.connected = connected
        if not self.announced:
            return
        setter = getattr(self._owner, "_set_connected", None)
        if setter is not None:
            setter(connected)

    def start(self) -> None:
        """Begin pinging. Call only after the execution client has finished connecting."""
        self.announced = True
        self.note(self._owner._ws_client is not None)
        self._task = asyncio.get_running_loop().create_task(self._run())

    async def stop(self) -> None:
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self.ping_interval)
            await self.ping_once()

    async def ping_once(self) -> None:
        client = self._owner._ws_client
        if client is None or not self.connected:
            await self.reconnect()
            return
        ping = getattr(client, "ping", None)
        if ping is None:
            if not self._missing_ping_logged:
                self._missing_ping_logged = True
                self._owner._log.warning(
                    "Private trade client cannot send a keepalive ping",
                )
            return
        try:
            await ping()
        except Exception as error:
            self._owner._log.error(f"Private trade channel ping failed: {error}")
            await self.reconnect()

    async def reconnect(self) -> None:
        """Drop the old socket and log in on a new one. One reconnect runs at a time."""
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            self.note(False)
            self._owner._log.warning("Reconnecting private trade channel")
            old = self._owner._ws_client
            self._owner._ws_client = None
            if old is not None:
                close = getattr(old, "close", None)
                if close is not None:
                    try:
                        await close()
                    except Exception as error:
                        self._owner._log.warning(f"Failed to close private trade channel: {error}")
            try:
                await self._owner._connect_ws_trade_client()
            except Exception as error:
                self._owner._log.error(f"Private trade channel reconnect failed: {error}")
                self.note(False)
                return
            self.note(self._owner._ws_client is not None)
            if self.connected:
                self._owner._log.info("Reconnected and authenticated private trade channel")

    async def recover(self, error: BaseException, query: Callable[[], Awaitable[Any]]) -> Any:
        """Reconnect, then look up the original request.

        A lookup failure stays unconfirmed and must not send the request again.
        """
        await self.reconnect()
        try:
            return await query()
        except Exception as query_error:
            raise TradeResultUnconfirmed(str(error)) from query_error
