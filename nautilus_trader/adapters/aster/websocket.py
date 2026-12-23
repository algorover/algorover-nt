"""Aster WS 连接所有者：重连之前撤销健康证据，订阅应答后再执行补查。"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import suppress
from typing import Any

from nautilus_trader.core.nautilus_pyo3 import WebSocketClient, WebSocketConfig


class AsterWebSocketClient:
    """公开连接恢复订阅；私有连接每次打开重新取得 listenKey。"""

    def __init__(self, loop, url, handler, *, proxy_url=None, recovered=None, lost=None,
                 connector=WebSocketClient.connect) -> None:
        self._loop, self._url, self._handler = loop, url, handler
        self._proxy, self._recovered, self._lost = proxy_url, recovered, lost
        self._connector = connector
        self._client: Any = None
        self._streams: set[str] = set()
        self._pending: dict[int, asyncio.Future] = {}
        self._sequence = 0
        self._generation = 0
        self._task = None
        self._closing = False
        self.ready = False
        self._opened_at = 0.0

    @property
    def is_connected(self) -> bool:
        return bool(self._client is not None and self._client.is_active())

    async def connect(self) -> None:
        self._closing = False
        try:
            await self._open()
        except BaseException:
            await self.disconnect()
            raise
        self._task = self._loop.create_task(self._watch())

    def invalidate(self) -> None:
        self.ready = False
        if self._lost:
            self._lost()

    async def disconnect(self) -> None:
        self._closing = True
        self.invalidate()
        if self._task:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self._client:
            await self._client.disconnect()
            self._client = None
        for future in self._pending.values():
            if not future.done():
                future.cancel()
        self._pending.clear()

    async def subscribe(self, stream: str) -> None:
        if stream in self._streams:
            return
        if len(self._streams) >= 256:
            raise ValueError("Aster subscription capacity exceeded")
        self._streams.add(stream)
        if self.is_connected:
            await self._send("SUBSCRIBE", [stream])

    async def unsubscribe(self, stream: str) -> None:
        if stream not in self._streams:
            return
        self._streams.remove(stream)
        if self.is_connected:
            await self._send("UNSUBSCRIBE", [stream])

    async def _send(self, method: str, streams: list[str]) -> None:
        if len(self._pending) >= 16:
            raise ValueError("Aster pending subscription capacity exceeded")
        self._sequence += 1
        identity = self._sequence
        future = self._loop.create_future()
        self._pending[identity] = future
        try:
            await self._client.send_text(json.dumps({"method": method, "params": streams, "id": identity}).encode())
            await asyncio.wait_for(future, 10)
        finally:
            self._pending.pop(identity, None)

    async def _open(self) -> None:
        self.invalidate()
        self._generation += 1
        generation = self._generation
        url = await self._url() if callable(self._url) else self._url + "/ws"
        self._client = await self._connector(loop_=self._loop,
            config=WebSocketConfig(url=url, headers=[], heartbeat=30, reconnect_max_attempts=0,
                                   proxy_url=self._proxy),
            handler=lambda raw: self._loop.call_soon_threadsafe(self._raw, raw, generation))
        self._opened_at = time.monotonic()
        if self._streams:
            await self._send("SUBSCRIBE", sorted(self._streams))
        if self._recovered:
            await self._recovered()
        self.ready = True

    def _raw(self, raw: bytes, generation: int) -> None:
        if generation != self._generation or self._closing:
            return
        try:
            message = json.loads(raw)
            if not isinstance(message, dict):
                raise ValueError("invalid frame")
            if "id" in message:
                pending = self._pending.get(message["id"])
                if pending and not pending.done():
                    if message.get("result") is None and "code" not in message:
                        pending.set_result(None)
                    else:
                        pending.set_exception(RuntimeError("Aster subscription refused"))
                return
            payload = message.get("data", message)
            if payload.get("e") == "listenKeyExpired":
                self.invalidate()
                # 使 watcher 换新 listenKey；旧 socket 此后不能重新证明健康。
                self._opened_at = 0
                return
            self._handler(payload)
        except (ValueError, TypeError, KeyError):
            self.invalidate()

    async def _watch(self) -> None:
        while not self._closing:
            await asyncio.sleep(1)
            if self.is_connected and self.ready and time.monotonic() - self._opened_at < 23 * 3600:
                continue
            self.invalidate()
            try:
                if self._client:
                    await self._client.disconnect()
                    self._client = None
                await self._open()
            except Exception:
                # 网络恢复由有界退避驱动；失败期间始终不允许开仓。
                await asyncio.sleep(5)
