import asyncio
import ssl
from contextlib import AsyncExitStack, ExitStack
from urllib.parse import urlsplit

import aiohttp
from coinbase.deribit import DeribitRetailWSClient
from coinbase.deribit.constants import DERIBIT_WS_OPEN_TIMEOUT


class ProxySocket:
    # SDK 在线程中读写，网络和连接资源由节点的事件循环管理。
    def __init__(self, ws, resources):
        self.loop = asyncio.get_running_loop()
        self.ws = ws
        self.resources = resources
        self.close_lock = asyncio.Lock()

    @classmethod
    async def connect(cls, url, proxy_url, tls):
        async with AsyncExitStack() as resources:
            session = await resources.enter_async_context(aiohttp.ClientSession(
                trust_env=False, cookie_jar=aiohttp.DummyCookieJar(),
                timeout=aiohttp.ClientTimeout(total=DERIBIT_WS_OPEN_TIMEOUT),
            ))
            ws = await resources.enter_async_context(session.ws_connect(
                url, proxy=proxy_url, ssl=tls, max_msg_size=1 << 20,
                timeout=aiohttp.ClientWSTimeout(ws_close=5),
            ))
            return cls(ws, resources.pop_all())

    def send(self, data):
        asyncio.run_coroutine_threadsafe(self.ws.send_str(data), self.loop).result()

    def recv(self, timeout=None):
        frame = asyncio.run_coroutine_threadsafe(self.ws.receive(timeout=timeout), self.loop).result()
        if frame.type in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
            return frame.data
        raise ConnectionError(f"Coinbase WebSocket closed ({frame.type.name})") from self.ws.exception()

    def __iter__(self):
        while not self.ws.closed:
            yield self.recv()

    async def _close(self):
        async with self.close_lock:
            await self.resources.aclose()

    def close(self):
        asyncio.run_coroutine_threadsafe(self._close(), self.loop).result()


class RoutedWebSocket(DeribitRetailWSClient):
    def __init__(self, loop, *, api_key, api_secret, proxy_url=None, tls=None, url=None):
        super().__init__(api_key=api_key, api_secret=api_secret, url=url)
        if proxy_url is not None:
            address = urlsplit(proxy_url)
            if address.scheme not in {"http", "https"} or not address.hostname:
                raise ValueError("Coinbase account proxy must be an HTTP or HTTPS URL")
        self.loop = loop
        self.proxy_url = proxy_url
        self.tls = tls if tls is not None else ssl.create_default_context()
        self.connection_count = 0
        self._open_generation = None
        self._subscriptions_generation = None

    @property
    def generation(self):
        return self._gen

    @property
    def connected(self):
        return self._running and self._ws is not None and self._open_generation == self.generation

    @property
    def reader_running(self):
        return self._running

    def _connect_and_auth(self):
        # 此入口同时用于首次连接与重连，鉴权和消息处理交给固定版本的 SDK。
        if self.proxy_url is None:
            super()._connect_and_auth()
        else:
            self._cancel_reauth()
            ws = asyncio.run_coroutine_threadsafe(
                ProxySocket.connect(self.url, self.proxy_url, self.tls), self.loop,
            ).result()
            with ExitStack() as cleanup:
                cleanup.callback(self._close_ws, ws)
                with self._send_lock:
                    self._ws = ws
                if self.is_authenticated:
                    self._handshake_auth()
                cleanup.pop_all()
        self.connection_count += 1
        if not self._running:
            self._open_generation = self.generation

    def _resubscribe(self):
        # 自动重连时，等官方 SDK 确认订阅后才向适配器报告连接就绪。
        super()._resubscribe()
        self._subscriptions_generation = self.generation
        self._open_generation = self.generation

    def sync_channels(self, wanted, callback):
        self.open()
        if not self.connected:
            return None
        generation = self.generation
        with self._sub_lock:
            registered = set(self._subscriptions)
        if obsolete := registered - wanted:
            reply = self.unsubscribe(sorted(obsolete))
            if self._subscriptions_generation == generation and set(reply[self._sub_scope]["result"]) != obsolete:
                raise RuntimeError("Coinbase did not confirm unsubscribe")
        # 显式 open() 保留原回调，但新连接需要重新订阅；自动重连由 SDK 完成。
        if self._subscriptions_generation != generation:
            self._confirm_channels(wanted & registered, None)
        self._confirm_channels(wanted - registered, callback)
        if self.connected and self.generation == generation:
            self._subscriptions_generation = generation
            return generation
        return None

    def _confirm_channels(self, channels, callback):
        if channels:
            reply = self.subscribe(sorted(channels), callback)
            if set(reply[self._sub_scope]["result"]) != channels:
                raise RuntimeError("Coinbase did not confirm every requested channel")
