import asyncio
import os
import ssl
from collections.abc import Callable
from importlib import metadata


def require_sdk() -> None:
    package = next(iter(metadata.distributions(name="coinbase-advanced-py")), None)
    if package is None or package.version != "2.0.0rc1":
        raise RuntimeError("Coinbase requires the verified coinbase-advanced-py 2.0.0rc1 SDK")


async def sdk_result(method, **params):
    response = await asyncio.to_thread(method, **params)
    return response.to_dict()["result"]


def private_channels():
    from coinbase.deribit._generated import channels

    return (channels.user_changes_kind_currency_interval("future", "USDC", "100ms"),
            channels.user_portfolio_currency("USDC"))


class CoinbaseRest:
    def __init__(self, proxy_url=None, *, api_key=None, api_secret=None):
        require_sdk()
        from coinbase.deribit import DeribitRetailClient

        self.client = DeribitRetailClient(api_key=api_key, api_secret=decoded_secret(api_secret), timeout=12)
        self.session = self.client._session
        configure_session(self.session, proxy_url)
        self._lock = asyncio.Lock()

    async def read(self, sdk_method, **params):
        async with self._lock:
            return await sdk_result(sdk_method, **params)

    async def close(self):
        async with self._lock:
            await asyncio.to_thread(self.session.close)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        await self.close()


def decoded_secret(value):
    return value.replace("\\n", "\n") if value else value


def certificate_bundle():
    # 只继承证书信任配置；网络路线始终由此账户显式指定。
    return (os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("SSL_CERT_FILE")
            or os.environ.get("CURL_CA_BUNDLE") or ssl.get_default_verify_paths().cafile)


def configure_session(session, proxy_url):
    session.trust_env = False
    session.verify = certificate_bundle() or True
    if proxy_url:
        session.proxies.update({"http": proxy_url, "https": proxy_url})


def trade_scope(result):
    scope = result.get("scope")
    if not isinstance(scope, str):
        return None
    granted = {entry for entry in scope.split() if entry.startswith("trade:")}
    if "trade:read_write" in granted:
        return True
    return False if granted.intersection({"trade:read", "trade:none"}) else None


async def key_trade_permission(ws):
    from coinbase.deribit.auth.token_cache import build_auth_params
    from coinbase.rest import RESTClient

    def read():
        # 会话明确限制为只读时沿用该限制。CDP 密钥权限从 Coinbase 官方接口读取。
        auth = ws.public_auth(**build_auth_params(ws.api_key, ws.api_secret))
        if trade_scope(auth.to_dict()["result"]) is False:
            return False
        client = RESTClient(api_key=ws.api_key, api_secret=ws.api_secret, timeout=12)
        with client.session as session:
            configure_session(session, ws.proxy_url)
            can_trade = getattr(client.get_api_key_permissions(), "can_trade", None)
        return can_trade if type(can_trade) is bool else None

    return await asyncio.to_thread(read)


def permission_refusal(error):
    from coinbase.deribit.errors import DeribitRPCError

    return isinstance(error, DeribitRPCError) and error.code in {13004, 13009, 13021}


class CoinbaseStream:
    def __init__(self, loop, proxy_url, handler: Callable, recovered: Callable, log,
                 *, api_key=None, api_secret=None):
        require_sdk()
        from nautilus_trader.adapters.coinbase_intl.transport import RoutedWebSocket

        self._loop = loop
        self._handler = handler
        self._recovered = recovered
        self._log = log
        self._scope = "private" if api_key is not None else "public"
        self.client = RoutedWebSocket(loop, api_key=api_key, api_secret=decoded_secret(api_secret), proxy_url=proxy_url,
                                      tls=ssl.create_default_context(cafile=certificate_bundle()))
        self._channels = set()
        self._confirmed = None
        self._lock = asyncio.Lock()
        self._repair = None
        self._started = False
        self._next_reopen = 0.0

    @property
    def ready(self):
        return self._started and self.client.connected and self._confirmed == self.client.generation

    @property
    def generation(self):
        return self.client.generation

    async def start(self, channels=()):
        async with self._lock:
            self._started = True
            self._confirmed = None
            self._next_reopen = 0.0
            self._channels.update(channels)
        await self.restore()

    def schedule_restore(self, context=""):
        from coinbase.deribit.constants import DERIBIT_WS_RETRY_CAP

        if not self._started or self.ready or (self._repair is not None and not self._repair.done()):
            return
        if not self.client.connected:
            now = self._loop.time()
            if self.client.reader_running or now < self._next_reopen:
                return
            self._next_reopen = now + DERIBIT_WS_RETRY_CAP
            detail = f" ({context})" if context else ""
            self._log.warning(f"Coinbase {self._scope} WebSocket reader stopped{detail}; reopening through the SDK")
        self._repair = self._loop.create_task(self.restore())
        self._repair.add_done_callback(self._repair_done)

    def invalidate(self):
        self._confirmed = None
        self.schedule_restore()

    def _repair_done(self, task):
        if not task.cancelled() and (error := task.exception()) is not None:
            self._log.warning(f"Coinbase {self._scope} stream recovery failed ({type(error).__name__})")

    def _receive(self, data, channel):
        self._loop.call_soon_threadsafe(self._deliver, self.client.generation, channel, data)

    def _deliver(self, generation, channel, data):
        if not self._started or generation != self.client.generation or channel not in self._channels:
            return
        self._handler(channel, data)

    async def restore(self):
        async with self._lock:
            if not self._started or self.ready:
                return
            self._confirmed = None
            generation = await asyncio.to_thread(self.client.sync_channels, self._channels, self._receive)
            if generation is None or not self._started:
                return
            await self._recovered()
            if self._started and self.generation == generation and self.client.connected:
                self._confirmed = generation
                if self._next_reopen:
                    self._log.info(f"Coinbase {self._scope} WebSocket reopened and recovery completed")
                self._next_reopen = 0.0

    async def _update_channels(self):
        if self.ready:
            previous = self._confirmed
            self._confirmed = None
            generation = await asyncio.to_thread(self.client.sync_channels, self._channels, self._receive)
            if self._started and generation == previous:
                self._confirmed = generation

    async def subscribe(self, channel):
        async with self._lock:
            if channel not in self._channels:
                self._channels.add(channel)
                await self._update_channels()

    async def unsubscribe(self, channel):
        async with self._lock:
            if channel in self._channels:
                self._channels.remove(channel)
                await self._update_channels()

    @property
    def has_channels(self):
        return bool(self._channels)

    async def trade_permission(self):
        return await key_trade_permission(self.client)

    async def close(self):
        self._started = False
        self._confirmed = None
        # 停止后先等在途的 SDK open() 结束，再关闭连接。
        async with self._lock:
            await asyncio.to_thread(self.client.close)
        if self._repair is not None:
            await asyncio.gather(self._repair, return_exceptions=True)
