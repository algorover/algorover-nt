import asyncio
import base64
import gzip
import hashlib
import hmac
import json
from datetime import UTC, datetime
from decimal import Decimal
from itertools import count
from urllib.parse import quote, urlencode

from nautilus_trader.core import nautilus_pyo3 as native


class HtxError(ValueError):
    def __init__(self, code, operation, message):
        self.code = str(code)
        detail = str(message).split("{", 1)[0][:200]
        if any(field in detail.lower() for field in ("accesskey=", "signature=", "api-key=", "api-sign=")):
            detail = "request refused"
        super().__init__(f"HTX {operation} [{self.code}] {detail}")

    @property
    def outcome_unknown(self):
        # V5 6021 与 V6 110600 均为交易所处理超时，回包不证明委托被拒。
        return self.code in {"408", "500", "6021", "110200", "110600"}


def signature(secret, method, host, path, params):
    query = urlencode(sorted(params.items()), quote_via=quote)
    raw = "\n".join((method, host.lower(), path, query)).encode()
    return base64.b64encode(hmac.digest(secret.encode(), raw, hashlib.sha256)).decode()


def stamp():
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")


def single(rows):
    if len(rows) != 1:
        raise ValueError("HTX expected one matching result")
    return rows[0]


def report_rows(value, operation):
    if not isinstance(value, list) or not all(isinstance(row, dict) for row in value):
        raise ValueError(f"HTX incomplete {operation} response")
    return value


def page_cursor(value, previous):
    cursor = str(value)
    if (not cursor.isascii() or not cursor.isdigit() or int(cursor) <= 0
            or (previous is not None and int(cursor) >= int(previous))):
        raise ValueError("HTX invalid or non-advancing history cursor")
    return cursor


class Rest:
    def __init__(self, proxy_url=None, api_key=None, api_secret=None):
        self.proxy_url = proxy_url
        self.api_key = api_key
        self.api_secret = api_secret
        self.http = native.HttpClient(
            proxy_url=proxy_url, timeout_secs=10, default_quota=native.Quota.rate_per_second(15),
            keyed_quotas=[("history", native.Quota.rate_per_second(4)),
                          ("config", native.Quota.rate_per_second(2))],
        )

    def require_key(self):
        if not self.api_key or not self.api_secret:
            raise ValueError("HTX requires an HMAC API key and secret for this environment")

    async def request(self, method, path, *, params=None, body=None, private=False, host=None, quota=None):
        host = host or self.host
        query = {k: str(v) for k, v in (params or {}).items() if v is not None}
        headers = {"Content-Type": "application/json", "Accept-Encoding": "gzip"}
        if private:
            self.require_key()
            self.sign_request(method, host, path, query, headers, stamp())
        url = f"https://{host}{path}"
        if query:
            url += "?" + urlencode(query, quote_via=quote)
        request = self.http.request(
            getattr(native.HttpMethod, method), url, headers=headers,
            body=json.dumps(body, separators=(",", ":")).encode() if body is not None else None,
            keys=[quota] if quota else None,
        )
        reply, = await asyncio.gather(request, return_exceptions=True)
        if isinstance(reply, asyncio.CancelledError):
            raise reply
        if isinstance(reply, BaseException):
            if private:
                raise ConnectionError(f"HTX {host}{path} transport failed ({type(reply).__name__})") from None
            raise reply
        raw = reply.body
        if raw.startswith(b"\x1f\x8b"):
            raw = gzip.decompress(raw)
        if reply.status >= 500:
            raise ConnectionError(f"HTX {path} HTTP {reply.status}")
        if not 200 <= reply.status < 300 and not raw.lstrip().startswith(b"{"):
            raise HtxError(reply.status, path, "HTTP request failed")
        data = self.unwrap(json.loads(raw, parse_float=Decimal), path)
        if not 200 <= reply.status < 300:
            raise HtxError(reply.status, path, "HTTP request failed")
        return data

    async def iter_pages(self, path, params, *, cursor_param, cursor_field):
        previous = None
        params = {**params, "limit": 100}
        while True:
            rows = await self.request("GET", path, params=params, private=True, quota="history")
            rows = report_rows(rows, path)
            yield rows
            if len(rows) < 100:
                return
            previous = page_cursor(rows[-1].get(cursor_field), previous)
            params[cursor_param] = previous

    async def pages(self, path, params, *, cursor_param, cursor_field):
        return [row async for page in self.iter_pages(path, params, cursor_param=cursor_param, cursor_field=cursor_field)
                for row in page]


class Stream:
    def __init__(self, api, private, receive, restored=None, *, url=None):
        self.api = api
        self.private = private
        self.receive = receive
        self.restored = restored
        self.url = url or api.ws_url(private)
        self.channels = set()
        self.pending = {}
        self.sequence = count(1)
        self.socket = None
        self.ready = False
        self.recovery = None
        self.failure = None

    async def start(self, channels):
        self.channels.update(channels)
        self.failure = None
        self.loop = asyncio.get_running_loop()
        self.socket = await native.WebSocketClient.connect(
            loop_=self.loop, config=native.WebSocketConfig(
                url=self.url, headers=[], proxy_url=self.api.proxy_url,
                heartbeat=15 if self.api.text_heartbeat else None,
                heartbeat_msg="ping" if self.api.text_heartbeat else None, idle_timeout_ms=35_000,
            ), handler=lambda raw: self.loop.call_soon_threadsafe(self._frame, raw),
            post_reconnection=lambda: self.loop.call_soon_threadsafe(self._reconnect),
            default_quota=native.Quota.rate_per_second(15),
        )
        await self._restore()

    async def _restore(self):
        self.ready = False
        if self.private:
            await self._send_confirm("auth", self.api.ws_login())
        for channel in sorted(self.channels):
            if channel in self.channels:
                await self._subscription(channel, True)
        if self.restored is not None:
            delay = 1
            while True:
                result, = await asyncio.gather(self.restored(), return_exceptions=True)
                if not isinstance(result, BaseException):
                    self.failure = None
                    break
                temporary = isinstance(result, (ConnectionError, TimeoutError)) or (
                    isinstance(result, HtxError) and (result.outcome_unknown or result.code == "429"))
                if not temporary or self.recovery is None:
                    raise result
                self.failure = result
                self.loop.call_exception_handler({"message": "HTX is retrying account reconciliation", "exception": result})
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
        self.ready = True

    def _reconnect(self):
        if self.socket is None:
            return
        self.ready = False
        self.failure = None
        if self.recovery is not None:
            self.recovery.cancel()
        for future in tuple(self.pending.values()):
            if not future.done():
                future.set_exception(ConnectionError("HTX WebSocket reconnected"))
        self.recovery = self.loop.create_task(self._restore())
        self.recovery.add_done_callback(self._check_task)

    def _check_task(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.ready = False
            self.failure = task.exception()
            self.loop.call_exception_handler({"message": "HTX WebSocket operation failed", "exception": self.failure})

    def healthy(self):
        return self.ready and self.failure is None and self.socket is not None and self.socket.is_active()

    async def change(self, channel, subscribe):
        if subscribe == (channel in self.channels):
            return
        if subscribe:
            self.channels.add(channel)
        else:
            self.channels.remove(channel)
        if self.socket is not None:
            await self._subscription(channel, subscribe)

    async def _subscription(self, channel, subscribe):
        key = str(next(self.sequence))
        await self._send_confirm(key, self.api.ws_subscription(channel, subscribe, key, self.private))

    async def _send_confirm(self, key, message):
        future = self.loop.create_future()
        self.pending[key] = future
        try:
            await self.socket.send_text(json.dumps(message).encode())
            await asyncio.wait_for(future, 10)
        finally:
            if self.pending.get(key) is future:
                self.pending.pop(key)

    def _frame(self, raw):
        handled = False
        try:
            self._dispatch(raw)
            handled = True
        finally:
            if not handled:
                self.ready = False

    def _dispatch(self, raw):
        if self.socket is None:
            return
        if raw.startswith(b"\x1f\x8b"):
            raw = gzip.decompress(raw)
        if raw == b"pong":
            return
        if raw == b"ping":
            task = asyncio.ensure_future(self.socket.send_text(b"pong"))
            task.add_done_callback(self._check_task)
            return
        obj = json.loads(raw, parse_float=Decimal)
        pong = self.api.pong(obj)
        if pong is not None:
            task = asyncio.ensure_future(self.socket.send_text(json.dumps(pong).encode()))
            task.add_done_callback(self._check_task)
            return
        ack = self.api.ws_ack(obj)
        if ack is None:
            self.receive(obj)
            return
        key, error = ack
        future = self.pending.get(key)
        if future is not None and not future.done():
            if error is None:
                future.set_result(obj)
            else:
                future.set_exception(error)
        elif error is not None:
            self.ready = False
            self.failure = error
            raise error

    async def close(self):
        self.ready = False
        if self.recovery is not None:
            self.recovery.cancel()
            await asyncio.gather(self.recovery, return_exceptions=True)
        for future in self.pending.values():
            future.cancel()
        socket, self.socket = self.socket, None
        if socket is not None:
            await socket.disconnect()
