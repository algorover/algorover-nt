"""urllib through an HTTPS proxy: TLS to the proxy, CONNECT, then TLS to the target inside that tunnel.

urllib always reaches a proxy over plain TCP, whatever the scheme of the proxy URL says, so a proxy
that only listens for TLS resets the connection. Adapters with a blocking urllib client open their
requests with :func:`urlopen` here, which behaves like ``urllib.request.urlopen`` and only takes
over when the proxy configured for an HTTPS request is itself HTTPS.
"""

from __future__ import annotations

import base64
import functools
import http.client
import io
import socket
import ssl
from typing import Any
from urllib.parse import unquote
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler
from urllib.request import ProxyHandler
from urllib.request import Request
from urllib.request import build_opener
from urllib.request import getproxies
from urllib.request import proxy_bypass
from urllib.request import urlopen as _urlopen


_BUFFER_BYTES = 64 * 1024
_MAX_TUNNEL_RESPONSE_BYTES = 16 * 1024


@functools.lru_cache(maxsize=1)
def _default_context() -> ssl.SSLContext:
    return ssl.create_default_context()


class _TunnelledTls:
    """
    A TLS session to the target, carried inside the TLS connection to the proxy.

    ``ssl`` cannot wrap an ``SSLSocket`` again, so the inner session runs on memory buffers and this
    class gives ``http.client`` the socket calls it uses. Like a socket, the connection stays open
    until both it and the response reading from it are closed.
    """

    def __init__(self, outer: ssl.SSLSocket, context: ssl.SSLContext, server_hostname: str) -> None:
        self._outer = outer
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._tls = context.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
        self._readers = 0
        self._closed = False
        self._call(self._tls.do_handshake)

    def _flush(self) -> None:
        data = self._outgoing.read()
        if data:
            self._outer.sendall(data)

    def _call(self, action: Any, *args: Any) -> Any:
        while True:
            try:
                result = action(*args)
            except ssl.SSLWantReadError:
                self._flush()
                data = self._outer.recv(_BUFFER_BYTES)
                if data:
                    self._incoming.write(data)
                else:
                    self._incoming.write_eof()
            else:
                self._flush()
                return result

    def recv(self, size: int) -> bytes:
        try:
            return self._call(self._tls.read, size)
        except (ssl.SSLZeroReturnError, ssl.SSLEOFError):
            return b""

    def sendall(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            view = view[self._call(self._tls.write, view) :]

    def settimeout(self, timeout: float | None) -> None:
        self._outer.settimeout(timeout)

    def makefile(self, *_args: Any, **_kwargs: Any) -> io.BufferedReader:
        self._readers += 1
        return io.BufferedReader(_TunnelledReader(self))

    def _release_reader(self) -> None:
        self._readers -= 1
        self._close_when_unused()

    def close(self) -> None:
        self._closed = True
        self._close_when_unused()

    def _close_when_unused(self) -> None:
        if self._closed and self._readers <= 0:
            self._outer.close()


class _TunnelledReader(io.RawIOBase):
    def __init__(self, connection: _TunnelledTls) -> None:
        super().__init__()
        self._connection = connection

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        data = self._connection.recv(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def close(self) -> None:
        if not self.closed:
            self._connection._release_reader()
        super().close()


def _open_tunnel(stream: socket.socket, target: str, authorization: str | None) -> None:
    request = f"CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n"
    if authorization is not None:
        request += f"Proxy-Authorization: Basic {authorization}\r\n"
    stream.sendall(f"{request}\r\n".encode("latin-1"))
    answer = b""
    while b"\r\n\r\n" not in answer:
        data = stream.recv(4096)
        if not data:
            raise OSError("Proxy closed the connection during CONNECT")
        answer += data
        if len(answer) > _MAX_TUNNEL_RESPONSE_BYTES:
            raise OSError("Proxy CONNECT response too large")
    status = answer.split(b"\r\n", 1)[0].decode("latin-1")
    if status.split(" ")[1:2] != ["200"]:
        # Only the status line: the proxy URL may carry credentials.
        raise OSError(f"Tunnel connection failed: {status}")


class _TlsProxyConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, *, proxy_url: str, proxy_context: ssl.SSLContext, **kwargs: Any) -> None:
        super().__init__(host, **kwargs)
        parts = urlsplit(proxy_url)
        self._proxy_address = (parts.hostname or "", parts.port or 443)
        self._proxy_context = proxy_context
        self._proxy_authorization = None
        if parts.username is not None:
            secret = f"{unquote(parts.username)}:{unquote(parts.password or '')}"
            self._proxy_authorization = base64.b64encode(secret.encode()).decode("ascii")

    def connect(self) -> None:
        stream = socket.create_connection(self._proxy_address, self.timeout, self.source_address)
        try:
            stream = self._proxy_context.wrap_socket(stream, server_hostname=self._proxy_address[0])
            _open_tunnel(stream, f"{self.host}:{self.port}", self._proxy_authorization)
            self.sock = _TunnelledTls(stream, self._context, self.host)
        except BaseException:
            stream.close()
            raise


class TlsProxyHandler(HTTPSHandler):
    """Send HTTPS requests through the HTTPS proxy ``proxy_url``; verifies the proxy and the target."""

    def __init__(self, proxy_url: str, context: ssl.SSLContext | None = None) -> None:
        super().__init__(context=context or _default_context())
        self._connection = functools.partial(
            _TlsProxyConnection,
            proxy_url=proxy_url,
            proxy_context=context or _default_context(),
        )

    def https_open(self, req: Request) -> Any:
        return self.do_open(self._connection, req, context=self._context)


def tls_proxy_opener(proxy_url: str) -> Any:
    """An opener for the HTTPS proxy ``proxy_url``, whatever the process proxy settings say."""
    return build_opener(ProxyHandler({}), TlsProxyHandler(proxy_url))


def urlopen(request: Request, timeout: float | None = None) -> Any:
    """``urllib.request.urlopen``, except that an HTTPS proxy from the process settings works."""
    parts = urlsplit(request.full_url)
    proxy_url = getproxies().get("https", "")
    if parts.scheme == "https" and urlsplit(proxy_url).scheme == "https" and not proxy_bypass(parts.hostname or ""):
        return tls_proxy_opener(proxy_url).open(request, timeout=timeout)
    return _urlopen(request, timeout=timeout)
