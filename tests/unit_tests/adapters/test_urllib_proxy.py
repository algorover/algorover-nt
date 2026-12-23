"""urllib through an HTTPS proxy: a TLS listener answers CONNECT and relays to a TLS target."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import base64
import json
import os
import select
import socket
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.request import Request

from nautilus_trader.adapters import _urllib_proxy
from nautilus_trader.adapters.alpaca.http import AlpacaHttpClient
from nautilus_trader.adapters.alpaca.http import AlpacaHttpError


CERTIFICATE = """\
-----BEGIN CERTIFICATE-----
MIIDJzCCAg+gAwIBAgIUUyKWK9YgxE57LuKq+ajg4x5NbDowDQYJKoZIhvcNAQEL
BQAwFDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTAzMTE2MDczN1oYDzIxMjYx
MDA3MTYwNzM3WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwggEiMA0GCSqGSIb3DQEB
AQUAA4IBDwAwggEKAoIBAQDKXLj1jDCMfcHGQ7093rWPrymL357BA8m19STUSgrv
z7Opupf719cyuWCxSd1Sshn6haitrd6sPBho/f89xWtZRe30t34ou57DP7OCy0+k
itNy0AVPilcpS9yXT/G6pLuPmtmpyU+UXPWrsrNC/Nc3+KeRfzfCWurowuYrsvY7
MLN9EHUGQLxaJ9aCu4oSZKWTpzCCcXjildFfKkb1MjnmzkeAPKkMnqNOt3JfKi0w
h2a00ORfX+zf+bwxVnH8SffBfx4bl5+GSZiC0VYWHo3cBDk33BJ+iQLZcbntsIor
nM1EwJp3AnUIgdR5+UoLs1R95ZJzhqahJ0gSSWP6ENaFAgMBAAGjbzBtMB0GA1Ud
DgQWBBQb4TCzBs482+GtwwRvQMBvsBfu3DAfBgNVHSMEGDAWgBQb4TCzBs482+Gt
wwRvQMBvsBfu3DAPBgNVHRMBAf8EBTADAQH/MBoGA1UdEQQTMBGCCWxvY2FsaG9z
dIcEfwAAATANBgkqhkiG9w0BAQsFAAOCAQEAtlAbIQz2jc89cQcZ+xml+yChS1N3
Ejk2O4ivklMcsWQjnXkBgum7EV2f4V20woCSkITbm103CzYs3l4QXY7NhjBu6vn2
vdwVvAFOcF8HqUKEdaPIsURKKwsqo9km4C4gIBMwvRoEGz2+oaTTfk8n/CqfClmD
NPnGQrvD+6f/nepIkfqKi8Qk6X/Y2BZ8FMC8I4AY3rsXjJ3/JcSpm6HcQun7StSc
QaaXXY2pj1K2GKuvD9IcDJmXXl+88bNjN5g8kdQiTH2ZUE9YInPyXzccFIakl/4a
PG8H9wesK+suGgLBq5sHrO4fPX5f8nT+zVR4CXoOba89efq+Nij46Fxn3Q==
-----END CERTIFICATE-----
"""
PRIVATE_KEY = """\
-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDKXLj1jDCMfcHG
Q7093rWPrymL357BA8m19STUSgrvz7Opupf719cyuWCxSd1Sshn6haitrd6sPBho
/f89xWtZRe30t34ou57DP7OCy0+kitNy0AVPilcpS9yXT/G6pLuPmtmpyU+UXPWr
srNC/Nc3+KeRfzfCWurowuYrsvY7MLN9EHUGQLxaJ9aCu4oSZKWTpzCCcXjildFf
Kkb1MjnmzkeAPKkMnqNOt3JfKi0wh2a00ORfX+zf+bwxVnH8SffBfx4bl5+GSZiC
0VYWHo3cBDk33BJ+iQLZcbntsIornM1EwJp3AnUIgdR5+UoLs1R95ZJzhqahJ0gS
SWP6ENaFAgMBAAECggEANXQjuVz0MBBCANzA3th27kLvPw7tUP/upt1gAqGiXPFo
/HMZFYHQywnTxFEGIQOBwD7RLTuJ38YqDoXVh9wfvJ+vuR5FOX5B9EJd6TVKTuUK
8L+JP5cD6hkrZl7MNCiykL7vMx3FoyOhE18rYg0GzrakkNbhhDne5mghQ7bMuxpr
7KQ8pjQZ3gSrpxXHxs6fvscSDET51szyd/wCKb8JrhBMfLIUr1qaJmjnoGJx3vmH
DdkZqsO1vc3p7QKZ6S58LcUyu7k9X36pzbmEvfWWxg3z3JiMcBznXN7DZQMGFHq0
PbCm5L9X1IYQqwzowfONnbLjOa75hg0kOIOLv9ZvywKBgQD6Vx346s9Cew+h9Xmv
4I1Lby+ihlSn6C7aFbn441jzXu7ydDJgd5+Cly4HccKscrLmqKE41k4/wKJXHcJd
CDG1JTx0CSDi6UOVi0SjUErPQAKgjvRVP261arxlw2ZYga84QgSrIErC3b0ywhzW
/NYAN3KbHSk6Qfr8wLpEEwUxxwKBgQDO7+y+KHXUfVxtMWGamSStU1rJlQ49xLBA
J7Fxe52slIvAIEERIOZ4D63TKaYj9rSnc6HkKP6A820yNRZbTXOyEfGp7svAMEXl
6vuIqELk4NU9y4orJ6Tm60HWzfDb9AxJKlKjAVvJzM6+Z6pZ3JLohvI/EnxXd//Y
ZHgDw1C1UwKBgQCdxT+ve5SpqlL82G8bh+Kkkusre4to0qyMZzrwf5+0qbTf+pkx
MNLHg63PpUNyWUskkUwiPPXNugLV8nxnE134cwI5gvNF7orYeZAFePncydOeCtoz
y6ljDmSzocUjrH+YbgrxKoXTb9noXmu8llXshwVkeqlb/O9IUdJSSsZwSwKBgBH5
DJrHcNRvvuNM8qk2u9TB9JSleYMr3hL0X5j3n44pqKmbI4uVS+8JjZNVfrSI7M/O
XzUtykzw138Q1UxAwdepb0/PCas7hhad/hK0anrufBbN4sY0v0G/FQzO/ihcXeTM
5Dh8GbjBLQOkhUsguTGw5sFLnbkLFxF4SGQrRos5AoGBAOXotTfmrne5OrpHpiFQ
UAy10GA5nwsQZWm7CglBikCXCtan1kuMm2pYQdCl9Nl4jg3aozq83cdNtu11YB+P
2IYIWjfP4GdPmWGzPHVBRINLcFJzgs3nUSJhB2JcfrGrDO0RI/WtBDaIzfZLqlFx
zbmwjduQw2SJjKApmMs483ko
-----END PRIVATE KEY-----
"""


def trusting_context() -> ssl.SSLContext:
    """A client context that trusts only the fixture certificate."""
    context = ssl.create_default_context(cadata=CERTIFICATE)
    return context


def server_context() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.TemporaryDirectory() as directory:
        certificate, key = Path(directory) / "certificate.pem", Path(directory) / "key.pem"
        certificate.write_text(CERTIFICATE, encoding="ascii")
        key.write_text(PRIVATE_KEY, encoding="ascii")
        context.load_cert_chain(certificate, key)
    return context


class _Listener:
    def __init__(self, *, tls: bool) -> None:
        self._context = server_context() if tls else None
        self._socket = socket.create_server(("127.0.0.1", 0))
        self.port = self._socket.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self._socket.accept()
            except OSError:
                return
            threading.Thread(target=self._accepted, args=(connection,), daemon=True).start()

    def _accepted(self, connection: socket.socket) -> None:
        try:
            if self._context is not None:
                connection = self._context.wrap_socket(connection, server_side=True)
            self.handle(connection)
        except OSError:
            pass
        finally:
            connection.close()

    def handle(self, connection: socket.socket) -> None:
        raise NotImplementedError

    def close(self) -> None:
        self._socket.close()


def _read_head(connection: socket.socket) -> bytes:
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = connection.recv(4096)
        if not chunk:
            break
        data += chunk
    return data


class HttpsTarget(_Listener):
    """Answers every request with ``status`` and ``body`` over TLS, and remembers what it was asked."""

    def __init__(self, *, status: int = 200, body: bytes = b'{"ok": true}') -> None:
        self.status, self.body = status, body
        self.requests: list[bytes] = []
        super().__init__(tls=True)

    def handle(self, connection: socket.socket) -> None:
        self.requests.append(_read_head(connection))
        connection.sendall(b"HTTP/1.1 %d Status\r\nContent-Type: application/json\r\nContent-Length: %d\r\n"
                           b"Connection: close\r\n\r\n%s" % (self.status, len(self.body), self.body))


class ForwardProxy(_Listener):
    """CONNECT proxy. ``target_port`` replaces the requested port so any host name reaches the fixture."""

    def __init__(self, *, tls: bool, target_port: int | None = None, connect_status: int = 200) -> None:
        self.target_port, self.connect_status = target_port, connect_status
        self.connects: list[str] = []
        self.authorizations: list[str] = []
        super().__init__(tls=tls)

    def handle(self, connection: socket.socket) -> None:
        head = _read_head(connection).decode("latin-1")
        self.connects.append(head.split(" ")[1] if " " in head else head)
        for line in head.split("\r\n"):
            if line.lower().startswith("proxy-authorization: basic "):
                self.authorizations.append(base64.b64decode(line.split(" ")[2]).decode())
        connection.sendall(b"HTTP/1.1 %d Tunnel\r\n\r\n" % self.connect_status)
        if self.connect_status != 200 or self.target_port is None:
            return
        with socket.create_connection(("127.0.0.1", self.target_port), timeout=5) as upstream:
            self._relay(connection, upstream)

    @staticmethod
    def _relay(left: socket.socket, right: socket.socket) -> None:
        while True:
            pending = [left] if isinstance(left, ssl.SSLSocket) and left.pending() else []
            readable = pending or select.select([left, right], [], [], 5)[0]
            if not readable:
                return
            for source in readable:
                data = source.recv(65536)
                if not data:
                    return
                (right if source is left else left).sendall(data)


class UrlopenTests(unittest.TestCase):
    def fixtures(self, *, status: int = 200, connect_status: int = 200) -> tuple[ForwardProxy, HttpsTarget]:
        target = HttpsTarget(status=status)
        proxy = ForwardProxy(tls=True, target_port=target.port, connect_status=connect_status)
        self.addCleanup(target.close)
        self.addCleanup(proxy.close)
        for patcher in (
            patch.object(_urllib_proxy, "_default_context", return_value=trusting_context()),
            patch.dict(os.environ, {"HTTPS_PROXY": f"https://user:secret@localhost:{proxy.port}", "NO_PROXY": ""}),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        os.environ.pop("https_proxy", None)
        os.environ.pop("no_proxy", None)
        return proxy, target

    def test_goes_through_the_proxy_with_tls_on_both_hops(self) -> None:
        proxy, target = self.fixtures()
        with _urllib_proxy.urlopen(Request("https://localhost/path?x=1"), timeout=5) as response:
            self.assertEqual(json.loads(response.read()), {"ok": True})
        self.assertEqual(proxy.connects, ["localhost:443"])
        self.assertEqual(proxy.authorizations, ["user:secret"])
        self.assertIn(b"GET /path?x=1 HTTP/1.1", target.requests[0])

    def test_large_body_arrives_whole(self) -> None:
        _proxy, target = self.fixtures()
        target.body = b"x" * (2 * 1024 * 1024)
        with _urllib_proxy.urlopen(Request("https://localhost/"), timeout=5) as response:
            self.assertEqual(response.read(), target.body)

    def test_a_post_body_reaches_the_target(self) -> None:
        _proxy, target = self.fixtures()
        request = Request("https://localhost/orders", data=b'{"a": 1}', method="POST")
        with _urllib_proxy.urlopen(request, timeout=5) as response:
            response.read()
        self.assertIn(b"POST /orders HTTP/1.1", target.requests[0])

    def test_http_errors_stay_http_errors(self) -> None:
        self.fixtures(status=451)
        with self.assertRaises(HTTPError) as caught:
            _urllib_proxy.urlopen(Request("https://localhost/"), timeout=5)
        self.assertEqual(caught.exception.code, 451)
        caught.exception.close()

    def test_a_refused_tunnel_never_names_the_proxy_credentials(self) -> None:
        self.fixtures(connect_status=403)
        with self.assertRaises(URLError) as caught:
            _urllib_proxy.urlopen(Request("https://localhost/"), timeout=5)
        self.assertIn("403", str(caught.exception))
        self.assertNotIn("secret", str(caught.exception))

    def test_an_untrusted_target_is_refused(self) -> None:
        proxy, _target = self.fixtures()
        strict = ssl.create_default_context()
        with self.assertRaises(URLError):
            _urllib_proxy.build_opener(
                _urllib_proxy.ProxyHandler({}),
                _urllib_proxy.TlsProxyHandler(f"https://localhost:{proxy.port}", strict),
            ).open("https://localhost/", timeout=5)

    def test_no_proxy_and_plain_proxies_stay_with_urllib(self) -> None:
        for environment in ({"NO_PROXY": "localhost"}, {"HTTPS_PROXY": "http://localhost:1"}):
            self.fixtures()
            with patch.dict(os.environ, environment), patch.object(_urllib_proxy, "_urlopen") as plain:
                _urllib_proxy.urlopen(Request("https://localhost/"), timeout=5)
            plain.assert_called_once()


class AdapterClientTests(unittest.TestCase):
    def fixtures(self, *, status: int = 200) -> ForwardProxy:
        target = HttpsTarget(status=status)
        proxy = ForwardProxy(tls=True, target_port=target.port)
        self.addCleanup(target.close)
        self.addCleanup(proxy.close)
        for patcher in (
            patch.object(_urllib_proxy, "_default_context", return_value=trusting_context()),
            patch.dict(os.environ, {"HTTPS_PROXY": f"https://localhost:{proxy.port}", "NO_PROXY": ""}),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        os.environ.pop("no_proxy", None)
        return proxy

    def test_alpaca_requests_use_the_https_proxy(self) -> None:
        proxy = self.fixtures()
        client = AlpacaHttpClient("key", "secret", demo=True, base_url="https://localhost")
        self.assertEqual(client.get("/v2/account"), {"ok": True})
        self.assertEqual(proxy.connects, ["localhost:443"])

    def test_alpaca_errors_keep_their_type(self) -> None:
        self.fixtures(status=403)
        client = AlpacaHttpClient("key", "secret", demo=True, base_url="https://localhost")
        with self.assertRaises(AlpacaHttpError):
            client.get("/v2/account")


if __name__ == "__main__":
    unittest.main()
