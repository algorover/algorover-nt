"""Signed Kalshi REST client for the perpetual-futures (margin) API."""

from __future__ import annotations

import asyncio
import base64
import json
import re
import time
from collections.abc import Callable
from collections.abc import Mapping
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.parse import urlsplit
from urllib.request import ProxyHandler
from urllib.request import Request
from urllib.request import build_opener
from urllib.request import urlopen

from nautilus_trader.core import nautilus_pyo3


# The PKCS#8 wrapper of a raw Ed25519 seed (RFC 8410): this prefix, then the 32-byte seed.
_ED25519_PKCS8_PREFIX = bytes.fromhex("302e020100300506032b657004220420")
_PEM_ARMOR = re.compile(r"-----(BEGIN|END) [A-Z ]+-----")


class KalshiError(RuntimeError):
    """A REST failure. ``status``, ``code`` and ``details`` are the venue's, when it answered.

    ``details`` tells apart refusals that share one code: a 401 ``authentication_error`` carries
    ``INCORRECT_API_KEY_SIGNATURE`` (key id and private key are not a pair) or ``NOT_FOUND`` (no
    such key on this host, such as a demo key sent to live).
    """

    def __init__(self, message: str, *, status: int | None = None, code: str | None = None,
                 details: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.details = details


class KalshiRequestError(KalshiError):
    """The venue answered and refused the request; repeating it unchanged gets the same answer."""


class KalshiNotFoundError(KalshiRequestError):
    """HTTP 404. A read can also return this for an order written a moment ago."""


class KalshiTransportError(KalshiError):
    """No usable answer (timeout, connection failure, 429 or 5xx): a write may or may not have applied."""


def ed25519_seed(private_key: str) -> bytes:
    """
    The 32-byte seed of a PKCS#8 Ed25519 private key.

    Accepts the PEM with real newlines, with literal ``\\n``, or folded onto one line,
    since a credential store or form may not keep line breaks.
    """
    text = _PEM_ARMOR.sub("", private_key.replace("\\n", "\n"))
    try:
        der = base64.b64decode("".join(text.split()), validate=True)
    except ValueError as exc:
        raise ValueError("Kalshi api_secret is not a base64 PEM private key") from exc
    if len(der) != 48 or not der.startswith(_ED25519_PKCS8_PREFIX):
        raise ValueError("Kalshi api_secret must be an Ed25519 PKCS#8 private key")
    return der[len(_ED25519_PKCS8_PREFIX) :]


class KalshiSigner:
    """Builds the three auth headers. The signed text is timestamp + method + path without the query."""

    def __init__(self, api_key: str, api_secret: str, clock: Callable[[], float] = time.time) -> None:
        self.api_key = api_key
        self._seed = ed25519_seed(api_secret)
        self._clock = clock

    def headers(self, method: str, path: str) -> dict[str, str]:
        timestamp = str(int(self._clock() * 1000))
        return {
            "KALSHI-ACCESS-KEY": self.api_key,
            "KALSHI-ACCESS-TIMESTAMP": timestamp,
            "KALSHI-ACCESS-SIGNATURE": nautilus_pyo3.ed25519_signature(self._seed, timestamp + method + path),
        }


class KalshiHttpClient:
    """REST calls run on a worker thread; ``HTTPS_PROXY`` or ``proxy_url`` carries them."""

    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        api_secret: str | None = None,
        proxy_url: str | None = None,
        timeout_secs: float = 15.0,
        opener: Callable[..., Any] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._path_prefix = urlsplit(self._base_url).path
        self._signer = KalshiSigner(api_key, api_secret) if api_key and api_secret else None
        self._timeout_secs = timeout_secs
        if opener is not None:
            self._open = opener
        elif proxy_url:
            self._open = build_opener(ProxyHandler({"http": proxy_url, "https": proxy_url})).open
        else:
            self._open = urlopen

    @property
    def has_credentials(self) -> bool:
        return self._signer is not None

    async def request(
        self,
        method: str,
        path: str,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        private: bool = False,
        timeout_secs: float | None = None,
    ) -> Any:
        return await asyncio.to_thread(self.request_blocking, method, path, params, body, private, timeout_secs)

    def request_blocking(
        self,
        method: str,
        path: str,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        private: bool = False,
        timeout_secs: float | None = None,
    ) -> Any:
        query = {key: value for key, value in (params or {}).items() if value is not None}
        url = self._base_url + path + (f"?{urlencode(query)}" if query else "")
        headers = {"Accept": "application/json", "User-Agent": "algorover-kalshi/1"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if private:
            if self._signer is None:
                raise KalshiRequestError("Kalshi private request needs api_key and api_secret")
            headers.update(self._signer.headers(method, self._path_prefix + path))
        request = Request(
            url,
            method=method,
            headers=headers,
            data=json.dumps(body).encode() if body is not None else None,
        )
        try:
            with self._open(request, timeout=timeout_secs or self._timeout_secs) as response:
                raw = response.read()
        except HTTPError as exc:
            raise _http_failure(method, path, exc.code, exc.read()) from None
        except OSError as exc:
            raise KalshiTransportError(f"Kalshi {method} {path} failed: {exc}") from exc
        return json.loads(raw) if raw else None


def _http_failure(method: str, path: str, status: int, raw: bytes) -> KalshiError:
    code = message = details = None
    try:
        error = json.loads(raw).get("error") or {}
        code, message, details = error.get("code"), error.get("message"), error.get("details")
    except (ValueError, AttributeError):
        message = raw[:200].decode(errors="replace")
    # 只保留交易所的文本细分原因，不把任意嵌套响应对象带入异常。
    details = details if isinstance(details, str) and details else None
    text = f"Kalshi {method} {path} returned {status} {code or ''}: {message or ''}".strip()
    if details:
        text = f"{text} ({details})"
    if status == 429 or status >= 500:
        return KalshiTransportError(text, status=status, code=code, details=details)
    if status == 404:
        return KalshiNotFoundError(text, status=status, code=code, details=details)
    return KalshiRequestError(text, status=status, code=code, details=details)
