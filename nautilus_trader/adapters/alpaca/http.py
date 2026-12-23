"""Minimal Alpaca REST client used by the Python adapter."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.parse import urljoin
from urllib.request import Request

from nautilus_trader.adapters._urllib_proxy import urlopen
from nautilus_trader.adapters.alpaca.constants import ALPACA_DATA_BASE_URL
from nautilus_trader.adapters.alpaca.constants import ALPACA_LIVE_BASE_URL
from nautilus_trader.adapters.alpaca.constants import ALPACA_PAPER_BASE_URL


class AlpacaHttpError(RuntimeError):
    """An Alpaca HTTP request failed."""


class AlpacaHttpClient:
    """Synchronous REST helper; call from async code via `request`."""

    def __init__(
        self,
        api_key: str | None,
        api_secret: str | None,
        *,
        demo: bool,
        base_url: str | None = None,
        data_url: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.api_key = api_key
        self.api_secret = api_secret
        self.demo = demo
        self.base_url = (base_url or (ALPACA_PAPER_BASE_URL if demo else ALPACA_LIVE_BASE_URL)).rstrip("/")
        self.data_url = (data_url or ALPACA_DATA_BASE_URL).rstrip("/")
        self.timeout = timeout

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if self.api_key and self.api_secret:
            headers["APCA-API-KEY-ID"] = self.api_key
            headers["APCA-API-SECRET-KEY"] = self.api_secret
        return headers

    def _open(self, method: str, url: str, body: dict[str, Any] | None = None) -> Any:
        payload = None if body is None else json.dumps(body).encode("utf-8")
        request = Request(url, data=payload, headers=self._headers(), method=method)
        try:
            with urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise AlpacaHttpError(f"{method} {url} failed: {exc.code} {detail}") from exc
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))

    def get(self, path: str, params: dict[str, Any] | None = None, *, data: bool = False) -> Any:
        root = self.data_url if data else self.base_url
        query = urlencode({key: value for key, value in (params or {}).items() if value is not None})
        url = urljoin(f"{root}/", path.lstrip("/"))
        if query:
            url = f"{url}?{query}"
        return self._open("GET", url)

    def post(self, path: str, body: dict[str, Any]) -> Any:
        return self._open("POST", urljoin(f"{self.base_url}/", path.lstrip("/")), body)

    def delete(self, path: str) -> Any:
        return self._open("DELETE", urljoin(f"{self.base_url}/", path.lstrip("/")))

    def patch(self, path: str, body: dict[str, Any]) -> Any:
        return self._open("PATCH", urljoin(f"{self.base_url}/", path.lstrip("/")), body)

    async def request(self, method: str, *args: Any, **kwargs: Any) -> Any:
        func = getattr(self, method)
        return await asyncio.to_thread(func, *args, **kwargs)
