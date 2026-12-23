"""Aster V3 HTTP：只签名最终发送的表单字节；写请求永不自动重试。"""

from __future__ import annotations

import asyncio
import json
import re
import threading
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from nautilus_trader.adapters.aster.nonce import next_nonce


class _NoRedirect(HTTPRedirectHandler):
    """签名和账户地址不得跟随重定向发送到其他主机。"""

    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


class AsterError(RuntimeError):
    """只暴露交易所错误码，不携带签名 URL、私钥或原始请求。"""

    def __init__(self, code: str, *, unknown: bool = False) -> None:
        super().__init__(f"Aster API error {code}")
        self.venue_code = code
        self.unknown = unknown


def normalize_address(value: str) -> str:
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", value or "") or int(value[2:], 16) == 0:
        raise ValueError("Aster requires a valid main account address")
    return value.lower()


class AsterHttpClient:
    """网络调用在线程中执行；有界响应和超时，私有读与交易使用同一签名实现。"""

    def __init__(self, base_url: str = "https://fapi.asterdex.com", *, account_address: str | None = None,
                 private_key: str | None = None, proxy_url: str | None = None, timeout_secs: float = 10,
                 opener: Any = None) -> None:
        self._base_url = base_url.rstrip("/")
        self.account_address = normalize_address(account_address) if account_address else None
        self._key = private_key
        try:
            # 公共行情和 Research 导入路径不需要钱包签名依赖。
            self.signer = None
            if private_key:
                from eth_account import Account
                self.signer = Account.from_key(private_key).address
        except (ValueError, TypeError):
            raise ValueError("Invalid Aster Agent private key") from None
        if self.signer and self.account_address == self.signer.lower():
            raise ValueError("Aster requires an Agent key, not the main wallet private key")
        self._timeout = timeout_secs
        self._cooldown = 0.0
        self._cooldown_lock = threading.Lock()
        handlers = [_NoRedirect()]
        if proxy_url:
            handlers.append(ProxyHandler({"http": proxy_url, "https": proxy_url}))
        self._open = opener or build_opener(*handlers).open
        self._gate = asyncio.Semaphore(4)

    def signed_body(self, params: dict[str, Any]) -> bytes:
        """返回最终 form bytes；signature 覆盖其前面的完整 querystring。"""
        if not self.account_address or not self.signer or not self._key:
            raise AsterError("credentials_missing")
        from eth_account import Account
        from eth_account.messages import encode_typed_data
        if {"user", "signer", "nonce", "signature"}.intersection(params):
            raise ValueError("Aster authentication fields cannot be overridden")
        message = urlencode({**params, "user": self.account_address, "signer": self.signer,
                             "nonce": str(next_nonce(self.signer.lower()))})
        typed = {"types": {"EIP712Domain": [{"name": "name", "type": "string"},
                   {"name": "version", "type": "string"}, {"name": "chainId", "type": "uint256"},
                   {"name": "verifyingContract", "type": "address"}],
                   "Message": [{"name": "msg", "type": "string"}]}, "primaryType": "Message",
                 "domain": {"name": "AsterSignTransaction", "version": "1", "chainId": 1666,
                            "verifyingContract": "0x" + "0" * 40}, "message": {"msg": message}}
        signature = Account.sign_message(encode_typed_data(full_message=typed), self._key).signature.hex()
        return (message + "&signature=0x" + signature.removeprefix("0x")).encode("ascii")

    async def request(self, method: str, path: str, params: dict[str, Any] | None = None,
                      *, private: bool = False) -> Any:
        async with self._gate:
            return await asyncio.to_thread(self.request_blocking, method, path, params, private=private)

    def request_blocking(self, method: str, path: str, params: dict[str, Any] | None = None,
                         *, private: bool = False) -> Any:
        with self._cooldown_lock:
            if time.monotonic() < self._cooldown:
                raise AsterError("rate_limited", unknown=True)
        if not path.startswith("/fapi/v3/") or "?" in path:
            raise ValueError("Aster requires an explicit V3 endpoint")
        body = self.signed_body(params or {}) if private else urlencode(params or {}).encode("ascii")
        url = self._base_url + path
        data = None
        if method == "GET":
            url += "?" + body.decode("ascii") if body else ""
        else:
            data = body
        request = Request(url, data=data, method=method,
                          headers={"Content-Type": "application/x-www-form-urlencoded"})
        status = 200
        try:
            with self._open(request, timeout=self._timeout) as response:
                raw = response.read(8_000_001)
        except HTTPError as error:
            status = error.code
            raw = error.read(8_000_001)
            if status in {418, 429}:
                try:
                    delay = max(60.0, float(error.headers.get("Retry-After", "60")))
                    if not 0 < delay <= 7 * 86400:
                        delay = 3600.0
                except (TypeError, ValueError):
                    delay = 60.0
                with self._cooldown_lock:
                    self._cooldown = max(self._cooldown, time.monotonic() + delay)
        except (URLError, TimeoutError, OSError):
            raise AsterError("transport_unavailable", unknown=True) from None
        if len(raw) > 8_000_000:
            raise AsterError("response_too_large", unknown=True)
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeError):
            raise AsterError(f"HTTP {status}", unknown=True) from None
        code = str(payload.get("code", "0")) if isinstance(payload, dict) else "0"
        if status >= 300 or code not in {"0", "200"}:
            raise AsterError(code if code != "0" else f"HTTP {status}",
                             unknown=status >= 500 or status in {408, 418, 429} or code in {"-1006", "-1007"})
        return payload
