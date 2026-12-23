"""Unit tests for Kalshi request signing and error mapping."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import base64
import io
import json
import unittest
from urllib.error import HTTPError
from urllib.error import URLError

from nautilus_trader.adapters.kalshi.http import KalshiHttpClient
from nautilus_trader.adapters.kalshi.http import KalshiNotFoundError
from nautilus_trader.adapters.kalshi.http import KalshiRequestError
from nautilus_trader.adapters.kalshi.http import KalshiSigner
from nautilus_trader.adapters.kalshi.http import KalshiTransportError
from nautilus_trader.adapters.kalshi.http import ed25519_seed


SEED = bytes(range(32))
BODY = base64.b64encode(bytes.fromhex("302e020100300506032b657004220420") + SEED).decode()
PEM = f"-----BEGIN PRIVATE KEY-----\n{BODY}\n-----END PRIVATE KEY-----\n"


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class SigningTest(unittest.TestCase):
    def test_seed_survives_every_way_a_store_can_keep_the_pem(self) -> None:
        for text in (PEM, PEM.replace("\n", "\\n"), PEM.replace("\n", " "), PEM.replace("\n", "\r\n")):
            with self.subTest(text=text[:40]):
                self.assertEqual(ed25519_seed(text), SEED)

    def test_other_keys_are_refused(self) -> None:
        rsa_like = "-----BEGIN PRIVATE KEY-----\n" + base64.b64encode(b"x" * 200).decode() + "\n-----END PRIVATE KEY-----"
        for text in (rsa_like, "not base64 !!"):
            with self.subTest(text=text[:20]), self.assertRaises(ValueError):
                ed25519_seed(text)

    def test_signed_text_is_timestamp_method_path(self) -> None:
        signer = KalshiSigner("key", PEM, clock=lambda: 1.5)
        headers = signer.headers("GET", "/trade-api/v2/margin/orders")
        self.assertEqual(headers["KALSHI-ACCESS-KEY"], "key")
        self.assertEqual(headers["KALSHI-ACCESS-TIMESTAMP"], "1500")
        self.assertNotEqual(headers["KALSHI-ACCESS-SIGNATURE"], signer.headers("POST", "/trade-api/v2/margin/orders")["KALSHI-ACCESS-SIGNATURE"])


class RequestTest(unittest.TestCase):
    def _client(self, opener) -> KalshiHttpClient:
        return KalshiHttpClient("https://host/trade-api/v2", "key", PEM, opener=opener)

    def test_query_goes_on_the_url_and_the_signature_covers_the_path_only(self) -> None:
        seen = {}

        def opener(request, timeout):
            seen.update(url=request.full_url, stamp=request.get_header("Kalshi-access-timestamp"),
                        signature=request.get_header("Kalshi-access-signature"))
            return _Response(b'{"ok": true}')

        self.assertEqual(self._client(opener).request_blocking("GET", "/margin/fills", {"limit": 5, "cursor": None}, private=True), {"ok": True})
        self.assertEqual(seen["url"], "https://host/trade-api/v2/margin/fills?limit=5")
        self.assertTrue(seen["signature"])

    def test_failures_are_sorted_by_whether_a_write_may_have_applied(self) -> None:
        def status(code: int, payload: dict | None = None):
            def opener(request, timeout):
                raise HTTPError(request.full_url, code, "x", {}, io.BytesIO(json.dumps(payload or {}).encode()))
            return opener

        def lost(request, timeout):
            raise URLError("timed out")

        conflict = {"error": {"code": "order_already_exists", "message": "dup"}}
        cases = ((status(409, conflict), KalshiRequestError, "order_already_exists"), (status(404), KalshiNotFoundError, None),
                 (status(429), KalshiTransportError, None), (status(503), KalshiTransportError, None), (lost, KalshiTransportError, None))
        for opener, expected, code in cases:
            with self.subTest(expected=expected.__name__, code=code), self.assertRaises(expected) as caught:
                self._client(opener).request_blocking("POST", "/margin/orders", body={}, private=True)
            self.assertEqual(caught.exception.code, code)

    def test_auth_refusals_keep_the_details_that_tell_them_apart(self) -> None:
        # Measured on demo 2026-11-11: a wrong private key and a demo key sent to live share one code.
        for details in ("INCORRECT_API_KEY_SIGNATURE", "NOT_FOUND"):
            payload = {"error": {"code": "authentication_error", "message": "We could not authenticate your request",
                                 "details": details}}

            def opener(request, timeout, payload=payload):
                raise HTTPError(request.full_url, 401, "x", {}, io.BytesIO(json.dumps(payload).encode()))

            with self.subTest(details=details), self.assertRaises(KalshiRequestError) as caught:
                self._client(opener).request_blocking("GET", "/margin/balance", private=True)
            self.assertEqual((caught.exception.status, caught.exception.code, caught.exception.details),
                             (401, "authentication_error", details))
            self.assertIn(details, str(caught.exception))

    def test_a_private_call_without_a_key_fails_before_any_request(self) -> None:
        with self.assertRaises(KalshiRequestError):
            KalshiHttpClient("https://host").request_blocking("GET", "/margin/balance", private=True)
