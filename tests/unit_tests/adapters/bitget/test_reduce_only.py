"""Bitget reduce-only orders are futures-only and must be forwarded."""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.identifiers import InstrumentId


def _order(instrument_id: str, *, reduce_only: bool) -> SimpleNamespace:
    return SimpleNamespace(
        instrument_id=InstrumentId.from_str(instrument_id),
        order_type=OrderType.LIMIT,
        is_quote_quantity=False,
        is_reduce_only=reduce_only,
        type_string=lambda: "LIMIT",
    )


class BitgetReduceOnlyTests(unittest.TestCase):
    def client(self) -> BitgetExecutionClient:
        execution = BitgetExecutionClient.__new__(BitgetExecutionClient)
        execution._ws_client = object()
        return execution

    def test_futures_reduce_only_is_accepted_for_submission(self) -> None:
        reason = self.client()._validate_order(
            _order("BTCUSDT-USDT-FUTURES.BITGET", reduce_only=True),  # type: ignore[arg-type]
        )
        self.assertIsNone(reason)

    def test_spot_reduce_only_is_rejected(self) -> None:
        reason = self.client()._validate_order(
            _order("BTCUSDT-SPOT.BITGET", reduce_only=True),  # type: ignore[arg-type]
        )
        self.assertIn("UNSUPPORTED_REDUCE_ONLY", reason or "")
