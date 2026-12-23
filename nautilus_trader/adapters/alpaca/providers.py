"""Alpaca instrument provider."""

from __future__ import annotations

from decimal import Decimal
from typing import Any
from urllib.parse import quote

from nautilus_trader.adapters.alpaca.constants import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.http import AlpacaHttpClient
from nautilus_trader.adapters.alpaca.symbol import alpaca_instrument_id
from nautilus_trader.adapters.alpaca.symbol import is_crypto_symbol
from nautilus_trader.adapters.alpaca.symbol import listing_from_alpaca_payload
from nautilus_trader.adapters.alpaca.symbol import parse_alpaca_instrument_id
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.correctness import PyCondition
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


def _precision_from_increment(value: str | None, default: int) -> int:
    if not value:
        return default
    text = str(value)
    if "." not in text:
        return 0
    return len(text.rstrip("0").split(".", 1)[1])


def _currency(code: str) -> Currency:
    if code.upper() == "USD":
        return USD
    return Currency.from_str(code.upper())


def instrument_from_asset(asset: dict[str, Any], ts_init: int) -> Instrument:
    """Build a Nautilus instrument from an Alpaca asset payload."""
    native = str(asset["symbol"])
    listing = listing_from_alpaca_payload(asset, native)
    instrument_id = alpaca_instrument_id(native, listing)
    if is_crypto_symbol(native):
        base_code, quote_code = native.split("/", 1)
        price_increment = str(asset.get("price_increment") or "0.01")
        size_increment = str(asset.get("min_trade_increment") or asset.get("min_order_size") or "0.0001")
        price_precision = _precision_from_increment(price_increment, 2)
        size_precision = _precision_from_increment(size_increment, 4)
        min_qty = str(asset.get("min_order_size") or size_increment)
        return CurrencyPair(
            instrument_id=instrument_id,
            raw_symbol=Symbol(native),
            base_currency=_currency(base_code),
            quote_currency=_currency(quote_code),
            price_precision=price_precision,
            size_precision=size_precision,
            price_increment=Price.from_str(price_increment),
            size_increment=Quantity.from_str(size_increment),
            ts_event=ts_init,
            ts_init=ts_init,
            min_quantity=Quantity.from_str(min_qty),
            maker_fee=Decimal("0.0015"),
            taker_fee=Decimal("0.0025"),
            info=asset,
        )

    return Equity(
        instrument_id=instrument_id,
        raw_symbol=Symbol(native),
        currency=USD,
        price_precision=2,
        price_increment=Price.from_str("0.01"),
        lot_size=Quantity.from_int(1),
        ts_event=ts_init,
        ts_init=ts_init,
        min_quantity=Quantity.from_int(1),
        maker_fee=Decimal("0"),
        taker_fee=Decimal("0"),
        info=asset,
    )


class AlpacaInstrumentProvider(InstrumentProvider):
    """Load Alpaca equity and crypto instruments over REST."""

    def __init__(
        self,
        client: AlpacaHttpClient,
        config: InstrumentProviderConfig | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client

    async def load_all_async(self, filters: dict | None = None) -> None:
        equities = await self._client.request("get", "/v2/assets", {"asset_class": "us_equity", "status": "active"})
        crypto = await self._client.request("get", "/v2/assets", {"asset_class": "crypto", "status": "active"})
        ts_init = 0
        instruments = [
            instrument_from_asset(asset, ts_init)
            for asset in list(equities or []) + list(crypto or [])
            if asset.get("tradable")
        ]
        self.add_bulk(instruments)

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        if not instrument_ids:
            self._log.warning("No instrument IDs given for loading")
            return
        instruments: list[Instrument] = []
        for instrument_id in instrument_ids:
            PyCondition.equal(instrument_id.venue, ALPACA_VENUE, "instrument_id.venue", "ALPACA")
            native, _listing = parse_alpaca_instrument_id(instrument_id)
            asset = await self._client.request("get", f"/v2/assets/{quote(native, safe='')}")
            instrument = instrument_from_asset(asset, 0)
            if instrument.id != instrument_id:
                raise RuntimeError(
                    f"Alpaca asset {native} resolved to {instrument.id}, not {instrument_id}",
                )
            instruments.append(instrument)
        self.add_bulk(instruments)

    async def load_async(self, instrument_id: InstrumentId, filters: dict | None = None) -> None:
        await self.load_ids_async([instrument_id], filters)
