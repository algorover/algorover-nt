"""Alpaca instrument ID encoding: `{native}:{listing}.ALPACA`."""

from __future__ import annotations

from nautilus_trader.adapters.alpaca.constants import ALPACA_VENUE
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol


def is_crypto_symbol(native: str) -> bool:
    """Return whether the Alpaca native symbol is a crypto pair."""
    return "/" in native


def parse_alpaca_symbol(symbol: str) -> tuple[str, str]:
    """
    Split `{native}:{listing}` into the Alpaca symbol and listing venue.

    Parameters
    ----------
    symbol : str
        The Nautilus symbol (e.g. `AAPL:NASDAQ` or `BTC/USD:CRYPTO`).
        The listing segment is Alpaca's `exchange` field written as-is.

    """
    native, separator, listing = symbol.rpartition(":")
    if not separator or not native or not listing:
        raise ValueError(
            f"invalid Alpaca symbol '{symbol}': expected '{{native}}:{{listing}}'",
        )
    return native, listing


def parse_alpaca_instrument_id(instrument_id: InstrumentId) -> tuple[str, str]:
    """Split an Alpaca instrument ID into native symbol and listing venue."""
    if instrument_id.venue != ALPACA_VENUE:
        raise ValueError(
            f"invalid venue for Alpaca instrument ID {instrument_id}: "
            f"expected {ALPACA_VENUE}, was {instrument_id.venue}",
        )
    return parse_alpaca_symbol(instrument_id.symbol.value)


def listing_from_alpaca_payload(payload: dict, native: str) -> str:
    """Return the listing venue from an Alpaca asset, position, or order payload."""
    exchange = payload.get("exchange")
    if exchange:
        text = str(exchange)
        if text and text not in {"us_equity", "crypto"}:
            return text
    return "CRYPTO" if is_crypto_symbol(native) else "NASDAQ"


def alpaca_instrument_id(native: str, listing: str) -> InstrumentId:
    """Return the Nautilus instrument ID for an Alpaca symbol and listing."""
    if not native or not listing:
        raise ValueError("Alpaca native symbol and listing are required")
    return InstrumentId(Symbol(f"{native}:{listing}"), ALPACA_VENUE)
