"""Bithumb market codes and Nautilus instrument ids.

The venue writes ``KRW-BTC`` (quote, then base). The catalog writes ``BTC-KRW.BITHUMB``.
"""

from __future__ import annotations

from nautilus_trader.model.identifiers import InstrumentId


def market_code(base: str, quote: str) -> str:
    """The venue symbol, quote first."""
    return f"{quote.upper()}-{base.upper()}"


def split_market(market: str) -> tuple[str, str]:
    """``KRW-BTC`` as ``(base, quote)``."""
    quote, separator, base = str(market).strip().upper().partition("-")
    if not separator or not quote or not base or "-" in base:
        raise ValueError(f"Bithumb market {market!r} is not QUOTE-BASE")
    return base, quote


def instrument_id_from_market(market: str) -> InstrumentId:
    base, quote = split_market(market)
    return InstrumentId.from_str(f"{base}-{quote}.BITHUMB")


def market_from_instrument_id(instrument_id: InstrumentId | str) -> str:
    text = str(instrument_id)
    symbol, separator, venue = text.rpartition(".")
    if separator != "." or venue != "BITHUMB":
        raise ValueError(f"{text!r} is not a Bithumb instrument id")
    base, dash, quote = symbol.partition("-")
    if not dash or not base or not quote or "-" in quote:
        raise ValueError(f"{text!r} is not BASE-QUOTE.BITHUMB")
    return market_code(base, quote)


def currencies_from_instrument_id(instrument_id: InstrumentId | str) -> tuple[str, str]:
    """``(order_currency, payment_currency)`` for the legacy private API."""
    base, quote = split_market(market_from_instrument_id(instrument_id))
    return base, quote
