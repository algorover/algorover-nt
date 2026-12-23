"""Gate.io symbol helpers: product-suffix encoding and decoding."""

from __future__ import annotations

from nautilus_trader.adapters.gateio.constants import GATEIO_VENUE
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol


_PRODUCT_SUFFIXES: tuple[tuple[str, GateioProductType], ...] = (
    ("-PERP", GateioProductType.PERP),
    ("-SPOT", GateioProductType.SPOT),
)


def gateio_symbol_from_raw(raw_symbol: str, product_type: GateioProductType) -> str:
    """Return the suffixed Nautilus symbol for a native Gate contract/pair."""
    return f"{raw_symbol.upper()}-{product_type.value}"


def parse_gateio_symbol(symbol: str) -> tuple[str, GateioProductType]:
    """Split a suffixed Gate.io symbol into native symbol and product category."""
    value = symbol.upper()
    for suffix, product_type in _PRODUCT_SUFFIXES:
        if not value.endswith(suffix):
            continue
        raw_symbol = value[: -len(suffix)]
        if not raw_symbol:
            raise ValueError(f"invalid Gate.io symbol '{symbol}': empty native symbol")
        return raw_symbol, product_type
    raise ValueError(f"invalid Gate.io symbol '{symbol}': missing product suffix")


def parse_gateio_instrument_id(instrument_id: InstrumentId) -> tuple[str, GateioProductType]:
    """Split a Gate.io instrument ID into native symbol and product category."""
    if instrument_id.venue != GATEIO_VENUE:
        raise ValueError(
            f"invalid venue for Gate.io instrument ID {instrument_id}: "
            f"expected {GATEIO_VENUE}, was {instrument_id.venue}",
        )
    return parse_gateio_symbol(instrument_id.symbol.value)


def gateio_instrument_id(raw_symbol: str, product_type: GateioProductType) -> InstrumentId:
    """Return the Nautilus instrument ID for a native Gate symbol."""
    return InstrumentId(
        Symbol(gateio_symbol_from_raw(raw_symbol, product_type)),
        GATEIO_VENUE,
    )
