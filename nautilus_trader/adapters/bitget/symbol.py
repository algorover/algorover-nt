"""Bitget symbol helpers: product-suffix encoding and decoding."""

from __future__ import annotations

from nautilus_trader.adapters.bitget.constants import BITGET_VENUE
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol


# Ordered longest-first so `BTCUSDT-USDT-FUTURES` does not match the `-SPOT` branch,
# and mirrors `crates/adapters/bitget/src/common/symbol.rs`.
_PRODUCT_SUFFIXES: tuple[tuple[str, BitgetProductType], ...] = (
    ("-USDT-FUTURES", BitgetProductType.USDT_FUTURES),
    ("-USDC-FUTURES", BitgetProductType.USDC_FUTURES),
    ("-COIN-FUTURES", BitgetProductType.COIN_FUTURES),
    ("-MARGIN", BitgetProductType.MARGIN),
    ("-SPOT", BitgetProductType.SPOT),
)

_POSITION_PRODUCT_TYPES: frozenset[BitgetProductType] = frozenset(
    {
        BitgetProductType.USDT_FUTURES,
        BitgetProductType.USDC_FUTURES,
        BitgetProductType.COIN_FUTURES,
    },
)


def bitget_symbol_from_raw(raw_symbol: str, product_type: BitgetProductType) -> str:
    """
    Return the suffixed Nautilus symbol for a native Bitget symbol.

    Parameters
    ----------
    raw_symbol : str
        The native Bitget API symbol (e.g. `BTCUSDT`).
    product_type : BitgetProductType
        The Bitget product category.

    Returns
    -------
    str

    """
    return f"{raw_symbol.upper()}-{product_type.value}"


def parse_bitget_symbol(symbol: str) -> tuple[str, BitgetProductType]:
    """
    Split a suffixed Bitget symbol into its native symbol and product category.

    Parameters
    ----------
    symbol : str
        The suffixed symbol (e.g. `BTCUSDT-USDT-FUTURES`).

    Returns
    -------
    tuple[str, BitgetProductType]

    Raises
    ------
    ValueError
        If no supported product suffix is present, or the native symbol is empty.

    """
    value = symbol.upper()

    for suffix, product_type in _PRODUCT_SUFFIXES:
        if not value.endswith(suffix):
            continue

        raw_symbol = value[: -len(suffix)]
        if not raw_symbol:
            raise ValueError(f"invalid Bitget symbol '{symbol}': empty native symbol")

        return raw_symbol, product_type

    raise ValueError(f"invalid Bitget symbol '{symbol}': missing product suffix")


def parse_bitget_instrument_id(instrument_id: InstrumentId) -> tuple[str, BitgetProductType]:
    """
    Split a Bitget instrument ID into its native symbol and product category.

    Parameters
    ----------
    instrument_id : InstrumentId
        The instrument ID (e.g. `BTCUSDT-USDT-FUTURES.BITGET`).

    Returns
    -------
    tuple[str, BitgetProductType]

    Raises
    ------
    ValueError
        If the venue is not `BITGET`, or the symbol carries no product suffix.

    """
    if instrument_id.venue != BITGET_VENUE:
        raise ValueError(
            f"invalid venue for Bitget instrument ID {instrument_id}: "
            f"expected {BITGET_VENUE}, was {instrument_id.venue}",
        )

    return parse_bitget_symbol(instrument_id.symbol.value)


def bitget_instrument_id(raw_symbol: str, product_type: BitgetProductType) -> InstrumentId:
    """
    Return the Nautilus instrument ID for a native Bitget symbol.

    Parameters
    ----------
    raw_symbol : str
        The native Bitget API symbol (e.g. `BTCUSDT`).
    product_type : BitgetProductType
        The Bitget product category.

    Returns
    -------
    InstrumentId

    """
    return InstrumentId(
        Symbol(bitget_symbol_from_raw(raw_symbol, product_type)),
        BITGET_VENUE,
    )


def has_positions(product_type: BitgetProductType) -> bool:
    """
    Return whether the product category reports positions.

    Parameters
    ----------
    product_type : BitgetProductType
        The Bitget product category.

    Returns
    -------
    bool

    """
    return product_type in _POSITION_PRODUCT_TYPES
