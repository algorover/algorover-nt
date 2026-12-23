"""公开合约名与 Nautilus ID 的可逆映射，保留 1000 等基础币前缀。"""
import re
from collections.abc import Mapping
from typing import Any

from nautilus_trader.model.identifiers import InstrumentId

_PATTERN = re.compile(r"[A-Z0-9]+_USDC-PERPETUAL")


def instrument_name(instrument_id: str) -> str:
    symbol, separator, venue = instrument_id.rpartition(".")
    if not separator or venue != "COINBASE_INTL" or _PATTERN.fullmatch(symbol) is None:
        raise ValueError(f"Invalid Coinbase international instrument: {instrument_id}")
    return symbol


def coinbase_instrument_id(name: str) -> InstrumentId:
    instrument_name(f"{name}.COINBASE_INTL")
    return InstrumentId.from_str(f"{name}.COINBASE_INTL")


def eligible_instrument(row: Mapping[str, Any]) -> bool:
    """只接纳活跃的加密货币 USDC 线性永续，拒绝其它资产类型。"""
    base = row.get("base_currency")
    return (
        isinstance(base, str) and bool(re.fullmatch(r"[A-Z0-9]+", base))
        and row.get("instrument_name") == f"{base}_USDC-PERPETUAL"
        and row.get("is_active") is True and row.get("kind") == "future"
        and row.get("instrument_type") == "linear" and row.get("underlying_type") == "crypto"
        and row.get("quote_currency") == row.get("settlement_currency") == "USDC"
        and row.get("settlement_period") == "perpetual"
    )
