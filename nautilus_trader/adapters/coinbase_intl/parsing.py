"""公开元数据与图表解析：数量以基础币计，不再次乘 contract_size。"""
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

from nautilus_trader.adapters.coinbase_intl.constants import HTTP_BASE_URL
from nautilus_trader.adapters.coinbase_intl.symbol import coinbase_instrument_id, eligible_instrument
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Currency, Price, Quantity


def decimal_value(value: Any, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError(f"Coinbase invalid {name}") from error
    if not result.is_finite() or (positive and result <= 0):
        raise ValueError(f"Coinbase invalid {name}")
    return result


def precision(value: Decimal) -> int:
    return max(0, -int(value.normalize().as_tuple().exponent))


def instrument_from_metadata(row: Mapping[str, Any], ts_init: int) -> CryptoPerpetual:
    """返回 multiplier=1 的 CryptoPerpetual，info 保存原始公开快照及抓取时刻。"""
    if not eligible_instrument(row):
        raise ValueError("Coinbase instrument is not an active crypto USDC linear perpetual")
    tick = decimal_value(row.get("tick_size"), "tick_size", positive=True)
    # 线性合约 contract_size 表示 amount 的基础币步长；lot_size 是合约单位，不重复缩放。
    step = decimal_value(row.get("qty_tick_size", row.get("contract_size")), "size_increment", positive=True)
    minimum = decimal_value(row.get("min_trade_amount"), "min_trade_amount", positive=True)
    if minimum % step:
        raise ValueError("Coinbase min_trade_amount is not a multiple of size_increment")
    maker = decimal_value(row.get("maker_commission"), "maker_commission")
    taker = decimal_value(row.get("taker_commission"), "taker_commission")
    if abs(maker) > 1 or not 0 <= taker <= 1:
        raise ValueError("Coinbase invalid commission rate")
    price_precision, size_precision = precision(tick), precision(step)
    usdc = Currency.from_str("USDC")
    return CryptoPerpetual(
        instrument_id=coinbase_instrument_id(row["instrument_name"]), raw_symbol=Symbol(row["instrument_name"]),
        base_currency=Currency.from_str(row["base_currency"]), quote_currency=usdc, settlement_currency=usdc,
        is_inverse=False, price_precision=price_precision, size_precision=size_precision,
        price_increment=Price(tick, price_precision), size_increment=Quantity(step, size_precision),
        min_quantity=Quantity(minimum, size_precision), multiplier=Quantity.from_int(1),
        margin_init=Decimal(0), margin_maint=Decimal(0), maker_fee=maker, taker_fee=taker,
        ts_event=0, ts_init=ts_init,
        info={"source": HTTP_BASE_URL, "fetched_at_ns": ts_init, "metadata": dict(row),
              "fee_assumption": "gateway_public_instrument_rate"},
    )


def chart_rows(result: Any, step_ms: int, now_ms: int) -> list[tuple]:
    """返回按开盘毫秒排序去重的 (open_ms, O, H, L, C, V)，不补造缺失行情。"""
    if not isinstance(result, dict) or result.get("status") not in {"ok", "no_data"}:
        raise ValueError("Coinbase invalid chart status")
    keys = ("ticks", "open", "high", "low", "close", "volume", "cost")
    arrays = [result.get(key) for key in keys]
    if result["status"] == "no_data" and all(value in (None, []) for value in arrays):
        return []
    if not all(isinstance(value, list) for value in arrays) or len({len(value) for value in arrays}) != 1:
        raise ValueError("Coinbase truncated chart arrays")
    if result["status"] == "no_data":
        raise ValueError("Coinbase no_data contains candles")
    rows = {}
    for values in zip(*arrays):
        timestamp = decimal_value(values[0], "tick")
        if timestamp < 0 or timestamp != timestamp.to_integral_value() or int(timestamp) % step_ms:
            raise ValueError("Coinbase invalid candle open timestamp")
        tick = int(timestamp)
        o, h, l, c = (decimal_value(value, key, positive=True) for key, value in zip(keys[1:5], values[1:5]))
        v, cost = (decimal_value(value, key) for key, value in zip(keys[5:], values[5:]))
        if v < 0 or cost < 0 or not l <= min(o, c) <= max(o, c) <= h:
            raise ValueError("Coinbase invalid OHLCV")
        row = (tick, o, h, l, c, v)
        if tick in rows and rows[tick] != row:
            raise ValueError("Coinbase conflicting duplicate candle")
        if tick + step_ms <= now_ms:
            rows[tick] = row
    return [rows[key] for key in sorted(rows)]
