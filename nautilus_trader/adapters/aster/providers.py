"""从 exchangeInfo 加载 USDT 线性永续，过滤器不能用展示精度替代。"""

from decimal import Decimal

from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.identifiers import InstrumentId, Symbol
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Currency, Money, Price, Quantity


def instrument_from_market(row: dict, *, ts_ns: int = 0) -> CryptoPerpetual:
    """返回合约；普通单/市价单数量步长不兼容时拒绝构造。"""
    if (row.get("contractType") != "PERPETUAL" or row.get("quoteAsset") != "USDT"
            or row.get("marginAsset") != "USDT" or row.get("symbol") != row.get("baseAsset", "") + "USDT"):
        raise ValueError("Unsupported Aster perpetual market")
    filters = {item["filterType"]: item for item in row["filters"]}
    tick = Decimal(filters["PRICE_FILTER"]["tickSize"])
    lot, market = filters["LOT_SIZE"], filters["MARKET_LOT_SIZE"]
    step = Decimal(lot["stepSize"])
    minimum = max(Decimal(item["minQty"]) for item in (lot, market))
    maximum = min(Decimal(item["maxQty"]) for item in (lot, market))
    if (not all(v.is_finite() and v > 0 for v in (tick, step, minimum, maximum))
            or step != Decimal(market["stepSize"]) or minimum % step or maximum < minimum):
        raise ValueError("Incompatible Aster contract filters")
    pp, sp = max(0, -tick.normalize().as_tuple().exponent), max(0, -step.normalize().as_tuple().exponent)
    notional = filters.get("MIN_NOTIONAL", {}).get("notional")
    return CryptoPerpetual(instrument_id=InstrumentId.from_str(f"{row['symbol']}-PERP.ASTER"),
        raw_symbol=Symbol(row["symbol"]), base_currency=Currency.from_str(row["baseAsset"]),
        quote_currency=USDT, settlement_currency=USDT, is_inverse=False,
        price_precision=pp, size_precision=sp, price_increment=Price(tick, pp),
        size_increment=Quantity(step, sp), min_quantity=Quantity(minimum, sp),
        max_quantity=Quantity((maximum // step) * step, sp),
        min_notional=Money(Decimal(str(notional)), USDT) if notional is not None else None,
        margin_init=Decimal(str(row["requiredMarginPercent"])) / 100,
        margin_maint=Decimal(str(row["maintMarginPercent"])) / 100,
        ts_event=ts_ns, ts_init=ts_ns, info=row)


def symbol(instrument_id) -> str:
    parsed = InstrumentId.from_str(str(instrument_id))
    value = parsed.symbol.value
    if parsed.venue.value != "ASTER" or not value.endswith("USDT-PERP"):
        raise ValueError("Unsupported Aster instrument")
    return value.removesuffix("-PERP")


class AsterInstrumentProvider(InstrumentProvider):
    def __init__(self, client, config=None) -> None:
        super().__init__(config=config)
        self._http = client

    async def load_all_async(self, filters=None) -> None:
        await self._load(None)

    async def load_ids_async(self, instrument_ids, filters=None) -> None:
        await self._load({str(item) for item in instrument_ids})

    async def _load(self, wanted) -> None:
        payload = await self._http.request("GET", "/fapi/v3/exchangeInfo")
        rows = payload["symbols"]
        found = set()
        for row in rows:
            identity = f"{row['symbol']}-PERP.ASTER"
            if wanted is not None and identity not in wanted:
                continue
            if row.get("status") != "TRADING" or row.get("quoteAsset") != "USDT" or row.get("contractType") != "PERPETUAL":
                continue
            item = instrument_from_market(row)
            self.add(item)
            self.add_currency(item.base_currency)
            self.add_currency(item.quote_currency)
            found.add(identity)
        if wanted is not None and wanted - found:
            raise ValueError("Aster requested instrument is not trading")
