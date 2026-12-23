import json
import time
from decimal import Decimal

from nautilus_trader.adapters.htx import HTX
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.model.identifiers import InstrumentId, Symbol
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Currency, Price, Quantity


class HtxInstrumentNotListed(ValueError):
    pass


def instrument_id(base):
    return InstrumentId(Symbol(f"{base}-USDT-PERP"), HTX)


def wire_market(identity, environment):
    value = str(identity)
    if not value.endswith("-USDT-PERP.HTX"):
        raise ValueError(f"Unsupported HTX instrument {identity}")
    return value.removesuffix(".HTX") if environment == "demo" else value.removesuffix("-PERP.HTX")


def number(value):
    value = Decimal(str(value))
    if not value.is_finite():
        raise ValueError("HTX non-finite numeric field")
    return value


def instrument(api, row, spec):
    base, name, tick, face, lot, minimum = spec
    if min(tick, face, lot, minimum) <= 0 or minimum % lot:
        raise ValueError(f"HTX invalid contract specification for {name}")
    step = face * lot
    pp = max(0, -tick.normalize().as_tuple().exponent)
    qp = max(0, -step.normalize().as_tuple().exponent)
    usdt = Currency.from_str("USDT")
    return CryptoPerpetual(
        instrument_id=instrument_id(base), raw_symbol=Symbol(name), base_currency=Currency.from_str(base),
        quote_currency=usdt, settlement_currency=usdt, is_inverse=False,
        price_precision=pp, size_precision=qp, price_increment=Price(tick, pp), size_increment=Quantity(step, qp),
        multiplier=Quantity.from_int(1), min_quantity=Quantity(minimum * face, qp),
        margin_init=Decimal(0), margin_maint=Decimal(0), maker_fee=Decimal("0.0002"),
        taker_fee=Decimal("0.0006"), ts_event=0, ts_init=time.time_ns(),
        info={"environment": api.environment, "source": api.host, "contract_size": str(face),
              "lot_contracts": str(lot), "minimum_contracts": str(minimum),
              "metadata": json.loads(json.dumps(row, default=str))},
    )


async def listing(api):
    return sorted(str(instrument_id(spec[0])) for row in await api.instruments() if (spec := api.market(row)))


class HtxInstrumentProvider(InstrumentProvider):
    def __init__(self, api, config=None):
        super().__init__(config=config)
        self.api = api

    async def _load(self, wanted):
        found = set()
        for row in await self.api.instruments():
            spec = self.api.market(row)
            if not spec or (wanted is not None and instrument_id(spec[0]) not in wanted):
                continue
            item = instrument(self.api, row, spec)
            self.add_currency(item.base_currency)
            self.add_currency(item.quote_currency)
            self.add(item)
            found.add(item.id)
        if wanted is not None and wanted - found:
            raise HtxInstrumentNotListed(f"HTX instruments not listed: {sorted(map(str, wanted - found))}")

    async def load_all_async(self, filters=None):
        await self._load(None)

    async def load_ids_async(self, instrument_ids, filters=None):
        await self._load(set(instrument_ids))

    async def load_async(self, instrument_id, filters=None):
        await self._load({instrument_id})


def base_quantity(item, contracts):
    amount = number(contracts) * number(item.info["contract_size"])
    if amount < 0 or amount % item.size_increment.as_decimal():
        raise ValueError(f"HTX invalid contract count on {item.id}")
    return item.make_qty(amount)


def order_size(item, quantity):
    size = quantity.as_decimal()
    if size <= 0 or size % item.size_increment.as_decimal() or size < item.min_quantity.as_decimal():
        raise ValueError(f"HTX order quantity violates contract rules for {item.id}")
    return format(size / number(item.info["contract_size"]), "f")
