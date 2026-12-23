"""Load Bithumb spot instruments from the public market list and the KRW ticker."""

from __future__ import annotations

from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.parsing import instrument_from_market
from nautilus_trader.adapters.bithumb.symbol import instrument_id_from_market
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import CurrencyPair


class BithumbInstrumentProvider(InstrumentProvider):
    """KRW spot pairs. BTC-quoted markets are a different book and are not loaded."""

    def __init__(
        self,
        client: BithumbHttpClient,
        config: InstrumentProviderConfig | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client

    async def load_all_async(self, filters: dict | None = None) -> None:
        del filters
        markets = await self._client.public_get("/v1/market/all", {"isDetails": "true"})
        ticker = await self._client.public_get("/public/ticker/ALL_KRW")
        self._load(markets, ticker, None)

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        del filters
        if not instrument_ids:
            self._log.warning("No instrument IDs given for loading")
            return
        markets = await self._client.public_get("/v1/market/all", {"isDetails": "false"})
        ticker = await self._client.public_get("/public/ticker/ALL_KRW")
        self._load(markets, ticker, {str(instrument_id) for instrument_id in instrument_ids})

    def _load(self, markets: object, ticker: object, only: set[str] | None) -> None:
        prices = _krw_prices(ticker)
        instruments: list[CurrencyPair] = []
        if not isinstance(markets, list):
            raise ValueError("Bithumb market list was not a list")
        for row in markets:
            if not isinstance(row, dict):
                continue
            market = str(row.get("market") or "")
            if not market.startswith("KRW-"):
                continue
            instrument_id = str(instrument_id_from_market(market))
            if only is not None and instrument_id not in only:
                continue
            price = prices.get(market.split("-", 1)[1])
            if price is None:
                self._log.warning(f"Bithumb listed {market} without a KRW ticker")
                continue
            instruments.append(instrument_from_market(market, price, 0))
        if only is not None:
            missing = only.difference(str(instrument.id) for instrument in instruments)
            if missing:
                raise ValueError(f"Bithumb does not list {', '.join(sorted(missing))}")
        self.add_bulk(instruments)


def _krw_prices(ticker: object) -> dict[str, str]:
    if not isinstance(ticker, dict) or str(ticker.get("status")) != "0000":
        raise ValueError("Bithumb KRW ticker was not status 0000")
    data = ticker.get("data")
    if not isinstance(data, dict):
        raise ValueError("Bithumb KRW ticker has no data object")
    prices = {}
    for code, row in data.items():
        if code == "date" or not isinstance(row, dict) or "closing_price" not in row:
            continue
        prices[str(code).upper()] = str(row["closing_price"])
    return prices
