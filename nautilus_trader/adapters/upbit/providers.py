"""Load Upbit KRW and USDT spot instruments from the public market list and ticker."""

from __future__ import annotations

from nautilus_trader.adapters.upbit.http import UpbitHttpClient
from nautilus_trader.adapters.upbit.parsing import instrument_from_market
from nautilus_trader.adapters.upbit.symbol import instrument_id_from_market
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import CurrencyPair


_TICKER_BATCH = 80


class UpbitInstrumentProvider(InstrumentProvider):
    """KRW and USDT spot pairs. BTC-quoted markets are a different book and are not loaded."""

    def __init__(
        self,
        client: UpbitHttpClient,
        config: InstrumentProviderConfig | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client

    async def load_all_async(self, filters: dict | None = None) -> None:
        del filters
        markets = await self._client.public_get("/v1/market/all", {"isDetails": "false"})
        await self._load(markets, None)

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
        await self._load(markets, {str(instrument_id) for instrument_id in instrument_ids})

    async def _load(self, markets: object, only: set[str] | None) -> None:
        if not isinstance(markets, list):
            raise ValueError("Upbit market list was not a list")
        wanted: list[tuple[str, str]] = []
        for row in markets:
            if not isinstance(row, dict):
                continue
            market = str(row.get("market") or "")
            if not market.startswith(("KRW-", "USDT-")):
                continue
            instrument_id = str(instrument_id_from_market(market))
            if only is not None and instrument_id not in only:
                continue
            wanted.append((market, instrument_id))
        prices = await self._prices([market for market, _ in wanted])
        instruments: list[CurrencyPair] = []
        for market, instrument_id in wanted:
            price = prices.get(market)
            if price is None:
                self._log.warning(f"Upbit listed {market} without a ticker")
                continue
            instruments.append(instrument_from_market(market, price, 0))
        if only is not None:
            missing = only.difference(str(instrument.id) for instrument in instruments)
            if missing:
                raise ValueError(f"Upbit does not list {', '.join(sorted(missing))}")
        self.add_bulk(instruments)

    async def _prices(self, markets: list[str]) -> dict[str, str]:
        prices: dict[str, str] = {}
        for start in range(0, len(markets), _TICKER_BATCH):
            batch = markets[start:start + _TICKER_BATCH]
            payload = await self._client.public_get("/v1/ticker", {"markets": ",".join(batch)})
            if not isinstance(payload, list):
                raise ValueError("Upbit ticker was not a list")
            for row in payload:
                if isinstance(row, dict) and row.get("market") and row.get("trade_price") is not None:
                    prices[str(row["market"])] = str(row["trade_price"])
        return prices
