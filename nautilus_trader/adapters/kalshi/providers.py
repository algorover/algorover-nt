"""Kalshi perpetual instrument provider."""

from __future__ import annotations

import time
from typing import Any

from nautilus_trader.adapters.kalshi.constants import KALSHI_CRYPTO_ASSET_CLASS
from nautilus_trader.adapters.kalshi.http import KalshiHttpClient
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.correctness import PyCondition
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import CryptoPerpetual


# The list has every asset class and no filter; it took up to 20 seconds on demo (2026-11-05).
_MARKETS_TIMEOUT_SECS = 45.0


class KalshiInstrumentProvider(InstrumentProvider):
    """
    Loads the crypto perpetuals of the client's environment.

    Demo and live list different tickers (``KXBTCPERP1`` and ``KXBTCPERP``) under one instrument
    id, so the ticker to send always comes from the loaded instrument's ``raw_symbol``.
    """

    def __init__(self, client: KalshiHttpClient, config: InstrumentProviderConfig | None = None) -> None:
        super().__init__(config=config)
        self._client = client

    async def load_all_async(self, filters: dict | None = None) -> None:
        self._add_instruments(await self._fetch())

    async def load_ids_async(self, instrument_ids: list[InstrumentId], filters: dict | None = None) -> None:
        if not instrument_ids:
            self._log.warning("No instrument IDs given for loading")
            return
        by_id = {instrument.id: instrument for instrument in await self._fetch()}
        missing = [str(instrument_id) for instrument_id in instrument_ids if instrument_id not in by_id]
        if missing:
            raise RuntimeError(f"Kalshi market list has no {', '.join(missing)}")
        self._add_instruments([by_id[instrument_id] for instrument_id in instrument_ids])

    async def load_async(self, instrument_id: InstrumentId, filters: dict | None = None) -> None:
        PyCondition.not_none(instrument_id, "instrument_id")
        await self.load_ids_async([instrument_id], filters)

    async def _fetch(self) -> list[CryptoPerpetual]:
        payload: Any = await self._client.request("GET", "/margin/markets", params={"limit": 1000}, timeout_secs=_MARKETS_TIMEOUT_SECS)
        ts_init = time.time_ns()
        return [
            instrument_from_kalshi_market(market, ts_init)
            for market in payload["markets"]
            if market.get("asset_class") == KALSHI_CRYPTO_ASSET_CLASS
        ]

    def _add_instruments(self, instruments: list[CryptoPerpetual]) -> None:
        for instrument in instruments:
            self.add(instrument)
            self.add_currency(instrument.base_currency)
            self.add_currency(instrument.quote_currency)
