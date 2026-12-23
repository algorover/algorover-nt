"""Longbridge instrument provider."""

from __future__ import annotations

from collections.abc import Awaitable
from collections.abc import Callable
from typing import Any

from nautilus_trader.adapters.longbridge.parsing import instrument_from_static_info
from nautilus_trader.adapters.longbridge.symbol import parse_longbridge_instrument_id
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Instrument


GridInfoLoader = Callable[[str], Awaitable[Any]]


class LongbridgeInstrumentProvider(InstrumentProvider):
    """Load selected HK/US instruments from an async Longbridge quote client."""

    def __init__(
        self,
        client: Any,
        *,
        grid_info_loader: GridInfoLoader | None = None,
        config: InstrumentProviderConfig | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client
        self._grid_info_loader = grid_info_loader

    async def load_all_async(self, filters: dict | None = None) -> None:
        raise RuntimeError("Longbridge requires explicit instrument IDs; load_all is not supported")

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        if not instrument_ids:
            self._log.warning("No Longbridge instrument IDs given for loading")
            return
        native_symbols = []
        for instrument_id in instrument_ids:
            code, market = parse_longbridge_instrument_id(instrument_id)
            native_symbols.append(f"{code}.{market}")
        static_infos = await self._client.static_info(native_symbols)
        rows_by_symbol = {
            str(
                row.get("symbol", "") if isinstance(row, dict) else getattr(row, "symbol", ""),
            ).upper(): row
            for row in static_infos
        }
        instruments: list[Instrument] = []
        for native, expected_id in zip(native_symbols, instrument_ids, strict=True):
            row = rows_by_symbol.get(native)
            if row is None:
                raise ValueError(f"Longbridge static info missing requested symbol {native}")
            _code, market = parse_longbridge_instrument_id(expected_id)
            grid_info = None
            if market == "HK":
                if self._grid_info_loader is None:
                    raise ValueError(
                        f"Longbridge HK instrument {native} requires a grid info loader",
                    )
                grid_info = await self._grid_info_loader(native)
            instrument = instrument_from_static_info(row, grid_info=grid_info, ts_init=0)
            if instrument.id != expected_id:
                raise ValueError(
                    f"Longbridge symbol {native} resolved to {instrument.id}, not {expected_id}",
                )
            instruments.append(instrument)
        self.add_bulk(instruments)

    async def load_async(self, instrument_id: InstrumentId, filters: dict | None = None) -> None:
        await self.load_ids_async([instrument_id], filters)
