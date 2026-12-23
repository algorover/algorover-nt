"""Gate.io instrument provider backed by the Rust HTTP client."""

from __future__ import annotations

from typing import Any

from nautilus_trader.adapters.gateio.constants import GATEIO_VENUE
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.symbol import parse_gateio_symbol
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.correctness import PyCondition
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import instruments_from_pyo3


class GateioInstrumentProvider(InstrumentProvider):
    """
    Provides Nautilus instrument definitions from Gate.io.

    Parameters
    ----------
    client : nautilus_pyo3.gateio.GateioHttpClient
        The Gate.io HTTP client.
    product_types : tuple[GateioProductType, ...]
        The product categories to load.
    config : InstrumentProviderConfig, optional
        The instrument provider configuration, by default None.

    """

    def __init__(
        self,
        client: Any,
        product_types: tuple[GateioProductType, ...],
        config: InstrumentProviderConfig | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client
        self._product_types = tuple(product_types)
        self._log_warnings = config.log_warnings if config else True

        self._instruments_pyo3: list[Any] = []

    @property
    def product_types(self) -> tuple[GateioProductType, ...]:
        """
        Return the Gate.io product categories configured for the provider.

        Returns
        -------
        tuple[GateioProductType, ...]

        """
        return self._product_types

    def instruments_pyo3(self) -> list[Any]:
        """
        Return all Gate.io PyO3 instrument definitions held by the provider.

        Returns
        -------
        list[Any]

        """
        return self._instruments_pyo3

    async def load_all_async(self, filters: dict | None = None) -> None:
        filters_str = "..." if not filters else f" with filters {filters}..."
        self._log.info(f"Loading all instruments{filters_str}")

        all_pyo3_instruments = await self.request_instruments(self._product_types)

        self._instruments_pyo3 = all_pyo3_instruments
        self._add_instruments(instruments_from_pyo3(all_pyo3_instruments))

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        if not instrument_ids:
            self._log.warning("No instrument IDs given for loading")
            return

        for instrument_id in instrument_ids:
            PyCondition.equal(instrument_id.venue, GATEIO_VENUE, "instrument_id.venue", "GATEIO")

        product_types: list[GateioProductType] = []

        for instrument_id in instrument_ids:
            try:
                _, product_type = parse_gateio_symbol(instrument_id.symbol.value)
            except ValueError:
                # No product suffix, so the category cannot be narrowed down
                product_types = list(self._product_types)
                break

            if product_type not in self._product_types:
                raise ValueError(
                    f"Instrument {instrument_id} has product type {product_type.value} "
                    f"which is not in the configured product types "
                    f"{[p.value for p in self._product_types]}",
                )

            if product_type not in product_types:
                product_types.append(product_type)

        all_pyo3_instruments = await self.request_instruments(tuple(product_types))

        self._instruments_pyo3 = all_pyo3_instruments
        instruments = [
            instrument
            for instrument in instruments_from_pyo3(all_pyo3_instruments)
            if instrument.id in instrument_ids
        ]
        self._add_instruments(instruments)

    async def load_async(self, instrument_id: InstrumentId, filters: dict | None = None) -> None:
        PyCondition.not_none(instrument_id, "instrument_id")
        await self.load_ids_async([instrument_id], filters)

    async def request_instruments(
        self,
        product_types: tuple[GateioProductType, ...],
    ) -> list[Any]:
        """
        Request PyO3 instrument definitions for the given product categories.

        Parameters
        ----------
        product_types : tuple[GateioProductType, ...]
            The product categories to request.

        Returns
        -------
        list[Any]

        """
        all_pyo3_instruments: list[Any] = []

        for product_type in product_types:
            settle = product_type.settle
            if settle is None:
                # Gate.io spot is intentionally not implemented
                self._log.warning(f"Skipping unsupported product type {product_type.value}")
                continue

            try:
                pyo3_instruments = await self._client.request_instruments(settle)
            except Exception as e:
                if self._log_warnings:
                    self._log.warning(
                        f"Failed to request instruments for {product_type.value}: {e}",
                    )
                continue

            all_pyo3_instruments.extend(pyo3_instruments)

        return all_pyo3_instruments

    def _add_instruments(self, instruments: list[Any]) -> None:
        for instrument in instruments:
            self.add(instrument=instrument)

            base_currency = instrument.get_base_currency()
            if base_currency is not None:
                self.add_currency(base_currency)

            self.add_currency(instrument.quote_currency)
            self.add_currency(instrument.get_settlement_currency())
