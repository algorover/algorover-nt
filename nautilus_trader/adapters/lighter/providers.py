# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from nautilus_trader.adapters.lighter.constants import LIGHTER_DEFAULT_PRODUCT_TYPES
from nautilus_trader.adapters.lighter.constants import LIGHTER_PRODUCT_PERP
from nautilus_trader.adapters.lighter.constants import LIGHTER_PRODUCT_SPOT
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.correctness import PyCondition
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.instruments import instruments_from_pyo3


def lighter_product_type(instrument_id: InstrumentId) -> str | None:
    """
    Return ``PERP``/``SPOT`` from a Lighter instrument ID suffix (``BTC-PERP.LIGHTER``).
    """
    symbol = instrument_id.symbol.value
    if symbol.endswith("-PERP"):
        return LIGHTER_PRODUCT_PERP
    if symbol.endswith("-SPOT"):
        return LIGHTER_PRODUCT_SPOT
    return None


class LighterInstrumentProvider(InstrumentProvider):
    """
    Load Lighter instruments from REST ``orderBookDetails`` (perpetuals by default).

    Parameters
    ----------
    client : nautilus_pyo3.LighterHttpClient
        The Lighter HTTP client.
    config : InstrumentProviderConfig, optional
        The provider configuration (``load_all`` / ``load_ids`` / ``filters``).
    product_types : Iterable[str], optional
        ``PERP`` and/or ``SPOT``. Defaults to ``("PERP",)``.

    """

    def __init__(
        self,
        client: Any,
        config: InstrumentProviderConfig | None = None,
        product_types: Iterable[str] | None = None,
    ) -> None:
        PyCondition.not_none(client, "client")
        super().__init__(config=config or InstrumentProviderConfig())
        self._client = client
        types = tuple(product_types) if product_types is not None else LIGHTER_DEFAULT_PRODUCT_TYPES
        normalized = frozenset(str(pt).upper() for pt in types)
        unknown = normalized - {LIGHTER_PRODUCT_PERP, LIGHTER_PRODUCT_SPOT}
        if not normalized or unknown:
            raise ValueError(f"invalid Lighter product_types {types!r}; use PERP and/or SPOT")
        self._product_types = normalized
        self._instruments_pyo3: list[Any] = []
        self._market_indices: dict[InstrumentId, int] = {}

    @property
    def product_types(self) -> frozenset[str]:
        return self._product_types

    def instruments_pyo3(self) -> list[Any]:
        """
        Return the PyO3 instruments loaded by the last request (filtered).
        """
        return list(self._instruments_pyo3)

    def market_index(self, instrument_id: InstrumentId) -> int | None:
        """
        Return the Lighter ``market_index`` for a loaded instrument.
        """
        return self._market_indices.get(instrument_id)

    async def load_all_async(self, filters: dict | None = None) -> None:
        await self._load(filters=filters or self._filters, instrument_ids=None)

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        if not instrument_ids:
            return
        await self._load(filters=filters or self._filters, instrument_ids=set(instrument_ids))

    async def load_async(self, instrument_id: InstrumentId, filters: dict | None = None) -> None:
        PyCondition.not_none(instrument_id, "instrument_id")
        await self.load_ids_async([instrument_id], filters)

    async def _load(self, filters: dict | None, instrument_ids: set[InstrumentId] | None) -> None:
        self._log.info("Loading Lighter instruments...")
        pyo3_instruments = await self._client.request_instruments()
        keep_pyo3: list[Any] = []
        for pyo3_instrument in pyo3_instruments:
            instrument_id = InstrumentId.from_str(str(pyo3_instrument.id))
            if instrument_ids is not None and instrument_id not in instrument_ids:
                continue
            # 逐个转换：一个无效合约（例如停用市场的零上限）不能让整批加载失败。
            try:
                instrument = instruments_from_pyo3([pyo3_instrument])[0]
            except ValueError as e:
                if instrument_ids is not None:
                    raise ValueError(f"Invalid Lighter instrument {instrument_id}: {e}") from e
                self._log.warning(f"Skipping invalid Lighter instrument {instrument_id}: {e}")
                continue
            if not self._accept(instrument, filters, instrument_ids):
                continue
            market_index = self._client.market_index(pyo3_instrument.id)
            if market_index is None:
                self._log.warning(f"No Lighter market_index for {instrument.id}, skipping")
                continue
            self._market_indices[instrument.id] = market_index
            self.add(instrument)
            keep_pyo3.append(pyo3_instrument)

        self._instruments_pyo3 = keep_pyo3

        if instrument_ids:
            missing = instrument_ids - set(self._market_indices)
            for instrument_id in sorted(missing, key=str):
                self._log.warning(f"Lighter instrument not found: {instrument_id}")

        self._log.info(f"Loaded {len(keep_pyo3)} Lighter instruments")

    def _accept(
        self,
        instrument: Instrument,
        filters: dict | None,
        instrument_ids: set[InstrumentId] | None,
    ) -> bool:
        product_type = lighter_product_type(instrument.id)
        if product_type is None or product_type not in self._product_types:
            return False
        if instrument_ids is not None and instrument.id not in instrument_ids:
            return False
        if not filters:
            return True

        bases = {b.upper() for b in filters.get("bases", ()) if isinstance(b, str)}
        base_code = getattr(getattr(instrument, "base_currency", None), "code", None)
        if bases and (base_code is None or base_code.upper() not in bases):
            return False

        symbols = {s.upper() for s in filters.get("symbols", ()) if isinstance(s, str)}
        return not (symbols and instrument.id.symbol.value.upper() not in symbols)
