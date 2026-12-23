import time

from nautilus_trader.adapters.coinbase_intl.parsing import instrument_from_metadata
from nautilus_trader.adapters.coinbase_intl.symbol import eligible_instrument, instrument_name
from nautilus_trader.common.providers import InstrumentProvider


class CoinbaseIntlInstrumentProvider(InstrumentProvider):
    def __init__(self, client, config=None):
        super().__init__(config=config)
        self.client = client

    def _add_market(self, row):
        instrument = instrument_from_metadata(row, time.time_ns())
        self.add(instrument)
        self.add_currency(instrument.base_currency)
        self.add_currency(instrument.quote_currency)

    async def load_async(self, instrument_id, filters=None):
        name = instrument_name(str(instrument_id))
        rest = self.client
        row = await rest.read(rest.client.public_get_instrument, instrument_name=name)
        if row["instrument_name"] != name:
            raise ValueError("Coinbase instrument response does not match request")
        self._add_market(row)

    async def load_ids_async(self, instrument_ids, filters=None):
        for instrument_id in dict.fromkeys(instrument_ids):
            await self.load_async(instrument_id, filters)

    async def load_all_async(self, filters=None):
        rest = self.client
        rows = await rest.read(rest.client.public_get_instruments, currency="USDC", kind="future", expired=False)
        if not isinstance(rows, list):
            raise ValueError("Invalid Coinbase instrument list")
        for row in rows:
            if eligible_instrument(row):
                self._add_market(row)
