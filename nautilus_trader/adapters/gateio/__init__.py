"""Gate.io classic single-currency margin integration adapter."""

from nautilus_trader.adapters.gateio.config import GateioDataClientConfig
from nautilus_trader.adapters.gateio.config import GateioExecClientConfig
from nautilus_trader.adapters.gateio.constants import GATEIO
from nautilus_trader.adapters.gateio.constants import GATEIO_CLIENT_ID
from nautilus_trader.adapters.gateio.constants import GATEIO_VENUE
from nautilus_trader.adapters.gateio.data import GateioDataClient
from nautilus_trader.adapters.gateio.enums import GateioEnvironment
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.adapters.gateio.factories import GateioLiveDataClientFactory
from nautilus_trader.adapters.gateio.factories import GateioLiveExecClientFactory
from nautilus_trader.adapters.gateio.factories import get_cached_gateio_http_client
from nautilus_trader.adapters.gateio.factories import get_cached_gateio_instrument_provider
from nautilus_trader.adapters.gateio.providers import GateioInstrumentProvider
from nautilus_trader.adapters.gateio.symbol import gateio_instrument_id
from nautilus_trader.adapters.gateio.symbol import gateio_symbol_from_raw
from nautilus_trader.adapters.gateio.symbol import parse_gateio_instrument_id
from nautilus_trader.adapters.gateio.symbol import parse_gateio_symbol


__all__ = [
    "GATEIO",
    "GATEIO_CLIENT_ID",
    "GATEIO_VENUE",
    "GateioDataClient",
    "GateioDataClientConfig",
    "GateioEnvironment",
    "GateioExecClientConfig",
    "GateioExecutionClient",
    "GateioInstrumentProvider",
    "GateioLiveDataClientFactory",
    "GateioLiveExecClientFactory",
    "GateioProductType",
    "gateio_instrument_id",
    "gateio_symbol_from_raw",
    "get_cached_gateio_http_client",
    "get_cached_gateio_instrument_provider",
    "parse_gateio_instrument_id",
    "parse_gateio_symbol",
]
