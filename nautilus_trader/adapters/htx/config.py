from enum import StrEnum
from urllib.parse import urlsplit

from nautilus_trader.config import LiveDataClientConfig, LiveExecClientConfig


class HtxEnvironment(StrEnum):
    LIVE = "LIVE"
    DEMO = "DEMO"


def protocol(environment, proxy_url=None, api_key=None, api_secret=None):
    from nautilus_trader.adapters.htx.v5 import HtxV5
    from nautilus_trader.adapters.htx.v6 import HtxV6

    mode = HtxEnvironment(environment)
    if proxy_url:
        proxy = urlsplit(proxy_url)
        if proxy.scheme not in {"http", "https"} or not proxy.hostname:
            raise ValueError("HTX requires an HTTP or HTTPS account proxy")
    client = HtxV5 if mode == HtxEnvironment.LIVE else HtxV6
    return client(proxy_url, api_key, api_secret)


class HtxDataClientConfig(LiveDataClientConfig, frozen=True):
    environment: HtxEnvironment = HtxEnvironment.LIVE
    proxy_url: str | None = None
    required_bar_types: tuple[str, ...] = ()


class HtxExecClientConfig(LiveExecClientConfig, frozen=True):
    environment: HtxEnvironment = HtxEnvironment.LIVE
    api_key: str | None = None
    api_secret: str | None = None
    proxy_url: str | None = None
    report_instrument_ids: tuple[str, ...] = ()
    expected_account: str | None = None
