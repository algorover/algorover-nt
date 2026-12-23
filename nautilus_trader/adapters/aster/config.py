"""Aster 首期只开放主网；Demo 配置必须拒绝，不能落到主网。"""
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


def live_only(environment: str) -> None:
    if str(environment).upper() != "LIVE":
        raise ValueError("Aster demo execution is not implemented")


class AsterDataClientConfig(LiveDataClientConfig, frozen=True):
    """公开行情无凭据，默认主网 HTTP/WS。"""

    proxy_url: str | None = None
    environment: str = "LIVE"
    required_bar_types: tuple[str, ...] = ()

    def resolved_base_url_http(self) -> str:
        live_only(self.environment)
        return "https://fapi.asterdex.com"

    def resolved_base_url_ws(self) -> str:
        live_only(self.environment)
        return "wss://fstream.asterdex.com"


class AsterExecClientConfig(LiveExecClientConfig, frozen=True):
    """account_address 是持有资金的主账户；private_key 只使用已授权的 Agent。"""

    account_address: str | None = None
    private_key: str | None = None
    proxy_url: str | None = None
    environment: str = "LIVE"
    futures_leverages: dict[str, int] | None = None

    def resolved_base_url_http(self) -> str:
        live_only(self.environment)
        return "https://fapi.asterdex.com"

    def resolved_base_url_ws(self) -> str:
        live_only(self.environment)
        return "wss://fstream.asterdex.com"
