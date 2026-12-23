from nautilus_trader.config import LiveDataClientConfig, LiveExecClientConfig


def require_live(environment: str) -> None:
    if environment.upper() != "LIVE":
        raise ValueError("Coinbase Global Derivatives has no Demo environment")


class CoinbaseIntlDataClientConfig(LiveDataClientConfig, frozen=True):
    proxy_url: str | None = None
    environment: str = "LIVE"
    required_bar_types: tuple[str, ...] = ()

    def validate_live(self) -> None:
        require_live(self.environment)


class CoinbaseIntlExecClientConfig(LiveExecClientConfig, frozen=True):
    api_key: str | None = None
    api_secret: str | None = None
    proxy_url: str | None = None
    environment: str = "LIVE"
    report_instrument_ids: tuple[str, ...] = ()
    protection_state_path: str | None = None

    def validate_live(self) -> None:
        require_live(self.environment)
        if not self.api_key or not self.api_secret:
            raise ValueError("Coinbase requires a CDP API key and secret")
