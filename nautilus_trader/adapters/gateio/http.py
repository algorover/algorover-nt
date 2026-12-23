"""
Thin wrappers around the Rust `nautilus_pyo3.gateio` clients.

Bindings are resolved lazily so adapter discovery keeps working against wheels
that do not yet register Gate.io PyO3 bindings.
"""

from __future__ import annotations

from typing import Any

from nautilus_trader.core import nautilus_pyo3


def gateio_pyo3_module() -> Any:
    """Return the `nautilus_pyo3.gateio` submodule."""
    module = getattr(nautilus_pyo3, "gateio", None)
    if module is None:
        raise RuntimeError(
            "`nautilus_pyo3.gateio` is unavailable; "
            "install a `nautilus_trader` wheel built with the Gate.io adapter",
        )
    return module


def gateio_pyo3_attr(name: str) -> Any:
    """Return an attribute of the `nautilus_pyo3.gateio` submodule."""
    module = gateio_pyo3_module()
    attr = getattr(module, name, None)
    if attr is None:
        raise RuntimeError(
            f"`nautilus_pyo3.gateio.{name}` is unavailable; "
            "install a `nautilus_trader` wheel built with the Gate.io adapter",
        )
    return attr


def create_gateio_http_client(
    api_key: str | None = None,
    api_secret: str | None = None,
    base_url: str | None = None,
    demo: bool = False,
    channel_id: str | None = None,
) -> Any:
    """Create a Gate.io PyO3 HTTP client."""
    client_cls = gateio_pyo3_attr("GateioHttpClient")
    return client_cls(
        api_key=api_key,
        api_secret=api_secret,
        base_url=base_url,
        demo=demo,
        channel_id=channel_id,
    )


def create_gateio_ws_trade_client(
    api_key: str,
    api_secret: str,
    demo: bool = False,
    url: str | None = None,
    channel_id: str | None = None,
) -> Any:
    """Create a Gate.io PyO3 WebSocket API trade client."""
    client_cls = gateio_pyo3_attr("GateioWsTradeClient")
    return client_cls(
        api_key=api_key,
        api_secret=api_secret,
        demo=demo,
        url=url,
        channel_id=channel_id,
    )
