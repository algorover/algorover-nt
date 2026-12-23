"""
Thin wrappers around the Rust `nautilus_pyo3.bitget` clients.

The bindings are resolved lazily so importing this package (and therefore adapter
discovery via `nautilus_trader.adapters.bitget.factories`) keeps working against a
wheel whose Bitget PyO3 bindings are not registered yet.
"""

from __future__ import annotations

from typing import Any

from nautilus_trader.core import nautilus_pyo3


def bitget_pyo3_module() -> Any:
    """
    Return the `nautilus_pyo3.bitget` submodule.

    Returns
    -------
    Any

    Raises
    ------
    RuntimeError
        If the submodule is not present in the installed wheel.

    """
    module = getattr(nautilus_pyo3, "bitget", None)
    if module is None:
        raise RuntimeError(
            "`nautilus_pyo3.bitget` is unavailable; "
            "install a `nautilus_trader` wheel built with the Bitget adapter",
        )

    return module


def bitget_pyo3_attr(name: str) -> Any:
    """
    Return an attribute of the `nautilus_pyo3.bitget` submodule.

    Parameters
    ----------
    name : str
        The attribute name (e.g. `BitgetHttpClient`).

    Returns
    -------
    Any

    Raises
    ------
    RuntimeError
        If the submodule or the attribute is not present in the installed wheel.

    """
    module = bitget_pyo3_module()
    attr = getattr(module, name, None)
    if attr is None:
        raise RuntimeError(
            f"`nautilus_pyo3.bitget.{name}` is unavailable; "
            "install a `nautilus_trader` wheel built with the Bitget adapter",
        )

    return attr


def create_bitget_http_client(
    api_key: str | None = None,
    api_secret: str | None = None,
    api_passphrase: str | None = None,
    base_url: str | None = None,
    demo: bool = False,
    channel_api_code: str | None = None,
) -> Any:
    """
    Create a Bitget PyO3 HTTP client.

    Parameters
    ----------
    api_key : str, optional
        The API key for signed requests.
    api_secret : str, optional
        The API secret for signed requests.
    api_passphrase : str, optional
        The API passphrase for signed requests.
    base_url : str, optional
        An override for the HTTP base URL.
    demo : bool, default False
        If True, signed requests carry the `paptrading: 1` header.
    channel_api_code : str, optional
        The broker channel API code sent in the `X-CHANNEL-API-CODE` header of signed requests.

    Returns
    -------
    Any

    """
    client_cls = bitget_pyo3_attr("BitgetHttpClient")
    return client_cls(
        api_key=api_key,
        api_secret=api_secret,
        api_passphrase=api_passphrase,
        base_url=base_url,
        demo=demo,
        channel_api_code=channel_api_code,
    )


def create_bitget_ws_trade_client(
    api_key: str,
    api_secret: str,
    api_passphrase: str,
    demo: bool = False,
    api_code: str | None = None,
) -> Any:
    """
    Create a Bitget PyO3 private WebSocket trade client.

    Parameters
    ----------
    api_key : str
        The API key for the private WebSocket login.
    api_secret : str
        The API secret for the private WebSocket login.
    api_passphrase : str
        The API passphrase for the private WebSocket login.
    demo : bool, default False
        If True, connects to the demo (`wspap`) private host.
    api_code : str, optional
        The broker channel API code sent as `apiCode` on place-order requests.

    Returns
    -------
    Any

    """
    client_cls = bitget_pyo3_attr("BitgetWsTradeClient")
    return client_cls(
        api_key=api_key,
        api_secret=api_secret,
        api_passphrase=api_passphrase,
        demo=demo,
        api_code=api_code,
    )


def unwrap_response_data(payload: Any) -> Any:
    """
    Return the `data` payload of a Bitget response envelope.

    Accepts either a full `{"code", "msg", "data"}` envelope or an already unwrapped
    payload, so the caller does not depend on which of the two the bindings return.

    Parameters
    ----------
    payload : Any
        The response payload.

    Returns
    -------
    Any

    """
    if isinstance(payload, dict) and "data" in payload and "code" in payload:
        return payload["data"]

    return payload


def response_rows(payload: Any, key: str = "list") -> list[Any]:
    """
    Return the row list of a Bitget response payload.

    Bitget returns either a bare array, or an object wrapping the rows under a key
    such as `list` (unfilled orders, positions) or `resultList` (funding history).

    Parameters
    ----------
    payload : Any
        The response payload (envelope or unwrapped).
    key : str, default 'list'
        The key wrapping the rows when the payload is an object.

    Returns
    -------
    list[Any]

    """
    data = unwrap_response_data(payload)

    if data is None:
        return []
    if isinstance(data, list):
        return list(data)
    if isinstance(data, dict):
        rows = data.get(key)
        if isinstance(rows, list):
            return list(rows)

    return []
