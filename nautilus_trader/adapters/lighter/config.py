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

from nautilus_trader.adapters.lighter.constants import LIGHTER_DEFAULT_PRODUCT_TYPES
from nautilus_trader.common.config import PositiveFloat
from nautilus_trader.common.config import PositiveInt
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig
from nautilus_trader.core.nautilus_pyo3 import LighterEnvironment


class LighterDataClientConfig(LiveDataClientConfig, frozen=True):
    """
    Configuration for ``LighterDataClient`` instances (Python ``TradingNode``).

    Parameters
    ----------
    environment : LighterEnvironment, optional
        ``MAINNET`` (live) or ``TESTNET`` (demo). If ``None`` then ``MAINNET``.
    base_url_http : str, optional
        REST URL override (default ``https://{mainnet,testnet}.zklighter.elliot.ai``).
    base_url_ws : str, optional
        WebSocket URL override (default ``wss://{mainnet,testnet}.zklighter.elliot.ai/stream``).
    proxy_url : str, optional
        Proxy URL for HTTP and WebSocket transports.
    http_timeout_secs : PositiveInt, default 60
        HTTP request timeout (seconds).
    ws_timeout_secs : PositiveInt, default 30
        WebSocket connect/reconnect timeout (seconds).
    product_types : tuple[str, ...], default ("PERP",)
        Lighter product types loaded by the instrument provider (``PERP``/``SPOT``).

    """

    environment: LighterEnvironment | None = None
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    http_timeout_secs: PositiveInt = 60
    ws_timeout_secs: PositiveInt = 30
    product_types: tuple[str, ...] = LIGHTER_DEFAULT_PRODUCT_TYPES


class LighterExecClientConfig(LiveExecClientConfig, frozen=True):
    """
    Configuration for ``LighterExecutionClient`` instances (Python ``TradingNode``).

    Parameters
    ----------
    private_key : str, optional
        Lighter API private key (40-byte hex). If ``None`` then sourced from
        ``LIGHTER_API_SECRET`` (MAINNET) or ``LIGHTER_TESTNET_API_SECRET`` (TESTNET).
    account_index : int, optional
        Lighter account index. Env fallback ``LIGHTER_[TESTNET_]ACCOUNT_INDEX``.
    api_key_index : int, optional
        Lighter API key slot (0-254). Env fallback ``LIGHTER_[TESTNET_]API_KEY_INDEX``.
    environment : LighterEnvironment, optional
        ``MAINNET`` (live) or ``TESTNET`` (demo). If ``None`` then ``MAINNET``.
    base_url_http : str, optional
        REST URL override.
    base_url_ws : str, optional
        WebSocket URL override.
    proxy_url : str, optional
        Proxy URL for HTTP and WebSocket transports.
    http_timeout_secs : PositiveInt, default 60
        HTTP request timeout (seconds).
    ws_timeout_secs : PositiveInt, default 30
        WebSocket connect/reconnect timeout (seconds).
    product_types : tuple[str, ...], default ("PERP",)
        Lighter product types loaded by the instrument provider.
    market_order_slippage_bps : PositiveInt, default 50
        Worst-price cap for MARKET orders, sent as IOC limits at the best far-side
        quote widened by this many basis points. Overridable per order through
        ``params={"market_order_slippage_bps": N}``.
    integrator_attribution : bool, default False
        Upstream behaviour: create-order transactions carry the NautilusTrader
        integrator account index with **zero** maker/taker fees. Set False to
        send orders without integrator attributes.
    submit_integrator_approval : bool, default False
        When ``integrator_attribution`` is True, submit the zero-fee
        ``ApproveIntegrator`` transaction on every connect (upstream startup
        behaviour, required by the venue for attributed orders). Ignored when
        ``integrator_attribution`` is False.
    sendtx_quota_per_min : PositiveInt, optional
        Transaction quota override (default 60/min).
    account_streams_timeout_secs : PositiveFloat, default 30.0
        Maximum time to wait for the first account-stream frames and the first
        ``AccountState`` during connect.
    auth_token_refresh_mins : PositiveInt, default 360
        Account-stream auth token rotation interval (venue TTL is 7 hours).
    submit_probe_delay_secs : PositiveFloat, default 2.0
        Delay between post-ack transaction status probes for orders the account
        stream has not yet acknowledged.
    submit_probe_attempts : PositiveInt, default 3
        Number of post-ack transaction status probes per order.

    """

    private_key: str | None = None
    account_index: int | None = None
    api_key_index: int | None = None
    environment: LighterEnvironment | None = None
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    http_timeout_secs: PositiveInt = 60
    ws_timeout_secs: PositiveInt = 30
    product_types: tuple[str, ...] = LIGHTER_DEFAULT_PRODUCT_TYPES
    market_order_slippage_bps: PositiveInt = 50
    # 默认不产生集成商属性或授权交易; 产品仍显式设置这两个字段。
    integrator_attribution: bool = False
    submit_integrator_approval: bool = False
    sendtx_quota_per_min: PositiveInt | None = None
    account_streams_timeout_secs: PositiveFloat = 30.0
    auth_token_refresh_mins: PositiveInt = 360
    submit_probe_delay_secs: PositiveFloat = 2.0
    submit_probe_attempts: PositiveInt = 3
