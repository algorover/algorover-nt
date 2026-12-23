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
"""
Lighter adapter constants (Algorover Python TradingNode adapter).
"""

from __future__ import annotations

from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.objects import Currency


LIGHTER: Final[str] = "LIGHTER"
LIGHTER_VENUE: Final[Venue] = Venue(LIGHTER)
LIGHTER_CLIENT_ID: Final[ClientId] = ClientId(LIGHTER)

# Lighter perpetuals settle and collateralize in USDC.
LIGHTER_SETTLEMENT_CURRENCY: Final[Currency] = Currency.from_str("USDC")

# Product types accepted by ``LighterInstrumentProvider``.
LIGHTER_PRODUCT_PERP: Final[str] = "PERP"
LIGHTER_PRODUCT_SPOT: Final[str] = "SPOT"
LIGHTER_DEFAULT_PRODUCT_TYPES: Final[tuple[str, ...]] = (LIGHTER_PRODUCT_PERP,)

# Lighter client_order_index range: 31 positive bits (venue rejects larger
# values with `21727 invalid client order index`); `0` means "no client index".
LIGHTER_CLIENT_ORDER_INDEX_MAX: Final[int] = 0x7FFF_FFFF

# Venue error code: account has not approved the integrator.
LIGHTER_ERROR_INTEGRATOR_NOT_APPROVED: Final[str] = "21149"

# Account streams awaited before the execution client reports connected.
LIGHTER_ACCOUNT_STREAMS: Final[tuple[str, ...]] = (
    "orders",
    "trades",
    "positions",
    "assets",
    "user_stats",
)

# Supported external candle bar specifications (``step-AGGREGATION``).
LIGHTER_BAR_SPECS: Final[frozenset[str]] = frozenset(
    {
        "1-MINUTE",
        "5-MINUTE",
        "15-MINUTE",
        "30-MINUTE",
        "1-HOUR",
        "4-HOUR",
        "12-HOUR",
        "1-DAY",
    },
)

# Lighter's websocket closes a candle only when a trade opens the next one, so a quiet market can hold a
# finished bar back for minutes. The data client reads it from REST this long after each close instead, and
# retries a few times while the venue settles the candle.
LIGHTER_BAR_FLUSH_DELAY_SECS: Final[float] = 2.0
LIGHTER_BAR_FLUSH_RETRY_SECS: Final[float] = 2.0
LIGHTER_BAR_FLUSH_ATTEMPTS: Final[int] = 3
LIGHTER_BAR_FLUSH_LOOKBACK: Final[int] = 3
