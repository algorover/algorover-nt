// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Provides an ergonomic wrapper around the **dYdX v4 Indexer REST API**:
//! <https://docs.dydx.xyz/api_integration-indexer/indexer_api>.
//!
//! This module exports two complementary HTTP clients following the standardized
//! two-layer architecture pattern established in OKX, Bybit, and BitMEX adapters:
//!
//! - [`DydxRawHttpClient`]: Low-level HTTP methods matching dYdX Indexer API endpoints.
//! - [`DydxHttpClient`]: High-level methods using Nautilus domain types with instrument caching.
//!
//! ## Two-Layer Architecture
//!
//! The raw client handles HTTP communication, rate limiting, retries, and basic response parsing.
//! The domain client wraps the raw client in an `Arc`, maintains an instrument cache using `DashMap`,
//! and provides high-level methods that work with Nautilus domain types.
//!
//! ## Responsibilities
//!
//! - Rate-limiting based on the public dYdX specification.
//! - Zero-copy deserialization of large JSON payloads into domain models.
//! - Conversion of raw exchange errors into the rich [`DydxHttpError`] enum.
//! - Instrument caching with standard methods: `cache_instruments()`, `cache_instrument()`, `get_instrument()`.
//!
//! # Important Note
//!
//! The dYdX v4 Indexer REST API does **NOT** require authentication or request signing.
//! All endpoints are publicly accessible using only wallet addresses and subaccount numbers
//! as query parameters. Order submission and trading operations use gRPC with blockchain
//! transaction signing, not REST API.
//!
//! # Official Documentation
//!
//! | Endpoint          | Reference                                                                 |
//! |-------------------|---------------------------------------------------------------------------|
//! | Market data       | <https://docs.dydx.xyz/api_integration-indexer/indexer_api#markets>  |
//! | Account data      | <https://docs.dydx.xyz/api_integration-indexer/indexer_api#accounts> |
//! | Utility endpoints | <https://docs.dydx.xyz/api_integration-indexer/indexer_api#utility>  |

use std::{
    collections::HashMap,
    fmt::Debug,
    num::NonZeroU32,
    sync::{Arc, LazyLock, Mutex},
};

use ahash::AHashMap;
use chrono::{DateTime, Utc};
use nautilus_common::cache::InstrumentLookupError;
use nautilus_core::{
    UnixNanos,
    consts::NAUTILUS_USER_AGENT,
    string::urlencoding,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_model::{
    data::{
        Bar, BarType, BookOrder, FundingRateUpdate, OrderBookDelta, OrderBookDeltas, TradeTick,
    },
    enums::{
        AggregationSource, BarAggregation, BookAction, OrderSide as NautilusOrderSide, PriceType,
        RecordFlag,
    },
    events::AccountState,
    identifiers::{AccountId, InstrumentId},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Price, Quantity},
};
use nautilus_network::{
    http::{HttpClient, HttpResponse, Method, USER_AGENT},
    ratelimiter::{RateLimiter, clock::MonotonicClock, quota::Quota},
    retry::{RetryConfig, RetryManager},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

use super::error::DydxHttpError;
use crate::{
    common::{
        consts::{DYDX_HTTP_URL, DYDX_TESTNET_HTTP_URL},
        enums::{DydxCandleResolution, DydxNetwork, DydxOrderStatus},
        instrument_cache::InstrumentCache,
        parse::extract_raw_symbol,
    },
    http::parse::{parse_account_state_from_http, parse_instrument_any},
};

/// Maximum number of candles returned per dYdX API request.
const DYDX_MAX_BARS_PER_REQUEST: u32 = 1_000;

/// Perpetual markets endpoint (shared between `get_markets` and `get_market`).
const ENDPOINT_PERPETUAL_MARKETS: &str = "/v4/perpetualMarkets";

const QUERY_MARKET_TYPE_PERPETUAL: &str = "marketType=PERPETUAL";

fn validate_report_window(start_ns: Option<i64>, end_ns: Option<i64>) -> anyhow::Result<()> {
    if start_ns.zip(end_ns).is_some_and(|(start, end)| start > end) {
        anyhow::bail!("dYdX report start exceeds end");
    }
    Ok(())
}

fn timestamp_in_window(
    timestamp: Option<DateTime<Utc>>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
) -> anyhow::Result<bool> {
    let Some(timestamp) = timestamp else {
        return Ok(true);
    };
    let nanos = timestamp
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow::anyhow!("dYdX report timestamp out of range"))?;
    Ok(start_ns.is_none_or(|start| nanos >= start) && end_ns.is_none_or(|end| nanos <= end))
}
const DYDX_INDEXER_REPORT_LIMIT: u32 = 1_000;

#[path = "fill_evidence.rs"]
mod fill_evidence;

fn bar_type_to_resolution(bar_type: &BarType) -> anyhow::Result<DydxCandleResolution> {
    if bar_type.aggregation_source() != AggregationSource::External {
        anyhow::bail!(
            "dYdX only supports EXTERNAL aggregation, was {:?}",
            bar_type.aggregation_source()
        );
    }

    let spec = bar_type.spec();
    if spec.price_type != PriceType::Last {
        anyhow::bail!(
            "dYdX only supports LAST price type, was {:?}",
            spec.price_type
        );
    }

    DydxCandleResolution::from_bar_spec(&spec)
}

/// Default dYdX Indexer REST API rate limit.
///
/// The dYdX Indexer API rate limit is 100 requests per 10 seconds per IP.
/// We use 9 req/s (vs the exact 10) to avoid edge-case 429s from
/// GCRA vs server sliding-window misalignment at the boundary.
pub static DYDX_REST_QUOTA: LazyLock<Quota> = LazyLock::new(|| {
    Quota::per_second(NonZeroU32::new(9).expect("non-zero")).expect("valid constant")
});

type DydxRestRateLimiter = Arc<RateLimiter<Ustr, MonotonicClock>>;

// Process-global registry of dYdX Indexer REST rate limiters, keyed by resolved base URL.
// Clients on the same URL (a network's data and execution clients) share one 9 req/s bucket
// matching the Indexer per-IP limit; distinct URLs (testnet, or a mock server in tests) stay
// isolated so unrelated traffic never contends for the same tokens.
static DYDX_REST_RATE_LIMITERS: LazyLock<Mutex<AHashMap<String, DydxRestRateLimiter>>> =
    LazyLock::new(|| Mutex::new(AHashMap::new()));

static DYDX_RATE_LIMIT_KEY: LazyLock<Ustr> = LazyLock::new(|| Ustr::from("dydx:rest"));

fn rate_limit_keys() -> Vec<Ustr> {
    vec![*DYDX_RATE_LIMIT_KEY]
}

fn rest_rate_limiter(base_url: &str) -> DydxRestRateLimiter {
    DYDX_REST_RATE_LIMITERS
        .lock()
        .expect("dYdX REST rate limiter registry mutex poisoned")
        .entry(base_url.to_string())
        .or_insert_with(|| Arc::new(RateLimiter::new_with_quota(Some(*DYDX_REST_QUOTA), vec![])))
        .clone()
}

/// Represents a dYdX HTTP response wrapper.
///
/// Most dYdX Indexer API endpoints return data directly without a wrapper,
/// but some endpoints may use this structure for consistency.
#[derive(Debug, Serialize, Deserialize)]
pub struct DydxResponse<T> {
    /// The typed data returned by the dYdX endpoint.
    pub data: T,
}

/// Provides a raw HTTP client for interacting with the [dYdX v4](https://dydx.exchange) Indexer REST API.
///
/// This client wraps the underlying [`HttpClient`] to handle functionality
/// specific to dYdX Indexer API, such as rate-limiting, forming request URLs,
/// and deserializing responses into dYdX specific data models.
///
/// **Note**: Unlike traditional centralized exchanges, the dYdX v4 Indexer REST API
/// does NOT require authentication, API keys, or request signing. All endpoints are
/// publicly accessible.
pub struct DydxRawHttpClient {
    base_url: String,
    client: HttpClient,
    proxy_url: Option<String>,
    retry_manager: RetryManager<DydxHttpError>,
    cancellation_token: CancellationToken,
    network: DydxNetwork,
}

impl Default for DydxRawHttpClient {
    fn default() -> Self {
        Self::new(None, 60, None, DydxNetwork::Mainnet, None)
            .expect("Failed to create default DydxRawHttpClient")
    }
}

impl Debug for DydxRawHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(DydxRawHttpClient))
            .field("base_url", &self.base_url)
            .field("network", &self.network)
            .finish_non_exhaustive()
    }
}

impl DydxRawHttpClient {
    /// Cancels all pending HTTP requests.
    pub fn cancel_all_requests(&self) {
        self.cancellation_token.cancel();
    }

    /// Returns the cancellation token for this client.
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    /// Creates a new [`DydxRawHttpClient`] using the default dYdX Indexer HTTP URL,
    /// optionally overridden with a custom base URL.
    ///
    /// **Note**: No credentials are required as the dYdX Indexer API is publicly accessible.
    ///
    /// # Errors
    ///
    /// Returns an error if the retry manager cannot be created.
    pub fn new(
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        network: DydxNetwork,
        retry_config: Option<RetryConfig>,
    ) -> anyhow::Result<Self> {
        let base_url = match network {
            DydxNetwork::Testnet => base_url.unwrap_or_else(|| DYDX_TESTNET_HTTP_URL.to_string()),
            DydxNetwork::Mainnet => base_url.unwrap_or_else(|| DYDX_HTTP_URL.to_string()),
        };

        let retry_manager = RetryManager::new(retry_config.unwrap_or_default());

        let mut headers = HashMap::new();
        headers.insert(USER_AGENT.to_string(), NAUTILUS_USER_AGENT.to_string());

        let client = HttpClient::new_with_rate_limiter(
            headers,
            vec!["age".to_string()],
            Some(timeout_secs),
            proxy_url.clone(),
            rest_rate_limiter(&base_url),
        )
        .map_err(|e| {
            DydxHttpError::ValidationError(format!("Failed to create HTTP client: {e}"))
        })?;

        Ok(Self {
            base_url,
            client,
            proxy_url,
            retry_manager,
            cancellation_token: CancellationToken::new(),
            network,
        })
    }

    /// Returns `true` if this client is configured for testnet.
    #[must_use]
    pub const fn is_testnet(&self) -> bool {
        matches!(self.network, DydxNetwork::Testnet)
    }

    /// Returns the base URL used by this client.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Sends a request to a dYdX Indexer API endpoint.
    ///
    /// **Note**: dYdX Indexer API does not require authentication headers.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The HTTP request fails.
    /// - The response has a non-success HTTP status code.
    /// - The response body cannot be deserialized to type `T`.
    /// - The request is canceled.
    pub async fn send_request<T>(
        &self,
        method: Method,
        endpoint: &str,
        query_params: Option<&str>,
    ) -> Result<T, DydxHttpError>
    where
        T: DeserializeOwned,
    {
        let response = self.send_response(method, endpoint, query_params).await?;
        serde_json::from_slice(&response.body).map_err(|e| DydxHttpError::Deserialization {
            error: e.to_string(),
            body: String::from_utf8_lossy(&response.body).to_string(),
        })
    }

    /// 返回原始响应与 Age 头，供同一次账户快照检查 Indexer 缓存新鲜度。
    pub(crate) async fn send_response(
        &self,
        method: Method,
        endpoint: &str,
        query_params: Option<&str>,
    ) -> Result<HttpResponse, DydxHttpError> {
        let url = if let Some(params) = query_params {
            format!("{}{endpoint}?{params}", self.base_url)
        } else {
            format!("{}{endpoint}", self.base_url)
        };

        let operation = || async {
            let request = self
                .client
                .request_with_ustr_keys(
                    method.clone(),
                    url.clone(),
                    None,
                    None,
                    None,
                    None,
                    Some(rate_limit_keys()),
                )
                .await
                .map_err(|e| DydxHttpError::HttpClientError(e.to_string()))?;

            if !request.status.is_success() {
                return Err(DydxHttpError::HttpStatus {
                    status: request.status.as_u16(),
                    message: String::from_utf8_lossy(&request.body).to_string(),
                });
            }

            Ok(request)
        };

        // Retry strategy for dYdX Indexer API:
        // 1. Network errors: always retry (transient connection issues)
        // 2. HTTP 429/5xx: rate limiting and server errors should be retried
        // 3. Client errors (4xx except 429): should NOT be retried
        let should_retry = |error: &DydxHttpError| -> bool {
            match error {
                DydxHttpError::HttpClientError(_) => true,
                DydxHttpError::HttpStatus { status, .. } => *status == 429 || *status >= 500,
                _ => false,
            }
        };

        let create_error = |msg: String| -> DydxHttpError {
            if msg == "canceled" {
                DydxHttpError::Canceled("Adapter disconnecting or shutting down".to_string())
            } else if msg.contains("Timed out") {
                // Timeouts are transient -- map to HttpClientError so they are retried
                DydxHttpError::HttpClientError(msg)
            } else {
                DydxHttpError::ValidationError(msg)
            }
        };

        let response = self
            .retry_manager
            .execute_with_retry_with_cancel(
                endpoint,
                operation,
                should_retry,
                create_error,
                &self.cancellation_token,
            )
            .await?;

        Ok(response)
    }

    /// Sends a POST request to a dYdX Indexer API endpoint.
    ///
    /// Note: Most dYdX Indexer endpoints are GET-based. POST is rarely used.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The request body cannot be serialized to JSON.
    /// - The HTTP request fails.
    /// - The response has a non-success HTTP status code.
    /// - The response body cannot be deserialized to type `T`.
    /// - The request is canceled.
    pub async fn send_post_request<T, B>(
        &self,
        endpoint: &str,
        body: &B,
    ) -> Result<T, DydxHttpError>
    where
        T: DeserializeOwned,
        B: Serialize,
    {
        let url = format!("{}{endpoint}", self.base_url);

        let body_bytes = serde_json::to_vec(body).map_err(|e| DydxHttpError::Serialization {
            error: e.to_string(),
        })?;

        let operation = || async {
            let request = self
                .client
                .request_with_ustr_keys(
                    Method::POST,
                    url.clone(),
                    None,
                    None,
                    Some(body_bytes.clone()),
                    None,
                    Some(rate_limit_keys()),
                )
                .await
                .map_err(|e| DydxHttpError::HttpClientError(e.to_string()))?;

            if !request.status.is_success() {
                return Err(DydxHttpError::HttpStatus {
                    status: request.status.as_u16(),
                    message: String::from_utf8_lossy(&request.body).to_string(),
                });
            }

            Ok(request)
        };

        // Retry strategy (same as GET requests)
        let should_retry = |error: &DydxHttpError| -> bool {
            match error {
                DydxHttpError::HttpClientError(_) => true,
                DydxHttpError::HttpStatus { status, .. } => *status == 429 || *status >= 500,
                _ => false,
            }
        };

        let create_error = |msg: String| -> DydxHttpError {
            if msg == "canceled" {
                DydxHttpError::Canceled("Adapter disconnecting or shutting down".to_string())
            } else if msg.contains("Timed out") {
                // Timeouts are transient -- map to HttpClientError so they are retried
                DydxHttpError::HttpClientError(msg)
            } else {
                DydxHttpError::ValidationError(msg)
            }
        };

        let response = self
            .retry_manager
            .execute_with_retry_with_cancel(
                endpoint,
                operation,
                should_retry,
                create_error,
                &self.cancellation_token,
            )
            .await?;

        serde_json::from_slice(&response.body).map_err(|e| DydxHttpError::Deserialization {
            error: e.to_string(),
            body: String::from_utf8_lossy(&response.body).to_string(),
        })
    }

    /// Fetch all perpetual markets from dYdX.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_markets(&self) -> Result<super::models::MarketsResponse, DydxHttpError> {
        self.send_request(Method::GET, ENDPOINT_PERPETUAL_MARKETS, None)
            .await
    }

    /// Fetch a single perpetual market by ticker.
    ///
    /// Uses the `market` query parameter for efficient single-market fetch.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_market(
        &self,
        ticker: &str,
    ) -> Result<super::models::MarketsResponse, DydxHttpError> {
        let query = format!("ticker={ticker}");
        self.send_request(Method::GET, ENDPOINT_PERPETUAL_MARKETS, Some(&query))
            .await
    }

    /// Fetch orderbook for a specific market.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_orderbook(
        &self,
        ticker: &str,
    ) -> Result<super::models::OrderbookResponse, DydxHttpError> {
        let endpoint = format!("/v4/orderbooks/perpetualMarket/{ticker}");
        self.send_request(Method::GET, &endpoint, None).await
    }

    /// Fetch recent trades for a market.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_trades(
        &self,
        ticker: &str,
        limit: Option<u32>,
        starting_before_or_at_height: Option<u64>,
    ) -> Result<super::models::TradesResponse, DydxHttpError> {
        let endpoint = format!("/v4/trades/perpetualMarket/{ticker}");
        let mut query_parts = Vec::new();

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }

        if let Some(height) = starting_before_or_at_height {
            query_parts.push(format!("createdBeforeOrAtHeight={height}"));
        }
        let query = if query_parts.is_empty() {
            None
        } else {
            Some(query_parts.join("&"))
        };
        self.send_request(Method::GET, &endpoint, query.as_deref())
            .await
    }

    /// Fetch candles/klines for a market.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_candles(
        &self,
        ticker: &str,
        resolution: DydxCandleResolution,
        limit: Option<u32>,
        from_iso: Option<DateTime<Utc>>,
        to_iso: Option<DateTime<Utc>>,
    ) -> Result<super::models::CandlesResponse, DydxHttpError> {
        let endpoint = format!("/v4/candles/perpetualMarkets/{ticker}");
        let mut query_parts = vec![format!("resolution={resolution}")];

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }

        if let Some(from) = from_iso {
            let from_str = from.to_rfc3339();
            query_parts.push(format!("fromISO={}", urlencoding::encode(&from_str)));
        }

        if let Some(to) = to_iso {
            let to_str = to.to_rfc3339();
            query_parts.push(format!("toISO={}", urlencoding::encode(&to_str)));
        }
        let query = query_parts.join("&");
        self.send_request(Method::GET, &endpoint, Some(&query))
            .await
    }

    /// Fetch subaccount information.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_subaccount(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> Result<super::models::SubaccountResponse, DydxHttpError> {
        let endpoint = format!("/v4/addresses/{address}/subaccountNumber/{subaccount_number}");
        self.send_request(Method::GET, &endpoint, None).await
    }

    /// Fetch fills for a subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_fills(
        &self,
        address: &str,
        subaccount_number: u32,
        market: Option<&str>,
        limit: Option<u32>,
    ) -> Result<super::models::FillsResponse, DydxHttpError> {
        let endpoint = "/v4/fills";
        let mut query_parts = vec![
            format!("address={address}"),
            format!("subaccountNumber={subaccount_number}"),
        ];

        if let Some(m) = market {
            query_parts.push(format!("market={}", urlencoding::encode(m)));
            query_parts.push(QUERY_MARKET_TYPE_PERPETUAL.to_string());
        }

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }
        let query = query_parts.join("&");
        self.send_request(Method::GET, endpoint, Some(&query)).await
    }

    /// Fetch orders for a subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_orders(
        &self,
        address: &str,
        subaccount_number: u32,
        market: Option<&str>,
        limit: Option<u32>,
    ) -> Result<super::models::OrdersResponse, DydxHttpError> {
        let endpoint = "/v4/orders";
        let mut query_parts = vec![
            format!("address={address}"),
            format!("subaccountNumber={subaccount_number}"),
        ];

        if let Some(m) = market {
            query_parts.push(format!("ticker={}", urlencoding::encode(m)));
        }

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }
        let query = query_parts.join("&");
        self.send_request(Method::GET, endpoint, Some(&query)).await
    }

    /// Fetch transfers for a subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_transfers(
        &self,
        address: &str,
        subaccount_number: u32,
        limit: Option<u32>,
    ) -> Result<super::models::TransfersResponse, DydxHttpError> {
        let endpoint = "/v4/transfers";
        let mut query_parts = vec![
            format!("address={address}"),
            format!("subaccountNumber={subaccount_number}"),
        ];

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }
        let query = query_parts.join("&");
        self.send_request(Method::GET, endpoint, Some(&query)).await
    }

    /// Fetch historical funding rates for a market.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_historical_funding(
        &self,
        ticker: &str,
        limit: Option<u32>,
        effective_before_or_at_height: Option<u64>,
        effective_before_or_at: Option<DateTime<Utc>>,
    ) -> Result<super::models::HistoricalFundingResponse, DydxHttpError> {
        let endpoint = format!("/v4/historicalFunding/{ticker}");
        let mut query_parts = Vec::new();

        if let Some(l) = limit {
            query_parts.push(format!("limit={l}"));
        }

        if let Some(height) = effective_before_or_at_height {
            query_parts.push(format!("effectiveBeforeOrAtHeight={height}"));
        }

        if let Some(before) = effective_before_or_at {
            let before_str = before.to_rfc3339();
            query_parts.push(format!(
                "effectiveBeforeOrAt={}",
                urlencoding::encode(&before_str)
            ));
        }

        let query = if query_parts.is_empty() {
            None
        } else {
            Some(query_parts.join("&"))
        };
        self.send_request(Method::GET, &endpoint, query.as_deref())
            .await
    }

    /// Returns the current server time.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_time(&self) -> Result<super::models::TimeResponse, DydxHttpError> {
        self.send_request(Method::GET, "/v4/time", None).await
    }

    /// Returns the current blockchain height.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response parsing fails.
    pub async fn get_height(&self) -> Result<super::models::HeightResponse, DydxHttpError> {
        self.send_request(Method::GET, "/v4/height", None).await
    }
}

/// Provides a higher-level HTTP client for the [dYdX v4](https://dydx.exchange) Indexer REST API.
///
/// This client wraps the underlying `DydxRawHttpClient` to handle conversions
/// into the Nautilus domain model, following the two-layer pattern established
/// in OKX, Bybit, and BitMEX adapters.
///
/// **Architecture:**
/// - **Raw client** (`DydxRawHttpClient`): Low-level HTTP methods matching dYdX Indexer API endpoints.
/// - **Domain client** (`DydxHttpClient`): High-level methods using Nautilus domain types.
///
/// The domain client:
/// - Wraps the raw client in an `Arc` for efficient cloning (required for Python bindings).
/// - Maintains an instrument cache using `DashMap` for thread-safe concurrent access.
/// - Provides standard cache methods: `cache_instruments()`, `cache_instrument()`, `get_instrument()`.
/// - Tracks cache initialization state for optimizations.
#[derive(Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.dydx", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.dydx")
)]
pub struct DydxHttpClient {
    /// Raw HTTP client wrapped in Arc for efficient cloning.
    pub(crate) inner: Arc<DydxRawHttpClient>,
    /// Shared instrument cache with multiple lookup indices.
    ///
    /// This cache is shared across HTTP client, WebSocket client, and execution client.
    /// It provides O(1) lookups by symbol, market ticker, or clob_pair_id.
    pub(crate) instrument_cache: Arc<InstrumentCache>,
    clock: &'static AtomicTime,
}

/// 子账户快照的只读证据；仓位数量对应 Indexer 原始市场键的完整解析结果。
#[derive(Debug)]
pub struct AccountSnapshotEvidence {
    pub address: String,
    pub subaccount_number: u32,
    pub latest_processed_block_height: u64,
    pub open_position_count: usize,
    /// 无 Age 响应头时为 None，不能解释为零秒缓存年龄。
    pub response_age_seconds: Option<u64>,
    pub equity: String,
    pub free_collateral: String,
    pub open_positions: Vec<PerpetualPositionEvidence>,
    pub asset_positions: Vec<AssetPositionEvidence>,
}

/// 仅供测试网恢复核对账户身份和 Indexer 高度，不代表余额或仓位证据。
#[derive(Debug)]
pub struct AccountIdentityEvidence {
    pub address: String,
    pub subaccount_number: u32,
    pub latest_processed_block_height: u64,
    /// 缺少 Age 时为未知，不能当作零秒。
    pub response_age_seconds: Option<u64>,
}

// 只解析身份投影，不因无关仓位字段缺失而阻断真实成交的只读补录。
// serde 的具名字段反序列化也会拒绝重复身份字段。
#[derive(Deserialize)]
struct IdentityEnvelope {
    subaccount: IdentitySubaccount,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentitySubaccount {
    address: String,
    subaccount_number: u32,
    latest_processed_block_height: String,
}

// 限定资金费证据使用具名字段，拒绝 JSON 重复关键字段而不是静默取最后一项。
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ScopedFundingEnvelope {
    funding_payments: Vec<ScopedFundingRow>,
    page_size: u64,
    total_results: u64,
    offset: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ScopedFundingRow {
    subaccount_number: String,
    created_at: String,
    created_at_height: String,
    perpetual_id: String,
    ticker: String,
    oracle_price: String,
    size: String,
    side: String,
    rate: String,
    payment: String,
    funding_index: String,
}

/// 与账户高度同一响应中的永续仓位字段。
#[derive(Debug)]
pub struct PerpetualPositionEvidence {
    pub market: String,
    pub status: String,
    pub side: String,
    pub size: String,
    pub entry_price: String,
    pub unrealized_pnl: String,
    /// Indexer 返回的累计资金费；不得把缺失值当作零。
    pub net_funding: String,
    /// 仅透传响应原始高度；原模型要求该字段存在，不得推断开仓周期。
    pub created_at_height: Option<u64>,
}

/// 与账户高度同一响应中的资产余额字段。
#[derive(Debug)]
pub struct AssetPositionEvidence {
    pub symbol: String,
    pub side: String,
    pub size: String,
    pub asset_id: String,
}

impl Clone for DydxHttpClient {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            instrument_cache: Arc::clone(&self.instrument_cache),
            clock: self.clock,
        }
    }
}

impl Default for DydxHttpClient {
    fn default() -> Self {
        Self::new(None, 60, None, DydxNetwork::Mainnet, None)
            .expect("Failed to create default DydxHttpClient")
    }
}

impl DydxHttpClient {
    /// 从固定的 Cosmos 测试网 HTTPS 节点读取链头，并复用本客户端配置的代理。
    pub async fn request_testnet_chain_header(&self) -> anyhow::Result<(String, u64, u64)> {
        if !self.is_testnet() {
            anyhow::bail!("chain header recovery endpoint requires dYdX testnet");
        }
        super::chain_header::request_testnet_chain_header(self.inner.proxy_url.as_deref()).await
    }

    /// Creates a new [`DydxHttpClient`] using the default dYdX Indexer HTTP URL,
    /// optionally overridden with a custom base URL.
    ///
    /// This constructor creates its own internal instrument cache. For shared caching
    /// across multiple clients, use [`new_with_cache`](Self::new_with_cache) instead.
    ///
    /// **Note**: No credentials are required as the dYdX Indexer API is publicly accessible.
    /// Order submission and trading operations use gRPC with blockchain transaction signing.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying HTTP client or retry manager cannot be created.
    pub fn new(
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        network: DydxNetwork,
        retry_config: Option<RetryConfig>,
    ) -> anyhow::Result<Self> {
        Self::new_with_cache(
            base_url,
            timeout_secs,
            proxy_url,
            network,
            retry_config,
            Arc::new(InstrumentCache::new()),
        )
    }

    /// Creates a new [`DydxHttpClient`] with a shared instrument cache.
    ///
    /// Use this constructor when sharing instrument data between HTTP client,
    /// WebSocket client, and execution client.
    ///
    /// # Arguments
    ///
    /// * `instrument_cache` - Shared instrument cache for lookups by symbol, ticker, or clob_pair_id
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying HTTP client or retry manager cannot be created.
    pub fn new_with_cache(
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        network: DydxNetwork,
        retry_config: Option<RetryConfig>,
        instrument_cache: Arc<InstrumentCache>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            inner: Arc::new(DydxRawHttpClient::new(
                base_url,
                timeout_secs,
                proxy_url,
                network,
                retry_config,
            )?),
            instrument_cache,
            clock: get_atomic_clock_realtime(),
        })
    }

    /// Requests instruments from the dYdX Indexer API and returns Nautilus domain types.
    ///
    /// This method does NOT automatically cache results. Use `fetch_and_cache_instruments()`
    /// for automatic caching, or call `cache_instruments()` manually with the results.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or parsing fails.
    /// Individual instrument parsing errors are logged as warnings.
    pub async fn request_instruments(
        &self,
        symbol: Option<String>,
        maker_fee: Option<Decimal>,
        taker_fee: Option<Decimal>,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let markets_response = self.inner.get_markets().await?;
        let ts_init = self.generate_ts_init();

        let mut instruments = Vec::new();
        let mut skipped_inactive = 0;

        for (ticker, market) in markets_response.markets {
            // Filter by symbol if specified
            if let Some(ref sym) = symbol
                && ticker != *sym
            {
                continue;
            }

            if !super::parse::is_market_active(&market.status) {
                log::debug!(
                    "Skipping inactive market {ticker} (status: {:?})",
                    market.status
                );
                skipped_inactive += 1;
                continue;
            }

            match super::parse::parse_instrument_any(&market, maker_fee, taker_fee, ts_init) {
                Ok(instrument) => {
                    instruments.push(instrument);
                }
                Err(e) => {
                    log::error!("Failed to parse instrument {ticker}: {e}");
                }
            }
        }

        if skipped_inactive > 0 {
            log::debug!(
                "Parsed {} instruments, skipped {} inactive",
                instruments.len(),
                skipped_inactive
            );
        } else {
            log::debug!("Parsed {} instruments", instruments.len());
        }

        Ok(instruments)
    }

    /// Fetches instruments from the API and caches them.
    ///
    /// This is a convenience method that fetches instruments and populates both
    /// the symbol-based and CLOB pair ID-based caches.
    ///
    /// On success, existing caches are cleared and repopulated atomically.
    /// On failure, existing caches are preserved (no partial updates).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails.
    pub async fn fetch_and_cache_instruments(&self) -> anyhow::Result<()> {
        // Fetch first - preserve existing cache on network failure
        let markets_response = self.inner.get_markets().await?;
        let ts_init = self.generate_ts_init();

        let mut parsed_instruments = Vec::new();
        let mut parsed_markets = Vec::new();
        let mut skipped_inactive = 0;

        for (ticker, market) in markets_response.markets {
            if !super::parse::is_market_active(&market.status) {
                log::debug!(
                    "Skipping inactive market {ticker} (status: {:?})",
                    market.status
                );
                skipped_inactive += 1;
                continue;
            }

            match super::parse::parse_instrument_any(&market, None, None, ts_init) {
                Ok(instrument) => {
                    parsed_instruments.push(instrument);
                    parsed_markets.push(market);
                }
                Err(e) => {
                    log::error!("Failed to parse instrument {ticker}: {e}");
                }
            }
        }

        // Only clear and repopulate cache after successful fetch and parse
        self.instrument_cache.clear();

        // Zip instruments with their market data for bulk insert
        let items: Vec<_> = parsed_instruments.into_iter().zip(parsed_markets).collect();

        if !items.is_empty() {
            self.instrument_cache.insert_many(items.clone());
        }

        let count = items.len();

        if skipped_inactive > 0 {
            log::debug!("Cached {count} instruments, skipped {skipped_inactive} inactive");
        } else {
            log::debug!("Cached {count} instruments");
        }

        Ok(())
    }

    /// Fetches a single instrument by ticker and caches it.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails.
    pub async fn fetch_and_cache_single_instrument(
        &self,
        ticker: &str,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        let markets_response = self.inner.get_market(ticker).await?;
        let ts_init = self.generate_ts_init();

        // The API returns all markets if ticker not found, so check specifically
        if let Some(market) = markets_response.markets.get(ticker) {
            if !super::parse::is_market_active(&market.status) {
                log::debug!(
                    "Skipping inactive market {ticker} (status: {:?})",
                    market.status
                );
                return Ok(None);
            }

            let instrument = parse_instrument_any(market, None, None, ts_init)?;
            self.instrument_cache
                .insert(instrument.clone(), market.clone());

            log::debug!("Fetched and cached new instrument: {ticker}");
            return Ok(Some(instrument));
        }

        Ok(None)
    }

    /// Caches multiple instruments (symbol lookup only).
    ///
    /// Use `fetch_and_cache_instruments()` for full caching with market params.
    /// Any existing instruments with the same symbols will be replaced.
    pub fn cache_instruments(&self, instruments: Vec<InstrumentAny>) {
        self.instrument_cache.insert_instruments_only(instruments);
    }

    /// Caches a single instrument (symbol lookup only).
    ///
    /// Use `fetch_and_cache_instruments()` for full caching with market params.
    /// Any existing instrument with the same symbol will be replaced.
    pub fn cache_instrument(&self, instrument: InstrumentAny) {
        self.instrument_cache.insert_instrument_only(instrument);
    }

    /// Gets an instrument from the cache by InstrumentId.
    #[must_use]
    pub fn get_instrument(&self, instrument_id: &InstrumentId) -> Option<InstrumentAny> {
        self.instrument_cache.get(instrument_id)
    }

    /// Gets an instrument by CLOB pair ID.
    ///
    /// Only works for instruments cached via `fetch_and_cache_instruments()`.
    #[must_use]
    pub fn get_instrument_by_clob_id(&self, clob_pair_id: u32) -> Option<InstrumentAny> {
        self.instrument_cache.get_by_clob_id(clob_pair_id)
    }

    /// Gets an instrument by market ticker (e.g., "BTC-USD").
    ///
    /// Only works for instruments cached via `fetch_and_cache_instruments()`.
    #[must_use]
    pub fn get_instrument_by_market(&self, ticker: &str) -> Option<InstrumentAny> {
        self.instrument_cache.get_by_market(ticker)
    }

    /// Gets market parameters for order submission from the cached market data.
    ///
    /// Returns the quantization parameters needed by OrderBuilder to construct
    /// properly formatted orders for the dYdX v4 protocol.
    ///
    /// # Errors
    ///
    /// Returns None if the instrument is not found in the market params cache.
    #[must_use]
    pub fn get_market_params(
        &self,
        instrument_id: &InstrumentId,
    ) -> Option<super::models::PerpetualMarket> {
        self.instrument_cache.get_market_params(instrument_id)
    }

    /// Requests historical trades for a symbol.
    ///
    /// Fetches trade data from the dYdX Indexer API's `/v4/trades/perpetualMarket/:ticker` endpoint.
    /// Results are ordered by creation time descending (newest first).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response cannot be parsed.
    pub async fn request_trades(
        &self,
        symbol: &str,
        limit: Option<u32>,
        starting_before_or_at_height: Option<u64>,
    ) -> anyhow::Result<super::models::TradesResponse> {
        self.inner
            .get_trades(symbol, limit, starting_before_or_at_height)
            .await
            .map_err(Into::into)
    }

    /// Requests historical candles for a symbol.
    ///
    /// Fetches candle data from the dYdX Indexer API's `/v4/candles/perpetualMarkets/:ticker` endpoint.
    /// Results are ordered by start time ascending (oldest first).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response cannot be parsed.
    pub async fn request_candles(
        &self,
        symbol: &str,
        resolution: DydxCandleResolution,
        limit: Option<u32>,
        from_iso: Option<DateTime<Utc>>,
        to_iso: Option<DateTime<Utc>>,
    ) -> anyhow::Result<super::models::CandlesResponse> {
        self.inner
            .get_candles(symbol, resolution, limit, from_iso, to_iso)
            .await
            .map_err(Into::into)
    }

    /// Requests historical bars for an instrument with optional pagination.
    ///
    /// Fetches candle data from the dYdX Indexer API and converts to Nautilus
    /// `Bar` objects. Supports time-chunked pagination for large date ranges.
    ///
    /// The resolution is derived internally from `bar_type` (no need to pass
    /// `DydxCandleResolution`). Incomplete bars (where `ts_event >= now`) are
    /// filtered out.
    ///
    /// Results are returned in chronological order (oldest first).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The bar type uses unsupported aggregation/price type.
    /// - The HTTP request fails or response cannot be parsed.
    /// - The instrument is not found in the cache.
    pub async fn request_bars(
        &self,
        bar_type: BarType,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
        limit: Option<u32>,
        timestamp_on_close: bool,
    ) -> anyhow::Result<Vec<Bar>> {
        let resolution = bar_type_to_resolution(&bar_type)?;
        let instrument_id = bar_type.instrument_id();

        let instrument = self
            .get_instrument(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        let ts_init = self.generate_ts_init();

        let mut all_bars: Vec<Bar> = Vec::new();

        // Determine bar duration in seconds for pagination chunking
        let spec = bar_type.spec();
        let bar_secs: i64 = match spec.aggregation {
            BarAggregation::Minute => spec.step.get() as i64 * 60,
            BarAggregation::Hour => spec.step.get() as i64 * 3_600,
            BarAggregation::Day => spec.step.get() as i64 * 86_400,
            _ => anyhow::bail!("Unsupported aggregation: {:?}", spec.aggregation),
        };

        match (start, end) {
            // Time-chunked pagination for date ranges
            (Some(range_start), Some(range_end)) if range_end > range_start => {
                let overall_limit = limit.unwrap_or(u32::MAX);
                let mut remaining = overall_limit;
                let bars_per_call = DYDX_MAX_BARS_PER_REQUEST.min(remaining);
                let chunk_duration = chrono::Duration::seconds(bar_secs * bars_per_call as i64);
                let mut chunk_start = range_start;

                while chunk_start < range_end && remaining > 0 {
                    let chunk_end = (chunk_start + chunk_duration).min(range_end);
                    let per_call_limit = remaining.min(DYDX_MAX_BARS_PER_REQUEST);

                    let response = self
                        .inner
                        .get_candles(
                            ticker,
                            resolution,
                            Some(per_call_limit),
                            Some(chunk_start),
                            Some(chunk_end),
                        )
                        .await?;

                    let count = response.candles.len() as u32;
                    if count == 0 {
                        break;
                    }

                    for candle in &response.candles {
                        match super::parse::parse_bar(
                            candle,
                            bar_type,
                            price_precision,
                            size_precision,
                            timestamp_on_close,
                            ts_init,
                        ) {
                            Ok(bar) => all_bars.push(bar),
                            Err(e) => log::warn!("Failed to parse candle for {instrument_id}: {e}"),
                        }
                    }

                    if remaining <= count {
                        break;
                    }
                    remaining -= count;
                    chunk_start += chunk_duration;
                }
            }
            // Single request (no date range or invalid range)
            _ => {
                let req_limit = limit.unwrap_or(DYDX_MAX_BARS_PER_REQUEST);
                let response = self
                    .inner
                    .get_candles(ticker, resolution, Some(req_limit), None, None)
                    .await?;

                for candle in &response.candles {
                    match super::parse::parse_bar(
                        candle,
                        bar_type,
                        price_precision,
                        size_precision,
                        timestamp_on_close,
                        ts_init,
                    ) {
                        Ok(bar) => all_bars.push(bar),
                        Err(e) => log::warn!("Failed to parse candle for {instrument_id}: {e}"),
                    }
                }
            }
        }

        // Filter incomplete bars (ts_event >= current time)
        let current_time_ns = self.generate_ts_init();
        all_bars.retain(|bar| bar.ts_event < current_time_ns);

        Ok(all_bars)
    }

    /// Requests historical trade ticks for an instrument with optional pagination.
    ///
    /// Fetches trade data from the dYdX Indexer API and converts them to Nautilus
    /// `TradeTick` objects. Supports cursor-based pagination using block height
    /// and client-side time filtering (the dYdX API has no timestamp filter).
    ///
    /// Results are returned in chronological order (oldest first).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails, response cannot be parsed,
    /// or the instrument is not found in the cache.
    ///
    /// # Panics
    ///
    /// This function will panic if the API returns a non-empty trades response
    /// but `last()` on the trades vector returns `None` (should never happen).
    pub async fn request_trade_ticks(
        &self,
        instrument_id: InstrumentId,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> anyhow::Result<Vec<TradeTick>> {
        const DYDX_MAX_TRADES_PER_REQUEST: u32 = 1_000;

        // Validation
        if let (Some(s), Some(e)) = (start, end) {
            anyhow::ensure!(s < e, "start ({s}) must be before end ({e})");
        }

        let instrument = self
            .get_instrument(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        let ts_init = self.generate_ts_init();

        // We always start pagination from the chain head (cursor = None). An earlier
        // version used `DEFAULT_BLOCK_TIME_SECS` with `get_height()` to skip directly
        // to an estimated target block, but any hardcoded block-time estimate that
        // underestimates the true average lands the cursor BEFORE the real `end`
        // block and silently drops the trades in the skipped window. Walking back
        // from head costs a few extra round-trips for stale `end` times but is
        // always correct. Per-call trades above `end` are filtered inside the loop.
        let overall_limit = limit.unwrap_or(u32::MAX);
        let mut remaining = overall_limit;
        let mut cursor_height: Option<u64> = None;
        let mut all_trades = Vec::new();
        // Global trade-id dedup across pages. Using a set prevents non-adjacent duplicates
        // from slipping past the legacy Vec::dedup_by adjacency check.
        let mut seen_trade_ids: ahash::AHashSet<String> = ahash::AHashSet::new();

        loop {
            let page_limit = remaining.min(DYDX_MAX_TRADES_PER_REQUEST);
            let response = self
                .inner
                .get_trades(ticker, Some(page_limit), cursor_height)
                .await?;

            let page_count = response.trades.len() as u32;
            if page_count == 0 {
                break;
            }

            // Trades come newest-first; oldest is last
            let oldest_trade = response.trades.last().unwrap();
            let oldest_height = oldest_trade.created_at_height;
            let oldest_created_at = oldest_trade.created_at;

            // Count how many unique (unseen) trades this page contributed
            let mut new_trades_this_page: usize = 0;
            let mut page_before_start = false;

            for trade in &response.trades {
                if !seen_trade_ids.insert(trade.id.clone()) {
                    // Already emitted; skip
                    continue;
                }

                if start.is_some_and(|s| trade.created_at < s) {
                    page_before_start = true;
                    continue;
                }

                if end.is_some_and(|e| trade.created_at > e) {
                    continue;
                }

                all_trades.push(super::parse::parse_trade_tick(
                    trade,
                    instrument_id,
                    price_precision,
                    size_precision,
                    ts_init,
                )?);
                new_trades_this_page += 1;
            }

            // If the oldest trade is before the start boundary we're done
            if let Some(s) = start
                && oldest_created_at < s
            {
                let _ = page_before_start;
                break;
            }

            // Advance the cursor by one block. `createdBeforeOrAtHeight` is an inclusive
            // upper bound, and the endpoint has no `after`/offset cursor, so keeping the
            // same height would re-request the same page. Any same-block trades that
            // overflowed the previous page are lost here; the dYdX venue tops out well
            // below `DYDX_MAX_TRADES_PER_REQUEST` trades per block in practice. The
            // `saturating_sub(1)` bottoms out at 0, which the `page_count == 0` guard at
            // the top of the loop handles.
            let next_cursor = Some(oldest_height.saturating_sub(1));

            // Terminal guard: if we're already at block 0 and this page produced nothing
            // new, there is nowhere further back to paginate.
            if oldest_height == 0 && new_trades_this_page == 0 {
                break;
            }
            cursor_height = next_cursor;

            remaining = remaining.saturating_sub(new_trades_this_page as u32);

            // Break on partial page (no more data) or limit reached
            if page_count < page_limit || remaining == 0 {
                break;
            }
        }

        // Reverse to chronological order (oldest first)
        all_trades.reverse();

        // Truncate to requested limit
        if let Some(lim) = limit {
            all_trades.truncate(lim as usize);
        }

        Ok(all_trades)
    }

    /// Requests historical funding rates for an instrument.
    ///
    /// Fetches funding rate data from the dYdX Indexer API's
    /// `/v4/historicalFunding/:ticker` endpoint and converts them to Nautilus
    /// `FundingRateUpdate` objects.
    ///
    /// Results are returned in chronological order (oldest first).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response cannot be parsed.
    pub async fn request_funding_rates(
        &self,
        instrument_id: InstrumentId,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let ts_init = self.generate_ts_init();

        let response = self
            .inner
            .get_historical_funding(ticker, limit, None, end)
            .await?;

        let mut rates = Vec::with_capacity(response.historical_funding.len());

        for entry in &response.historical_funding {
            // Filter by start time if specified
            if start.is_some_and(|s| entry.effective_at < s) {
                continue;
            }

            let ts_event =
                UnixNanos::from(entry.effective_at.timestamp_nanos_opt().ok_or_else(|| {
                    anyhow::anyhow!("Timestamp overflow for {}", entry.effective_at)
                })? as u64);

            rates.push(FundingRateUpdate::new(
                instrument_id,
                entry.rate,
                Some(60),
                None,
                ts_event,
                ts_init,
            ));
        }

        // dYdX returns newest first; reverse to chronological order
        rates.reverse();

        log::debug!("Fetched {} funding rates for {instrument_id}", rates.len(),);

        Ok(rates)
    }

    /// Requests an order book snapshot for a symbol.
    ///
    /// Fetches order book data from the dYdX Indexer API and converts it to Nautilus
    /// `OrderBookDeltas`. The snapshot is represented as a sequence of deltas starting
    /// with a CLEAR action followed by ADD actions for each level.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails, response cannot be parsed,
    /// or the instrument is not found in the cache.
    pub async fn request_orderbook_snapshot(
        &self,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<OrderBookDeltas> {
        let instrument = self
            .get_instrument(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let response = self.inner.get_orderbook(ticker).await?;

        let ts_init = self.generate_ts_init();
        let snapshot_flag = RecordFlag::F_SNAPSHOT as u8;

        let mut deltas = Vec::with_capacity(1 + response.bids.len() + response.asks.len());

        // Empty book snapshot: Clear alone must carry F_SNAPSHOT | F_LAST
        if response.bids.is_empty() && response.asks.is_empty() {
            let mut clear_delta = OrderBookDelta::clear(instrument_id, 0, ts_init, ts_init);
            clear_delta.flags = snapshot_flag | RecordFlag::F_LAST as u8;
            deltas.push(clear_delta);
            return Ok(OrderBookDeltas::new(instrument_id, deltas));
        }

        let mut clear_delta = OrderBookDelta::clear(instrument_id, 0, ts_init, ts_init);
        clear_delta.flags = snapshot_flag;
        deltas.push(clear_delta);

        for (i, level) in response.bids.iter().enumerate() {
            let is_last = i == response.bids.len() - 1 && response.asks.is_empty();
            let flags = if is_last {
                snapshot_flag | RecordFlag::F_LAST as u8
            } else {
                snapshot_flag
            };

            let order = BookOrder::new(
                NautilusOrderSide::Buy,
                Price::from_decimal_dp(level.price, instrument.price_precision())?,
                Quantity::from_decimal_dp(level.size, instrument.size_precision())?,
                0,
            );

            deltas.push(OrderBookDelta::new(
                instrument_id,
                BookAction::Add,
                order,
                flags,
                0,
                ts_init,
                ts_init,
            ));
        }

        for (i, level) in response.asks.iter().enumerate() {
            let is_last = i == response.asks.len() - 1;
            let flags = if is_last {
                snapshot_flag | RecordFlag::F_LAST as u8
            } else {
                snapshot_flag
            };

            let order = BookOrder::new(
                NautilusOrderSide::Sell,
                Price::from_decimal_dp(level.price, instrument.price_precision())?,
                Quantity::from_decimal_dp(level.size, instrument.size_precision())?,
                0,
            );

            deltas.push(OrderBookDelta::new(
                instrument_id,
                BookAction::Add,
                order,
                flags,
                0,
                ts_init,
                ts_init,
            ));
        }

        Ok(OrderBookDeltas::new(instrument_id, deltas))
    }

    /// Exposes raw HTTP client for testing and advanced use cases.
    ///
    /// This provides access to the underlying [`DydxRawHttpClient`] for cases
    /// where low-level API access is needed. Most users should use the domain
    /// client methods instead.
    #[must_use]
    pub fn raw_client(&self) -> &Arc<DydxRawHttpClient> {
        &self.inner
    }

    /// Returns `true` if this client is configured for testnet.
    #[must_use]
    pub fn is_testnet(&self) -> bool {
        self.inner.is_testnet()
    }

    /// Returns the base URL used by this client.
    #[must_use]
    pub fn base_url(&self) -> &str {
        self.inner.base_url()
    }

    /// Returns `true` if the instrument cache has been initialized.
    #[must_use]
    pub fn is_cache_initialized(&self) -> bool {
        self.instrument_cache.is_initialized()
    }

    /// Returns the number of instruments currently cached.
    #[must_use]
    pub fn cached_instruments_count(&self) -> usize {
        self.instrument_cache.len()
    }

    /// Returns a reference to the shared instrument cache.
    ///
    /// The cache provides lookups by symbol, market ticker, and clob_pair_id.
    #[must_use]
    pub fn instrument_cache(&self) -> &Arc<InstrumentCache> {
        &self.instrument_cache
    }

    /// Returns all cached instruments.
    ///
    /// This is a convenience method that collects all instruments into a Vec.
    #[must_use]
    pub fn all_instruments(&self) -> Vec<InstrumentAny> {
        self.instrument_cache.all_instruments()
    }

    /// Returns all cached instrument IDs.
    #[must_use]
    pub fn all_instrument_ids(&self) -> Vec<InstrumentId> {
        self.instrument_cache.all_instrument_ids()
    }

    fn generate_ts_init(&self) -> UnixNanos {
        self.clock.get_time_ns()
    }

    /// Requests order status reports for a subaccount.
    ///
    /// Fetches orders from the dYdX Indexer API and converts them to Nautilus
    /// `OrderStatusReport` objects.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or parsing fails.
    pub async fn request_order_status_reports(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let ts_init = self.generate_ts_init();

        // Convert instrument_id to market filter
        let market = instrument_id.map(|id| {
            let symbol = id.symbol.to_string();
            // Remove -PERP suffix if present to get the dYdX market format (e.g., ETH-USD)
            symbol.trim_end_matches("-PERP").to_string()
        });

        let orders = self
            .inner
            .get_orders(
                address,
                subaccount_number,
                market.as_deref(),
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;

        let mut reports = Vec::new();

        for order in orders {
            // Get instrument by clob_pair_id
            let instrument = match self.get_instrument_by_clob_id(order.clob_pair_id) {
                Some(inst) => inst,
                None => {
                    log::warn!(
                        "Skipping order {}: no cached instrument for clob_pair_id {}",
                        order.id,
                        order.clob_pair_id
                    );
                    continue;
                }
            };

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            match super::parse::parse_order_status_report(&order, &instrument, account_id, ts_init)
            {
                Ok(report) => reports.push(report),
                Err(e) => {
                    log::warn!("Failed to parse order {}: {e}", order.id);
                }
            }
        }

        Ok(reports)
    }

    /// 读取该子账户当前 Indexer 可返回的全部原始数值 client ID；满页拒绝不完整基线。
    pub async fn request_all_numeric_client_ids(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<Vec<(u32, u32)>> {
        let orders = self
            .inner
            .get_orders(
                address,
                subaccount_number,
                None,
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;
        if orders.len() >= DYDX_INDEXER_REPORT_LIMIT as usize {
            anyhow::bail!(
                "dYdX numeric client ID baseline may be truncated at {DYDX_INDEXER_REPORT_LIMIT} records"
            );
        }
        orders
            .into_iter()
            .map(|order| {
                let numeric = order
                    .client_id
                    .parse::<u32>()
                    .map_err(|_| anyhow::anyhow!("dYdX order has invalid numeric client ID"))?;
                Ok((numeric, order.client_metadata))
            })
            .collect()
    }

    /// 完整列举订单原始生命周期证据；每一行单独保留，不能按可复用的数值 ID 或 UUID 去重。
    pub async fn request_all_order_identities(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        // 与 Indexer SQL 的 dydx_uuid_from_subaccount_id_parts 保持同一 UUIDv5 命名空间和名称。
        let namespace = uuid::Uuid::parse_str("0f9da948-a6fb-4c45-9edc-4685c3f3317d")?;
        let expected_uuid = uuid::Uuid::new_v5(
            &namespace,
            format!("{address}-{subaccount_number}").as_bytes(),
        );
        let query = format!(
            "address={address}&subaccountNumber={subaccount_number}&limit={DYDX_INDEXER_REPORT_LIMIT}"
        );
        let response = self
            .inner
            .send_response(Method::GET, "/v4/orders", Some(&query))
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&response.body)?;
        if rows.len() >= DYDX_INDEXER_REPORT_LIMIT as usize {
            anyhow::bail!("dYdX order identity evidence may be truncated");
        }
        let mut expected_subaccount_id: Option<String> = None;
        rows.into_iter()
            .map(|raw| {
                let required_string = |key: &str| -> anyhow::Result<&str> {
                    raw.get(key)
                        .and_then(serde_json::Value::as_str)
                        .filter(|value| !value.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("dYdX order identity missing {key}"))
                };
                // serde 默认值会把缺失的 subaccountNumber 变成 0，必须先检查原始字段。
                let raw_number = raw
                    .get("subaccountNumber")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| {
                        anyhow::anyhow!("dYdX order identity missing subaccountNumber")
                    })?;
                if raw_number != u64::from(subaccount_number) {
                    anyhow::bail!("dYdX order identity subaccount mismatch");
                }
                for key in [
                    "id",
                    "subaccountId",
                    "clientId",
                    "clientMetadata",
                    "ticker",
                    "clobPairId",
                    "side",
                    "size",
                    "totalFilled",
                    "price",
                    "orderFlags",
                    "type",
                    "timeInForce",
                    "status",
                    "reduceOnly",
                    "postOnly",
                ] {
                    if raw.get(key).is_none_or(serde_json::Value::is_null) {
                        anyhow::bail!("dYdX order identity missing {key}");
                    }
                }
                let order: super::models::Order = serde_json::from_value(raw.clone())?;
                let numeric_id = order
                    .client_id
                    .parse::<u32>()
                    .map_err(|_| anyhow::anyhow!("dYdX order identity has invalid clientId"))?;
                let subaccount_id = required_string("subaccountId")?;
                if uuid::Uuid::parse_str(subaccount_id)? != expected_uuid {
                    anyhow::bail!("dYdX order identity subaccount UUID mismatch");
                }
                if let Some(expected) = &expected_subaccount_id {
                    if expected != subaccount_id {
                        anyhow::bail!("dYdX order identity has inconsistent subaccountId");
                    }
                } else {
                    expected_subaccount_id = Some(subaccount_id.to_string());
                }
                let market = required_string("ticker")?;
                if order.id.is_empty()
                    || order.size <= Decimal::ZERO
                    || order.price <= Decimal::ZERO
                    || market.trim().is_empty()
                {
                    anyhow::bail!("dYdX order identity has invalid required value");
                }
                Ok(serde_json::json!({
                    "venue_order_id": order.id,
                    "subaccount_id": subaccount_id,
                    "subaccount_number": subaccount_number,
                    "numeric_id": numeric_id,
                    "client_metadata": order.client_metadata,
                    "market": market,
                    "clob_pair_id": order.clob_pair_id,
                    "side": required_string("side")?,
                    "size": order.size.to_string(),
                    "total_filled": order.total_filled.to_string(),
                    "price": order.price.to_string(),
                    "order_flags": order.order_flags,
                    "order_type": required_string("type")?,
                    "time_in_force": required_string("timeInForce")?,
                    "status": required_string("status")?,
                    "reduce_only": order.reduce_only,
                    "post_only": order.post_only,
                    "good_til_block": order.good_til_block,
                    "good_til_block_time": order.good_til_block_time.map(|time| time.to_rfc3339()),
                    "created_at_height": order.created_at_height,
                    "updated_at_height": order.updated_at_height,
                }))
            })
            .collect()
    }

    /// 只读列举该子账户 Indexer 当前完整可见的原始成交 ID；满页和重复 ID 均拒绝。
    pub async fn request_all_fill_ids(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<Vec<String>> {
        if self.is_testnet() {
            // 模拟盘仅为基线读取 ID 与高度，不额外要求费用等非基线字段。
            return fill_evidence::collect_fill_ids(DYDX_INDEXER_REPORT_LIMIT, |page| async move {
                let query = format!(
                    "address={}&subaccountNumber={subaccount_number}&limit={DYDX_INDEXER_REPORT_LIMIT}&page={page}",
                    urlencoding::encode(address)
                );
                let response = self.inner.send_response(Method::GET, "/v4/fills", Some(&query)).await?;
                Ok(serde_json::from_slice(&response.body)?)
            }).await;
        }
        let response = self
            .inner
            .get_fills(
                address,
                subaccount_number,
                None,
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;
        if response.fills.len() >= DYDX_INDEXER_REPORT_LIMIT as usize {
            anyhow::bail!(
                "dYdX fill ID baseline may be truncated at {DYDX_INDEXER_REPORT_LIMIT} records"
            );
        }
        let mut seen = std::collections::HashSet::new();
        response
            .fills
            .into_iter()
            .map(|fill| {
                if fill.id.is_empty() || !seen.insert(fill.id.clone()) {
                    anyhow::bail!("dYdX fill ID baseline has missing or duplicate ID");
                }
                Ok(fill.id)
            })
            .collect()
    }

    /// 只读获取模拟子账户的原始逐笔成交证据；分页不一致或重复时不返回部分结果。
    ///
    /// 单页和总数仅描述 Indexer 当前可见的数据，不证明其已处理到链上最新高度。
    pub async fn request_all_fill_evidence(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        if !self.is_testnet() {
            anyhow::bail!("dYdX raw fill evidence is available only on testnet");
        }
        if address.is_empty() || address.trim() != address {
            anyhow::bail!("dYdX fill evidence requires a valid address");
        }
        // 官方 page 查询按 eventId 升序；固定页大小和总数，防止跨页插入时拼出错误快照。
        fill_evidence::collect_fill_evidence(
            subaccount_number,
            DYDX_INDEXER_REPORT_LIMIT,
            |page| async move {
                let query = format!(
                    "address={}&subaccountNumber={subaccount_number}&limit={DYDX_INDEXER_REPORT_LIMIT}&page={page}",
                    urlencoding::encode(address)
                );
                let response = self.inner.send_response(Method::GET, "/v4/fills", Some(&query)).await?;
                Ok(serde_json::from_slice(&response.body)?)
            },
            |market| crate::common::parse::parse_instrument_id(market).to_string(),
        ).await
    }

    /// 返回该子账户在 Indexer 单页中完整可见的资金费记录；分页不稳定时拒绝拼接。
    pub async fn request_funding_payments_evidence(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<serde_json::Value> {
        self.request_funding_evidence_inner(address, subaccount_number, None).await
    }

    /// 只返回测试网在 UTC 下界（含）之后指定市场的 Indexer 可见资金费。
    /// 单页一致不代表链已追平，也不确定资金费与策略周期的归属。
    pub async fn request_funding_payments_since_evidence(
        &self,
        address: &str,
        subaccount_number: u32,
        ticker: &str,
        created_on_or_after: &str,
    ) -> anyhow::Result<serde_json::Value> {
        if !self.is_testnet() || address.is_empty() || address.trim() != address || address.len() > 128
            || subaccount_number > 127 || ticker.is_empty() || ticker.len() > 64
            || !ticker.bytes().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'-')
            || ticker.starts_with('-') || ticker.ends_with('-') || created_on_or_after.len() > 40 {
            anyhow::bail!("dYdX funding evidence has invalid testnet account or market");
        }
        let since = DateTime::parse_from_rfc3339(created_on_or_after)?;
        if since.offset().local_minus_utc() != 0 {
            anyhow::bail!("dYdX funding evidence requires UTC baseline");
        }
        self.request_funding_evidence_inner(address, subaccount_number, Some((ticker, since))).await
    }

    async fn request_funding_evidence_inner(
        &self,
        address: &str,
        subaccount_number: u32,
        scope: Option<(&str, DateTime<chrono::FixedOffset>)>,
    ) -> anyhow::Result<serde_json::Value> {
        // 服务端 page=1 才附总数；零支付必须保留，否则带仓恢复会漏掉结算周期。
        let query = match scope.as_ref() {
            Some((ticker, since)) => format!(
                "address={}&subaccountNumber={subaccount_number}&limit={DYDX_INDEXER_REPORT_LIMIT}&page=1&showZeroPayments=true&ticker={}&createdOnOrAfter={}",
                urlencoding::encode(address), urlencoding::encode(ticker), urlencoding::encode(&since.to_rfc3339())
            ),
            None => format!("address={address}&subaccountNumber={subaccount_number}&limit={DYDX_INDEXER_REPORT_LIMIT}&page=1&showZeroPayments=true"),
        };
        let response = self
            .inner
            .send_response(Method::GET, "/v4/fundingPayments", Some(&query))
            .await?;
        let age = response
            .headers
            .get("age")
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| anyhow::anyhow!("dYdX funding response has invalid Age header"))?;
        let raw: serde_json::Value = if scope.is_some() {
            let envelope: ScopedFundingEnvelope = serde_json::from_slice(&response.body)?;
            serde_json::to_value(envelope)?
        } else {
            serde_json::from_slice(&response.body)?
        };
        let rows = raw
            .get("fundingPayments")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("dYdX funding response missing payments"))?;
        let page_size = raw
            .get("pageSize")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("dYdX funding response missing pageSize"))?;
        let total = raw
            .get("totalResults")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("dYdX funding response missing totalResults"))?;
        let offset = raw
            .get("offset")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("dYdX funding response missing offset"))?;
        if page_size != u64::from(DYDX_INDEXER_REPORT_LIMIT)
            || offset != 0
            || total >= u64::from(DYDX_INDEXER_REPORT_LIMIT)
            || rows.len() as u64 != total
        {
            anyhow::bail!("dYdX funding payment history is incomplete or paginated");
        }
        let mut seen = std::collections::HashSet::new();
        let mut payments = Vec::with_capacity(rows.len());
        for row in rows {
            let string = |key: &str| -> anyhow::Result<&str> {
                row.get(key)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("dYdX funding payment missing {key}"))
            };
            let row_number = string("subaccountNumber")?.parse::<u32>()?;
            if row_number != subaccount_number {
                anyhow::bail!("dYdX funding payment subaccount mismatch");
            }
            let created_at = string("createdAt")?;
            let created_at_height = string("createdAtHeight")?.parse::<u64>()?;
            let perpetual_id = string("perpetualId")?.parse::<u32>()?;
            let ticker = string("ticker")?;
            let side = string("side")?;
            if created_at_height == 0 || !matches!(side, "LONG" | "SHORT") {
                anyhow::bail!("dYdX funding payment has invalid height or side");
            }
            let created = DateTime::parse_from_rfc3339(created_at)?;
            if let Some((expected_ticker, since)) = scope.as_ref() {
                if ticker != *expected_ticker || created < *since {
                    anyhow::bail!("dYdX funding payment outside requested scope");
                }
            }
            // 同一 UTC 时刻的不同 ISO 写法仍是同一个 Indexer 复合主键。
            let key_time = if scope.is_some() { created.with_timezone(&Utc).to_rfc3339() } else { created_at.to_string() };
            if !seen.insert((key_time, ticker.to_string())) {
                anyhow::bail!("dYdX funding payment history has duplicate primary key");
            }
            for key in ["oraclePrice", "size", "rate", "payment", "fundingIndex"] {
                let value = Decimal::from_str_exact(string(key)?)?;
                // 官方 SQL 对 SHORT 持仓使用带符号净仓位，size 为负数是合法证据。
                if key == "oraclePrice" && value <= Decimal::ZERO {
                    anyhow::bail!("dYdX funding payment has invalid oracle price");
                }
            }
            payments.push(serde_json::json!({
                "subaccount_number": row_number,
                "created_at": created_at,
                "created_at_height": created_at_height,
                "perpetual_id": perpetual_id,
                "ticker": ticker,
                "oracle_price": string("oraclePrice")?,
                "size": string("size")?,
                "side": side,
                "rate": string("rate")?,
                "payment": string("payment")?,
                "funding_index": string("fundingIndex")?,
            }));
        }
        Ok(serde_json::json!({
            "address": address,
            "subaccount_number": subaccount_number,
            "total_results": total,
            "response_age_seconds": age,
            "payments": payments,
        }))
    }

    /// 同一响应只读核验测试网账户身份与 Indexer 高度；不能用于推断资产或仓位。
    pub async fn request_account_identity_evidence(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<AccountIdentityEvidence> {
        if !self.is_testnet() {
            anyhow::bail!("dYdX account identity evidence is testnet only");
        }
        let endpoint = format!("/v4/addresses/{}/subaccountNumber/{subaccount_number}", urlencoding::encode(address));
        let response = self.inner.send_response(Method::GET, &endpoint, None).await?;
        let response_age_seconds = response.headers.get("age")
            .map(|value| value.parse::<u64>()).transpose()
            .map_err(|_| anyhow::anyhow!("dYdX subaccount response has invalid Age header"))?;
        let actual: IdentityEnvelope = serde_json::from_slice(&response.body)?;
        if address.is_empty() || actual.subaccount.address != address
            || actual.subaccount.subaccount_number != subaccount_number {
            anyhow::bail!("dYdX subaccount identity mismatch");
        }
        let height = actual.subaccount.latest_processed_block_height.parse::<u64>()
            .ok().filter(|height| *height > 0)
            .ok_or_else(|| anyhow::anyhow!("dYdX subaccount has invalid Indexer height"))?;
        Ok(AccountIdentityEvidence {
            address: actual.subaccount.address,
            subaccount_number: actual.subaccount.subaccount_number,
            latest_processed_block_height: height,
            response_age_seconds,
        })
    }

    /// 获取账户存在性、实际归属、Indexer 高度和完整仓位集合的证据；缺字段时拒绝空仓推断。
    pub async fn request_account_snapshot_evidence(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> anyhow::Result<AccountSnapshotEvidence> {
        let endpoint = format!("/v4/addresses/{address}/subaccountNumber/{subaccount_number}");
        let response = self
            .inner
            .send_response(Method::GET, &endpoint, None)
            .await?;
        // Age 与正文来自同一响应；缺失代表未知，不能冒充 0 秒新鲜。
        let age = response
            .headers
            .get("age")
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| anyhow::anyhow!("dYdX subaccount response has invalid Age header"))?;
        let raw: serde_json::Value = serde_json::from_slice(&response.body)?;
        let subaccount = raw
            .get("subaccount")
            .ok_or_else(|| anyhow::anyhow!("dYdX subaccount snapshot missing account"))?;
        if !subaccount
            .get("openPerpetualPositions")
            .is_some_and(serde_json::Value::is_object)
        {
            anyhow::bail!("dYdX subaccount snapshot missing complete positions");
        }
        if !subaccount
            .get("assetPositions")
            .is_some_and(serde_json::Value::is_object)
        {
            anyhow::bail!("dYdX subaccount snapshot missing complete asset positions");
        }
        if subaccount.get("latestProcessedBlockHeight").is_none() {
            anyhow::bail!("dYdX subaccount snapshot missing Indexer height");
        }
        let parsed: super::models::SubaccountResponse = serde_json::from_value(raw)?;
        let actual = parsed.subaccount;
        if actual.address != address || actual.subaccount_number != subaccount_number {
            anyhow::bail!("dYdX subaccount snapshot identity mismatch");
        }
        let height = actual
            .latest_processed_block_height
            .filter(|height| *height > 0)
            .ok_or_else(|| {
                anyhow::anyhow!("dYdX subaccount snapshot has invalid Indexer height")
            })?;
        let mut open_positions = actual
            .open_perpetual_positions
            .iter()
            .map(|(market, position)| -> anyhow::Result<PerpetualPositionEvidence> {
                // 市场键与响应内部身份须一致，不能把另一市场的仓位重新标记。
                if market.as_str() != position.market.as_str() {
                    anyhow::bail!("dYdX subaccount position market mismatch");
                }
                Ok(PerpetualPositionEvidence {
                    market: market.clone(),
                    status: position.status.to_string().to_ascii_uppercase(),
                    side: position.side.to_string().to_ascii_uppercase(),
                    size: position.size.to_string(),
                    entry_price: position.entry_price.to_string(),
                    unrealized_pnl: position.unrealized_pnl.to_string(),
                    net_funding: position.net_funding.to_string(),
                    created_at_height: Some(position.created_at_height),
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        open_positions.sort_by(|a, b| a.market.cmp(&b.market));
        let mut asset_positions = actual
            .asset_positions
            .values()
            .map(|position| AssetPositionEvidence {
                symbol: position.symbol.to_string(),
                side: position.side.to_string().to_ascii_uppercase(),
                size: position.size.to_string(),
                asset_id: position.asset_id.clone(),
            })
            .collect::<Vec<_>>();
        asset_positions.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        Ok(AccountSnapshotEvidence {
            address: actual.address,
            subaccount_number: actual.subaccount_number,
            latest_processed_block_height: height,
            open_position_count: open_positions.len(),
            response_age_seconds: age,
            equity: actual.equity.to_string(),
            free_collateral: actual.free_collateral.to_string(),
            open_positions,
            asset_positions,
        })
    }

    /// 完整读取后按状态和更新时间筛选；满页时拒绝不完整结果。
    pub async fn request_order_status_reports_filtered(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
        open_only: bool,
        start_ns: Option<i64>,
        end_ns: Option<i64>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        validate_report_window(start_ns, end_ns)?;
        let ts_init = self.generate_ts_init();

        // Convert instrument_id to market filter
        let market = instrument_id.map(|id| {
            let symbol = id.symbol.to_string();
            // Remove -PERP suffix if present to get the dYdX market format (e.g., ETH-USD)
            symbol.trim_end_matches("-PERP").to_string()
        });

        let orders = self
            .inner
            .get_orders(
                address,
                subaccount_number,
                market.as_deref(),
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;

        // Indexer 返回满页时无法证明历史订单完整，不能将其用于安全对账。
        if orders.len() >= DYDX_INDEXER_REPORT_LIMIT as usize {
            anyhow::bail!(
                "dYdX order report may be truncated at {DYDX_INDEXER_REPORT_LIMIT} records"
            );
        }

        let mut reports = Vec::new();

        for order in orders {
            // Nautilus 当前将 best-effort 撤单映射为终态，不能用于证明没有挂单。
            if matches!(order.status, DydxOrderStatus::BestEffortCanceled) {
                anyhow::bail!("dYdX best-effort canceled order has uncertain status");
            }
            // 只排除已确认的终态。
            let terminal = matches!(
                order.status,
                DydxOrderStatus::Filled | DydxOrderStatus::Canceled
            );
            if open_only && terminal {
                continue;
            }
            // 无更新时间时不能证明订单位于时间窗外；活动订单也不能因旧时间被漏掉。
            if terminal && !timestamp_in_window(order.updated_at, start_ns, end_ns)? {
                continue;
            }
            // Get instrument by clob_pair_id
            let instrument = self
                .get_instrument_by_clob_id(order.clob_pair_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Cannot reconcile order {}: no cached instrument for clob_pair_id {}",
                        order.id,
                        order.clob_pair_id
                    )
                })?;

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            let report =
                super::parse::parse_order_status_report(&order, &instrument, account_id, ts_init)
                    .map_err(|e| anyhow::anyhow!("Failed to parse order {}: {e}", order.id))?;
            reports.push(report);
        }

        Ok(reports)
    }

    /// Requests fill reports for a subaccount.
    ///
    /// Fetches fills from the dYdX Indexer API and converts them to Nautilus
    /// `FillReport` objects.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or parsing fails.
    pub async fn request_fill_reports(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<FillReport>> {
        let ts_init = self.generate_ts_init();

        // Convert instrument_id to market filter
        let market = instrument_id.map(|id| {
            let symbol = id.symbol.to_string();
            symbol.trim_end_matches("-PERP").to_string()
        });

        let fills_response = self
            .inner
            .get_fills(
                address,
                subaccount_number,
                market.as_deref(),
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;

        let mut reports = Vec::new();

        for fill in fills_response.fills {
            // Get instrument by market ticker (e.g., "BTC-USD")
            let instrument = match self.get_instrument_by_market(&fill.market) {
                Some(inst) => inst,
                None => {
                    log::warn!(
                        "Skipping fill {}: no cached instrument for market {}",
                        fill.id,
                        fill.market
                    );
                    continue;
                }
            };

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            match super::parse::parse_fill_report(&fill, &instrument, account_id, ts_init) {
                Ok(report) => reports.push(report),
                Err(e) => {
                    log::warn!("Failed to parse fill {}: {e}", fill.id);
                }
            }
        }

        Ok(reports)
    }

    /// 完整读取后按成交时间筛选；不能将截断页当作完整快照。
    pub async fn request_fill_reports_filtered(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<i64>,
        end_ns: Option<i64>,
    ) -> anyhow::Result<Vec<FillReport>> {
        validate_report_window(start_ns, end_ns)?;
        let ts_init = self.generate_ts_init();

        // Convert instrument_id to market filter
        let market = instrument_id.map(|id| {
            let symbol = id.symbol.to_string();
            symbol.trim_end_matches("-PERP").to_string()
        });

        let fills_response = self
            .inner
            .get_fills(
                address,
                subaccount_number,
                market.as_deref(),
                Some(DYDX_INDEXER_REPORT_LIMIT),
            )
            .await?;

        // 满页也可能存在未返回的成交，必须拒绝不完整的恢复快照。
        if fills_response.fills.len() >= DYDX_INDEXER_REPORT_LIMIT as usize {
            anyhow::bail!(
                "dYdX fill report may be truncated at {DYDX_INDEXER_REPORT_LIMIT} records"
            );
        }

        let mut reports = Vec::new();

        for fill in fills_response.fills {
            if !timestamp_in_window(Some(fill.created_at), start_ns, end_ns)? {
                continue;
            }
            // Get instrument by market ticker (e.g., "BTC-USD")
            let instrument = self.get_instrument_by_market(&fill.market).ok_or_else(|| {
                anyhow::anyhow!(
                    "Cannot reconcile fill {}: no cached instrument for market {}",
                    fill.id,
                    fill.market
                )
            })?;

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            let report = super::parse::parse_fill_report(&fill, &instrument, account_id, ts_init)
                .map_err(|e| anyhow::anyhow!("Failed to parse fill {}: {e}", fill.id))?;
            reports.push(report);
        }

        Ok(reports)
    }

    /// Requests position status reports for a subaccount.
    ///
    /// Fetches positions from the dYdX Indexer API and converts them to Nautilus
    /// `PositionStatusReport` objects.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or parsing fails.
    pub async fn request_position_status_reports(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let ts_init = self.generate_ts_init();

        let subaccount_response = self
            .inner
            .get_subaccount(address, subaccount_number)
            .await?;

        let mut reports = Vec::new();

        for (market, position) in subaccount_response.subaccount.open_perpetual_positions {
            // Get instrument by market ticker (e.g., "BTC-USD")
            let instrument = match self.get_instrument_by_market(&market) {
                Some(inst) => inst,
                None => {
                    log::warn!("Skipping position: no cached instrument for market {market}");
                    continue;
                }
            };

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            match super::parse::parse_position_status_report(
                &position,
                &instrument,
                account_id,
                ts_init,
            ) {
                Ok(report) => reports.push(report),
                Err(e) => {
                    log::warn!("Failed to parse position for {market}: {e}");
                }
            }
        }

        Ok(reports)
    }

    /// demo 对账拒绝缺失或无法解析的仓位。
    pub async fn request_position_status_reports_strict(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let ts_init = self.generate_ts_init();

        let subaccount_response = self
            .inner
            .get_subaccount(address, subaccount_number)
            .await?;

        let mut reports = Vec::new();

        for (market, position) in subaccount_response.subaccount.open_perpetual_positions {
            // Get instrument by market ticker (e.g., "BTC-USD")
            let instrument = self.get_instrument_by_market(&market).ok_or_else(|| {
                anyhow::anyhow!(
                    "Cannot reconcile position: no cached instrument for market {market}"
                )
            })?;

            // Filter by instrument_id if specified
            if instrument_id.is_some_and(|filter_id| instrument.id() != filter_id) {
                continue;
            }

            let report = super::parse::parse_position_status_report(
                &position,
                &instrument,
                account_id,
                ts_init,
            )
            .map_err(|e| anyhow::anyhow!("Failed to parse position for {market}: {e}"))?;
            reports.push(report);
        }

        Ok(reports)
    }

    /// Requests account state for a subaccount.
    ///
    /// Fetches the subaccount from the dYdX Indexer API and converts it to a Nautilus
    /// `AccountState` with balances and margin calculations.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or parsing fails.
    pub async fn request_account_state(
        &self,
        address: &str,
        subaccount_number: u32,
        account_id: AccountId,
    ) -> anyhow::Result<AccountState> {
        let ts_init = self.generate_ts_init();
        let subaccount_response = self
            .inner
            .get_subaccount(address, subaccount_number)
            .await?;

        // Build instruments map from cache
        let instruments: HashMap<InstrumentId, InstrumentAny> = self
            .instrument_cache
            .all_instruments()
            .into_iter()
            .map(|inst| (inst.id(), inst))
            .collect();

        // Use current oracle prices from instrument cache (updated via WS)
        let oracle_prices = self.instrument_cache.to_oracle_prices_map();

        parse_account_state_from_http(
            &subaccount_response.subaccount,
            account_id,
            &instruments,
            &oracle_prices,
            ts_init,
            ts_init,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use axum::{Router, routing::get};
    use nautilus_common::testing::wait_until_async;
    use nautilus_model::identifiers::Symbol;
    use rstest::rstest;

    use super::*;
    use crate::{common::consts::DYDX_VENUE, http::error};

    #[test]
    fn test_scoped_funding_wire_rejects_duplicate_evidence_fields() {
        let raw = r#"{"fundingPayments":[{"subaccountNumber":"0","createdAt":"2026-10-30T00:00:00Z","createdAtHeight":"123","perpetualId":"0","ticker":"BTC-USD","oraclePrice":"70000","size":"0.1","side":"LONG","rate":"0.0001","payment":"0","fundingIndex":"1"}],"pageSize":1000,"totalResults":1,"offset":0}"#;
        assert!(serde_json::from_str::<ScopedFundingEnvelope>(raw).is_ok());
        for (original, duplicate) in [
            (r#""ticker":"BTC-USD""#, r#""ticker":"ETH-USD","ticker":"BTC-USD""#),
            (r#""payment":"0""#, r#""payment":"1","payment":"0""#),
            (r#""totalResults":1"#, r#""totalResults":2,"totalResults":1"#),
            (r#""createdAt":"2026-10-30T00:00:00Z""#, r#""createdAt":"2026-10-29T00:00:00Z","createdAt":"2026-10-30T00:00:00Z""#),
            (r#""fundingPayments":["#, r#""fundingPayments":[],"fundingPayments":["#),
        ] {
            assert!(serde_json::from_str::<ScopedFundingEnvelope>(&raw.replace(original, duplicate)).is_err());
        }
    }

    #[tokio::test]
    async fn test_raw_client_creation() {
        let client = DydxRawHttpClient::new(None, 30, None, DydxNetwork::Mainnet, None);
        assert!(client.is_ok());

        let client = client.unwrap();
        assert!(!client.is_testnet());
        assert_eq!(client.base_url(), DYDX_HTTP_URL);
    }

    #[tokio::test]
    async fn test_raw_client_testnet() {
        let client = DydxRawHttpClient::new(None, 30, None, DydxNetwork::Testnet, None);
        assert!(client.is_ok());

        let client = client.unwrap();
        assert!(client.is_testnet());
        assert_eq!(client.base_url(), DYDX_TESTNET_HTTP_URL);
    }

    #[rstest]
    fn test_rest_rate_limiter_shared_per_base_url() {
        let shared_a = rest_rate_limiter(DYDX_HTTP_URL);
        let shared_b = rest_rate_limiter(DYDX_HTTP_URL);
        let isolated = rest_rate_limiter("http://rate-limiter-test.invalid");

        // Same base URL: data and execution clients on a network share one bucket.
        assert!(Arc::ptr_eq(&shared_a, &shared_b));
        // Distinct base URL: custom endpoints and mock servers stay isolated.
        assert!(!Arc::ptr_eq(&shared_a, &isolated));
    }

    #[tokio::test]
    async fn test_domain_client_creation() {
        let client = DydxHttpClient::new(None, 30, None, DydxNetwork::Mainnet, None);
        assert!(client.is_ok());

        let client = client.unwrap();
        assert!(!client.is_testnet());
        assert_eq!(client.base_url(), DYDX_HTTP_URL);
        assert!(!client.is_cache_initialized());
        assert_eq!(client.cached_instruments_count(), 0);
    }

    #[tokio::test]
    async fn test_domain_client_testnet() {
        let client = DydxHttpClient::new(None, 30, None, DydxNetwork::Testnet, None);
        assert!(client.is_ok());

        let client = client.unwrap();
        assert!(client.is_testnet());
        assert_eq!(client.base_url(), DYDX_TESTNET_HTTP_URL);
    }

    #[tokio::test]
    async fn test_mainnet_client_rejects_testnet_recovery_chain_header() {
        let client = DydxHttpClient::new(None, 30, None, DydxNetwork::Mainnet, None).unwrap();
        let error = client.request_testnet_chain_header().await.unwrap_err();
        assert!(error.to_string().contains("requires dYdX testnet"));
    }

    #[tokio::test]
    async fn test_domain_client_default() {
        let client = DydxHttpClient::default();
        assert!(!client.is_testnet());
        assert_eq!(client.base_url(), DYDX_HTTP_URL);
        assert!(!client.is_cache_initialized());
    }

    #[tokio::test]
    async fn test_domain_client_clone() {
        let client = DydxHttpClient::new(None, 30, None, DydxNetwork::Mainnet, None).unwrap();

        // Clone before initialization
        let cloned = client.clone();
        assert!(!cloned.is_cache_initialized());

        client.instrument_cache.insert_instruments_only(vec![]);

        // Clone after initialization
        #[expect(clippy::redundant_clone)]
        let cloned_after = client.clone();
        assert!(cloned_after.is_cache_initialized());
    }

    #[rstest]
    fn test_domain_client_get_instrument_not_found() {
        let client = DydxHttpClient::default();
        let instrument_id = InstrumentId::new(Symbol::new("ETH-USD-PERP"), *DYDX_VENUE);
        let result = client.get_instrument(&instrument_id);
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_http_timeout_respects_configuration_and_does_not_block() {
        use tokio::net::TcpListener;

        let handler_entered = Arc::new(AtomicBool::new(false));
        let handler_entered_clone = Arc::clone(&handler_entered);
        let router = Router::new()
            .route(
                "/v4/slow",
                get(move || async move {
                    handler_entered_clone.store(true, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    "ok"
                }),
            )
            .route("/health", get(|| async { "ok" }));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            axum::serve(listener, router.into_make_service())
                .await
                .unwrap();
        });

        let base_url = format!("http://{addr}");

        // The measured request must reach the slow route, so establish that the server is
        // accepting before starting the clock: binding the listener makes the port
        // connectable before the serve task has reached its accept loop.
        let ready_url = format!("{base_url}/health");
        let probe =
            HttpClient::new(HashMap::new(), Vec::new(), Vec::new(), None, None, None).unwrap();
        wait_until_async(
            || {
                let url = ready_url.clone();
                let probe = probe.clone();
                async move { probe.get(url, None, None, Some(1), None).await.is_ok() }
            },
            std::time::Duration::from_secs(5),
        )
        .await;

        // Configure a small operation timeout and no retries so the request
        // fails quickly even though the handler sleeps for 5 seconds.
        let retry_config = RetryConfig {
            max_retries: 0,
            initial_delay_ms: 1,
            max_delay_ms: 1,
            backoff_factor: 1.0,
            jitter_ms: 0,
            operation_timeout_ms: Some(500),
            immediate_first: true,
            max_elapsed_ms: Some(1_000),
        };

        // Keep HTTP client timeout at a typical value; rely on RetryManager
        // operation timeout to enforce non-blocking behavior.
        let client = DydxRawHttpClient::new(
            Some(base_url),
            60,
            None,
            DydxNetwork::Mainnet,
            Some(retry_config),
        )
        .unwrap();

        let start = std::time::Instant::now();
        let result: Result<serde_json::Value, error::DydxHttpError> =
            client.send_request(Method::GET, "/v4/slow", None).await;
        let elapsed = start.elapsed();

        // RetryManager 通过字符串构造超时错误，验证当前返回格式。
        let expected = "Timed out after 500ms";
        assert!(
            matches!(
                &result,
                Err(error::DydxHttpError::HttpClientError(message)) if message == expected
            ),
            "Expected operation timeout, received {result:?}"
        );
        assert!(
            handler_entered.load(Ordering::SeqCst),
            "Slow route was never entered"
        );
        assert!(elapsed < std::time::Duration::from_secs(3));
    }
}
