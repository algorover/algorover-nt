//! Bitget HTTP client implementation.

use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    common::{credential::sign, enums::BitgetProductType, urls::BITGET_HTTP_URL},
    http::{
        error::BitgetHttpError,
        models::{
            BitgetAccountSettings, BitgetApiResponse, BitgetCandle, BitgetCurrentFundingRate,
            BitgetFill, BitgetFundingRateHistoryData, BitgetInstrument, BitgetOpenOrdersData,
            BitgetOrder, BitgetOrderBook, BitgetPlaceOrderResult, BitgetTicker,
        },
    },
};

const INSTRUMENTS_PATH: &str = "/api/v3/market/instruments";
const ORDERBOOK_PATH: &str = "/api/v3/market/orderbook";
const TICKERS_PATH: &str = "/api/v3/market/tickers";
const FILLS_PATH: &str = "/api/v3/market/fills";
const CANDLES_PATH: &str = "/api/v3/market/candles";
/// `startTime` and `endTime` more than 90 days apart are rejected with code `00001`.
const CANDLE_MAX_SPAN_MS: u64 = 90 * 24 * 60 * 60 * 1000;
/// `limit` above 1000 is rejected with code `40020`. A full page is the newest candles in the window.
const CANDLE_PAGE_LIMIT: u32 = 1000;
const CANDLE_MAX_PAGES: usize = 10_000;
const CURRENT_FUNDING_RATE_PATH: &str = "/api/v3/market/current-fund-rate";
const FUNDING_RATE_HISTORY_PATH: &str = "/api/v3/market/history-fund-rate";
const ACCOUNT_SETTINGS_PATH: &str = "/api/v3/account/settings";
const ACCOUNT_ASSETS_PATH: &str = "/api/v3/account/assets";
const PLACE_ORDER_PATH: &str = "/api/v3/trade/place-order";
const CANCEL_ORDER_PATH: &str = "/api/v3/trade/cancel-order";
const MODIFY_ORDER_PATH: &str = "/api/v3/trade/modify-order";
const ORDER_INFO_PATH: &str = "/api/v3/trade/order-info";
const UNFILLED_ORDERS_PATH: &str = "/api/v3/trade/unfilled-orders";
const HISTORY_ORDERS_PATH: &str = "/api/v3/trade/history-orders";
const ORDER_FILLS_PATH: &str = "/api/v3/trade/fills";
const CURRENT_POSITION_PATH: &str = "/api/v3/position/current-position";
const SET_LEVERAGE_PATH: &str = "/api/v3/account/set-leverage";

/// Bitget API credentials used for signed REST calls.
#[derive(Clone, Debug)]
pub struct BitgetHttpCredentials {
    /// API key.
    pub api_key: String,
    /// API secret.
    pub api_secret: String,
    /// API passphrase.
    pub api_passphrase: String,
}

/// Asynchronous client for Bitget public and private HTTP endpoints.
#[derive(Clone, Debug)]
pub struct BitgetHttpClient {
    client: reqwest::Client,
    base_url: String,
    credentials: Option<BitgetHttpCredentials>,
    demo: bool,
    channel_api_code: Option<String>,
}

impl BitgetHttpClient {
    /// Creates a public client, using the official Bitget host unless overridden.
    #[must_use]
    pub fn new(base_url: Option<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: base_url.unwrap_or_else(|| BITGET_HTTP_URL.to_string()),
            credentials: None,
            demo: false,
            channel_api_code: None,
        }
    }

    /// Creates a signed client. When `demo` is true, sends `paptrading: 1`.
    #[must_use]
    pub fn with_credentials(
        credentials: BitgetHttpCredentials,
        demo: bool,
        base_url: Option<String>,
    ) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: base_url.unwrap_or_else(|| BITGET_HTTP_URL.to_string()),
            credentials: Some(credentials),
            demo,
            channel_api_code: None,
        }
    }

    /// Sets the broker channel API code sent in the `X-CHANNEL-API-CODE` header of signed
    /// requests (None: no header).
    #[must_use]
    pub fn with_channel_api_code(mut self, channel_api_code: Option<String>) -> Self {
        self.channel_api_code = channel_api_code;
        self
    }

    /// Fetches instruments for a Bitget product category.
    ///
    /// # Errors
    ///
    /// Returns an error for transport failures, non-success HTTP statuses, response decoding
    /// failures, or a non-success Bitget result code.
    pub async fn get_instruments(
        &self,
        product_type: BitgetProductType,
    ) -> Result<BitgetApiResponse<Vec<BitgetInstrument>>, BitgetHttpError> {
        self.get_public(
            INSTRUMENTS_PATH,
            &[("category", product_type.to_string())],
        )
        .await
    }

    /// Fetches and parses instruments into Nautilus domain objects.
    ///
    /// # Errors
    ///
    /// Returns transport/API errors. One definition that cannot be parsed is skipped;
    /// the error is returned only when every online instrument fails to parse.
    pub async fn request_instruments(
        &self,
        product_type: BitgetProductType,
    ) -> anyhow::Result<Vec<nautilus_model::instruments::InstrumentAny>> {
        use nautilus_core::nanos::UnixNanos;

        use crate::http::parse::parse_online_instruments;

        let response = self.get_instruments(product_type).await?;
        let ts = UnixNanos::default();
        parse_online_instruments(&response.data, product_type, ts, ts)
    }

    /// Fetches a public order book snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_orderbook(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        limit: Option<u32>,
    ) -> Result<BitgetApiResponse<BitgetOrderBook>, BitgetHttpError> {
        let mut query = Self::market_query(product_type, symbol);
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(ORDERBOOK_PATH, &query).await
    }

    /// Fetches public tickers, optionally restricted to one symbol.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_tickers(
        &self,
        product_type: BitgetProductType,
        symbol: Option<&str>,
    ) -> Result<BitgetApiResponse<Vec<BitgetTicker>>, BitgetHttpError> {
        let mut query = vec![("category", product_type.to_string())];
        if let Some(symbol) = symbol {
            query.push(("symbol", symbol.to_ascii_uppercase()));
        }
        self.get_public(TICKERS_PATH, &query).await
    }

    /// Fetches recent public fills.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_fills(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        limit: Option<u32>,
    ) -> Result<BitgetApiResponse<Vec<BitgetFill>>, BitgetHttpError> {
        let mut query = Self::market_query(product_type, symbol);
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(FILLS_PATH, &query).await
    }

    /// Fetches candlesticks using a Bitget interval such as `1H`.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_candles(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> Result<BitgetApiResponse<Vec<BitgetCandle>>, BitgetHttpError> {
        self.get_candles_range(product_type, symbol, interval, limit, None, None)
            .await
    }

    /// Fetches candlesticks with optional start/end millisecond bounds.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_candles_range(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Result<BitgetApiResponse<Vec<BitgetCandle>>, BitgetHttpError> {
        let mut query = Self::market_query(product_type, symbol);
        query.push(("interval", interval.to_string()));
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        if let Some(start_ms) = start_ms {
            query.push(("startTime", start_ms.to_string()));
        }
        if let Some(end_ms) = end_ms {
            query.push(("endTime", end_ms.to_string()));
        }
        self.get_public(CANDLES_PATH, &query).await
    }

    /// Fetches every candle in `[start_ms, end_ms]`, splitting Bitget's 90-day window and 1000-row page.
    ///
    /// A missing `end_ms` means now. Pages are newest-first, then merged, de-duplicated, and returned
    /// oldest-first. `limit` caps how many of the newest candles are returned; `None` returns the
    /// whole range. Without `start_ms` this is one request, because there is no lower bound to walk.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures, or when paging does not advance.
    pub async fn get_candles_covering(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Result<Vec<BitgetCandle>, BitgetHttpError> {
        let Some(start_ms) = start_ms else {
            return self
                .get_candles_range(product_type, symbol, interval, limit, None, end_ms)
                .await
                .map(|response| response.data);
        };
        let end_ms = end_ms.unwrap_or_else(unix_time_ms);
        let symbol = symbol.to_owned();
        let interval = interval.to_owned();
        let client = self.clone();
        collect_bitget_candles(
            start_ms,
            end_ms,
            limit,
            CANDLE_PAGE_LIMIT,
            CANDLE_MAX_SPAN_MS,
            move |window_start, cursor_end, page_limit| {
                let client = client.clone();
                let symbol = symbol.clone();
                let interval = interval.clone();
                async move {
                    client
                        .get_candles_range(
                            product_type,
                            &symbol,
                            &interval,
                            Some(page_limit),
                            Some(window_start),
                            Some(cursor_end),
                        )
                        .await
                        .map(|response| response.data)
                }
            },
        )
        .await
    }

    /// Fetches the current funding rate for a perpetual.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_current_funding_rate(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
    ) -> Result<BitgetApiResponse<Vec<BitgetCurrentFundingRate>>, BitgetHttpError> {
        self.get_public(
            CURRENT_FUNDING_RATE_PATH,
            &Self::market_query(product_type, symbol),
        )
        .await
    }

    /// Fetches historical funding rates for a perpetual.
    ///
    /// # Errors
    ///
    /// Returns an error for request, decoding, or Bitget API failures.
    pub async fn get_funding_rate_history(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        limit: Option<u32>,
    ) -> Result<BitgetApiResponse<BitgetFundingRateHistoryData>, BitgetHttpError> {
        let mut query = Self::market_query(product_type, symbol);
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(FUNDING_RATE_HISTORY_PATH, &query).await
    }

    /// Fetches UTA account settings (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_account_settings(
        &self,
    ) -> Result<BitgetApiResponse<BitgetAccountSettings>, BitgetHttpError> {
        self.request_signed("GET", ACCOUNT_SETTINGS_PATH, &[], None)
            .await
    }

    /// Fetches account assets (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_account_assets(&self) -> Result<BitgetApiResponse<Value>, BitgetHttpError> {
        self.request_signed("GET", ACCOUNT_ASSETS_PATH, &[], None)
            .await
    }

    /// Fetches current positions (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_positions(
        &self,
        product_type: BitgetProductType,
        symbol: Option<&str>,
    ) -> Result<BitgetApiResponse<Value>, BitgetHttpError> {
        let mut query = vec![("category", product_type.to_string())];
        if let Some(symbol) = symbol {
            query.push(("symbol", symbol.to_ascii_uppercase()));
        }
        self.request_signed("GET", CURRENT_POSITION_PATH, &query, None)
            .await
    }

    /// Fetches unfilled orders (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_open_orders(
        &self,
        product_type: BitgetProductType,
        symbol: Option<&str>,
    ) -> Result<BitgetApiResponse<BitgetOpenOrdersData>, BitgetHttpError> {
        let mut query = vec![("category", product_type.to_string())];
        if let Some(symbol) = symbol {
            query.push(("symbol", symbol.to_ascii_uppercase()));
        }
        self.request_signed("GET", UNFILLED_ORDERS_PATH, &query, None)
            .await
    }

    /// Fetches finished orders (`GET /api/v3/trade/history-orders`, signed).
    ///
    /// A filled or canceled order leaves the unfilled list. Reconciliation with
    /// `open_only` false must read this endpoint or it will treat that order as
    /// missing. Each query covers at most 30 days inside the 90-day window.
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_history_orders(
        &self,
        product_type: BitgetProductType,
        symbol: Option<&str>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<BitgetApiResponse<BitgetOpenOrdersData>, BitgetHttpError> {
        let mut query = vec![("category", product_type.to_string())];
        if let Some(symbol) = symbol.filter(|value| !value.is_empty()) {
            query.push(("symbol", symbol.to_ascii_uppercase()));
        }
        if let Some(start_ms) = start_ms {
            query.push(("startTime", start_ms.to_string()));
        }
        if let Some(end_ms) = end_ms {
            query.push(("endTime", end_ms.to_string()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            query.push(("cursor", cursor.to_owned()));
        }
        self.request_signed("GET", HISTORY_ORDERS_PATH, &query, None)
            .await
    }

    /// Fetches a single order by `orderId` or `clientOid` (signed).
    ///
    /// A successful response with `data: null` means the order does not exist.
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_order(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        order_id: &str,
        client_oid: Option<&str>,
    ) -> Result<BitgetApiResponse<Option<BitgetOrder>>, BitgetHttpError> {
        let mut query = vec![
            ("category", product_type.to_string()),
            ("symbol", symbol.to_ascii_uppercase()),
        ];
        if !order_id.is_empty() {
            query.push(("orderId", order_id.to_owned()));
        }
        if let Some(client_oid) = client_oid.filter(|value| !value.is_empty()) {
            query.push(("clientOid", client_oid.to_owned()));
        }
        if query.len() == 2 {
            return Err(BitgetHttpError::Api {
                code: "ORDER_ID".to_owned(),
                message: "orderId or clientOid is required".to_owned(),
            });
        }
        self.request_signed("GET", ORDER_INFO_PATH, &query, None)
            .await
    }

    /// Fetches private fill history (`GET /api/v3/trade/fills`).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_order_fills(
        &self,
        product_type: BitgetProductType,
        order_id: Option<&str>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<BitgetApiResponse<Value>, BitgetHttpError> {
        let mut query = vec![("category", product_type.to_string())];
        if let Some(order_id) = order_id.filter(|value| !value.is_empty()) {
            query.push(("orderId", order_id.to_owned()));
        }
        if let Some(start_ms) = start_ms {
            query.push(("startTime", start_ms.to_string()));
        }
        if let Some(end_ms) = end_ms {
            query.push(("endTime", end_ms.to_string()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            query.push(("cursor", cursor.to_owned()));
        }
        self.request_signed("GET", ORDER_FILLS_PATH, &query, None)
            .await
    }

    /// Places an order (signed REST path; WS Trade is the preferred ExecutionClient path).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn place_order(
        &self,
        body: Value,
    ) -> Result<BitgetApiResponse<BitgetPlaceOrderResult>, BitgetHttpError> {
        self.request_signed("POST", PLACE_ORDER_PATH, &[], Some(body))
            .await
    }

    /// Cancels an order (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn cancel_order(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        order_id: &str,
    ) -> Result<BitgetApiResponse<BitgetPlaceOrderResult>, BitgetHttpError> {
        let body = json!({
            "category": product_type.to_string(),
            "symbol": symbol.to_ascii_uppercase(),
            "orderId": order_id,
        });
        self.request_signed("POST", CANCEL_ORDER_PATH, &[], Some(body))
            .await
    }

    /// Modifies an order (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn modify_order(
        &self,
        body: Value,
    ) -> Result<BitgetApiResponse<BitgetPlaceOrderResult>, BitgetHttpError> {
        self.request_signed("POST", MODIFY_ORDER_PATH, &[], Some(body))
            .await
    }

    /// Sets leverage for a symbol (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn set_leverage(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        leverage: &str,
    ) -> Result<BitgetApiResponse<Value>, BitgetHttpError> {
        let body = json!({
            "category": product_type.to_string(),
            "symbol": symbol.to_ascii_uppercase(),
            "leverage": leverage,
        });
        self.request_signed("POST", SET_LEVERAGE_PATH, &[], Some(body))
            .await
    }

    fn market_query(
        product_type: BitgetProductType,
        symbol: &str,
    ) -> Vec<(&'static str, String)> {
        vec![
            ("category", product_type.to_string()),
            ("symbol", symbol.to_ascii_uppercase()),
        ]
    }

    async fn get_public<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<BitgetApiResponse<T>, BitgetHttpError> {
        let response = self
            .client
            .get(format!("{}{path}", self.base_url))
            .query(query)
            .send()
            .await?
            .error_for_status()?
            .json::<BitgetApiResponse<T>>()
            .await?;
        Self::ensure_success(response)
    }

    async fn request_signed<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<BitgetApiResponse<T>, BitgetHttpError> {
        let response = self.signed_request(method, path, query, body)?.send().await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        decode_signed_response(status, &bytes)
    }

    fn signed_request(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<reqwest::RequestBuilder, BitgetHttpError> {
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| BitgetHttpError::Api {
                code: "CREDENTIALS".to_owned(),
                message: "signed request requires credentials".to_owned(),
            })?;

        let query_string = if query.is_empty() {
            String::new()
        } else {
            let mut pairs = query
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>();
            pairs.sort();
            pairs.join("&")
        };
        // Sign the exact JSON bytes that will be sent on the wire.
        let body_string = match &body {
            Some(value) => serde_json::to_string(value).map_err(|err| BitgetHttpError::Api {
                code: "BODY".to_owned(),
                message: format!("serialize body: {err}"),
            })?,
            None => String::new(),
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time after epoch")
            .as_millis()
            .to_string();
        let signature = sign(
            &credentials.api_secret,
            &timestamp,
            method,
            path,
            (!query_string.is_empty()).then_some(query_string.as_str()),
            &body_string,
        );

        let url = if query_string.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            // Keep URL query identical to the signed query string (sorted raw pairs).
            format!("{}{path}?{query_string}", self.base_url)
        };
        let mut request = self
            .client
            .request(
                method
                    .parse()
                    .map_err(|err| BitgetHttpError::Api {
                        code: "METHOD".to_owned(),
                        message: format!("invalid method: {err}"),
                    })?,
                url,
            )
            .header("ACCESS-KEY", &credentials.api_key)
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-TIMESTAMP", timestamp)
            .header("ACCESS-PASSPHRASE", &credentials.api_passphrase)
            .header("Content-Type", "application/json")
            .header("locale", "en-US");
        if self.demo {
            request = request.header("paptrading", "1");
        }
        if let Some(channel_api_code) = &self.channel_api_code {
            request = request.header("X-CHANNEL-API-CODE", channel_api_code);
        }
        if !body_string.is_empty() {
            request = request.body(body_string);
        }
        Ok(request)
    }

    fn ensure_success<T>(response: BitgetApiResponse<T>) -> Result<BitgetApiResponse<T>, BitgetHttpError> {
        if response.code == "00000" {
            Ok(response)
        } else {
            Err(BitgetHttpError::Api {
                code: response.code,
                message: response.msg,
            })
        }
    }
}

/// Decodes a signed response, reading the result code first. An error envelope usually has
/// `data: null`, which a typed `T` cannot decode, and that must not replace Bitget's code.
fn decode_signed_response<T: DeserializeOwned>(
    status: reqwest::StatusCode,
    bytes: &[u8],
) -> Result<BitgetApiResponse<T>, BitgetHttpError> {
    #[derive(Deserialize)]
    struct ResultCode {
        code: String,
        #[serde(default)]
        msg: Option<String>,
    }

    if let Ok(result) = serde_json::from_slice::<ResultCode>(bytes) {
        if result.code != "00000" {
            return Err(BitgetHttpError::Api {
                code: result.code,
                message: result.msg.unwrap_or_default(),
            });
        }
    }
    serde_json::from_slice(bytes).map_err(|err| BitgetHttpError::Api {
        code: status.as_u16().to_string(),
        message: format!(
            "decode response (HTTP {status}): {err}; body={}",
            String::from_utf8_lossy(bytes)
        ),
    })
}

fn unix_time_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time after epoch")
            .as_millis(),
    )
    .expect("unix millis fit in u64")
}

fn candle_open_ms(candle: &BitgetCandle) -> Result<u64, BitgetHttpError> {
    candle.ts.parse::<u64>().map_err(|_| BitgetHttpError::Api {
        code: "CANDLE".to_owned(),
        message: format!("invalid candle timestamp '{}'", candle.ts),
    })
}

/// `None` when this window is exhausted and it already reaches `start_ms`.
/// Otherwise the exclusive next `endTime` (Bitget treats `endTime` as inclusive).
fn advance_candle_cursor(
    start_ms: u64,
    window_start: u64,
    cursor_end: u64,
    oldest_ts: Option<u64>,
    raw_len: usize,
    page_limit: u32,
) -> Result<Option<u64>, BitgetHttpError> {
    let page_full = page_limit > 0 && raw_len >= page_limit as usize;
    let next = match oldest_ts {
        Some(oldest) if page_full && oldest > window_start => oldest.saturating_sub(1),
        _ if window_start <= start_ms => return Ok(None),
        _ => window_start.saturating_sub(1),
    };
    if next >= cursor_end {
        return Err(BitgetHttpError::Api {
            code: "PAGINATION".to_owned(),
            message: "Bitget candle pagination cursor did not advance".to_owned(),
        });
    }
    Ok(Some(next))
}

async fn collect_bitget_candles<F, Fut>(
    start_ms: u64,
    end_ms: u64,
    limit: Option<u32>,
    page_limit: u32,
    max_span_ms: u64,
    mut fetch: F,
) -> Result<Vec<BitgetCandle>, BitgetHttpError>
where
    F: FnMut(u64, u64, u32) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<BitgetCandle>, BitgetHttpError>>,
{
    if end_ms < start_ms {
        return Ok(Vec::new());
    }
    if page_limit == 0 || max_span_ms == 0 {
        return Err(BitgetHttpError::Api {
            code: "PAGINATION".to_owned(),
            message: "Bitget candle page limit and window must be positive".to_owned(),
        });
    }
    let cap = limit.filter(|value| *value > 0).map(|value| value as usize);
    let mut cursor_end = end_ms;
    let mut by_open: BTreeMap<u64, BitgetCandle> = BTreeMap::new();
    let mut covered = false;
    for _step in 0..CANDLE_MAX_PAGES {
        if cursor_end < start_ms || cap.is_some_and(|cap| by_open.len() >= cap) {
            covered = true;
            break;
        }
        let window_start = cursor_end.saturating_sub(max_span_ms).max(start_ms);
        let request_limit = match cap {
            Some(cap) => u32::try_from((cap - by_open.len()).min(page_limit as usize))
                .unwrap_or(page_limit),
            None => page_limit,
        };
        if request_limit == 0 {
            covered = true;
            break;
        }
        // A range one millisecond longer than the 90-day window leaves the cursor on
        // `start_ms`. Bitget rejects `startTime == endTime` with HTTP 400, which fails
        // the whole history request. Ask for one extra millisecond; candles past the
        // caller's end are dropped below.
        let query_end = if window_start == cursor_end {
            cursor_end.saturating_add(1)
        } else {
            cursor_end
        };
        let page = fetch(window_start, query_end, request_limit).await?;
        let raw_len = page.len();
        let mut oldest: Option<u64> = None;
        for candle in page {
            let open_ms = candle_open_ms(&candle)?;
            if open_ms <= cursor_end {
                oldest = Some(oldest.map_or(open_ms, |current| current.min(open_ms)));
            }
            if (start_ms..=end_ms).contains(&open_ms) && open_ms <= cursor_end {
                by_open.entry(open_ms).or_insert(candle);
            }
        }
        if cap.is_some_and(|cap| by_open.len() >= cap) {
            covered = true;
            break;
        }
        match advance_candle_cursor(
            start_ms,
            window_start,
            cursor_end,
            oldest,
            raw_len,
            request_limit,
        )? {
            Some(next) => cursor_end = next,
            None => {
                covered = true;
                break;
            }
        }
    }
    if !covered {
        return Err(BitgetHttpError::Api {
            code: "PAGINATION".to_owned(),
            message: "Bitget candle pagination did not finish".to_owned(),
        });
    }
    let mut candles: Vec<_> = by_open.into_values().collect();
    if let Some(cap) = cap {
        if candles.len() > cap {
            candles = candles.split_off(candles.len() - cap);
        }
    }
    Ok(candles)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::{
        common::{enums::BitgetProductType, symbol::BitgetSymbol},
        http::parse::{parse_decimal, parse_timestamp_ms},
    };

    use super::{
        BitgetAccountSettings, BitgetCandle, BitgetHttpClient, BitgetHttpCredentials,
        BitgetHttpError, collect_bitget_candles, decode_signed_response,
    };

    #[test]
    fn signed_response_keeps_bitget_code_when_data_is_null() {
        let error = decode_signed_response::<BitgetAccountSettings>(
            reqwest::StatusCode::BAD_REQUEST,
            br#"{"code":"25620","msg":"permission denied","requestTime":1,"data":null}"#,
        )
        .unwrap_err();
        assert!(matches!(
            &error,
            BitgetHttpError::Api { code, message } if code == "25620" && message == "permission denied"
        ));
        assert_eq!(error.to_string(), "Bitget API error 25620: permission denied");
    }

    #[test]
    fn signed_response_decodes_account_settings_and_ignores_extra_fields() {
        let response = decode_signed_response::<BitgetAccountSettings>(
            reqwest::StatusCode::OK,
            br#"{"code":"00000","msg":"success","requestTime":1,"data":{"uid":"1","accountMode":"hybrid","assetMode":"multi_assets","accountLevel":"advanced","holdMode":"hedge_mode","symbolConfigList":[]}}"#,
        )
        .unwrap();
        assert_eq!(response.data.hold_mode, "hedge_mode");
        assert_eq!(response.data.account_mode, "hybrid");
    }

    #[test]
    fn signed_response_that_is_not_an_envelope_reports_the_http_status() {
        let error = decode_signed_response::<BitgetAccountSettings>(
            reqwest::StatusCode::BAD_GATEWAY,
            b"<html>bad gateway</html>",
        )
        .unwrap_err();
        assert!(matches!(&error, BitgetHttpError::Api { code, .. } if code == "502"));
    }

    #[test]
    fn signed_requests_carry_the_channel_api_code() {
        let credentials = BitgetHttpCredentials {
            api_key: "key".to_owned(),
            api_secret: "secret".to_owned(),
            api_passphrase: "passphrase".to_owned(),
        };
        let client = BitgetHttpClient::with_credentials(credentials.clone(), false, None)
            .with_channel_api_code(Some("2u943".to_owned()));
        let request = client
            .signed_request("POST", "/api/v3/trade/place-order", &[], Some(json!({})))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.headers()["X-CHANNEL-API-CODE"], "2u943");

        let request = BitgetHttpClient::with_credentials(credentials, false, None)
            .signed_request("POST", "/api/v3/trade/place-order", &[], Some(json!({})))
            .unwrap()
            .build()
            .unwrap();
        assert!(!request.headers().contains_key("X-CHANNEL-API-CODE"));
    }

    #[tokio::test]
    async fn live_request_instruments_parses_spot_and_usdt_futures() {
        use nautilus_model::instruments::Instrument;

        let client = BitgetHttpClient::new(None);
        let spot = client
            .request_instruments(BitgetProductType::Spot)
            .await
            .unwrap();
        let btc_spot = spot
            .iter()
            .find(|item| item.id().to_string() == "BTCUSDT-SPOT.BITGET")
            .expect("BTCUSDT-SPOT.BITGET");
        assert!(btc_spot.price_increment().as_f64() > 0.0);
        assert!(btc_spot.size_increment().as_f64() > 0.0);

        let perps = client
            .request_instruments(BitgetProductType::UsdtFutures)
            .await
            .unwrap();
        let btc_perp = perps
            .iter()
            .find(|item| item.id().to_string() == "BTCUSDT-USDT-FUTURES.BITGET")
            .expect("BTCUSDT-USDT-FUTURES.BITGET");
        assert!(btc_perp.price_increment().as_f64() > 0.0);
        assert!(btc_perp.size_increment().as_f64() > 0.0);
    }

    #[tokio::test]
    async fn live_get_instruments_maps_supported_categories() {
        let client = BitgetHttpClient::new(None);

        for product_type in [
            BitgetProductType::Spot,
            BitgetProductType::UsdtFutures,
            BitgetProductType::UsdcFutures,
        ] {
            let response = client.get_instruments(product_type).await.unwrap();
            assert_eq!(response.code, "00000");
            assert!(!response.data.is_empty(), "{product_type} must be non-empty");
            assert!(response.data.iter().all(|instrument| {
                !instrument.symbol.is_empty()
                    && !instrument.base_coin.is_empty()
                    && !instrument.quote_coin.is_empty()
                    && !instrument.status.is_empty()
            }));
        }

        let spot = BitgetSymbol::from_raw("BTCUSDT", BitgetProductType::Spot);
        assert_eq!(spot.to_instrument_id().to_string(), "BTCUSDT-SPOT.BITGET");
        let usdt = BitgetSymbol::from_raw("BTCUSDT", BitgetProductType::UsdtFutures);
        assert_eq!(
            usdt.to_instrument_id().to_string(),
            "BTCUSDT-USDT-FUTURES.BITGET",
        );
        let usdc = BitgetSymbol::from_raw("ETHUSDC", BitgetProductType::UsdcFutures);
        assert_eq!(
            usdc.to_instrument_id().to_string(),
            "ETHUSDC-USDC-FUTURES.BITGET",
        );
    }

    #[tokio::test]
    async fn live_get_orderbook_returns_parseable_levels() {
        let response = BitgetHttpClient::new(None)
            .get_orderbook(BitgetProductType::UsdtFutures, "BTCUSDT", Some(5))
            .await
            .unwrap();

        assert!(!response.data.asks.is_empty());
        assert!(!response.data.bids.is_empty());
        assert!(response.data.asks[0][0].is_finite());
        assert!(response.data.asks[0][1].is_finite());
        assert!(parse_timestamp_ms(&response.data.ts).is_ok());
    }

    #[tokio::test]
    async fn live_get_tickers_returns_parseable_prices_and_sizes() {
        let response = BitgetHttpClient::new(None)
            .get_tickers(BitgetProductType::UsdtFutures, Some("BTCUSDT"))
            .await
            .unwrap();

        assert!(!response.data.is_empty());
        let ticker = &response.data[0];
        assert!(parse_decimal(&ticker.last_price).unwrap() > 0.0);
        assert!(parse_decimal(&ticker.volume_24h).unwrap() > 0.0);
        assert!(parse_timestamp_ms(&ticker.ts).is_ok());
    }

    #[tokio::test]
    async fn live_get_fills_returns_parseable_trades() {
        let response = BitgetHttpClient::new(None)
            .get_fills(BitgetProductType::UsdtFutures, "BTCUSDT", Some(5))
            .await
            .unwrap();

        assert!(!response.data.is_empty());
        let fill = &response.data[0];
        assert!(parse_decimal(&fill.price).unwrap() > 0.0);
        assert!(parse_decimal(&fill.size).unwrap() > 0.0);
        assert!(parse_timestamp_ms(&fill.ts).is_ok());
    }

    #[tokio::test]
    async fn live_get_candles_returns_monotonic_parseable_rows() {
        let response = BitgetHttpClient::new(None)
            .get_candles(
                BitgetProductType::UsdtFutures,
                "BTCUSDT",
                "1H",
                Some(5),
            )
            .await
            .unwrap();

        assert!(!response.data.is_empty());
        let timestamps = response
            .data
            .iter()
            .map(|candle| {
                assert!(parse_decimal(&candle.open).unwrap() > 0.0);
                assert!(parse_decimal(&candle.volume).unwrap() >= 0.0);
                parse_timestamp_ms(&candle.ts).unwrap()
            })
            .collect::<Vec<_>>();
        assert!(timestamps.windows(2).all(|window| window[0] < window[1]));
    }

    #[tokio::test]
    async fn live_four_hour_range_one_millisecond_past_90_days_returns_bars() {
        let start_ms = 1_785_894_567_416;
        let end_ms = start_ms + 90 * 24 * 60 * 60 * 1000 + 1;
        let candles = BitgetHttpClient::new(None)
            .get_candles_covering(
                BitgetProductType::UsdtFutures,
                "SOLUSDT",
                "4H",
                None,
                Some(start_ms),
                Some(end_ms),
            )
            .await
            .expect("90-day-plus-1ms history request");

        let opens = candles
            .iter()
            .map(|candle| candle.ts.parse::<u64>().unwrap())
            .collect::<Vec<_>>();
        assert!(opens.len() > 500, "got {}", opens.len());
        assert!(opens.windows(2).all(|window| window[0] < window[1]));
        assert!(opens.iter().all(|open| (start_ms..=end_ms).contains(open)));
    }

    #[tokio::test]
    async fn live_get_current_funding_rate_returns_btc_usdt() {
        let response = BitgetHttpClient::new(None)
            .get_current_funding_rate(BitgetProductType::UsdtFutures, "BTCUSDT")
            .await
            .unwrap();

        assert!(!response.data.is_empty());
        let funding = &response.data[0];
        assert_eq!(funding.symbol, "BTCUSDT");
        assert!(parse_decimal(&funding.funding_rate).is_ok());
        assert!(parse_timestamp_ms(&funding.next_update).is_ok());
    }

    #[tokio::test]
    async fn live_get_funding_rate_history_returns_parseable_rows() {
        let response = BitgetHttpClient::new(None)
            .get_funding_rate_history(BitgetProductType::UsdtFutures, "BTCUSDT", Some(5))
            .await
            .unwrap();

        assert!(!response.data.result_list.is_empty());
        for funding in response.data.result_list {
            assert_eq!(funding.symbol, "BTCUSDT");
            assert!(parse_decimal(&funding.funding_rate).is_ok());
            assert!(parse_timestamp_ms(&funding.funding_rate_timestamp).is_ok());
        }
    }

    fn demo_client() -> BitgetHttpClient {
        let creds = crate::common::testing::load_bitget3_demo_credentials().unwrap();
        BitgetHttpClient::with_credentials(
            BitgetHttpCredentials {
                api_key: creds.api_key,
                api_secret: creds.api_secret,
                api_passphrase: creds.api_passphrase,
            },
            true,
            None,
        )
    }

    #[tokio::test]
    async fn live_demo_get_account_settings() {
        let response = demo_client().get_account_settings().await.unwrap();
        assert_eq!(response.code, "00000");
        assert!(!response.data.account_level.is_empty());
        assert!(!response.data.hold_mode.is_empty());
    }

    #[tokio::test]
    async fn live_demo_assets_positions_and_open_orders() {
        let client = demo_client();
        let assets = client.get_account_assets().await.unwrap();
        assert_eq!(assets.code, "00000");

        let positions = client
            .get_positions(BitgetProductType::UsdtFutures, Some("BTCUSDT"))
            .await
            .unwrap();
        assert_eq!(positions.code, "00000");

        let open_orders = client
            .get_open_orders(BitgetProductType::UsdtFutures, Some("BTCUSDT"))
            .await
            .unwrap();
        assert_eq!(open_orders.code, "00000");
    }

    #[tokio::test]
    async fn live_demo_set_leverage_usdt_futures() {
        let response = demo_client()
            .set_leverage(BitgetProductType::UsdtFutures, "BTCUSDT", "5")
            .await
            .unwrap();
        assert_eq!(response.code, "00000");
    }

    #[tokio::test]
    async fn live_demo_place_modify_cancel_far_limit_order() {
        let client = demo_client();
        let ticker = client
            .get_tickers(BitgetProductType::UsdtFutures, Some("BTCUSDT"))
            .await
            .unwrap();
        let last = parse_decimal(&ticker.data[0].last_price).unwrap();
        // Far below market so the order rests without filling.
        let price = ((last * 0.5) * 10.0).floor() / 10.0;
        let price = format!("{price:.1}");
        let qty = "0.001";

        let placed = client
            .place_order(json!({
                "category": "USDT-FUTURES",
                "symbol": "BTCUSDT",
                "side": "buy",
                "orderType": "limit",
                "qty": qty,
                "price": price,
                "timeInForce": "gtc",
            }))
            .await
            .unwrap();
        assert!(!placed.data.order_id.is_empty());

        let modified_price = format!("{:.1}", price.parse::<f64>().unwrap() * 0.98);
        let modify_result = client
            .modify_order(json!({
                "category": "USDT-FUTURES",
                "symbol": "BTCUSDT",
                "orderId": placed.data.order_id,
                "price": modified_price,
                "qty": qty,
            }))
            .await;
        match modify_result {
            Ok(modified) => assert_eq!(modified.data.order_id, placed.data.order_id),
            Err(err) => {
                // This demo key currently lacks UTA trade write permission for modify-order
                // (official body code 40014) while place/cancel succeed.
                let text = err.to_string();
                assert!(
                    text.contains("40014") || text.contains("Incorrect permissions"),
                    "unexpected modify failure: {text}"
                );
            }
        }

        let details = client
            .get_order(
                BitgetProductType::UsdtFutures,
                "BTCUSDT",
                &placed.data.order_id,
                None,
            )
            .await
            .unwrap();
        let order = details.data.expect("placed order should be present");
        assert_eq!(order.order_id, placed.data.order_id);
        assert!(!order.order_status.is_empty());

        let canceled = client
            .cancel_order(
                BitgetProductType::UsdtFutures,
                "BTCUSDT",
                &placed.data.order_id,
            )
            .await
            .unwrap();
        assert_eq!(canceled.code, "00000");
    }

    fn candle(open_ms: u64) -> BitgetCandle {
        BitgetCandle {
            ts: open_ms.to_string(),
            open: "1".to_owned(),
            high: "1".to_owned(),
            low: "1".to_owned(),
            close: "1".to_owned(),
            volume: "1".to_owned(),
            turnover: "1".to_owned(),
        }
    }

    fn newest_page(
        opens: &[u64],
        window_start: u64,
        cursor_end: u64,
        limit: u32,
    ) -> Vec<BitgetCandle> {
        let mut matched: Vec<u64> = opens
            .iter()
            .copied()
            .filter(|open_ms| *open_ms >= window_start && *open_ms <= cursor_end)
            .collect();
        let limit = limit as usize;
        if matched.len() > limit {
            matched = matched.split_off(matched.len() - limit);
        }
        matched.into_iter().map(candle).collect()
    }

    #[tokio::test]
    async fn candle_pages_cover_250_daily_bars_inside_90_day_windows() {
        const DAY_MS: u64 = 24 * 60 * 60 * 1000;
        const SPAN_MS: u64 = 90 * DAY_MS;
        let opens: Vec<u64> = (0..250).map(|day| day * DAY_MS).collect();
        let mut spans = Vec::new();
        let candles = collect_bitget_candles(
            0,
            249 * DAY_MS,
            None,
            1000,
            SPAN_MS,
            |window_start, cursor_end, limit| {
                spans.push(cursor_end.saturating_sub(window_start));
                let page = newest_page(&opens, window_start, cursor_end, limit);
                async move { Ok(page) }
            },
        )
        .await
        .unwrap();

        let got: Vec<u64> = candles
            .iter()
            .map(|candle| candle.ts.parse().unwrap())
            .collect();
        assert_eq!(got, opens);
        assert!(spans.len() > 1, "a 250-day range must be split");
        assert!(spans.iter().all(|span| *span <= SPAN_MS));
    }

    #[tokio::test]
    async fn candle_pages_walk_a_full_page_back_to_the_window_start() {
        let opens: Vec<u64> = (0..48).map(|hour| hour * 3_600_000).collect();
        let mut requests = 0_u32;
        let candles = collect_bitget_candles(
            0,
            47 * 3_600_000,
            None,
            10,
            90 * 24 * 3_600_000,
            |window_start, cursor_end, limit| {
                requests += 1;
                assert!(cursor_end.saturating_sub(window_start) <= 90 * 24 * 3_600_000);
                assert!(limit <= 10);
                let page = newest_page(&opens, window_start, cursor_end, limit);
                async move { Ok(page) }
            },
        )
        .await
        .unwrap();

        let got: Vec<u64> = candles
            .iter()
            .map(|candle| candle.ts.parse().unwrap())
            .collect();
        assert_eq!(got, opens);
        assert!(requests > 1);
    }

    #[tokio::test]
    async fn candle_pages_do_not_request_equal_start_and_end() {
        const SPAN_MS: u64 = 90 * 24 * 60 * 60 * 1000;
        const STEP_MS: u64 = 4 * 60 * 60 * 1000;
        let start_ms = 1_785_894_567_416;
        let end_ms = start_ms + SPAN_MS + 1;
        let opens: Vec<u64> = (0..)
            .map(|index| start_ms + index * STEP_MS)
            .take_while(|open_ms| *open_ms <= end_ms)
            .collect();
        let mut requests = Vec::new();
        let candles = collect_bitget_candles(
            start_ms,
            end_ms,
            None,
            1000,
            SPAN_MS,
            |window_start, cursor_end, limit| {
                requests.push((window_start, cursor_end));
                let page = newest_page(&opens, window_start, cursor_end, limit);
                async move { Ok(page) }
            },
        )
        .await
        .unwrap();

        assert!(
            requests.iter().all(|(start, end)| start < end),
            "equal bounds were requested: {requests:?}"
        );
        let got: Vec<u64> = candles
            .iter()
            .map(|candle| candle.ts.parse().unwrap())
            .collect();
        assert_eq!(got, opens);
        assert!(requests.len() > 1);
    }

    #[tokio::test]
    async fn candle_pages_keep_the_newest_bars_when_limit_is_set() {
        const DAY_MS: u64 = 24 * 60 * 60 * 1000;
        let opens: Vec<u64> = (0..250).map(|day| day * DAY_MS).collect();
        let candles = collect_bitget_candles(
            0,
            249 * DAY_MS,
            Some(5),
            1000,
            90 * DAY_MS,
            |window_start, cursor_end, limit| {
                let page = newest_page(&opens, window_start, cursor_end, limit);
                async move { Ok(page) }
            },
        )
        .await
        .unwrap();

        let got: Vec<u64> = candles
            .iter()
            .map(|candle| candle.ts.parse().unwrap())
            .collect();
        assert_eq!(got, opens[245..].to_vec());
    }

    #[tokio::test]
    async fn candle_pages_are_empty_when_end_precedes_start() {
        let candles = collect_bitget_candles(10, 9, None, 1000, 1, |_, _, _| async {
            panic!("no request when the range is empty");
        })
        .await
        .unwrap();
        assert!(candles.is_empty());
    }
}
