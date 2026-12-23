//! Gate.io APIv4 HTTP client (public market data and signed private endpoints).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nautilus_core::nanos::UnixNanos;
use nautilus_model::instruments::InstrumentAny;
use reqwest::{Client, Method, RequestBuilder};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{
    common::{consts::CHANNEL_ID_HEADER, credential::sign, urls::http_base_url},
    http::{
        error::GateioHttpError,
        models::{
            GateioCandle, GateioErrorResponse, GateioFundingRate, GateioFuturesAccount,
            GateioFuturesContract, GateioMyTrade, GateioOrder, GateioOrderBook, GateioPosition,
            GateioTicker, GateioTrade,
        },
    },
};

/// Default settle currency for the hard-accepted USDT perpetual product.
pub const USDT_SETTLE: &str = "usdt";

/// Header that keeps Gate futures sizes decimal-safe (mirrors the ACTS controller).
const SIZE_DECIMAL_HEADER: &str = "X-Gate-Size-Decimal";

fn futures_path(settle: &str, suffix: &str) -> String {
    format!("/futures/{settle}{suffix}")
}

/// Asynchronous client for Gate.io APIv4 public and private HTTP endpoints.
#[derive(Clone, Debug)]
pub struct GateioHttpClient {
    client: Client,
    base_url: String,
    /// URL path prefix of `base_url` (e.g. `/api/v4`), which Gate includes in the signature.
    sign_prefix: String,
    api_key: Option<String>,
    api_secret: Option<String>,
    demo: bool,
    channel_id: Option<String>,
}

impl GateioHttpClient {
    /// Creates a client. `demo=true` selects testnet base URL when `base_url` is unset.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying `reqwest` client cannot be built, or when
    /// `base_url` is not a valid absolute URL.
    pub fn new(
        api_key: Option<String>,
        api_secret: Option<String>,
        base_url: Option<String>,
        demo: bool,
    ) -> Result<Self, GateioHttpError> {
        let client = Client::builder()
            .user_agent("nautilus-gateio")
            .timeout(Duration::from_secs(30))
            .build()?;
        let base_url = base_url.unwrap_or_else(|| http_base_url(demo).to_string());
        let sign_prefix = Self::sign_prefix(&base_url)?;
        Ok(Self {
            client,
            base_url,
            sign_prefix,
            api_key,
            api_secret,
            demo,
            channel_id: None,
        })
    }

    /// Sets the broker channel ID sent in the `X-Gate-Channel-Id` header of signed requests
    /// (None: no header).
    #[must_use]
    pub fn with_channel_id(mut self, channel_id: Option<String>) -> Self {
        self.channel_id = channel_id;
        self
    }

    fn sign_prefix(base_url: &str) -> Result<String, GateioHttpError> {
        let url = url::Url::parse(base_url).map_err(|err| {
            GateioHttpError::InvalidResponse(format!("invalid base URL '{base_url}': {err}"))
        })?;
        Ok(url.path().trim_end_matches('/').to_owned())
    }

    /// Returns whether this client targets testnet (DEMO).
    #[must_use]
    pub const fn is_demo(&self) -> bool {
        self.demo
    }

    /// Returns the REST base URL.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Returns whether API credentials are configured.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.api_key.is_some() && self.api_secret.is_some()
    }

    // -- PUBLIC MARKET DATA -----------------------------------------------------------------------

    /// Fetches all futures contracts for the given settle currency.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_futures_contracts(
        &self,
        settle: &str,
    ) -> Result<Vec<GateioFuturesContract>, GateioHttpError> {
        self.get_public(&futures_path(settle, "/contracts"), &[])
            .await
    }

    /// Fetches a single futures contract definition.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_futures_contract(
        &self,
        settle: &str,
        contract: &str,
    ) -> Result<GateioFuturesContract, GateioHttpError> {
        self.get_public(
            &futures_path(settle, &format!("/contracts/{}", contract.to_ascii_uppercase())),
            &[],
        )
        .await
    }

    /// Fetches contracts and parses them into Nautilus instruments.
    ///
    /// Contracts that are delisting, or that cannot be represented as a linear perpetual
    /// settled in `settle`, are skipped.
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or an error when the venue returned contracts but none
    /// could be parsed.
    pub async fn request_instruments(&self, settle: &str) -> anyhow::Result<Vec<InstrumentAny>> {
        use crate::http::parse::parse_futures_contract;

        let contracts = self.get_futures_contracts(settle).await?;
        let ts = UnixNanos::default();
        let mut instruments = Vec::with_capacity(contracts.len());
        let mut skipped = Vec::new();

        for contract in &contracts {
            if !contract.is_tradable() {
                continue;
            }
            match parse_futures_contract(contract, settle, ts, ts) {
                Ok(instrument) => instruments.push(instrument),
                Err(err) => skipped.push(format!("{}: {err}", contract.name)),
            }
        }

        anyhow::ensure!(
            instruments.is_empty() == contracts.is_empty(),
            "no Gate.io '{settle}' contract could be parsed: {}",
            skipped.join("; "),
        );
        Ok(instruments)
    }

    /// Fetches an order book snapshot.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_order_book(
        &self,
        settle: &str,
        contract: &str,
        limit: Option<u32>,
        with_id: bool,
    ) -> Result<GateioOrderBook, GateioHttpError> {
        let mut query = vec![("contract", contract.to_ascii_uppercase())];
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        if with_id {
            query.push(("with_id", "true".to_owned()));
        }
        self.get_public(&futures_path(settle, "/order_book"), &query)
            .await
    }

    /// Fetches recent public trades.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_trades(
        &self,
        settle: &str,
        contract: &str,
        limit: Option<u32>,
    ) -> Result<Vec<GateioTrade>, GateioHttpError> {
        let mut query = vec![("contract", contract.to_ascii_uppercase())];
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(&futures_path(settle, "/trades"), &query)
            .await
    }

    /// Fetches tickers, optionally restricted to one contract.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_tickers(
        &self,
        settle: &str,
        contract: Option<&str>,
    ) -> Result<Vec<GateioTicker>, GateioHttpError> {
        let mut query = Vec::new();
        if let Some(contract) = contract {
            query.push(("contract", contract.to_ascii_uppercase()));
        }
        self.get_public(&futures_path(settle, "/tickers"), &query)
            .await
    }

    /// Fetches candlesticks. `from_s` / `to_s` are Unix **seconds** as required by Gate.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_candlesticks(
        &self,
        settle: &str,
        contract: &str,
        interval: &str,
        limit: Option<u32>,
        from_s: Option<u64>,
        to_s: Option<u64>,
    ) -> Result<Vec<GateioCandle>, GateioHttpError> {
        let mut query = vec![
            ("contract", contract.to_ascii_uppercase()),
            ("interval", interval.to_owned()),
        ];
        // Gate rejects `limit` combined with both bounds, so prefer the explicit range.
        if let Some(from_s) = from_s {
            query.push(("from", from_s.to_string()));
        }
        if let Some(to_s) = to_s {
            query.push(("to", to_s.to_string()));
        }
        if let Some(limit) = limit
            && from_s.is_none()
        {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(&futures_path(settle, "/candlesticks"), &query)
            .await
    }

    /// Fetches historical funding rates.
    ///
    /// # Errors
    ///
    /// Returns transport, API, or decoding errors.
    pub async fn get_funding_rate_history(
        &self,
        settle: &str,
        contract: &str,
        limit: Option<u32>,
    ) -> Result<Vec<GateioFundingRate>, GateioHttpError> {
        let mut query = vec![("contract", contract.to_ascii_uppercase())];
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.get_public(&futures_path(settle, "/funding_rate"), &query)
            .await
    }

    // -- PRIVATE ACCOUNT / POSITIONS --------------------------------------------------------------

    /// Fetches the futures account for the settle currency (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_futures_account(
        &self,
        settle: &str,
    ) -> Result<GateioFuturesAccount, GateioHttpError> {
        self.request_signed(Method::GET, &futures_path(settle, "/accounts"), &[], None)
            .await
    }

    /// Fetches whether the account is in dual (hedge) position mode (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_dual_mode(&self, settle: &str) -> Result<bool, GateioHttpError> {
        Ok(self
            .get_futures_account(settle)
            .await?
            .in_dual_mode
            .unwrap_or(false))
    }

    /// Switches the account between one-way and dual (hedge) position mode (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn set_dual_mode(
        &self,
        settle: &str,
        dual_mode: bool,
    ) -> Result<GateioFuturesAccount, GateioHttpError> {
        self.request_signed(
            Method::POST,
            &futures_path(settle, "/dual_mode"),
            &[("dual_mode", dual_mode.to_string())],
            None,
        )
        .await
    }

    /// Fetches all positions for the settle currency (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_positions(
        &self,
        settle: &str,
    ) -> Result<Vec<GateioPosition>, GateioHttpError> {
        self.request_signed(Method::GET, &futures_path(settle, "/positions"), &[], None)
            .await
    }

    /// Fetches the position(s) of one contract (signed).
    ///
    /// Uses the dual-compatible endpoint, which returns one row in one-way mode and both the
    /// long and short rows in dual mode (mirrors the ACTS controller).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials. `POSITION_NOT_FOUND` is mapped to
    /// an empty list because Gate reports it for accounts without a position on the contract.
    pub async fn get_dual_comp_positions(
        &self,
        settle: &str,
        contract: &str,
    ) -> Result<Vec<GateioPosition>, GateioHttpError> {
        let path = futures_path(
            settle,
            &format!("/dual_comp/positions/{}", contract.to_ascii_uppercase()),
        );
        match self
            .request_signed::<Vec<GateioPosition>>(Method::GET, &path, &[], None)
            .await
        {
            Ok(positions) => Ok(positions),
            Err(err) if err.is_not_found() => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    /// Sets isolated leverage (and optional cross leverage limit) for a contract (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn set_leverage(
        &self,
        settle: &str,
        contract: &str,
        leverage: &str,
        cross_leverage_limit: Option<&str>,
    ) -> Result<GateioPosition, GateioHttpError> {
        let mut query = vec![("leverage", leverage.to_owned())];
        if let Some(limit) = cross_leverage_limit {
            query.push(("cross_leverage_limit", limit.to_owned()));
        }
        let path = futures_path(
            settle,
            &format!("/positions/{}/leverage", contract.to_ascii_uppercase()),
        );
        self.request_signed(Method::POST, &path, &query, None).await
    }

    // -- PRIVATE ORDERS ---------------------------------------------------------------------------

    /// Fetches orders filtered by status (`open` or `finished`) (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_orders(
        &self,
        settle: &str,
        contract: Option<&str>,
        status: &str,
        limit: Option<u32>,
    ) -> Result<Vec<GateioOrder>, GateioHttpError> {
        let mut query = vec![("status", status.to_owned())];
        if let Some(contract) = contract {
            query.push(("contract", contract.to_ascii_uppercase()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.request_signed(Method::GET, &futures_path(settle, "/orders"), &query, None)
            .await
    }

    /// Fetches a single order by exchange id, or by `t-<client_order_id>` text (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_order(
        &self,
        settle: &str,
        order_id: &str,
    ) -> Result<GateioOrder, GateioHttpError> {
        self.request_signed(
            Method::GET,
            &futures_path(settle, &format!("/orders/{order_id}")),
            &[],
            None,
        )
        .await
    }

    /// Fetches private trades, optionally restricted to one order (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn get_my_trades(
        &self,
        settle: &str,
        contract: Option<&str>,
        order_id: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Vec<GateioMyTrade>, GateioHttpError> {
        let mut query = Vec::new();
        if let Some(contract) = contract {
            query.push(("contract", contract.to_ascii_uppercase()));
        }
        if let Some(order_id) = order_id {
            query.push(("order", order_id.to_owned()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        self.request_signed(
            Method::GET,
            &futures_path(settle, "/my_trades"),
            &query,
            None,
        )
        .await
    }

    /// Places an order over REST (signed). The WS trade API is the primary execution path.
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn place_order(
        &self,
        settle: &str,
        body: Value,
    ) -> Result<GateioOrder, GateioHttpError> {
        self.request_signed(
            Method::POST,
            &futures_path(settle, "/orders"),
            &[],
            Some(body),
        )
        .await
    }

    /// Cancels an order over REST (signed).
    ///
    /// # Errors
    ///
    /// Returns transport/API errors, or missing credentials.
    pub async fn cancel_order(
        &self,
        settle: &str,
        order_id: &str,
    ) -> Result<GateioOrder, GateioHttpError> {
        self.request_signed(
            Method::DELETE,
            &futures_path(settle, &format!("/orders/{order_id}")),
            &[],
            None,
        )
        .await
    }

    // -- TRANSPORT --------------------------------------------------------------------------------

    async fn get_public<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, GateioHttpError> {
        let query_string = Self::query_string(query);
        let request = self
            .client
            .get(self.request_url(path, &query_string))
            .header(SIZE_DECIMAL_HEADER, "1");
        self.send(request).await
    }

    async fn request_signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<T, GateioHttpError> {
        let request = self.signed_request(method, path, query, body)?;
        self.send(request).await
    }

    fn signed_request(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<RequestBuilder, GateioHttpError> {
        let (Some(api_key), Some(api_secret)) = (self.api_key.as_deref(), self.api_secret.as_deref())
        else {
            return Err(GateioHttpError::MissingCredentials);
        };

        let query_string = Self::query_string(query);
        // Sign the exact bytes that go on the wire.
        let body_string = match &body {
            Some(value) => serde_json::to_string(value).map_err(|err| {
                GateioHttpError::InvalidResponse(format!("serialize request body: {err}"))
            })?,
            None => String::new(),
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before unix epoch")
            .as_secs()
            .to_string();
        let signature = sign(
            api_secret,
            method.as_str(),
            &format!("{}{path}", self.sign_prefix),
            &query_string,
            &body_string,
            &timestamp,
        );

        let mut request = self
            .client
            .request(method, self.request_url(path, &query_string))
            .header("KEY", api_key)
            .header("Timestamp", timestamp)
            .header("SIGN", signature)
            .header("Content-Type", "application/json")
            .header(SIZE_DECIMAL_HEADER, "1");
        if let Some(channel_id) = &self.channel_id {
            request = request.header(CHANNEL_ID_HEADER, channel_id);
        }
        if !body_string.is_empty() {
            request = request.body(body_string);
        }
        Ok(request)
    }

    fn request_url(&self, path: &str, query_string: &str) -> String {
        if query_string.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{query_string}", self.base_url)
        }
    }

    /// Builds the unencoded, key-sorted query string Gate expects both in the URL and the
    /// signature payload.
    fn query_string(query: &[(&str, String)]) -> String {
        if query.is_empty() {
            return String::new();
        }
        let mut pairs = query
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>();
        pairs.sort();
        pairs.join("&")
    }

    async fn send<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> Result<T, GateioHttpError> {
        let response = request.send().await?;
        let status = response.status();
        let bytes = response.bytes().await?;

        if !status.is_success() {
            let error = serde_json::from_slice::<GateioErrorResponse>(&bytes).unwrap_or_default();
            let message = if error.message.is_empty() {
                String::from_utf8_lossy(&bytes).into_owned()
            } else {
                error.message
            };
            return Err(GateioHttpError::Api {
                status: status.as_u16(),
                label: if error.label.is_empty() {
                    "HTTP_ERROR".to_owned()
                } else {
                    error.label
                },
                message,
            });
        }

        serde_json::from_slice::<T>(&bytes).map_err(|err| {
            GateioHttpError::InvalidResponse(format!(
                "decode response (HTTP {status}): {err}; body={}",
                String::from_utf8_lossy(&bytes)
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::instruments::Instrument;

    use reqwest::Method;
    use serde_json::json;

    use super::{CHANNEL_ID_HEADER, GateioHttpClient, USDT_SETTLE, futures_path};
    use crate::{
        common::{
            testing::load_gateio_demo_credentials,
            urls::{GATEIO_HTTP_TESTNET_URL, GATEIO_HTTP_URL},
        },
        http::error::GateioHttpError,
    };

    fn public_client() -> GateioHttpClient {
        GateioHttpClient::new(None, None, None, false).unwrap()
    }

    #[test]
    fn signed_requests_carry_the_channel_id() {
        let signed = || {
            GateioHttpClient::new(Some("key".to_owned()), Some("secret".to_owned()), None, false)
                .unwrap()
        };
        let path = futures_path(USDT_SETTLE, "/orders");

        let request = signed()
            .with_channel_id(Some("algorover".to_owned()))
            .signed_request(Method::POST, &path, &[], Some(json!({})))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.headers()[CHANNEL_ID_HEADER], "algorover");

        let request = signed()
            .signed_request(Method::POST, &path, &[], Some(json!({})))
            .unwrap()
            .build()
            .unwrap();
        assert!(!request.headers().contains_key(CHANNEL_ID_HEADER));
    }

    /// Returns a testnet client, or `None` when no credentials are configured.
    fn demo_client() -> Option<GateioHttpClient> {
        let credentials = load_gateio_demo_credentials()?;
        GateioHttpClient::new(
            Some(credentials.api_key),
            Some(credentials.api_secret),
            None,
            true,
        )
        .ok()
    }

    /// Returns true when the failure is a transport failure (offline / blocked network),
    /// so live public tests can be skipped instead of failing the suite.
    fn is_network_blocked(err: &GateioHttpError) -> bool {
        match err {
            GateioHttpError::Request(err) => {
                err.is_connect() || err.is_timeout() || err.is_request()
            }
            _ => false,
        }
    }

    /// Returns true when the testnet key itself is rejected (deleted / disabled / inactive).
    ///
    /// The signature was accepted in that case, so live private tests skip rather than fail:
    /// the Gate testnet REST host expires API keys after long inactivity.
    fn is_credential_rejected(err: &GateioHttpError) -> bool {
        matches!(
            err,
            GateioHttpError::Api { label, .. }
                if matches!(
                    label.as_str(),
                    "ACCOUNT_LOCKED" | "INVALID_KEY" | "USER_NOT_FOUND" | "FORBIDDEN"
                )
        )
    }

    /// Returns true when a live private failure should skip the test instead of failing it.
    fn skip_private(err: &GateioHttpError) -> bool {
        is_network_blocked(err) || is_credential_rejected(err)
    }

    #[test]
    fn selects_live_and_testnet_base_urls() {
        let live = public_client();
        assert_eq!(live.base_url(), GATEIO_HTTP_URL);
        assert!(!live.is_demo());
        assert!(!live.has_credentials());

        let demo = GateioHttpClient::new(None, None, None, true).unwrap();
        assert_eq!(demo.base_url(), GATEIO_HTTP_TESTNET_URL);
        assert!(demo.is_demo());
    }

    #[test]
    fn derives_signature_path_prefix_from_base_url() {
        assert_eq!(
            GateioHttpClient::sign_prefix("https://api.gateio.ws/api/v4").unwrap(),
            "/api/v4",
        );
        assert_eq!(
            GateioHttpClient::sign_prefix("https://api-testnet.gateapi.io/api/v4/").unwrap(),
            "/api/v4",
        );
        assert!(GateioHttpClient::sign_prefix("not-a-url").is_err());
    }

    #[test]
    fn builds_unencoded_sorted_query_string() {
        assert_eq!(GateioHttpClient::query_string(&[]), "");
        assert_eq!(
            GateioHttpClient::query_string(&[
                ("status", "open".to_owned()),
                ("contract", "BTC_USDT".to_owned()),
            ]),
            "contract=BTC_USDT&status=open",
        );
    }

    #[test]
    fn appends_query_string_to_request_url() {
        let client = public_client();
        assert_eq!(
            client.request_url("/futures/usdt/contracts", ""),
            "https://api.gateio.ws/api/v4/futures/usdt/contracts",
        );
        assert_eq!(
            client.request_url("/futures/usdt/tickers", "contract=BTC_USDT"),
            "https://api.gateio.ws/api/v4/futures/usdt/tickers?contract=BTC_USDT",
        );
    }

    #[tokio::test]
    async fn signed_endpoints_require_credentials() {
        let error = public_client()
            .get_futures_account(USDT_SETTLE)
            .await
            .unwrap_err();
        assert!(matches!(error, GateioHttpError::MissingCredentials));
    }

    #[tokio::test]
    async fn live_get_futures_contracts_includes_btc_usdt() {
        let client = public_client();
        let contracts = match client.get_futures_contracts(USDT_SETTLE).await {
            Ok(contracts) => contracts,
            Err(err) if is_network_blocked(&err) => {
                eprintln!("skipping live Gate.io contracts test: {err}");
                return;
            }
            Err(err) => panic!("{err}"),
        };

        assert!(!contracts.is_empty());
        let btc = contracts
            .iter()
            .find(|contract| contract.name == "BTC_USDT")
            .expect("BTC_USDT contract");
        assert!(btc.order_price_round.parse_f64().unwrap() > 0.0);
        assert!(btc.quanto_multiplier.parse_f64().unwrap() > 0.0);
        assert!(btc.order_size_min.parse_f64().unwrap() > 0.0);
        assert!(btc.is_tradable());
    }

    #[tokio::test]
    async fn live_request_instruments_parses_usdt_perpetuals() {
        let client = public_client();
        let instruments = match client.request_instruments(USDT_SETTLE).await {
            Ok(instruments) => instruments,
            Err(err) => {
                let text = err.to_string();
                if text.contains("HTTP request failed") {
                    eprintln!("skipping live Gate.io instruments test: {text}");
                    return;
                }
                panic!("{text}");
            }
        };

        let btc = instruments
            .iter()
            .find(|instrument| instrument.id().to_string() == "BTC_USDT-PERP.GATEIO")
            .expect("BTC_USDT-PERP.GATEIO");
        assert!(btc.price_increment().as_f64() > 0.0);
        assert!(btc.size_increment().as_f64() > 0.0);
        assert!(btc.multiplier().as_f64() > 0.0);
    }

    #[tokio::test]
    async fn live_get_public_market_data_endpoints() {
        let client = public_client();
        let book = match client
            .get_order_book(USDT_SETTLE, "BTC_USDT", Some(5), true)
            .await
        {
            Ok(book) => book,
            Err(err) if is_network_blocked(&err) => {
                eprintln!("skipping live Gate.io market data test: {err}");
                return;
            }
            Err(err) => panic!("{err}"),
        };
        assert!(!book.asks.is_empty() && !book.bids.is_empty());
        assert!(book.asks[0].price.parse_f64().unwrap() > 0.0);
        assert!(book.id.is_some());

        let trades = client
            .get_trades(USDT_SETTLE, "BTC_USDT", Some(5))
            .await
            .unwrap();
        assert!(!trades.is_empty());
        assert!(trades[0].price.parse_f64().unwrap() > 0.0);

        let tickers = client
            .get_tickers(USDT_SETTLE, Some("BTC_USDT"))
            .await
            .unwrap();
        assert_eq!(tickers.len(), 1);
        assert_eq!(tickers[0].contract, "BTC_USDT");
        assert!(tickers[0].last.parse_f64().unwrap() > 0.0);

        let candles = client
            .get_candlesticks(USDT_SETTLE, "BTC_USDT", "1h", Some(5), None, None)
            .await
            .unwrap();
        assert!(!candles.is_empty());
        assert!(candles.windows(2).all(|window| window[0].t < window[1].t));
        assert!(candles[0].o.parse_f64().unwrap() > 0.0);

        let funding = client
            .get_funding_rate_history(USDT_SETTLE, "BTC_USDT", Some(3))
            .await
            .unwrap();
        assert!(!funding.is_empty());
        assert!(funding[0].r.parse_f64().is_ok());
    }

    #[tokio::test]
    async fn live_demo_reads_signed_account_position_and_order_endpoints() {
        let Some(client) = demo_client() else {
            eprintln!("skipping live Gate.io private REST test: no testnet credentials");
            return;
        };

        let account = match client.get_futures_account(USDT_SETTLE).await {
            Ok(account) => account,
            Err(err) if skip_private(&err) => {
                eprintln!("skipping live Gate.io private REST test: {err}");
                return;
            }
            Err(err) => panic!("{err}"),
        };
        assert_eq!(account.currency, "USDT");
        assert!(account.total.parse_f64().is_ok());

        // `dual_mode` on the account payload and the dedicated endpoint must agree.
        let dual_mode = client.get_dual_mode(USDT_SETTLE).await.unwrap();
        assert_eq!(dual_mode, account.in_dual_mode.unwrap_or(false));

        let positions = client.get_positions(USDT_SETTLE).await.unwrap();
        for position in &positions {
            assert!(!position.contract.is_empty());
            assert!(position.leverage.parse_f64().is_ok());
        }

        let dual_comp = client
            .get_dual_comp_positions(USDT_SETTLE, "BTC_USDT")
            .await
            .unwrap();
        assert!(
            dual_comp
                .iter()
                .all(|position| position.contract == "BTC_USDT"),
        );

        let orders = client
            .get_orders(USDT_SETTLE, Some("BTC_USDT"), "open", Some(10))
            .await
            .unwrap();
        for order in &orders {
            assert!(!order.id.is_empty());
        }

        let trades = client
            .get_my_trades(USDT_SETTLE, Some("BTC_USDT"), None, Some(5))
            .await
            .unwrap();
        for trade in &trades {
            assert!(trade.price.parse_f64().is_ok());
        }
    }

    #[tokio::test]
    async fn live_demo_sets_leverage_on_btc_usdt() {
        let Some(client) = demo_client() else {
            eprintln!("skipping live Gate.io leverage test: no testnet credentials");
            return;
        };

        // Cross margin (`leverage="0"`) needs an explicit cross leverage limit.
        let position = match client
            .set_leverage(USDT_SETTLE, "BTC_USDT", "0", Some("10"))
            .await
        {
            Ok(position) => position,
            Err(err) if skip_private(&err) => {
                eprintln!("skipping live Gate.io leverage test: {err}");
                return;
            }
            Err(err) => panic!("{err}"),
        };
        assert_eq!(position.contract, "BTC_USDT");
        assert!(position.is_cross_margin());
    }
}
