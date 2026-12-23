//! Gate.io futures WebSocket API trade client (login, order place / cancel / status).
//!
//! The execution client's primary order path is this WebSocket API connection; signed REST
//! remains available for queries and as a degraded fallback. Mirrors the ACTS
//! `handler/exchange/gateio/wsapi` connection: a single `futures.login` authenticates the
//! connection, after which requests carry only `req_id` and `req_param`.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::{
    common::{consts::CHANNEL_ID_HEADER, credential::sign_ws_api, urls::ws_usdt_url},
    http::models::GateioOrder,
    websocket::{error::GateioWsError, transport::{WsStream, connect_ws}},
};

/// Futures WebSocket API login channel.
pub const CHANNEL_LOGIN: &str = "futures.login";
/// Futures WebSocket API order placement channel.
pub const CHANNEL_ORDER_PLACE: &str = "futures.order_place";
/// Futures WebSocket API order cancellation channel.
pub const CHANNEL_ORDER_CANCEL: &str = "futures.order_cancel";
/// Futures WebSocket API order query channel.
pub const CHANNEL_ORDER_STATUS: &str = "futures.order_status";
/// Futures WebSocket API keepalive channel.
pub const CHANNEL_PING: &str = "futures.ping";
/// Reply to [`CHANNEL_PING`].
pub const CHANNEL_PONG: &str = "futures.pong";

/// Default timeout applied to WebSocket API requests.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

static REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> String {
    format!("nt-{}", REQUEST_SEQUENCE.fetch_add(1, Ordering::Relaxed))
}

fn unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before unix epoch")
            .as_secs(),
    )
    .expect("timestamp exceeds i64")
}

fn unix_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_millis()
}

/// Returns whether the channel accepts the `x-gate-exptime` request header.
///
/// Gate documents it for order placement and cancellation only; the query channel rejects it.
fn uses_expiry_header(channel: &str) -> bool {
    matches!(channel, CHANNEL_ORDER_PLACE | CHANNEL_ORDER_CANCEL)
}

/// Builds a WebSocket API request payload. Order placements carry the broker `channel_id`
/// in `req_header` beside the expiry.
fn request_payload(
    channel: &str,
    request_id: &str,
    req_param: Value,
    expiry_ms: u128,
    channel_id: Option<&str>,
) -> Value {
    let mut payload = json!({
        "req_id": request_id,
        "req_param": req_param,
    });
    if uses_expiry_header(channel) {
        payload["req_header"] = json!({ "x-gate-exptime": expiry_ms.to_string() });
    }
    if channel == CHANNEL_ORDER_PLACE
        && let Some(channel_id) = channel_id
    {
        payload["req_header"][CHANNEL_ID_HEADER] = json!(channel_id);
    }
    payload
}

/// Private Gate.io WebSocket API trade client.
#[derive(Clone, Debug)]
pub struct GateioWsTradeClient {
    url: String,
    api_key: String,
    api_secret: String,
    demo: bool,
    channel_id: Option<String>,
}

impl GateioWsTradeClient {
    /// Creates a trade client. `demo=true` selects testnet.
    #[must_use]
    pub fn new(
        api_key: String,
        api_secret: String,
        demo: bool,
        url_override: Option<String>,
    ) -> Self {
        Self {
            url: url_override.unwrap_or_else(|| ws_usdt_url(demo).to_string()),
            api_key,
            api_secret,
            demo,
            channel_id: None,
        }
    }

    /// Sets the broker channel ID sent in `payload.req_header` of order placements
    /// (None: not sent).
    #[must_use]
    pub fn with_channel_id(mut self, channel_id: Option<String>) -> Self {
        self.channel_id = channel_id;
        self
    }

    /// Returns whether this client targets testnet.
    #[must_use]
    pub const fn is_demo(&self) -> bool {
        self.demo
    }

    /// Returns the configured WebSocket URL.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Returns whether both credentials are present.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        !self.api_key.is_empty() && !self.api_secret.is_empty()
    }

    /// Connects and completes the `futures.login` handshake, retrying transport failures.
    ///
    /// # Errors
    ///
    /// Returns transport, authentication, payload, or timeout errors.
    pub async fn connect(&self) -> Result<GateioWsTradeSession, GateioWsError> {
        if !self.has_credentials() {
            return Err(GateioWsError::Auth(
                "Gate.io WS trade requires `api_key` and `api_secret`".to_owned(),
            ));
        }

        let mut last_err = None;
        for attempt in 1..=3_u32 {
            match self.connect_once().await {
                Ok(session) => return Ok(session),
                Err(err @ GateioWsError::Transport(_)) if attempt < 3 => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(u64::from(500 * attempt))).await;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            GateioWsError::Transport("exhausted Gate.io WS trade retries".to_owned())
        }))
    }

    async fn connect_once(&self) -> Result<GateioWsTradeSession, GateioWsError> {
        let (write, read) = connect_ws(&self.url).await?.split();
        let mut session = GateioWsTradeSession {
            write,
            read,
            channel_id: self.channel_id.clone(),
        };
        session.login(&self.api_key, &self.api_secret).await?;
        Ok(session)
    }
}

/// Connected, authenticated Gate.io WebSocket API trade session.
#[derive(Debug)]
pub struct GateioWsTradeSession {
    write: SplitSink<WsStream, Message>,
    read: SplitStream<WsStream>,
    channel_id: Option<String>,
}

impl GateioWsTradeSession {
    async fn login(&mut self, api_key: &str, api_secret: &str) -> Result<(), GateioWsError> {
        let timestamp = unix_secs();
        let request_id = next_request_id();
        // Login signs an empty `req_param`.
        let signature = sign_ws_api(api_secret, CHANNEL_LOGIN, "", timestamp);
        let request = json!({
            "time": timestamp,
            "channel": CHANNEL_LOGIN,
            "event": "api",
            "payload": {
                "api_key": api_key,
                "signature": signature,
                "timestamp": timestamp.to_string(),
                "req_id": request_id,
            },
        });
        self.send(&request).await?;

        match self
            .await_response(&request_id, DEFAULT_REQUEST_TIMEOUT)
            .await
        {
            Ok(_) => Ok(()),
            Err(GateioWsError::Api(payload)) => Err(GateioWsError::Auth(payload)),
            Err(err) => Err(err),
        }
    }

    /// Sends a WebSocket API request and waits for its final (non-`ack`) response.
    ///
    /// Returns the `data.result` payload.
    ///
    /// # Errors
    ///
    /// Returns transport, API, payload, or timeout errors.
    pub async fn request(
        &mut self,
        channel: &str,
        req_param: Value,
        timeout: Duration,
    ) -> Result<Value, GateioWsError> {
        let request_id = next_request_id();
        let expiry = unix_millis().saturating_add(timeout.as_millis());
        let payload = request_payload(
            channel,
            &request_id,
            req_param,
            expiry,
            self.channel_id.as_deref(),
        );
        let request = json!({
            "time": unix_secs(),
            "channel": channel,
            "event": "api",
            "payload": payload,
        });
        self.send(&request).await?;
        self.await_response(&request_id, timeout).await
    }

    /// Places a futures order (`futures.order_place`).
    ///
    /// `req_param` is the Gate order object, e.g.
    /// `{"contract":"BTC_USDT","size":1,"price":"1","tif":"gtc","text":"t-<client-id>"}`.
    /// A negative `size` is a sell.
    ///
    /// # Errors
    ///
    /// Returns transport, API, payload, or timeout errors.
    pub async fn place_order(
        &mut self,
        req_param: Value,
        timeout: Duration,
    ) -> Result<GateioOrder, GateioWsError> {
        let result = self
            .request(CHANNEL_ORDER_PLACE, req_param, timeout)
            .await?;
        parse_order(result)
    }

    /// Cancels a futures order by exchange id, or by `t-<client_order_id>` text
    /// (`futures.order_cancel`).
    ///
    /// # Errors
    ///
    /// Returns transport, API, payload, or timeout errors.
    pub async fn cancel_order(
        &mut self,
        order_id: &str,
        timeout: Duration,
    ) -> Result<GateioOrder, GateioWsError> {
        let result = self
            .request(
                CHANNEL_ORDER_CANCEL,
                json!({ "order_id": order_id }),
                timeout,
            )
            .await?;
        parse_order(result)
    }

    /// Queries a futures order (`futures.order_status`).
    ///
    /// # Errors
    ///
    /// Returns transport, API, payload, or timeout errors.
    pub async fn order_status(
        &mut self,
        order_id: &str,
        timeout: Duration,
    ) -> Result<GateioOrder, GateioWsError> {
        let result = self
            .request(
                CHANNEL_ORDER_STATUS,
                json!({ "order_id": order_id }),
                timeout,
            )
            .await?;
        parse_order(result)
    }

    /// Sends an application-level keepalive.
    ///
    /// # Errors
    ///
    /// Returns transport errors.
    pub async fn ping(&mut self) -> Result<(), GateioWsError> {
        self.send(&json!({ "time": unix_secs(), "channel": CHANNEL_PING }))
            .await
    }

    /// Sends `futures.ping` and waits for `futures.pong`.
    ///
    /// Gate closes a futures socket that stays silent. A protocol Ping is not
    /// this keepalive.
    ///
    /// # Errors
    ///
    /// Returns a transport error when the socket is closed, or a timeout when
    /// `futures.pong` does not arrive.
    pub async fn keepalive(&mut self, timeout: Duration) -> Result<(), GateioWsError> {
        self.ping().await?;
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let Some(payload) = self.read_json(deadline).await? else {
                continue;
            };
            if payload.get("channel").and_then(Value::as_str) == Some(CHANNEL_PONG) {
                return Ok(());
            }
        }
        Err(GateioWsError::Timeout("keepalive".to_owned()))
    }

    async fn send(&mut self, payload: &Value) -> Result<(), GateioWsError> {
        self.write
            .send(Message::Text(payload.to_string().into()))
            .await
            .map_err(|err| GateioWsError::Transport(err.to_string()))
    }

    async fn await_response(
        &mut self,
        request_id: &str,
        timeout: Duration,
    ) -> Result<Value, GateioWsError> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let Some(payload) = self.read_json(deadline).await? else {
                continue;
            };
            if payload.get("request_id").and_then(Value::as_str) != Some(request_id) {
                continue;
            }
            // Gate first echoes an `ack` frame, then sends the final response.
            if payload.get("ack").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            return extract_result(&payload);
        }
        Err(GateioWsError::Timeout(format!(
            "no Gate.io WS API response for req_id={request_id}"
        )))
    }

    async fn read_json(&mut self, deadline: Instant) -> Result<Option<Value>, GateioWsError> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let message =
            tokio::time::timeout(remaining.min(Duration::from_secs(5)), self.read.next()).await;
        let message = match message {
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(err))) => return Err(GateioWsError::Transport(err.to_string())),
            Ok(None) => return Err(GateioWsError::Transport("websocket closed".to_owned())),
            Err(_) => return Ok(None),
        };

        match message {
            Message::Ping(payload) => {
                self.write
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|err| GateioWsError::Transport(err.to_string()))?;
                Ok(None)
            }
            Message::Text(text) => serde_json::from_str(&text)
                .map(Some)
                .map_err(|err| GateioWsError::InvalidPayload(format!("{err}: {text}"))),
            Message::Binary(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|err| GateioWsError::InvalidPayload(err.to_string())),
            Message::Close(_) => Err(GateioWsError::Transport(
                "websocket closed by peer".to_owned(),
            )),
            _ => Ok(None),
        }
    }
}

/// Validates a Gate WebSocket API response frame and returns its `data.result` payload.
///
/// # Errors
///
/// Returns an API error when `header.status` is not `200`, when `data.errs` carries a label,
/// or when the frame reports a top-level `error`.
pub fn extract_result(payload: &Value) -> Result<Value, GateioWsError> {
    if let Some(status) = payload.pointer("/header/status").and_then(Value::as_str)
        && status != "200"
    {
        return Err(GateioWsError::Api(payload.to_string()));
    }
    if payload
        .pointer("/data/errs/label")
        .and_then(Value::as_str)
        .is_some_and(|label| !label.is_empty())
    {
        return Err(GateioWsError::Api(payload.to_string()));
    }
    if payload
        .pointer("/error/message")
        .and_then(Value::as_str)
        .is_some_and(|message| !message.is_empty())
    {
        return Err(GateioWsError::Api(payload.to_string()));
    }

    Ok(payload
        .pointer("/data/result")
        .cloned()
        .unwrap_or(Value::Null))
}

fn parse_order(result: Value) -> Result<GateioOrder, GateioWsError> {
    serde_json::from_value(result)
        .map_err(|err| GateioWsError::InvalidPayload(format!("decode Gate.io order: {err}")))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::{
        CHANNEL_ORDER_CANCEL, CHANNEL_ORDER_PLACE, CHANNEL_ORDER_STATUS, GateioWsTradeClient,
        GateioWsTradeSession,
        extract_result, request_payload, uses_expiry_header,
    };
    use crate::{
        common::{testing::load_gateio_demo_credentials, urls::GATEIO_WS_USDT_TESTNET_URL},
        http::{
            client::{GateioHttpClient, USDT_SETTLE},
            parse::parse_decimal,
        },
        websocket::error::GateioWsError,
    };

    #[test]
    fn order_placements_carry_the_broker_channel_id() {
        let place = request_payload(CHANNEL_ORDER_PLACE, "1", json!({}), 42, Some("algorover"));
        assert_eq!(
            place["req_header"],
            json!({ "x-gate-exptime": "42", "X-Gate-Channel-Id": "algorover" })
        );

        let cancel = request_payload(CHANNEL_ORDER_CANCEL, "2", json!({}), 42, Some("algorover"));
        assert_eq!(cancel["req_header"], json!({ "x-gate-exptime": "42" }));

        let status = request_payload(CHANNEL_ORDER_STATUS, "3", json!({}), 42, Some("algorover"));
        assert!(status.get("req_header").is_none());

        let unset = request_payload(CHANNEL_ORDER_PLACE, "4", json!({}), 42, None);
        assert_eq!(unset["req_header"], json!({ "x-gate-exptime": "42" }));
    }

    #[test]
    fn selects_testnet_url_and_reports_credentials() {
        let client = GateioWsTradeClient::new("key".into(), "secret".into(), true, None);
        assert_eq!(client.url(), GATEIO_WS_USDT_TESTNET_URL);
        assert!(client.is_demo());
        assert!(client.has_credentials());

        let client = GateioWsTradeClient::new(String::new(), String::new(), false, None);
        assert!(!client.has_credentials());
        assert!(!client.is_demo());
    }

    async fn plain_session(addr: std::net::SocketAddr) -> GateioWsTradeSession {
        use futures_util::StreamExt;
        use tokio::net::TcpStream;
        use tokio_tungstenite::{MaybeTlsStream, client_async};
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        use crate::websocket::transport::WsIo;

        let tcp = TcpStream::connect(addr).await.unwrap();
        let request = format!("ws://{addr}").into_client_request().unwrap();
        let io: Box<dyn WsIo> = Box::new(tcp);
        let (stream, _) = client_async(request, MaybeTlsStream::Plain(io))
            .await
            .unwrap();
        let (write, read) = stream.split();
        GateioWsTradeSession {
            write,
            read,
            channel_id: None,
        }
    }

    #[tokio::test]
    async fn keepalive_sends_futures_ping_and_completes_on_pong() {
        use futures_util::{SinkExt, StreamExt};
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(tcp).await.unwrap();
            let message = socket.next().await.unwrap().unwrap();
            let Message::Text(text) = message else {
                panic!("expected text ping");
            };
            let payload: Value = serde_json::from_str(text.as_str()).unwrap();
            assert_eq!(payload["channel"], "futures.ping");
            socket
                .send(Message::Text(
                    json!({"channel": "futures.pong", "event": "pong"})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
        });

        let mut session = plain_session(addr).await;
        session.keepalive(Duration::from_secs(2)).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn connect_without_credentials_fails_fast() {
        let error = GateioWsTradeClient::new(String::new(), String::new(), true, None)
            .connect()
            .await
            .unwrap_err();
        assert!(matches!(error, GateioWsError::Auth(_)));
    }

    #[test]
    fn adds_expiry_header_only_to_order_mutations() {
        assert!(uses_expiry_header(CHANNEL_ORDER_PLACE));
        assert!(uses_expiry_header(CHANNEL_ORDER_CANCEL));
        assert!(!uses_expiry_header(CHANNEL_ORDER_STATUS));
    }

    #[test]
    fn extracts_result_and_maps_error_frames() {
        let payload = json!({
            "request_id": "nt-1",
            "header": {"status": "200"},
            "data": {"result": {"id": 123, "contract": "BTC_USDT"}},
        });
        let result = extract_result(&payload).unwrap();
        assert_eq!(result.get("contract").unwrap(), "BTC_USDT");

        let payload = json!({"request_id": "nt-2", "header": {"status": "401"}});
        assert!(matches!(
            extract_result(&payload),
            Err(GateioWsError::Api(_))
        ));

        let payload = json!({
            "request_id": "nt-3",
            "header": {"status": "200"},
            "data": {"errs": {"label": "ORDER_NOT_FOUND", "message": "not found"}},
        });
        assert!(matches!(
            extract_result(&payload),
            Err(GateioWsError::Api(_))
        ));

        let payload = json!({"request_id": "nt-4", "error": {"message": "bad request"}});
        assert!(matches!(
            extract_result(&payload),
            Err(GateioWsError::Api(_))
        ));

        // Login acknowledgements carry no `data.result`.
        let payload = json!({"request_id": "nt-5", "header": {"status": "200"}});
        assert!(extract_result(&payload).unwrap().is_null());
    }

    fn demo_clients() -> Option<(GateioHttpClient, GateioWsTradeClient)> {
        let credentials = load_gateio_demo_credentials()?;
        let http = GateioHttpClient::new(
            Some(credentials.api_key.clone()),
            Some(credentials.api_secret.clone()),
            None,
            true,
        )
        .unwrap();
        let ws = GateioWsTradeClient::new(credentials.api_key, credentials.api_secret, true, None);
        Some((http, ws))
    }

    #[tokio::test]
    async fn live_demo_ws_trade_place_and_cancel_far_limit_order() {
        let Some((http, ws)) = demo_clients() else {
            eprintln!("skipping live Gate.io WS trade test: no testnet credentials");
            return;
        };

        let tickers = match http.get_tickers(USDT_SETTLE, Some("BTC_USDT")).await {
            Ok(tickers) => tickers,
            Err(err) => {
                eprintln!("skipping live Gate.io WS trade test: {err}");
                return;
            }
        };
        let last = parse_decimal(tickers[0].last.as_str()).unwrap();
        // Far below market so the order rests without filling.
        let price = format!("{:.1}", (last * 0.5 * 10.0).floor() / 10.0);

        let mut session = match ws.connect().await {
            Ok(session) => session,
            Err(err) => {
                eprintln!("skipping live Gate.io WS trade test: {err}");
                return;
            }
        };

        let placed = session
            .place_order(
                json!({
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": price,
                    "tif": "gtc",
                    "text": format!("t-nt{}", super::unix_millis()),
                }),
                Duration::from_secs(20),
            )
            .await
            .unwrap();
        assert!(!placed.id.is_empty(), "place order returned no id");

        let queried = session
            .order_status(placed.id.as_str(), Duration::from_secs(20))
            .await
            .unwrap();
        assert_eq!(queried.id, placed.id);

        let canceled = session
            .cancel_order(placed.id.as_str(), Duration::from_secs(20))
            .await
            .unwrap();
        assert_eq!(canceled.id, placed.id);
        assert_eq!(canceled.finish_as.as_deref(), Some("cancelled"));
    }
}
