//! Bitget private WebSocket client (login, private subscribe, WS Trade).
//!
//! ExecutionClient place/cancel/modify primary path uses WS Trade on this connection.
//! REST place/cancel/modify remain available as query/degraded fallback.

use std::{
    collections::HashSet,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::{
    common::{
        credential::sign_ws_login, enums::BitgetProductType, urls::BITGET_WS_DEMO_PRIVATE_URL,
    },
    websocket::{error::BitgetWsError, transport::{WsStream, connect_ws}},
};

/// Private channel topics used by Basic Mode acceptance.
pub const TOPIC_ACCOUNT: &str = "account";
pub const TOPIC_ORDER: &str = "order";

/// Credentials for private WebSocket login.
#[derive(Clone, Debug)]
pub struct BitgetPrivateWsCredentials {
    /// API key.
    pub api_key: String,
    /// API secret.
    pub api_secret: String,
    /// API passphrase.
    pub api_passphrase: String,
}

/// Lightweight private WebSocket helper (demo/live).
#[derive(Debug)]
pub struct BitgetPrivateWsClient {
    url: String,
    credentials: BitgetPrivateWsCredentials,
    api_code: Option<String>,
}

/// Connected, authenticated private WebSocket session.
#[derive(Debug)]
pub struct BitgetPrivateWsSession {
    write: SplitSink<WsStream, Message>,
    read: SplitStream<WsStream>,
    api_code: Option<String>,
}

/// Result of a WS Trade place/cancel/modify call.
#[derive(Clone, Debug)]
pub struct BitgetWsTradeResult {
    /// Echoed request id.
    pub id: String,
    /// Trade topic (`place-order`, `cancel-order`, …).
    pub topic: String,
    /// Venue order id when present.
    pub order_id: String,
    /// Client order id when present.
    pub client_oid: String,
    /// Raw response payload.
    pub raw: Value,
}

impl BitgetPrivateWsClient {
    /// Creates a client against the demo private WebSocket host (`wspap`).
    #[must_use]
    pub fn new_demo(credentials: BitgetPrivateWsCredentials) -> Self {
        Self {
            url: BITGET_WS_DEMO_PRIVATE_URL.to_owned(),
            credentials,
            api_code: None,
        }
    }

    /// Creates a client against an explicit private WebSocket URL.
    #[must_use]
    pub fn new(url: impl Into<String>, credentials: BitgetPrivateWsCredentials) -> Self {
        Self {
            url: url.into(),
            credentials,
            api_code: None,
        }
    }

    /// Sets the broker channel API code sent as `apiCode` on `place-order` requests
    /// (None: not sent).
    #[must_use]
    pub fn with_api_code(mut self, api_code: Option<String>) -> Self {
        self.api_code = api_code;
        self
    }

    /// Connects and completes private WebSocket login.
    ///
    /// # Errors
    ///
    /// Returns transport or authentication errors.
    pub async fn connect(&self) -> Result<BitgetPrivateWsSession, BitgetWsError> {
        let mut last_err = None;
        for attempt in 1..=3 {
            match self.connect_once().await {
                Ok(session) => return Ok(session),
                Err(err @ BitgetWsError::Transport(_)) if attempt < 3 => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            BitgetWsError::Transport("exhausted private websocket retries".to_owned())
        }))
    }

    async fn connect_once(&self) -> Result<BitgetPrivateWsSession, BitgetWsError> {
        let ws = connect_ws(&self.url).await?;
        let (mut write, mut read) = ws.split();

        let timestamp_ms = unix_ms_string();
        let sign = sign_ws_login(&self.credentials.api_secret, &timestamp_ms);
        let login = json!({
            "op": "login",
            "args": [{
                "apiKey": self.credentials.api_key,
                "passphrase": self.credentials.api_passphrase,
                "timestamp": timestamp_ms,
                "sign": sign,
            }]
        });
        write
            .send(Message::Text(login.to_string().into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let payload = read_json_message(&mut write, &mut read, deadline).await?;
            match payload.get("event").and_then(Value::as_str) {
                Some("login") => {
                    if json_code_ok(payload.get("code")) {
                        return Ok(BitgetPrivateWsSession {
                            write,
                            read,
                            api_code: self.api_code.clone(),
                        });
                    }
                    return Err(BitgetWsError::Auth(payload.to_string()));
                }
                Some("error") => {
                    return Err(BitgetWsError::Auth(payload.to_string()));
                }
                _ => continue,
            }
        }
    }
}

/// Builds a WS Trade request. The broker `api_code` sits beside `op` and `args` on
/// `place-order` requests.
fn trade_request(
    id: &str,
    topic: &str,
    product_type: BitgetProductType,
    args: Value,
    api_code: Option<&str>,
) -> Value {
    let mut request = json!({
        "op": "trade",
        "id": id,
        "category": product_type.ws_inst_type(),
        "topic": topic,
        "args": [args],
    });
    if topic == "place-order"
        && let Some(api_code) = api_code
    {
        request["apiCode"] = json!(api_code);
    }
    request
}

/// Builds one `place-order` argument object.
///
/// `reduce_only` is sent as `YES` for a futures one-way close. Omitting it leaves
/// Bitget's default `NO`. Hedge mode sends `posSide` (`long` / `short`) and must
/// not send `reduceOnly` (Bitget 40774).
#[must_use]
pub fn build_place_order_args(
    symbol: &str,
    side: &str,
    order_type: &str,
    qty: &str,
    price: Option<String>,
    time_in_force: &str,
    client_oid: Option<String>,
    reduce_only: bool,
    pos_side: Option<&str>,
) -> Value {
    let mut args = json!({
        "symbol": symbol.to_ascii_uppercase(),
        "side": side,
        "orderType": order_type,
        "qty": qty,
        "timeInForce": time_in_force,
    });
    if let Some(price) = price {
        args["price"] = Value::String(price);
    }
    if let Some(client_oid) = client_oid {
        args["clientOid"] = Value::String(client_oid);
    }
    if let Some(pos_side) = pos_side {
        args["posSide"] = Value::String(pos_side.to_owned());
    } else if reduce_only {
        args["reduceOnly"] = Value::String("YES".to_owned());
    }
    args
}

impl BitgetPrivateWsSession {
    /// Subscribes to private UTA topics (`account`, `order`, `position`, …).
    ///
    /// Waits until each topic receives a subscribe ACK (`event=subscribe`).
    /// Account channel may also push a snapshot; either ACK or data counts for acceptance.
    ///
    /// # Errors
    ///
    /// Returns transport, payload, API, or timeout errors.
    pub async fn subscribe_private_topics(
        &mut self,
        topics: &[&str],
        timeout: Duration,
    ) -> Result<HashSet<String>, BitgetWsError> {
        let args: Vec<Value> = topics
            .iter()
            .map(|topic| {
                json!({
                    "instType": "UTA",
                    "topic": topic,
                })
            })
            .collect();
        let subscribe = json!({ "op": "subscribe", "args": args });
        self.write
            .send(Message::Text(subscribe.to_string().into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        let mut seen = HashSet::new();
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let payload = read_json_message(&mut self.write, &mut self.read, deadline).await?;

            if payload.get("event").and_then(Value::as_str) == Some("error") {
                let code = json_code_string(payload.get("code"));
                let message = payload
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                return Err(BitgetWsError::Api {
                    code: if code.is_empty() {
                        "error".to_owned()
                    } else {
                        code
                    },
                    message,
                });
            }

            if payload.get("event").and_then(Value::as_str) == Some("subscribe") {
                if let Some(topic) = payload
                    .pointer("/arg/topic")
                    .and_then(Value::as_str)
                    .filter(|topic| topics.contains(topic))
                {
                    seen.insert(topic.to_owned());
                }
            }

            // Account pushes snapshot on first subscribe; count as success signal too.
            if let Some(topic) = payload
                .pointer("/arg/topic")
                .and_then(Value::as_str)
                .filter(|topic| topics.contains(topic))
            {
                if payload.get("data").is_some() {
                    seen.insert(topic.to_owned());
                }
            }

            if topics.iter().all(|topic| seen.contains(*topic)) {
                return Ok(seen);
            }
        }

        Err(BitgetWsError::Timeout(format!(
            "missing private subscribe acks: {:?}",
            topics
                .iter()
                .filter(|topic| !seen.contains(**topic))
                .collect::<Vec<_>>()
        )))
    }

    /// Places an order via WS Trade (`topic=place-order`). Primary ExecutionClient path.
    ///
    /// # Errors
    ///
    /// Returns transport or API errors.
    pub async fn place_order(
        &mut self,
        product_type: BitgetProductType,
        args: Value,
        timeout: Duration,
    ) -> Result<BitgetWsTradeResult, BitgetWsError> {
        self.trade("place-order", product_type, args, timeout).await
    }

    /// Cancels an order via WS Trade (`topic=cancel-order`). Primary ExecutionClient path.
    ///
    /// # Errors
    ///
    /// Returns transport or API errors.
    pub async fn cancel_order(
        &mut self,
        product_type: BitgetProductType,
        order_id: &str,
        timeout: Duration,
    ) -> Result<BitgetWsTradeResult, BitgetWsError> {
        self.trade(
            "cancel-order",
            product_type,
            json!({ "orderId": order_id }),
            timeout,
        )
        .await
    }

    async fn trade(
        &mut self,
        topic: &str,
        product_type: BitgetProductType,
        args: Value,
        timeout: Duration,
    ) -> Result<BitgetWsTradeResult, BitgetWsError> {
        let id = unix_ms_string();
        let request = trade_request(&id, topic, product_type, args, self.api_code.as_deref());
        self.write
            .send(Message::Text(request.to_string().into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let payload = read_json_message(&mut self.write, &mut self.read, deadline).await?;
            let event = payload.get("event").and_then(Value::as_str).unwrap_or("");
            let resp_id = payload.get("id").and_then(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            });
            if resp_id.as_deref() != Some(id.as_str()) {
                continue;
            }

            let code = json_code_string(payload.get("code"));
            if event == "error" || (!code.is_empty() && code != "0") {
                let message = payload
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                return Err(BitgetWsError::Api {
                    code: if code.is_empty() {
                        "error".to_owned()
                    } else {
                        code
                    },
                    message,
                });
            }

            let first = payload
                .get("args")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .cloned()
                .unwrap_or(Value::Null);
            let order_id = first
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let client_oid = first
                .get("clientOid")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            return Ok(BitgetWsTradeResult {
                id,
                topic: topic.to_owned(),
                order_id,
                client_oid,
                raw: payload,
            });
        }

        Err(BitgetWsError::Timeout(format!(
            "no WS Trade response for id={id} topic={topic}"
        )))
    }

    /// Sends the UTA text keepalive and waits for the text `pong`.
    ///
    /// Bitget closes a private connection that receives no text `ping` for two
    /// minutes. Answering a protocol Ping is not that keepalive.
    ///
    /// # Errors
    ///
    /// Returns a transport error when the socket is closed, or a timeout when
    /// `pong` does not arrive.
    pub async fn application_ping(&mut self, timeout: Duration) -> Result<(), BitgetWsError> {
        self.write
            .send(Message::Text("ping".into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let message =
                tokio::time::timeout(remaining.min(Duration::from_secs(5)), self.read.next()).await;
            let message = match message {
                Ok(Some(Ok(message))) => message,
                Ok(Some(Err(err))) => return Err(BitgetWsError::Transport(err.to_string())),
                Ok(None) => return Err(BitgetWsError::Transport("websocket closed".to_owned())),
                Err(_) => continue,
            };

            match message {
                Message::Ping(payload) => {
                    self.write
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
                }
                Message::Text(text) if text.as_str() == "pong" => return Ok(()),
                Message::Text(text) if text.as_str() == "ping" => {
                    self.write
                        .send(Message::Text("pong".into()))
                        .await
                        .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
                }
                Message::Close(_) => {
                    return Err(BitgetWsError::Transport(
                        "websocket closed by peer".to_owned(),
                    ));
                }
                _ => {}
            }
        }
        Err(BitgetWsError::Timeout("application_ping".to_owned()))
    }
}

fn unix_ms_string() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_millis()
        .to_string()
}

fn json_code_ok(code: Option<&Value>) -> bool {
    match code {
        Some(Value::String(s)) => s == "0",
        Some(Value::Number(n)) => n.as_i64() == Some(0) || n.as_u64() == Some(0),
        _ => false,
    }
}

fn json_code_string(code: Option<&Value>) -> String {
    match code {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

async fn read_json_message(
    write: &mut SplitSink<WsStream, Message>,
    read: &mut SplitStream<WsStream>,
    deadline: Instant,
) -> Result<Value, BitgetWsError> {
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let message =
            tokio::time::timeout(remaining.min(Duration::from_secs(5)), read.next()).await;
        let message = match message {
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(err))) => return Err(BitgetWsError::Transport(err.to_string())),
            Ok(None) => {
                return Err(BitgetWsError::Transport("websocket closed".to_owned()));
            }
            Err(_) => continue,
        };

        match message {
            Message::Ping(payload) => {
                write
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
            }
            Message::Text(text) => {
                if text == "pong" {
                    continue;
                }
                if text == "ping" {
                    write
                        .send(Message::Text("pong".into()))
                        .await
                        .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
                    continue;
                }
                return serde_json::from_str(&text)
                    .map_err(|err| BitgetWsError::InvalidPayload(err.to_string()));
            }
            Message::Close(_) => {
                return Err(BitgetWsError::Transport(
                    "websocket closed by peer".to_owned(),
                ));
            }
            _ => {}
        }
    }
    Err(BitgetWsError::Timeout("read_json_message".to_owned()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    use crate::{
        common::{enums::BitgetProductType, testing::load_bitget3_demo_credentials},
        http::{
            client::{BitgetHttpClient, BitgetHttpCredentials},
            parse::parse_decimal,
        },
        websocket::{
            error::BitgetWsError,
            private::{
                BitgetPrivateWsClient, BitgetPrivateWsCredentials, BitgetPrivateWsSession,
                TOPIC_ACCOUNT, TOPIC_ORDER, build_place_order_args, trade_request,
            },
        },
    };

    /// Local plain socket wrapped as the proxy transport's `WsStream`.
    async fn plain_session(addr: std::net::SocketAddr) -> BitgetPrivateWsSession {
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
        BitgetPrivateWsSession {
            write,
            read,
            api_code: None,
        }
    }

    #[tokio::test]
    async fn application_ping_sends_text_ping_and_completes_on_text_pong() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(tcp).await.unwrap();
            let message = socket.next().await.unwrap().unwrap();
            match message {
                Message::Text(text) => assert_eq!(text.as_str(), "ping"),
                other => panic!("expected text ping, got {other:?}"),
            }
            socket.send(Message::Text("pong".into())).await.unwrap();
        });

        let mut session = plain_session(addr).await;
        session
            .application_ping(Duration::from_secs(2))
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn application_ping_reports_a_socket_closed_without_pong() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(tcp).await.unwrap();
            let _ = socket.next().await;
            socket.send(Message::Close(None)).await.ok();
        });

        let mut session = plain_session(addr).await;
        let error = session
            .application_ping(Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(error, BitgetWsError::Transport(_)), "{error}");
        server.await.unwrap();
    }

    #[test]
    fn place_order_requests_carry_the_broker_api_code() {
        let args = json!({ "symbol": "BTCUSDT" });
        let place = trade_request(
            "1",
            "place-order",
            BitgetProductType::UsdtFutures,
            args.clone(),
            Some("2u943"),
        );
        assert_eq!(place["apiCode"], "2u943");
        assert_eq!(place["op"], "trade");
        assert_eq!(place["args"], json!([args]));

        let cancel = trade_request(
            "2",
            "cancel-order",
            BitgetProductType::UsdtFutures,
            args.clone(),
            Some("2u943"),
        );
        assert!(cancel.get("apiCode").is_none());

        let unset = trade_request(
            "3",
            "place-order",
            BitgetProductType::UsdtFutures,
            args,
            None,
        );
        assert!(unset.get("apiCode").is_none());
    }

    fn demo_ws() -> BitgetPrivateWsClient {
        let creds = load_bitget3_demo_credentials().unwrap();
        BitgetPrivateWsClient::new_demo(BitgetPrivateWsCredentials {
            api_key: creds.api_key,
            api_secret: creds.api_secret,
            api_passphrase: creds.api_passphrase,
        })
    }

    #[tokio::test]
    async fn live_demo_private_ws_login_and_subscribe_account_or_order() {
        let mut session = demo_ws().connect().await.unwrap();
        let seen = session
            .subscribe_private_topics(&[TOPIC_ACCOUNT, TOPIC_ORDER], Duration::from_secs(30))
            .await
            .unwrap();
        assert!(seen.contains(TOPIC_ACCOUNT) || seen.contains(TOPIC_ORDER));
        assert!(seen.contains(TOPIC_ACCOUNT));
        assert!(seen.contains(TOPIC_ORDER));
    }

    #[tokio::test]
    async fn live_demo_ws_trade_place_and_cancel_far_limit() {
        let http = {
            let creds = load_bitget3_demo_credentials().unwrap();
            BitgetHttpClient::with_credentials(
                BitgetHttpCredentials {
                    api_key: creds.api_key,
                    api_secret: creds.api_secret,
                    api_passphrase: creds.api_passphrase,
                },
                true,
                None,
            )
        };
        let ticker = http
            .get_tickers(BitgetProductType::UsdtFutures, Some("BTCUSDT"))
            .await
            .unwrap();
        let last = parse_decimal(&ticker.data[0].last_price).unwrap();
        let price = ((last * 0.5) * 10.0).floor() / 10.0;
        let price = format!("{price:.1}");

        let mut session = demo_ws().connect().await.unwrap();
        let placed = session
            .place_order(
                BitgetProductType::UsdtFutures,
                json!({
                    "symbol": "BTCUSDT",
                    "side": "buy",
                    "orderType": "limit",
                    "qty": "0.001",
                    "price": price,
                    "timeInForce": "gtc",
                    "clientOid": format!("ntbg{}", unix_ms_for_test()),
                }),
                Duration::from_secs(20),
            )
            .await
            .unwrap();
        assert!(
            !placed.order_id.is_empty(),
            "place-order missing orderId: {}",
            placed.raw
        );

        let canceled = session
            .cancel_order(
                BitgetProductType::UsdtFutures,
                &placed.order_id,
                Duration::from_secs(20),
            )
            .await
            .unwrap();
        assert_eq!(canceled.topic, "cancel-order");
        assert!(
            canceled.order_id.is_empty() || canceled.order_id == placed.order_id,
            "unexpected cancel orderId: {}",
            canceled.raw
        );
    }

    #[test]
    fn reduce_only_is_yes_and_ordinary_orders_omit_it() {
        let closing = build_place_order_args(
            "btcusdt",
            "sell",
            "limit",
            "0.001",
            Some("100".to_owned()),
            "gtc",
            Some("close-1".to_owned()),
            true,
            None,
        );
        assert_eq!(closing["symbol"], "BTCUSDT");
        assert_eq!(closing["reduceOnly"], "YES");
        assert_eq!(closing["clientOid"], "close-1");

        let opening = build_place_order_args(
            "BTCUSDT", "buy", "market", "0.001", None, "ioc", None, false, None,
        );
        let hedge = build_place_order_args(
            "BTCUSDT",
            "sell",
            "limit",
            "0.001",
            Some("100".to_owned()),
            "gtc",
            None,
            true,
            Some("long"),
        );
        assert!(hedge.get("reduceOnly").is_none());
        assert_eq!(hedge["posSide"], "long");
        assert!(opening.get("reduceOnly").is_none());
        assert!(opening.get("price").is_none());
    }

    fn unix_ms_for_test() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    }
}
