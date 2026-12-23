//! Public Gate.io futures WebSocket client (market-data channels).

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
    common::urls::ws_usdt_url,
    websocket::{error::GateioWsError, transport::{WsStream, connect_ws}},
};

/// Futures ticker channel.
pub const CHANNEL_TICKERS: &str = "futures.tickers";
/// Futures public trades channel.
pub const CHANNEL_TRADES: &str = "futures.trades";
/// Futures order book snapshot channel (pushes `event=all` snapshots).
pub const CHANNEL_ORDER_BOOK: &str = "futures.order_book";
/// Futures incremental order book channel (pushes `event=update` deltas).
pub const CHANNEL_ORDER_BOOK_UPDATE: &str = "futures.order_book_update";
/// Futures best bid/ask channel.
pub const CHANNEL_BOOK_TICKER: &str = "futures.book_ticker";
/// Futures candlestick channel.
pub const CHANNEL_CANDLESTICKS: &str = "futures.candlesticks";
/// Application-level ping channel.
pub const CHANNEL_PING: &str = "futures.ping";
/// Application-level pong channel.
pub const CHANNEL_PONG: &str = "futures.pong";

/// Default order book depth requested by the order book channels.
const DEFAULT_BOOK_DEPTH: &str = "20";
/// Default push frequency for the incremental order book channel.
const DEFAULT_BOOK_FREQUENCY: &str = "100ms";
/// Default candlestick interval used when subscribing without an explicit one.
const DEFAULT_CANDLE_INTERVAL: &str = "1m";

/// Channels seen while collecting a subscription outcome.
#[derive(Clone, Debug, Default)]
pub struct GateioSubscribeOutcome {
    /// Channels that returned a successful `event=subscribe` acknowledgement.
    pub acked: HashSet<String>,
    /// Channels that delivered at least one `event=update` payload.
    pub updated: HashSet<String>,
}

impl GateioSubscribeOutcome {
    /// Returns whether every requested channel was both acknowledged and pushed data.
    #[must_use]
    pub fn is_complete(&self, channels: &[&str]) -> bool {
        channels
            .iter()
            .all(|channel| self.acked.contains(*channel) && self.updated.contains(*channel))
    }
}

/// Builds the `payload` array Gate expects for the given market-data channel.
///
/// # Errors
///
/// Returns an error for channels this client does not know how to subscribe to.
pub fn subscribe_payload(
    channel: &str,
    contract: &str,
    interval: Option<&str>,
) -> Result<Vec<Value>, GateioWsError> {
    let contract = contract.to_ascii_uppercase();
    match channel {
        CHANNEL_TICKERS | CHANNEL_TRADES | CHANNEL_BOOK_TICKER => {
            Ok(vec![Value::String(contract)])
        }
        // [contract, depth, price interval]; "0" requests full precision.
        CHANNEL_ORDER_BOOK => Ok(vec![
            Value::String(contract),
            Value::String(DEFAULT_BOOK_DEPTH.to_owned()),
            Value::String("0".to_owned()),
        ]),
        // [contract, push frequency, depth].
        CHANNEL_ORDER_BOOK_UPDATE => Ok(vec![
            Value::String(contract),
            Value::String(DEFAULT_BOOK_FREQUENCY.to_owned()),
            Value::String(DEFAULT_BOOK_DEPTH.to_owned()),
        ]),
        // Candlesticks take the interval first.
        CHANNEL_CANDLESTICKS => Ok(vec![
            Value::String(interval.unwrap_or(DEFAULT_CANDLE_INTERVAL).to_owned()),
            Value::String(contract),
        ]),
        other => Err(GateioWsError::InvalidPayload(format!(
            "unsupported Gate.io public channel '{other}'"
        ))),
    }
}

/// Public market-data WebSocket client.
#[derive(Clone, Debug)]
pub struct GateioPublicWsClient {
    url: String,
    demo: bool,
}

impl GateioPublicWsClient {
    /// Creates a public WS client. `demo=true` selects testnet.
    #[must_use]
    pub fn new(demo: bool, url_override: Option<String>) -> Self {
        Self {
            url: url_override.unwrap_or_else(|| ws_usdt_url(demo).to_string()),
            demo,
        }
    }

    /// Returns the configured WebSocket URL.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Returns whether this client targets testnet.
    #[must_use]
    pub const fn is_demo(&self) -> bool {
        self.demo
    }

    /// Connects to the public WebSocket, retrying transient transport failures.
    ///
    /// # Errors
    ///
    /// Returns transport errors when the connection cannot be established.
    pub async fn connect(&self) -> Result<GateioPublicWsSession, GateioWsError> {
        let mut last_err = None;
        for attempt in 1..=3_u32 {
            match connect_ws(&self.url).await {
                Ok(stream) => {
                    let (write, read) = stream.split();
                    return Ok(GateioPublicWsSession { write, read });
                }
                Err(err @ GateioWsError::Transport(_)) if attempt < 3 => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(u64::from(500 * attempt))).await;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            GateioWsError::Transport("exhausted public websocket retries".to_owned())
        }))
    }

    /// Connects, subscribes to `channels` for `contract`, and collects acknowledgements and
    /// data pushes until `timeout` elapses or every channel has delivered data.
    ///
    /// # Errors
    ///
    /// Returns transport, payload, API, or timeout errors.
    pub async fn subscribe_and_collect(
        &self,
        contract: &str,
        channels: &[&str],
        interval: Option<&str>,
        timeout: Duration,
    ) -> Result<GateioSubscribeOutcome, GateioWsError> {
        let mut session = self.connect().await?;
        session
            .subscribe(contract, channels, interval)
            .await
            .and(Ok(()))?;
        session.collect(channels, timeout).await
    }
}

/// Connected public WebSocket session.
#[derive(Debug)]
pub struct GateioPublicWsSession {
    write: SplitSink<WsStream, Message>,
    read: SplitStream<WsStream>,
}

impl GateioPublicWsSession {
    /// Sends one `subscribe` request per channel.
    ///
    /// # Errors
    ///
    /// Returns transport errors, or payload errors for unsupported channels.
    pub async fn subscribe(
        &mut self,
        contract: &str,
        channels: &[&str],
        interval: Option<&str>,
    ) -> Result<(), GateioWsError> {
        for channel in channels {
            let request = json!({
                "time": unix_secs(),
                "channel": channel,
                "event": "subscribe",
                "payload": subscribe_payload(channel, contract, interval)?,
            });
            self.send(&request).await?;
        }
        Ok(())
    }

    /// Sends one `unsubscribe` request per channel.
    ///
    /// # Errors
    ///
    /// Returns transport errors, or payload errors for unsupported channels.
    pub async fn unsubscribe(
        &mut self,
        contract: &str,
        channels: &[&str],
        interval: Option<&str>,
    ) -> Result<(), GateioWsError> {
        for channel in channels {
            let request = json!({
                "time": unix_secs(),
                "channel": channel,
                "event": "unsubscribe",
                "payload": subscribe_payload(channel, contract, interval)?,
            });
            self.send(&request).await?;
        }
        Ok(())
    }

    /// Reads messages until every channel delivered data or `timeout` elapses.
    ///
    /// # Errors
    ///
    /// Returns transport, payload, API, or timeout errors.
    pub async fn collect(
        &mut self,
        channels: &[&str],
        timeout: Duration,
    ) -> Result<GateioSubscribeOutcome, GateioWsError> {
        let mut outcome = GateioSubscribeOutcome::default();
        let deadline = Instant::now() + timeout;
        let mut next_ping = Instant::now() + Duration::from_secs(15);

        while Instant::now() < deadline {
            if Instant::now() >= next_ping {
                self.send(&json!({ "time": unix_secs(), "channel": CHANNEL_PING }))
                    .await?;
                next_ping = Instant::now() + Duration::from_secs(15);
            }

            let Some(payload) = self.read_json(deadline).await? else {
                continue;
            };
            let channel = payload
                .get("channel")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if channel == CHANNEL_PONG || channel == CHANNEL_PING {
                continue;
            }

            if let Some(error) = payload.get("error").filter(|error| !error.is_null()) {
                return Err(GateioWsError::Api(error.to_string()));
            }

            if !channels.contains(&channel) {
                continue;
            }

            match payload.get("event").and_then(Value::as_str) {
                Some("subscribe") => {
                    let status = payload
                        .pointer("/result/status")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if status.eq_ignore_ascii_case("success") {
                        outcome.acked.insert(channel.to_owned());
                    } else {
                        return Err(GateioWsError::Api(payload.to_string()));
                    }
                }
                // `futures.order_book` publishes snapshots as `all`; other channels use `update`.
                Some("update" | "all") if payload.get("result").is_some() => {
                    outcome.updated.insert(channel.to_owned());
                }
                _ => {}
            }

            if outcome.is_complete(channels) {
                return Ok(outcome);
            }
        }

        Err(GateioWsError::Timeout(format!(
            "missing Gate.io channel updates: {:?}",
            channels
                .iter()
                .filter(|channel| !outcome.updated.contains(**channel))
                .collect::<Vec<_>>(),
        )))
    }

    async fn send(&mut self, payload: &Value) -> Result<(), GateioWsError> {
        self.write
            .send(Message::Text(payload.to_string().into()))
            .await
            .map_err(|err| GateioWsError::Transport(err.to_string()))
    }

    /// Reads the next JSON message, returning `None` when the read timed out but the deadline
    /// has not been reached (so the caller can send a keepalive and retry).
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
            Message::Close(_) => Err(GateioWsError::Transport(
                "websocket closed by peer".to_owned(),
            )),
            _ => Ok(None),
        }
    }
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_secs()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        CHANNEL_BOOK_TICKER, CHANNEL_CANDLESTICKS, CHANNEL_ORDER_BOOK, CHANNEL_ORDER_BOOK_UPDATE,
        CHANNEL_TICKERS, CHANNEL_TRADES, GateioPublicWsClient, subscribe_payload,
    };
    use crate::{common::urls::GATEIO_WS_USDT_URL, websocket::error::GateioWsError};

    #[test]
    fn selects_live_and_testnet_websocket_urls() {
        let live = GateioPublicWsClient::new(false, None);
        assert_eq!(live.url(), GATEIO_WS_USDT_URL);
        assert!(!live.is_demo());
        assert!(GateioPublicWsClient::new(true, None).url().contains("testnet"));
        assert_eq!(
            GateioPublicWsClient::new(false, Some("wss://example.test/ws".to_owned())).url(),
            "wss://example.test/ws",
        );
    }

    #[test]
    fn builds_channel_payloads() {
        assert_eq!(
            subscribe_payload(CHANNEL_TICKERS, "btc_usdt", None).unwrap(),
            vec![serde_json::json!("BTC_USDT")],
        );
        assert_eq!(
            subscribe_payload(CHANNEL_ORDER_BOOK, "BTC_USDT", None).unwrap(),
            vec![
                serde_json::json!("BTC_USDT"),
                serde_json::json!("20"),
                serde_json::json!("0"),
            ],
        );
        assert_eq!(
            subscribe_payload(CHANNEL_ORDER_BOOK_UPDATE, "BTC_USDT", None).unwrap(),
            vec![
                serde_json::json!("BTC_USDT"),
                serde_json::json!("100ms"),
                serde_json::json!("20"),
            ],
        );
        assert_eq!(
            subscribe_payload(CHANNEL_CANDLESTICKS, "BTC_USDT", Some("5m")).unwrap(),
            vec![serde_json::json!("5m"), serde_json::json!("BTC_USDT")],
        );
        assert_eq!(
            subscribe_payload(CHANNEL_CANDLESTICKS, "BTC_USDT", None).unwrap(),
            vec![serde_json::json!("1m"), serde_json::json!("BTC_USDT")],
        );
        assert!(matches!(
            subscribe_payload("futures.unknown", "BTC_USDT", None),
            Err(GateioWsError::InvalidPayload(_)),
        ));
    }

    #[tokio::test]
    async fn live_public_ws_subscribes_order_book_trades_and_tickers() {
        let channels = [
            CHANNEL_ORDER_BOOK,
            CHANNEL_ORDER_BOOK_UPDATE,
            CHANNEL_TICKERS,
            CHANNEL_TRADES,
            CHANNEL_BOOK_TICKER,
        ];
        let outcome = match GateioPublicWsClient::new(false, None)
            .subscribe_and_collect("BTC_USDT", &channels, None, Duration::from_secs(45))
            .await
        {
            Ok(outcome) => outcome,
            Err(GateioWsError::Transport(err)) => {
                eprintln!("skipping live Gate.io public WS test: {err}");
                return;
            }
            Err(err) => panic!("{err}"),
        };

        for channel in channels {
            assert!(outcome.acked.contains(channel), "missing ack for {channel}");
            assert!(
                outcome.updated.contains(channel),
                "missing update for {channel}",
            );
        }
    }
}
