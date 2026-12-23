//! Minimal Bitget public WebSocket client for live market-data acceptance.

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::{
    common::{enums::BitgetProductType, urls::BITGET_WS_PUBLIC_URL},
    websocket::{error::BitgetWsError, transport::connect_ws},
};

/// Public market-data topics used by Basic Mode acceptance tests.
pub const TOPIC_BOOKS5: &str = "books5";
pub const TOPIC_TICKER: &str = "ticker";
/// UTA public trades channel (not `trade`).
pub const TOPIC_PUBLIC_TRADE: &str = "publicTrade";

/// Lightweight public WebSocket helper.
#[derive(Debug)]
pub struct BitgetPublicWsClient {
    url: String,
}

impl BitgetPublicWsClient {
    /// Creates a client pointed at the official live public WebSocket host.
    #[must_use]
    pub fn new(url: Option<String>) -> Self {
        Self {
            url: url.unwrap_or_else(|| BITGET_WS_PUBLIC_URL.to_string()),
        }
    }

    /// Subscribes to the given topics and waits until each has delivered one data push.
    ///
    /// Honors `HTTPS_PROXY` / `https_proxy` / `ALL_PROXY` / `all_proxy` for environments that
    /// cannot reach Bitget WebSocket hosts directly. Bitget UTA public WS uses plain-text
    /// application ping `"ping"` / `"pong"`.
    ///
    /// # Errors
    ///
    /// Returns transport, payload, or timeout errors.
    pub async fn subscribe_and_collect_topics(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        topics: &[&str],
        timeout: Duration,
    ) -> Result<HashSet<String>, BitgetWsError> {
        let mut last_err = None;
        for attempt in 1..=3 {
            match self
                .subscribe_and_collect_topics_once(product_type, symbol, topics, timeout)
                .await
            {
                Ok(seen) => return Ok(seen),
                Err(err @ BitgetWsError::Transport(_)) if attempt < 3 => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            BitgetWsError::Transport("exhausted websocket retries".to_owned())
        }))
    }

    async fn subscribe_and_collect_topics_once(
        &self,
        product_type: BitgetProductType,
        symbol: &str,
        topics: &[&str],
        timeout: Duration,
    ) -> Result<HashSet<String>, BitgetWsError> {
        let ws_stream = connect_ws(&self.url).await?;
        let (mut write, mut read) = ws_stream.split();

        let args: Vec<Value> = topics
            .iter()
            .map(|topic| {
                json!({
                    "instType": product_type.ws_inst_type(),
                    "topic": topic,
                    "symbol": symbol.to_ascii_uppercase(),
                })
            })
            .collect();
        let subscribe = json!({ "op": "subscribe", "args": args });
        write
            .send(Message::Text(subscribe.to_string().into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        write
            .send(Message::Text("ping".into()))
            .await
            .map_err(|err| BitgetWsError::Transport(err.to_string()))?;

        let mut seen = HashSet::new();
        let deadline = Instant::now() + timeout;
        let mut next_ping = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if Instant::now() >= next_ping {
                write
                    .send(Message::Text("ping".into()))
                    .await
                    .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
                next_ping = Instant::now() + Duration::from_secs(15);
            }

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
                    if text == "pong" || text == "ping" {
                        if text == "ping" {
                            write
                                .send(Message::Text("pong".into()))
                                .await
                                .map_err(|err| BitgetWsError::Transport(err.to_string()))?;
                        }
                        continue;
                    }

                    let payload: Value = serde_json::from_str(&text)
                        .map_err(|err| BitgetWsError::InvalidPayload(err.to_string()))?;

                    if payload.get("event").and_then(Value::as_str) == Some("error") {
                        return Err(BitgetWsError::InvalidPayload(text.to_string()));
                    }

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
                Message::Close(_) => {
                    return Err(BitgetWsError::Transport(
                        "websocket closed by peer".to_owned(),
                    ));
                }
                _ => {}
            }
        }

        Err(BitgetWsError::Timeout(format!(
            "missing topics: {:?}",
            missing(&seen, topics)
        )))
    }
}

fn missing(seen: &HashSet<String>, topics: &[&str]) -> Vec<String> {
    topics
        .iter()
        .filter(|topic| !seen.contains(**topic))
        .map(|topic| (*topic).to_owned())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::common::enums::BitgetProductType;

    use super::{
        TOPIC_BOOKS5, TOPIC_PUBLIC_TRADE, TOPIC_TICKER, BitgetPublicWsClient,
    };

    #[tokio::test]
    async fn live_public_ws_books5_ticker_and_public_trade() {
        let seen = BitgetPublicWsClient::new(None)
            .subscribe_and_collect_topics(
                BitgetProductType::UsdtFutures,
                "BTCUSDT",
                &[TOPIC_BOOKS5, TOPIC_TICKER, TOPIC_PUBLIC_TRADE],
                Duration::from_secs(45),
            )
            .await
            .unwrap();

        assert!(seen.contains(TOPIC_BOOKS5));
        assert!(seen.contains(TOPIC_TICKER));
        assert!(seen.contains(TOPIC_PUBLIC_TRADE));
    }
}
