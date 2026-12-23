//! Errors for the Bitget WebSocket client.

use thiserror::Error;

/// Errors raised by Bitget WebSocket helpers.
#[derive(Debug, Error)]
pub enum BitgetWsError {
    /// Underlying WebSocket transport failure.
    #[error("websocket transport error: {0}")]
    Transport(String),
    /// Authentication / login failure.
    #[error("websocket auth error: {0}")]
    Auth(String),
    /// Bitget returned a non-success trade/event code.
    #[error("Bitget websocket API error {code}: {message}")]
    Api {
        /// Bitget result code.
        code: String,
        /// Bitget result message.
        message: String,
    },
    /// Timed out waiting for a subscribed market-data push.
    #[error("timed out waiting for websocket topic '{0}'")]
    Timeout(String),
    /// Unexpected or invalid JSON payload.
    #[error("invalid websocket payload: {0}")]
    InvalidPayload(String),
}
