//! Gate.io WebSocket errors.

use thiserror::Error;

/// Errors returned by Gate.io WebSocket clients.
#[derive(Debug, Error)]
pub enum GateioWsError {
    /// Transport-level failure.
    #[error("WebSocket transport error: {0}")]
    Transport(String),
    /// Authentication failure.
    #[error("WebSocket auth error: {0}")]
    Auth(String),
    /// Exchange API error.
    #[error("WebSocket API error: {0}")]
    Api(String),
    /// Timed out waiting for a response.
    #[error("WebSocket timeout: {0}")]
    Timeout(String),
    /// Payload could not be parsed.
    #[error("invalid WebSocket payload: {0}")]
    InvalidPayload(String),
}
