//! Gate.io HTTP error types.

use thiserror::Error;

/// Errors returned by the Gate.io HTTP client.
#[derive(Debug, Error)]
pub enum GateioHttpError {
    /// Underlying HTTP transport failure.
    #[error("HTTP request failed: {0}")]
    Request(#[from] reqwest::Error),
    /// Exchange API error payload.
    #[error("Gate.io API error (HTTP {status}) {label}: {message}")]
    Api {
        /// HTTP status code returned with the error body.
        status: u16,
        /// Gate error label (e.g. `ORDER_NOT_FOUND`).
        label: String,
        /// Human-readable message.
        message: String,
    },
    /// A signed endpoint was called without credentials.
    #[error("Gate.io signed request requires `api_key` and `api_secret`")]
    MissingCredentials,
    /// Unexpected response shape.
    #[error("invalid Gate.io response: {0}")]
    InvalidResponse(String),
}

impl GateioHttpError {
    /// Returns the Gate error label when the failure carried an API error body.
    #[must_use]
    pub fn label(&self) -> Option<&str> {
        match self {
            Self::Api { label, .. } => Some(label.as_str()),
            _ => None,
        }
    }

    /// Returns whether Gate reported the order or position as absent.
    ///
    /// Gate answers `POSITION_NOT_FOUND` for accounts without a position on the contract and
    /// `ORDER_NOT_FOUND` for unknown or already finished orders; both are normal states rather
    /// than failures for query and cancel paths.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(
            self.label(),
            Some("ORDER_NOT_FOUND" | "POSITION_NOT_FOUND" | "USER_NOT_FOUND")
        )
    }
}
