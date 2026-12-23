//! Errors returned by the Bitget HTTP client.

/// Bitget HTTP client error.
#[derive(Debug, thiserror::Error)]
pub enum BitgetHttpError {
    /// HTTP transport, status, or response decoding failure.
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    /// Bitget returned a non-success result code.
    #[error("Bitget API error {code}: {message}")]
    Api {
        /// Bitget result code.
        code: String,
        /// Bitget result message.
        message: String,
    },
}
