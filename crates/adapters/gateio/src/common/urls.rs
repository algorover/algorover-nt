//! Gate.io REST and WebSocket endpoint URLs.

/// Live REST API base URL.
pub const GATEIO_HTTP_URL: &str = "https://api.gateio.ws/api/v4";
/// Testnet (DEMO) REST API base URL.
pub const GATEIO_HTTP_TESTNET_URL: &str = "https://api-testnet.gateapi.io/api/v4";

/// Live USDT futures public/private WebSocket URL.
pub const GATEIO_WS_USDT_URL: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";
/// Testnet (DEMO) USDT futures WebSocket URL.
///
/// The legacy `wss://fx-ws-testnet.gateio.ws/v4/ws/usdt` host answers `502 Bad Gateway`;
/// the `ws-testnet.gate.com` futures host is the working testnet endpoint.
pub const GATEIO_WS_USDT_TESTNET_URL: &str = "wss://ws-testnet.gate.com/v4/ws/futures/usdt";

/// Returns the REST base URL for the given environment (`demo` ⇒ testnet).
#[must_use]
pub fn http_base_url(demo: bool) -> &'static str {
    if demo {
        GATEIO_HTTP_TESTNET_URL
    } else {
        GATEIO_HTTP_URL
    }
}

/// Returns the USDT futures WebSocket URL for the given environment.
#[must_use]
pub fn ws_usdt_url(demo: bool) -> &'static str {
    if demo {
        GATEIO_WS_USDT_TESTNET_URL
    } else {
        GATEIO_WS_USDT_URL
    }
}

#[cfg(test)]
mod tests {
    use super::{http_base_url, ws_usdt_url, GATEIO_HTTP_TESTNET_URL, GATEIO_HTTP_URL};

    #[test]
    fn maps_demo_to_testnet_urls() {
        assert_eq!(http_base_url(false), GATEIO_HTTP_URL);
        assert_eq!(http_base_url(true), GATEIO_HTTP_TESTNET_URL);
        assert!(ws_usdt_url(true).contains("testnet"));
        assert!(!ws_usdt_url(false).contains("testnet"));
    }
}
