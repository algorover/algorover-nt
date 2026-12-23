//! Bitget request signing.

use aws_lc_rs::hmac;
use base64::{Engine as _, engine::general_purpose::STANDARD};

/// Signs a Bitget request pre-hash string using HMAC-SHA256 and Base64.
#[must_use]
pub fn sign(
    secret: &str,
    timestamp: &str,
    method: &str,
    request_path: &str,
    query_string: Option<&str>,
    body: &str,
) -> String {
    let query_len = query_string.map_or(0, |query| query.len() + 1);
    let mut pre_hash = String::with_capacity(
        timestamp.len() + method.len() + request_path.len() + query_len + body.len(),
    );
    pre_hash.push_str(timestamp);
    pre_hash.push_str(&method.to_ascii_uppercase());
    pre_hash.push_str(request_path);
    if let Some(query) = query_string.filter(|query| !query.is_empty()) {
        pre_hash.push('?');
        pre_hash.push_str(query);
    }
    pre_hash.push_str(body);

    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    STANDARD.encode(hmac::sign(&key, pre_hash.as_bytes()).as_ref())
}

/// Signs a Bitget private WebSocket login payload (`timestamp + GET + /user/verify`).
#[must_use]
pub fn sign_ws_login(secret: &str, timestamp_ms: &str) -> String {
    sign(secret, timestamp_ms, "GET", "/user/verify", None, "")
}

#[cfg(test)]
mod tests {
    use super::{sign, sign_ws_login};

    #[test]
    fn signs_query_using_bitget_pre_hash_rule() {
        let signature = sign(
            "test-secret",
            "1659076670000",
            "get",
            "/api/v3/market/instruments",
            Some("category=USDT-FUTURES"),
            "",
        );

        assert_eq!(signature, "Tw+FO0HmA917gaz+ltZA3ARr/yjWpv9PPeU0P3nKn6E=");
    }

    #[test]
    fn signs_websocket_login_using_user_verify_path() {
        let signature = sign_ws_login("test-secret", "1659076670000");
        assert_eq!(signature, sign("test-secret", "1659076670000", "GET", "/user/verify", None, ""));
    }
}
