//! Gate.io APIv4 request signing (HMAC-SHA512).

use aws_lc_rs::{digest, hmac};

/// Builds the hex-encoded SHA512 digest of the request body (empty body allowed).
#[must_use]
pub fn payload_hash(body: &str) -> String {
    hex_encode(digest::digest(&digest::SHA512, body.as_bytes()).as_ref())
}

/// Signs a Gate.io APIv4 request.
///
/// Pre-hash string (official docs / ACTS):
/// `METHOD\nURL\nquery\npayload_hash\ntimestamp`
/// then `hex(HMAC-SHA512(secret, pre_hash))`.
///
/// `url` is the request path including `/api/v4` prefix (e.g. `/api/v4/futures/usdt/accounts`).
/// `query` is the raw query string without `?` (may be empty).
#[must_use]
pub fn sign(
    secret: &str,
    method: &str,
    url: &str,
    query: &str,
    body: &str,
    timestamp: &str,
) -> String {
    let payload = payload_hash(body);
    let pre_hash = format!(
        "{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        url,
        query,
        payload,
        timestamp,
    );
    let key = hmac::Key::new(hmac::HMAC_SHA512, secret.as_bytes());
    hex_encode(hmac::sign(&key, pre_hash.as_bytes()).as_ref())
}

/// Signs a Gate.io WebSocket API request (login and trade channels).
///
/// Pre-hash string (official docs / ACTS `wsapiSign`):
/// `api\nchannel\nreq_param\ntimestamp`
/// then `hex(HMAC-SHA512(secret, pre_hash))`.
///
/// `req_param` is the exact JSON text sent as `payload.req_param`, and is empty for `login`.
/// `timestamp` is Unix **seconds**.
#[must_use]
pub fn sign_ws_api(secret: &str, channel: &str, req_param: &str, timestamp: i64) -> String {
    let pre_hash = format!("api\n{channel}\n{req_param}\n{timestamp}");
    let key = hmac::Key::new(hmac::HMAC_SHA512, secret.as_bytes());
    hex_encode(hmac::sign(&key, pre_hash.as_bytes()).as_ref())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{payload_hash, sign, sign_ws_api};

    #[test]
    fn hashes_empty_body_payload() {
        assert_eq!(
            payload_hash(""),
            "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e",
        );
    }

    #[test]
    fn signs_get_without_query() {
        let signature = sign(
            "secret",
            "GET",
            "/api/v4/futures/usdt/accounts",
            "",
            "",
            "1541993715",
        );
        assert_eq!(
            signature,
            "1470000d29bd50aff57ae588e6df27e7386ae91173426f44652037edea24690750510f49c4a9bb4812812dbb4194fad1cecb75e75d64b5a8a4d5607eb8aafdfa",
        );
    }

    #[test]
    fn signs_post_with_json_body() {
        let body = r#"{"contract":"BTC_USDT","size":1,"price":"1","tif":"gtc"}"#;
        let signature = sign(
            "secret",
            "post",
            "/api/v4/futures/usdt/orders",
            "",
            body,
            "1541993715",
        );
        assert_eq!(
            signature,
            "ac6d55cfc2526c69b3fb3b73807f7de86f135fad44fe298fc1d7b217ea7bcea82da918a89aa44b003b22ab760472b87a0f88789cd72b1ba204153f56b5774347",
        );
    }

    #[test]
    fn signs_get_with_query_string() {
        let signature = sign(
            "secret",
            "GET",
            "/api/v4/futures/usdt/orders",
            "contract=BTC_USDT&status=open",
            "",
            "1541993715",
        );
        assert_eq!(
            signature,
            "115b8f651f9722f8084d801d71bbb3b357bb10abfe3d57bfba1c2b0c0591f41de8246e8978109c84f1b969c02814970a9f023ec7982f72c90ca44a4731645db2",
        );
    }

    #[test]
    fn signs_ws_api_login_without_request_params() {
        assert_eq!(
            sign_ws_api("secret", "futures.login", "", 1_541_993_715),
            "2085a2b6f0343904fb273d0dd6fbe5c4724286a72284822976925ec2496b8f744d33aab0f5edfb886c4661951a407fb02e9238cb18dee6743b1ff409b0ab783f",
        );
    }

    #[test]
    fn signs_ws_api_request_with_params() {
        assert_eq!(
            sign_ws_api(
                "secret",
                "futures.order_place",
                r#"{"contract":"BTC_USDT","size":1,"price":"1"}"#,
                1_541_993_715,
            ),
            "7ec284bab6e0b35b1065475430929bff23c7c35dd048b551d53fd928acfc74080bc7bdd2ffdf2cb33c4e8db0408f5eb8446d46473761be670b74d31583bc9f7a",
        );
    }
}
