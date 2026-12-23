// Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
// Licensed under the GNU Lesser General Public License Version 3.0.

//! 仅供测试网恢复取证的公开 Cosmos 链头，不持有账户凭据。

use std::time::Duration;

use nautilus_cryptography::providers::install_cryptographic_provider;
use serde::Deserialize;

use crate::common::consts::DYDX_TESTNET_REST_URL;

const TESTNET_CHAIN_ID: &str = "dydx-testnet-4";
const MAX_BLOCK_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Deserialize)]
struct LatestBlockResponse {
    sdk_block: LatestBlock,
}

#[derive(Deserialize)]
struct LatestBlock {
    header: BlockHeader,
}

#[derive(Deserialize)]
struct BlockHeader {
    chain_id: String,
    height: String,
    time: String,
}

/// 只从同一 SDK 区块头提取 `(链 ID, 高度, UTC 时间纳秒)`。
fn parse_testnet_block_header(body: &[u8]) -> anyhow::Result<(String, u64, u64)> {
    let block: LatestBlockResponse = serde_json::from_slice(body)?;
    let header = block.sdk_block.header;
    if header.chain_id != TESTNET_CHAIN_ID
        || header.height.is_empty()
        || !header.height.bytes().all(|byte| byte.is_ascii_digit())
    {
        anyhow::bail!("invalid testnet chain ID or height");
    }
    let height = header.height.parse::<u64>()?;
    if height == 0 {
        anyhow::bail!("block height must be positive");
    }
    let time = chrono::DateTime::parse_from_rfc3339(&header.time)?;
    let timestamp = time
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow::anyhow!("block time overflow"))?;
    let timestamp_ns = u64::try_from(timestamp)?;
    if timestamp_ns == 0 {
        anyhow::bail!("block time must be positive");
    }
    Ok((header.chain_id, height, timestamp_ns))
}

/// 固定官方文档列出的测试网 HTTPS 节点；只发送公开 GET，不跟随重定向。
pub async fn request_testnet_chain_header(
    proxy_url: Option<&str>,
) -> anyhow::Result<(String, u64, u64)> {
    install_cryptographic_provider();
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15));
    builder = if let Some(proxy_url) = proxy_url {
        builder.proxy(
            reqwest::Proxy::all(proxy_url).map_err(|_| anyhow::anyhow!("invalid proxy URL"))?,
        )
    } else {
        builder.no_proxy()
    };
    let client = builder
        .build()
        .map_err(|_| anyhow::anyhow!("cannot create chain header HTTP client"))?;
    let url = format!("{DYDX_TESTNET_REST_URL}/cosmos/base/tendermint/v1beta1/blocks/latest");
    let mut response = client
        .get(url)
        .header(reqwest::header::CACHE_CONTROL, "no-cache, no-store")
        .send()
        .await
        .map_err(|error| {
            // 不附带 reqwest 原始错误，避免代理地址中的认证信息进入日志。
            if error.is_timeout() {
                anyhow::anyhow!("testnet chain header request timed out")
            } else if error.is_connect() {
                anyhow::anyhow!("testnet chain header connection or TLS validation failed")
            } else {
                anyhow::anyhow!("testnet chain header request failed")
            }
        })?;
    if !response.status().is_success() {
        anyhow::bail!(
            "testnet chain header HTTP status {}",
            response.status().as_u16()
        );
    }
    if let Some(age) = response.headers().get(reqwest::header::AGE)
        && age
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            != Some(0)
    {
        anyhow::bail!("testnet chain header has invalid or cached Age");
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_BLOCK_RESPONSE_BYTES as u64)
    {
        anyhow::bail!("testnet chain header response too large");
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow::anyhow!("testnet chain header response incomplete"))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_BLOCK_RESPONSE_BYTES {
            anyhow::bail!("testnet chain header response too large");
        }
        bytes.extend_from_slice(&chunk);
    }
    parse_testnet_block_header(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cosmos_sdk_latest_block_header_and_rejects_bad_fields() {
        // 形状依据 Cosmos SDK GetLatestBlockResponse，数值为离线样例。
        let fixture = br#"{"block_id":{"hash":"AA"},"sdk_block":{"header":{"chain_id":"dydx-testnet-4","height":"90947886","time":"2026-10-30T01:02:03.123456789Z"},"data":{"txs":[]}}}"#;
        let expected_time = chrono::DateTime::parse_from_rfc3339("2026-10-30T01:02:03.123456789Z")
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap() as u64;
        assert_eq!(
            parse_testnet_block_header(fixture).unwrap(),
            (TESTNET_CHAIN_ID.to_owned(), 90_947_886, expected_time)
        );
        for body in [
            r#"{}"#,
            r#"{"sdk_block":{"header":{"chain_id":"dydx-mainnet-1","height":"1","time":"2026-10-30T01:02:03Z"}}}"#,
            r#"{"sdk_block":{"header":{"chain_id":"dydx-testnet-4","height":"0","time":"2026-10-30T01:02:03Z"}}}"#,
            r#"{"sdk_block":{"header":{"chain_id":"dydx-testnet-4","height":"1","height":"2","time":"2026-10-30T01:02:03Z"}}}"#,
            r#"{"sdk_block":{"header":{"chain_id":"dydx-testnet-4","height":"1","time":"bad"}}}"#,
            r#"{"sdk_block":{"header":{"chain_id":"dydx-testnet-4","height":"1","time":"2500-01-01T00:00:00Z"}}}"#,
        ] {
            assert!(parse_testnet_block_header(body.as_bytes()).is_err());
        }
    }

    #[tokio::test]
    async fn configured_proxy_receives_only_the_expected_testnet_connect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 假代理仅监听本机；返回失败以终止握手，不连接外网或账户。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("http://{}", listener.local_addr().unwrap());
        let received = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = vec![0_u8; 4096];
            let len = stream.read(&mut bytes).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8_lossy(&bytes[..len]).into_owned()
        });
        assert!(request_testnet_chain_header(Some(&proxy)).await.is_err());
        let request = tokio::time::timeout(Duration::from_secs(3), received)
            .await
            .unwrap()
            .unwrap();
        assert!(request.starts_with("CONNECT test-dydx-rest.kingnodes.com:443 "));
    }
}
