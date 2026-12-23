//! Shared Gate.io WebSocket transport helpers (direct TLS or HTTP CONNECT proxy).

use std::{env, fmt::Debug};

use nautilus_cryptography::providers::install_cryptographic_provider;
use nautilus_network::websocket::proxy::{ProxiedStream, ProxyTarget, WsTarget, tunnel_via_proxy};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls,
    tungstenite::{client::IntoClientRequest, http::Request},
};

use crate::websocket::error::GateioWsError;

/// What a WebSocket runs on: a TCP connection, or a tunnel through a proxy reached over TLS.
pub trait WsIo: AsyncRead + AsyncWrite + Send + Unpin + Debug {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin + Debug> WsIo for T {}

/// A connected Gate.io WebSocket, direct or through a proxy.
pub type WsStream = WebSocketStream<MaybeTlsStream<Box<dyn WsIo>>>;

/// Header that keeps Gate futures sizes decimal-safe on WebSocket connections.
const SIZE_DECIMAL_HEADER: &str = "X-Gate-Size-Decimal";

/// Returns `HTTPS_PROXY` / `https_proxy` if set.
#[must_use]
pub fn https_proxy_from_env() -> Option<String> {
    env::var("HTTPS_PROXY")
        .or_else(|_| env::var("https_proxy"))
        .ok()
        .filter(|value| !value.is_empty())
}

/// Returns the first configured proxy from `HTTPS_PROXY` / `https_proxy` / `ALL_PROXY` /
/// `all_proxy`.
#[must_use]
pub fn http_proxy_from_env() -> Option<String> {
    if let Some(proxy) = https_proxy_from_env() {
        return Some(proxy.trim().to_owned());
    }
    for key in ["ALL_PROXY", "all_proxy"] {
        if let Ok(value) = env::var(key) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// Opens a WebSocket to `url`, honoring `HTTPS_PROXY` / `https_proxy` / `ALL_PROXY` /
/// `all_proxy` via HTTP `CONNECT`.
///
/// # Errors
///
/// Returns transport errors when the request, proxy CONNECT, or TLS handshake fails.
pub async fn connect_ws(
    url: &str,
) -> Result<WsStream, GateioWsError> {
    // The Python extension links both rustls crypto backends; install aws-lc-rs before any
    // TLS handshake (same pattern as `nautilus-network`).
    install_cryptographic_provider();

    let mut request = url
        .into_client_request()
        .map_err(|err| GateioWsError::Transport(err.to_string()))?;
    let headers = request.headers_mut();
    headers.insert(
        "User-Agent",
        "nautilus-gateio/0.1"
            .parse()
            .map_err(|err| GateioWsError::Transport(format!("invalid user-agent: {err}")))?,
    );
    headers.insert(
        SIZE_DECIMAL_HEADER,
        "1".parse()
            .map_err(|err| GateioWsError::Transport(format!("invalid size header: {err}")))?,
    );
    connect_request(request, http_proxy_from_env().as_deref()).await
}

async fn connect_request(
    request: Request<()>,
    proxy: Option<&str>,
) -> Result<WsStream, GateioWsError> {
    let transport = |err: &dyn std::fmt::Display| GateioWsError::Transport(err.to_string());
    let target = WsTarget::parse(&request.uri().to_string()).map_err(|err| transport(&err))?;
    let stream: Box<dyn WsIo> = match proxy {
        Some(proxy) => {
            let proxy = ProxyTarget::parse(proxy).map_err(|err| transport(&err))?;
            // `client_async_tls` below adds the target's TLS, so the tunnel stops at its TCP port.
            let tunnel = WsTarget {
                is_tls: false,
                ..target
            };
            match tunnel_via_proxy(&tunnel, &proxy)
                .await
                .map_err(|err| transport(&err))?
            {
                ProxiedStream::Plain(tcp) => Box::new(tcp),
                ProxiedStream::PlainOverTlsProxy(tls) => tls,
                ProxiedStream::Tls(_) | ProxiedStream::TlsOverTlsProxy(_) => {
                    return Err(transport(&"proxy tunnel unexpectedly added target TLS"));
                }
            }
        }
        None => {
            let tcp = TcpStream::connect((target.host.as_str(), target.port))
                .await
                .map_err(|err| transport(&err))?;
            tcp.set_nodelay(true).map_err(|err| transport(&err))?;
            Box::new(tcp)
        }
    };
    client_async_tls(request, stream)
        .await
        .map_err(|err| transport(&err))
        .map(|(stream, _)| stream)
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_tungstenite::accept_async;

    use super::*;

    fn request(port: u16) -> Request<()> {
        format!("ws://127.0.0.1:{port}/ws").into_client_request().unwrap()
    }

    #[tokio::test]
    async fn connects_directly_without_a_proxy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            accept_async(stream).await.unwrap();
        });

        connect_request(request(port), None).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn tunnels_through_a_plain_proxy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut chunk = [0_u8; 256];
            while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut chunk).await.unwrap();
                head.extend_from_slice(&chunk[..read]);
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
            accept_async(stream).await.unwrap();
            String::from_utf8(head).unwrap()
        });

        let proxy = format!("http://127.0.0.1:{port}");
        connect_request(request(9), Some(&proxy)).await.unwrap();
        assert!(server.await.unwrap().starts_with("CONNECT 127.0.0.1:9 HTTP/1.1"));
    }

    #[tokio::test]
    async fn speaks_tls_first_to_an_https_proxy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut first = [0_u8; 2];
            stream.read_exact(&mut first).await.unwrap();
            first
        });

        install_cryptographic_provider();
        let proxy = format!("https://localhost:{port}");
        connect_request(request(9), Some(&proxy)).await.unwrap_err();
        // A TLS handshake record: 0x16, then the major version. Plain TCP would start with "CONNECT".
        assert_eq!(server.await.unwrap(), [0x16, 0x03]);
    }

    #[tokio::test]
    async fn rejects_a_proxy_scheme_it_cannot_tunnel() {
        let error = connect_request(request(9), Some("socks5://127.0.0.1:1"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("socks5"), "{error}");
    }
}
