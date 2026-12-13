//! [INPUT]: 依赖 tokio-tungstenite、rustls 与 ws_client 连接状态注册表
//! [OUTPUT]: 提供 WebSocket 拨号、有界读写、保活与代次级失败传播
//! [POS]: ws_client 的网络传输子模块，在解码/解压前派发原始帧
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::sync::mpsc::error::TrySendError;
use tokio_tungstenite::tungstenite::{error::ProtocolError, Error as WsError, Message};

use super::{
    bump, ensure_slot_for_exchange, now_ms, parse_binary, parse_raw_binary, parse_text, ClientCore,
    ClientState, RawWsHook,
};
use crate::Value;

const CLOSED: &str = "[NetworkError] websocket connection closed";
const SEND_FAILED: &str = "[NetworkError] websocket send failed";

impl ClientCore {
    fn try_send(&mut self, message: Message) -> Result<(), &'static str> {
        if self.closed {
            return Err(self.handle.connection_failure().unwrap_or(CLOSED));
        }
        let failure = match self.outgoing.try_send(message) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Full(_)) => "[NetworkError] websocket outgoing queue overflow",
            Err(TrySendError::Closed(_)) => SEND_FAILED,
        };
        self.fail(failure);
        Err(failure)
    }
}

impl ClientState {
    /// Enqueue a text message without waiting for socket capacity.
    /// Overflow returns a network error and closes this connection epoch.
    /// Queues default to 1024 messages per connection. Exchanges can configure
    /// the limit for new connections with `set_ws_max_queued_messages`.
    pub fn try_send_text(&self, text: String) -> Result<(), &'static str> {
        if std::env::var("CCXT_WS_DEBUG").is_ok() {
            eprintln!("[wssend] {}", text.chars().take(200).collect::<String>());
        }
        self.with_current(move |core| {
            if core.mock && !core.closed {
                core.mock_sent.push(parse_text(&text));
                return Ok(());
            }
            core.try_send(Message::Text(text))
        })
        .unwrap_or_else(|| Err(self.connection_failure().unwrap_or(CLOSED)))
    }

    pub fn send_text(&self, text: String) -> bool {
        self.try_send_text(text).is_ok()
    }
}

pub(super) fn dispatch_data(
    state: &ClientState,
    message: Message,
    decompress_binary: bool,
) -> bool {
    let value = match message {
        Message::Text(text) => parse_text(&text),
        Message::Binary(bytes) if decompress_binary => parse_binary(&bytes),
        Message::Binary(bytes) => parse_raw_binary(&bytes),
        _ => return true,
    };
    state
        .with_current(move |core| {
            if core.closed {
                return false;
            }
            if core.incoming.len() >= core.outgoing.max_capacity() {
                core.fail("[NetworkError] websocket incoming queue overflow");
                return false;
            }
            core.incoming.push_back(value);
            bump(core);
            true
        })
        .unwrap_or(false)
}

/// Who dials a slot's socket: the store elects exactly one caller.
enum ConnectClaim {
    Connected,
    Closed,
    Wait,
    Claimed,
}

// 拨号 future 取消或失败时释放连接槽，让同一实例可以重试。
struct ConnectGuard<'a>(&'a ClientState);

impl Drop for ConnectGuard<'_> {
    fn drop(&mut self) {
        self.0.with_current(|core| {
            if core.connecting {
                core.connecting = false;
                bump(core);
            }
        });
    }
}

fn upgrade_request(
    url: &str,
    headers: &[(String, String)],
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, String> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
    let mut request = url
        .into_client_request()
        .map_err(|e| format!("[NetworkError] ws url {url}: {e}"))?;
    for (key, value) in headers {
        let name = HeaderName::from_bytes(key.as_bytes())
            .map_err(|e| format!("[BadRequest] ws header {key}: {e}"))?;
        let value = HeaderValue::from_str(value)
            .map_err(|e| format!("[BadRequest] ws header {key}: {e}"))?;
        request.headers_mut().insert(name, value);
    }
    Ok(request)
}

/// Accepts any server certificate for any hostname, `validateServerSsl = false`.
#[derive(Debug)]
struct AcceptAnyServerCert(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// `None` keeps tungstenite's default (webpki roots, full verification).
fn tls_connector(
    validate_server_ssl: bool,
) -> Result<Option<tokio_tungstenite::Connector>, String> {
    if validate_server_ssl {
        return Ok(None);
    }
    static INSECURE: LazyLock<Result<Arc<rustls::ClientConfig>, String>> = LazyLock::new(|| {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("[NetworkError] ws tls config: {e}"))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert(provider)))
            .with_no_client_auth();
        Ok(Arc::new(config))
    });
    INSECURE
        .clone()
        .map(|config| Some(tokio_tungstenite::Connector::Rustls(config)))
}

async fn connect_via_proxy(
    url: &str,
    headers: &[(String, String)],
    proxy: &str,
    connector: Option<tokio_tungstenite::Connector>,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    String,
> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let target = url::Url::parse(url).map_err(|e| format!("[NetworkError] ws url {url}: {e}"))?;
    let host = target
        .host_str()
        .ok_or_else(|| format!("[NetworkError] ws url {url} has no host"))?;
    let port = target.port_or_known_default().unwrap_or(443);
    let p = url::Url::parse(proxy).map_err(|e| format!("[NetworkError] ws proxy {proxy}: {e}"))?;
    let p_host = p
        .host_str()
        .ok_or_else(|| format!("[NetworkError] ws proxy {proxy} has no host"))?;
    let p_port = p.port_or_known_default().unwrap_or(8080);
    let mut stream = tokio::net::TcpStream::connect((p_host, p_port))
        .await
        .map_err(|e| format!("[NetworkError] ws proxy connect {proxy}: {e}"))?;
    let connect = format!(
        "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\nProxy-Connection: Keep-Alive\r\n\r\n"
    );
    stream
        .write_all(connect.as_bytes())
        .await
        .map_err(|e| format!("[NetworkError] ws proxy CONNECT {proxy}: {e}"))?;
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        let n = stream
            .read(&mut byte)
            .await
            .map_err(|e| format!("[NetworkError] ws proxy CONNECT {proxy}: {e}"))?;
        if n == 0 {
            return Err(format!(
                "[NetworkError] ws proxy {proxy} closed during CONNECT"
            ));
        }
        head.push(byte[0]);
        if head.len() > 8192 {
            return Err(format!(
                "[NetworkError] ws proxy {proxy} sent an oversized CONNECT reply"
            ));
        }
    }
    let status = String::from_utf8_lossy(&head);
    let first = status.lines().next().unwrap_or_default();
    if !first.contains(" 200") {
        return Err(format!(
            "[NetworkError] ws proxy {proxy} refused CONNECT: {first}"
        ));
    }
    let (ws, _resp) = tokio_tungstenite::client_async_tls_with_config(
        upgrade_request(url, headers)?,
        stream,
        None,
        connector,
    )
    .await
    .map_err(|e| format!("[NetworkError] ws connect {url} via {proxy}: {e}"))?;
    Ok(ws)
}

pub async fn ensure_client(
    url: &str,
    proxy: Option<String>,
    decompress_binary: bool,
) -> Result<Arc<ClientState>, String> {
    ensure_client_with_headers(url, &[], proxy, decompress_binary).await
}

pub async fn ensure_client_with_headers(
    url: &str,
    headers: &[(String, String)],
    proxy: Option<String>,
    decompress_binary: bool,
) -> Result<Arc<ClientState>, String> {
    ensure_client_with_options(url, headers, proxy, decompress_binary, true).await
}

pub async fn ensure_client_with_options(
    url: &str,
    headers: &[(String, String)],
    proxy: Option<String>,
    decompress_binary: bool,
    validate_server_ssl: bool,
) -> Result<Arc<ClientState>, String> {
    ensure_client_for_exchange(
        url,
        headers,
        proxy,
        decompress_binary,
        validate_server_ssl,
        None,
    )
    .await
}

pub(crate) async fn ensure_client_for_exchange(
    url: &str,
    headers: &[(String, String)],
    proxy: Option<String>,
    decompress_binary: bool,
    validate_server_ssl: bool,
    raw_scope: Option<&RawWsHook>,
) -> Result<Arc<ClientState>, String> {
    let state = ensure_slot_for_exchange(url, raw_scope);
    loop {
        let mut rx = state.waiter();
        match state.with_current(|c| {
            if c.closed {
                ConnectClaim::Closed
            } else if c.connected {
                ConnectClaim::Connected
            } else if c.connecting {
                ConnectClaim::Wait
            } else {
                c.connecting = true;
                ConnectClaim::Claimed
            }
        }) {
            Some(ConnectClaim::Connected) => return Ok(state),
            Some(ConnectClaim::Closed) | None => {
                return Err(state.take_failure().map(str::to_owned).unwrap_or_else(|| {
                    format!("[NetworkError] ws {url} client was closed or replaced")
                }));
            }
            Some(ConnectClaim::Claimed) => break,
            Some(ConnectClaim::Wait) => {
                if rx.changed().await.is_err() {
                    return Err(format!("[NetworkError] ws {url} client owner is gone"));
                }
            }
        }
    }
    let claim = ConnectGuard(&state);
    let closed_error = || {
        state
            .take_failure()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("[NetworkError] ws {url} client was closed or replaced"))
    };
    let mut shutdown = state.shutdown.clone();
    let ws = tokio::select! {
        biased;
        _ = shutdown.wait_for(|closed| *closed) => return Err(closed_error()),
        result = async {
            let connector = tls_connector(validate_server_ssl)?;
            if let Some(proxy) = proxy.as_deref().filter(|p| !p.is_empty()) {
                connect_via_proxy(url, headers, proxy, connector).await
            } else {
                let request = upgrade_request(url, headers)?;
                tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector)
                    .await
                    .map(|(ws, _)| ws)
                    .map_err(|e| format!("[NetworkError] ws connect {url}: {e}"))
            }
        } => result?,
    };
    let (mut write, mut read) = ws.split();
    let mut outgoing = state
        .with_current(|core| {
            if core.closed {
                return None;
            }
            let receiver = core.pending_rx.take()?;
            core.last_pong_ms = now_ms();
            core.connected = true;
            core.connecting = false;
            bump(core);
            Some(receiver)
        })
        .flatten()
        .ok_or_else(closed_error)?;
    drop(claim);

    let raw_frames = raw_scope
        .map(|scope| scope.frame_queue(state.clone(), outgoing.max_capacity(), decompress_binary));
    let writer = state.clone();
    tokio::spawn(async move {
        let mut shutdown = writer.shutdown.clone();
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|closed| *closed) => {}
            _ = async {
                while let Some(message) = outgoing.recv().await {
                    if *writer.shutdown.borrow() {
                        break;
                    }
                    if write.send(message).await.is_err() {
                        writer.fail(SEND_FAILED);
                        break;
                    }
                }
            } => {}
        }
        drop(outgoing);
        // A stalled peer may also prevent flushing the close frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), write.close()).await;
    });

    let reader = state.clone();
    tokio::spawn(async move {
        let mut shutdown = reader.shutdown.clone();
        loop {
            let frame = tokio::select! {
                biased;
                _ = shutdown.wait_for(|closed| *closed) => break,
                frame = read.next() => frame,
            };
            match frame {
                Some(Ok(message @ (Message::Text(_) | Message::Binary(_)))) => {
                    if let Some(raw_frames) = &raw_frames {
                        if let Err(error) = raw_frames.try_send(message) {
                            reader.fail(match error {
                                TrySendError::Full(_) => {
                                    "[NetworkError] websocket raw frame queue overflow"
                                }
                                TrySendError::Closed(_) => {
                                    "[NetworkError] websocket raw frame dispatch closed"
                                }
                            });
                            break;
                        }
                    } else if !dispatch_data(&reader, message, decompress_binary) {
                        break;
                    }
                }
                Some(Ok(Message::Pong(_))) => reader.on_pong(),
                // TCP EOF can follow valid frames without a WebSocket close handshake.
                Some(Ok(Message::Close(_)))
                | Some(Err(WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake)))
                | None => break,
                Some(Err(error)) => {
                    reader.fail(match error {
                        WsError::Capacity(_) => {
                            "[NetworkError] websocket receive capacity overflow"
                        }
                        _ => "[NetworkError] websocket receive failed",
                    });
                    break;
                }
                _ => {}
            }
        }
        // On peer close or EOF, let the raw dispatcher drain before closing the epoch.
        if raw_frames.is_none() {
            reader.with_current(ClientCore::close);
        }
    });

    let keepalive = state.clone();
    tokio::spawn(async move {
        let mut shutdown = keepalive.shutdown.clone();
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|closed| *closed) => break,
                _ = interval.tick() => {}
            }
            if !keepalive
                .with_current(|core| core.try_send(Message::Ping(Vec::new())).is_ok())
                .unwrap_or(false)
            {
                break;
            }
        }
    });

    Ok(state)
}
