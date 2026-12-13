//! [INPUT]: 依赖 tokio-tungstenite、rustls 与 ws_client 连接状态注册表
//! [OUTPUT]: 提供 WebSocket 拨号、TLS/代理握手、读写与保活后台任务
//! [POS]: ws_client 的网络传输子模块，在解码/解压前触发 raw_hook::observe_raw
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::{Arc, LazyLock};

use futures::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

use super::{
    bump, ensure_slot_for_exchange, now_ms, observe_raw, parse_binary, parse_raw_binary,
    parse_text, ClientState, RawWsHook,
};
use crate::RawResponseKind;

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
    let ws = match tls_connector(validate_server_ssl) {
        Ok(connector) => match proxy.as_deref().filter(|p| !p.is_empty()) {
            Some(p) => connect_via_proxy(url, headers, p, connector).await,
            None => match upgrade_request(url, headers) {
                Ok(req) => {
                    tokio_tungstenite::connect_async_tls_with_config(req, None, false, connector)
                        .await
                        .map(|(ws, _resp)| ws)
                        .map_err(|e| format!("[NetworkError] ws connect {url}: {e}"))
                }
                Err(e) => Err(e),
            },
        },
        Err(e) => Err(e),
    }?;
    let (mut write, mut read) = ws.split();
    let mut rx = state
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
        .ok_or_else(|| format!("[NetworkError] ws {url} slot has no writer channel"))?;
    drop(claim);

    let (reader_stopped, mut stop_writer) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        loop {
            let outgoing = tokio::select! {
                biased;
                _ = &mut stop_writer => None,
                message = rx.recv() => message,
            };
            let Some(msg) = outgoing else { break };
            if write.send(msg).await.is_err() {
                break;
            }
        }
        let _ = write.close().await;
    });

    // 接收任务在 JSON 解码或 binary 解压之前交付重组后的消息体。
    let st = state.clone();
    let queue_limit = raw_scope.and_then(|scope| scope.queue_limit);
    let mut raw_hook = raw_scope.map(RawWsHook::subscribe);
    tokio::spawn(async move {
        loop {
            let received = match raw_hook.as_mut() {
                Some(hook) => tokio::select! {
                    biased;
                    update = hook.changed() => {
                        if update.is_err() { break; }
                        continue;
                    }
                    frame = read.next() => frame,
                },
                None => read.next().await,
            };
            let Some(frame) = received else { break };
            match frame {
                Ok(Message::Text(text)) => {
                    if !observe_raw(
                        raw_hook.as_ref(),
                        RawResponseKind::WebSocketText,
                        text.as_bytes(),
                    ) {
                        st.fail("[NetworkError] websocket raw response hook panicked");
                        break;
                    }
                    if !st.push_incoming(parse_text(&text), queue_limit) {
                        break;
                    }
                }
                Ok(Message::Binary(bytes)) => {
                    if !observe_raw(raw_hook.as_ref(), RawResponseKind::WebSocketBinary, &bytes) {
                        st.fail("[NetworkError] websocket raw response hook panicked");
                        break;
                    }
                    let parsed = if decompress_binary {
                        parse_binary(&bytes)
                    } else {
                        parse_raw_binary(&bytes)
                    };
                    if !st.push_incoming(parsed, queue_limit) {
                        break;
                    }
                }
                Ok(Message::Pong(_)) => {
                    st.with_current(|core| core.last_pong_ms = now_ms());
                }
                Ok(Message::Ping(_)) => {}
                Ok(Message::Close(_)) | Err(_) => break,
                _ => {}
            }
        }
        st.with_current(super::ClientCore::close);
        let _ = reader_stopped.send(());
    });

    let st2 = state.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(std::time::Duration::from_secs(30));
        iv.tick().await;
        loop {
            iv.tick().await;
            if !st2.send_ping() {
                break;
            }
        }
    });

    Ok(state)
}
