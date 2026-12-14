//! [INPUT]: 依赖 ccxt-pro 透传的公开 HTTP 传输接口和 Tokio 回环 TCP
//! [OUTPUT]: 验证原始响应、重定向、响应体上限、取消和代理配置
//! [POS]: 原始 REST 传输的离线集成测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::error::Error;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use ccxt_pro::exchange::{RawHttpClient, RawHttpClientConfig, RawHttpResponse};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const IO_TIMEOUT: Duration = Duration::from_secs(3);

fn direct_client() -> TestResult<RawHttpClient> {
    Ok(RawHttpClient::new(RawHttpClientConfig {
        timeout: IO_TIMEOUT,
        no_proxy: true,
        ..RawHttpClientConfig::default()
    })?)
}

async fn write_response(
    listener: &TcpListener,
    target: &str,
    response: &[u8],
) -> TestResult<TcpStream> {
    let (socket, _) = timeout(IO_TIMEOUT, listener.accept()).await??;
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    timeout(IO_TIMEOUT, socket.read_line(&mut line)).await??;
    assert_eq!(line, format!("GET {target} HTTP/1.1\r\n"));
    loop {
        line.clear();
        let len = timeout(IO_TIMEOUT, socket.read_line(&mut line)).await??;
        assert_ne!(len, 0, "request ended before the header terminator");
        if line == "\r\n" {
            break;
        }
    }
    let mut socket = socket.into_inner();
    timeout(IO_TIMEOUT, socket.write_all(response)).await??;
    Ok(socket)
}

async fn exchange(
    client: &RawHttpClient,
    listener: &TcpListener,
    target: &str,
    wire_response: &[u8],
) -> TestResult<(RawHttpResponse, TcpStream)> {
    let url = format!("http://{}{target}", listener.local_addr()?);
    let request = client.build_get(&url, &[("X-MBX-APIKEY", "fixture")])?;
    assert_eq!(request.method(), "GET");
    assert_eq!(request.url().as_str(), url);
    assert_eq!(request.as_str(), url);
    assert_eq!(
        request.headers().get("x-mbx-apikey").map(|v| v.as_bytes()),
        Some(b"fixture".as_slice())
    );
    tokio::try_join!(
        async { Ok(client.send(request).await?) },
        write_response(listener, target, wire_response),
    )
}

#[tokio::test]
async fn exposes_status_headers_and_exact_body_bytes() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = direct_client()?;
    // A valid gzip payload makes automatic content decoding observable.
    let body = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x4b\xca\xcc\x4b\xcc\x4b\x4e\xe5\x02\x00\xfb\xc2\x59\x16\x08\x00\x00\x00";
    let mut wire_response = format!(
        "HTTP/1.1 200 OK\r\nX-MBX-USED-WEIGHT-1M: 17\r\nX-MBX-USED-WEIGHT-1M: 18\r\n\
         Retry-After: 3\r\nDate: Thu, 01 Jan 1970 00:00:00 GMT\r\nContent-Encoding: gzip\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    )
    .into_bytes();
    wire_response.extend_from_slice(body);
    let (response, _socket) =
        exchange(&client, &listener, "/api/v3/time?probe=1", &wire_response).await?;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.first_header_str("X-MBX-USED-WEIGHT-1M"),
        Some("17")
    );
    assert_eq!(response.first_header_str("Retry-After"), Some("3"));
    assert_eq!(
        response.first_header_str("Date"),
        Some("Thu, 01 Jan 1970 00:00:00 GMT")
    );
    assert_eq!(response.first_header_str("Content-Encoding"), Some("gzip"));
    let weights: Vec<_> = response
        .headers_raw()
        .into_iter()
        .filter_map(|(name, bytes)| (name == "x-mbx-used-weight-1m").then_some(bytes))
        .collect();
    assert_eq!(weights, [b"17".to_vec(), b"18".to_vec()]);
    assert!(response
        .headers_raw()
        .contains(&(String::from("retry-after"), b"3".to_vec())));
    assert_eq!(
        response.read_body_limited(body.len()).await?,
        body.as_slice()
    );
    Ok(())
}

#[tokio::test]
async fn returns_redirect_without_contacting_target() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let target_listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = direct_client()?;
    let location = format!("http://{}/second", target_listener.local_addr()?);
    let wire_response = format!(
        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let (response, _socket) =
        exchange(&client, &listener, "/first", wire_response.as_bytes()).await?;
    assert_eq!(response.status(), 302);
    assert_eq!(
        response.first_header_str("Location"),
        Some(location.as_str())
    );
    assert!(timeout(Duration::from_millis(50), target_listener.accept())
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn rejects_over_limit_body_before_eof() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = direct_client()?;
    // Leave the chunked body unfinished to prove rejection does not wait for EOF.
    let (response, _socket) = exchange(
        &client,
        &listener,
        "/oversized",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n12345\r\n",
    )
    .await?;
    let result = timeout(Duration::from_secs(1), response.read_body_limited(4)).await?;
    assert!(matches!(result, Err(error) if error.is("BadResponse")));
    Ok(())
}

#[tokio::test]
async fn delivers_headers_before_stalled_body_and_allows_cancellation() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = direct_client()?;
    let (mut response, mut socket) = timeout(
        Duration::from_secs(1),
        exchange(
            &client,
            &listener,
            "/stalled",
            b"HTTP/1.1 200 OK\r\nX-MBX-USED-WEIGHT-1M: 9\r\nContent-Length: 2\r\n\r\n",
        ),
    )
    .await??;
    assert_eq!(response.status(), 200);
    assert_eq!(response.first_header_str("X-MBX-USED-WEIGHT-1M"), Some("9"));
    assert!(timeout(Duration::from_millis(50), response.next_chunk())
        .await
        .is_err());

    // Dropping the pending read releases the borrow and leaves the body readable.
    timeout(IO_TIMEOUT, socket.write_all(b"ok")).await??;
    assert_eq!(response.read_body_limited(2).await?, b"ok");
    Ok(())
}

#[test]
fn rejects_invalid_explicit_proxy_during_construction() {
    for proxy in [
        "http://[::1",
        "127.0.0.1:8888",
        "ftp://127.0.0.1:8888",
        "socks5://local%20host:1080",
    ] {
        let result = RawHttpClient::new(RawHttpClientConfig {
            no_proxy: true,
            proxy: Some(proxy.to_owned()),
            ..RawHttpClientConfig::default()
        });
        assert!(matches!(result, Err(error) if error.is("InvalidProxySettings")));
    }
}

#[tokio::test]
async fn connects_directly_with_a_bound_loopback_address() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = RawHttpClient::new(RawHttpClientConfig {
        no_proxy: true,
        local_address: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        ..RawHttpClientConfig::default()
    })?;
    let (response, socket) = exchange(
        &client,
        &listener,
        "/direct",
        b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
    )
    .await?;
    assert_eq!(response.status(), 204);
    assert_eq!(socket.peer_addr()?.ip(), Ipv4Addr::LOCALHOST);
    assert!(response.read_body_limited(0).await?.is_empty());
    Ok(())
}
