//! [INPUT]: 依赖 ccxt-pro 透传导出的原始 WebSocket 流与本地 TCP 回环服务
//! [OUTPUT]: 验证帧保真、控制帧、断连、连接隔离与分步发送
//! [POS]: ccxt-pro 透传层的原始 WebSocket 集成测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::future::{poll_fn, Future};
use std::time::Duration;

use ccxt_pro::ws_client::{RawWsFrame, RawWsStream};
use futures::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{
    protocol::{frame::coding::CloseCode, CloseFrame},
    Message,
};
use tokio_tungstenite::{accept_async, WebSocketStream};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn bind() -> TestResult<(TcpListener, String)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/", listener.local_addr()?);
    Ok((listener, url))
}

async fn connect_pair(
    listener: &TcpListener,
    url: &str,
) -> TestResult<(RawWsStream, WebSocketStream<TcpStream>)> {
    let client = async { Ok(RawWsStream::connect(url).await?) };
    let server = async {
        let (tcp, _) = listener.accept().await?;
        Ok(accept_async(tcp).await?)
    };
    tokio::try_join!(client, server)
}

async fn within_timeout(test: impl Future<Output = TestResult>) -> TestResult {
    timeout(Duration::from_secs(5), test).await?
}

#[tokio::test]
async fn preserves_text_and_binary_payloads() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut client, mut server) = connect_pair(&listener, &url).await?;
        let text =
            " \n{ \"price\": 1234567890.123456789012345678901234567890, \"qty\": 0.0000100 }\t\n";
        let binary = vec![0x00, 0xff, 0x20, 0xc3, 0x28, 0x0a];
        server.send(Message::Text(text.to_owned())).await?;
        server.send(Message::Binary(binary.clone())).await?;

        assert_eq!(
            client.next_frame().await?,
            RawWsFrame::Text(text.to_owned())
        );
        assert_eq!(client.next_frame().await?, RawWsFrame::Binary(binary));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn yields_ping_before_explicit_pong_and_passes_through_pong() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut client, mut server) = connect_pair(&listener, &url).await?;
        let payload = vec![0x00, 0xff, 0x61];
        server.send(Message::Ping(payload.clone())).await?;

        assert_eq!(
            client.next_frame().await?,
            RawWsFrame::Ping(payload.clone())
        );
        assert!(
            futures::poll!(server.next()).is_pending(),
            "the first client read should only yield the ping"
        );
        client.send_pong(payload.clone()).await?;
        client.send_text("after pong".to_owned()).await?;
        assert_eq!(
            server.next().await.transpose()?,
            Some(Message::Pong(payload))
        );
        assert_eq!(
            server.next().await.transpose()?,
            Some(Message::Text("after pong".to_owned())),
            "the explicit reply should result in exactly one pong"
        );

        let pong = vec![0x80, 0x00, 0x42];
        server.send(Message::Pong(pong.clone())).await?;
        assert_eq!(client.next_frame().await?, RawWsFrame::Pong(pong));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn poll_reports_peer_close_with_code_and_reason() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut client, mut server) = connect_pair(&listener, &url).await?;
        let reason = "server shutting down";
        server
            .send(Message::Close(Some(CloseFrame {
                code: CloseCode::Away,
                reason: reason.into(),
            })))
            .await?;

        assert_eq!(
            poll_fn(|cx| client.poll_next_frame(cx)).await?,
            RawWsFrame::Close {
                code: Some(1001),
                reason: reason.to_owned(),
            }
        );
        client.close().await?;
        assert_eq!(
            server.next().await.transpose()?,
            Some(Message::Close(Some(CloseFrame {
                code: CloseCode::Away,
                reason: reason.into(),
            })))
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn poll_reports_eof_when_peer_drops_the_connection() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut client, server) = connect_pair(&listener, &url).await?;
        drop(server);

        assert_eq!(
            poll_fn(|cx| client.poll_next_frame(cx)).await?,
            RawWsFrame::Eof
        );
        assert_eq!(client.next_frame().await?, RawWsFrame::Eof);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn streams_connected_to_the_same_url_are_isolated() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut first, mut first_peer) = connect_pair(&listener, &url).await?;
        let (mut second, mut second_peer) = connect_pair(&listener, &url).await?;

        first_peer.send(Message::Text("first".to_owned())).await?;
        second_peer.send(Message::Text("second".to_owned())).await?;
        assert_eq!(
            second.next_frame().await?,
            RawWsFrame::Text("second".to_owned())
        );
        assert_eq!(
            first.next_frame().await?,
            RawWsFrame::Text("first".to_owned())
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn sends_subscribe_through_the_split_sink_operations() -> TestResult {
    within_timeout(async {
        let (listener, url) = bind().await?;
        let (mut client, mut server) = connect_pair(&listener, &url).await?;
        let subscribe = r#"{"method":"SUBSCRIBE","params":["btcusdt@trade"],"id":1}"#;

        poll_fn(|cx| client.poll_ready_send(cx)).await?;
        client.start_send_text(subscribe.to_owned())?;
        poll_fn(|cx| client.poll_flush_send(cx)).await?;

        assert_eq!(
            server.next().await.transpose()?,
            Some(Message::Text(subscribe.to_owned()))
        );
        Ok(())
    })
    .await
}
