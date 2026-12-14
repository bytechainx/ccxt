//! [INPUT]: 依赖实例发送 Hook、订阅回滚守卫、flight 注册表与本地回环 WebSocket 服务
//! [OUTPUT]: 验证发送准入、拒发回滚、并发故障保留、代次重连与 follower 重试
//! [POS]: ws_client 的发送准入和恢复逻辑单元测试子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::raw_hook::client_key_of;
use super::tests::TestWsCore;
use super::transport::dispatch_data;
use super::*;
use crate::{ExchangeError, ExchangeRuntime};
use futures::{FutureExt, SinkExt, StreamExt};
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::{accept_async, tungstenite::Message as WsMessage, WebSocketStream};

fn deny_ws_send(_: &str, _: &str) -> crate::Result<()> {
    Err(ExchangeError::new(
        "PermissionDenied",
        "subscription lacks a permit",
    ))
}

type LoopbackWs = WebSocketStream<TcpStream>;

async fn accept_peer(listener: &TcpListener) -> LoopbackWs {
    let (stream, _) = listener.accept().await.unwrap();
    accept_async(stream).await.unwrap()
}

async fn send_gate_peer() -> (String, tokio::task::JoinHandle<LoopbackWs>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move { accept_peer(&listener).await });
    (url, peer)
}

async fn assert_ws_error(watch: impl std::future::Future<Output = Value>, reason: &str) {
    let error = AssertUnwindSafe(watch).catch_unwind().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<String>().map(String::as_str),
        Some(reason)
    );
}

async fn answer_watch(peer: &mut LoopbackWs, outgoing: &str) {
    assert_eq!(
        peer.next().await.unwrap().unwrap(),
        WsMessage::Text(outgoing.into())
    );
    peer.send(WsMessage::Text(r#"{"last":"sent"}"#.into()))
        .await
        .unwrap();
}

#[tokio::test]
async fn denied_subscription_sends_zero_frames_and_can_retry() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (url, peer) = send_gate_peer().await;
        let mut exchange = TestWsCore {
            exchange: crate::Exchange::new(None),
        };
        exchange.set_ws_send_hook(Some(Arc::new(deny_ws_send)));
        let handle = exchange.client(url.as_str());
        let flight = handle.future("ticker");
        let watch = exchange.watch(
            url.as_str(),
            "ticker",
            Value::from("denied"),
            "ticker",
            Value::Null,
        );
        let error = AssertUnwindSafe(watch).catch_unwind().await.unwrap_err();
        let reason = "[PermissionDenied] subscription lacks a permit";
        assert_eq!(
            error.downcast_ref::<String>().map(String::as_str),
            Some(reason)
        );
        let client = get_client(flight.url.as_deref().unwrap()).unwrap();
        assert!(!client.has_pending_futures());
        assert!(!client.flight_is_open("ticker"));
        assert_eq!(client.flight_peek("ticker"), Some(Err(Value::from(reason))));
        assert!(!client.is_subscribed("ticker"));
        let mut peer = peer.await.unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(30), peer.next())
            .await
            .is_err());

        let expected_url = url.clone();
        exchange.set_ws_send_hook(Some(Arc::new(move |hook_url, text| {
            assert_eq!(hook_url, expected_url);
            assert_eq!(text, "allowed");
            Ok(())
        })));
        let (result, ()) = tokio::join!(
            exchange.watch(
                url.as_str(),
                "ticker",
                Value::from("allowed"),
                "ticker",
                Value::Null
            ),
            async {
                assert_eq!(
                    peer.next().await.unwrap().unwrap(),
                    WsMessage::Text("allowed".into())
                );
                peer.send(WsMessage::Text(r#"{"last":"sent"}"#.into()))
                    .await
                    .unwrap();
            }
        );
        assert_eq!(result, Value::from("sent"));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revoked_send_permit_leaves_the_connection_receiving() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (url, peer) = send_gate_peer().await;
        let mut scope = None;
        RawWsHook::set_send_hook(&mut scope, Some(Arc::new(|_, _| Ok(()))));
        let client = ensure_client_for_exchange(&url, &[], None, true, true, scope.as_ref())
            .await
            .unwrap();
        let mut peer = peer.await.unwrap();
        client.try_send_text_checked("before".into()).unwrap();
        assert_eq!(
            peer.next().await.unwrap().unwrap(),
            WsMessage::Text("before".into())
        );

        RawWsHook::set_send_hook(&mut scope, Some(Arc::new(deny_ws_send)));
        assert_eq!(
            client
                .try_send_text_checked("after".into())
                .unwrap_err()
                .to_string(),
            "[PermissionDenied] subscription lacks a permit"
        );
        assert!(tokio::time::timeout(Duration::from_millis(30), peer.next())
            .await
            .is_err());
        peer.send(WsMessage::Text("still receiving".into()))
            .await
            .unwrap();
        assert_eq!(
            client.next_message().await,
            Some(Value::from("still receiving"))
        );
        assert!(client.is_connected());
        assert_eq!(client.connection_failure(), None);
    })
    .await
    .unwrap();
}

#[test]
fn send_hooks_isolate_instances_and_cover_handle_and_mock_sends() {
    let url = "ws://send-hook-isolation.test";
    let mut denied = TestWsCore {
        exchange: crate::Exchange::new(None),
    };
    let mut allowed = TestWsCore {
        exchange: crate::Exchange::new(None),
    };
    denied.set_ws_send_hook(Some(Arc::new(deny_ws_send)));
    allowed.set_ws_send_hook(Some(Arc::new(|_, _| Ok(()))));
    let denied_handle = ClientHandle::from_value(denied.client(url));
    let allowed_handle = ClientHandle::from_value(allowed.client(url));
    let denied_client = get_client(&client_key_of(&denied_handle.as_value()).unwrap()).unwrap();
    let allowed_client = get_client(&client_key_of(&allowed_handle.as_value()).unwrap()).unwrap();
    assert_ne!(denied_client.registry_key(), allowed_client.registry_key());
    denied_client.mock_enable();
    allowed_client.mock_enable();
    assert_eq!(
        denied_client.try_send_text("blocked".into()),
        Err("[PermissionDenied] websocket send rejected by hook")
    );
    assert!(!denied_client.send_text("blocked".into()));
    denied_handle.send(&[Value::from("blocked")]);
    allowed_handle.send(&[Value::from("allowed")]);
    assert_eq!(denied_client.mock_sent_value(), Value::Array(vec![]));
    assert_eq!(
        allowed_client.mock_sent_value(),
        Value::Array(vec![Value::from("allowed")])
    );
}

#[tokio::test]
async fn panicking_send_hook_rolls_back_and_allows_retry_on_same_connection() {
    timeout(Duration::from_secs(5), async {
        const REASON: &str = "[PermissionDenied] websocket send hook panicked";
        const DENIED: &str = r#"{"method":"SUBSCRIBE","params":["ticker"],"id":1}"#;
        const RETRY: &str = r#"{"method":"SUBSCRIBE","params":["ticker"],"id":2}"#;
        let (url, peer) = send_gate_peer().await;
        let mut exchange = TestWsCore {
            exchange: crate::Exchange::new(None),
        };
        exchange.set_ws_send_hook(Some(Arc::new(|_, _| panic!("hook panic"))));

        let handle = exchange.client(url.as_str());
        let flight = handle.future("ticker");
        assert!(flight.led);
        let client = get_client(flight.url.as_deref().unwrap()).unwrap();
        // Check queue admission before the writer can consume any outgoing messages.
        assert_eq!(
            client
                .try_send_text_checked(DENIED.into())
                .unwrap_err()
                .to_string(),
            REASON
        );
        client
            .with_current(|core| {
                assert_eq!(core.outgoing.capacity(), core.outgoing.max_capacity());
            })
            .unwrap();

        let mock = exchange.client("ws://panic-send-hook-mock.test");
        let mock_client = get_client(&client_key_of(&mock).unwrap()).unwrap();
        mock_client.mock_enable();
        assert_eq!(
            mock_client
                .try_send_text_checked(DENIED.into())
                .unwrap_err()
                .to_string(),
            REASON
        );
        assert_eq!(mock_client.mock_sent_value(), Value::Array(vec![]));

        assert_ws_error(
            exchange.watch(url.as_str(), "ticker", DENIED, "ticker", Value::Null),
            REASON,
        )
        .await;
        assert!(!client.is_subscribed("ticker"));
        assert!(!client.has_pending_futures());
        assert!(!client.flight_is_open("ticker"));
        assert_eq!(client.flight_peek("ticker"), Some(Err(Value::from(REASON))));
        assert!(client.is_connected());
        assert_eq!(client.connection_failure(), None);

        let mut peer = peer.await.unwrap();
        exchange.set_ws_send_hook(Some(Arc::new(|_, _| Ok(()))));
        // The first frame on the original socket must carry the retry's ID.
        let (result, ()) = tokio::join!(
            exchange.watch(url.as_str(), "ticker", RETRY, "ticker", Value::Null),
            answer_watch(&mut peer, RETRY),
        );
        assert_eq!(result, Value::from("sent"));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn watch_send_overflow_is_reported_once_before_reconnecting() {
    timeout(Duration::from_secs(5), async {
        const OVERFLOW: &str = "[NetworkError] websocket outgoing queue overflow";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let mut exchange = TestWsCore {
            exchange: crate::Exchange::new(None),
        };
        exchange.set_ws_max_queued_messages(NonZeroUsize::new(1));
        let (initial, _peer) = tokio::join!(
            exchange.watch(url.as_str(), "ticker", "initial", "initial", Value::Null),
            async {
                let mut peer = accept_peer(&listener).await;
                answer_watch(&mut peer, "initial").await;
                peer
            },
        );
        assert_eq!(initial, Value::from("sent"));

        let handle = exchange.client(url.as_str());
        assert!(handle.future("ticker").led);
        let follower = handle.future("ticker");
        assert!(!follower.led);
        let key = follower.url.clone().unwrap();
        let old = get_client(&key).unwrap();
        let mut waiting =
            std::pin::pin!(AssertUnwindSafe(ws_await_flight(follower)).catch_unwind());
        assert!(futures::poll!(&mut waiting).is_pending());

        // The watch reaches its send before the single-threaded writer can drain.
        assert!(old.send_text("fill queue".into()));
        assert_ws_error(
            exchange.watch(url.as_str(), "ticker", "subscribe", "retry", Value::Null),
            OVERFLOW,
        )
        .await;
        assert!(old.is_closed());
        assert_eq!(old.connection_failure(), Some(OVERFLOW));

        let (result, _fresh_peer) = tokio::join!(
            exchange.watch(url.as_str(), "ticker", "subscribe", "retry", Value::Null),
            async {
                let mut peer = accept_peer(&listener).await;
                answer_watch(&mut peer, "subscribe").await;
                peer
            },
        );
        assert_eq!(result, Value::from("sent"));
        assert_ne!(
            get_client(&key).unwrap().connection_epoch(),
            old.connection_epoch()
        );
        let failure = waiting.await.unwrap_err();
        assert_eq!(
            failure.downcast_ref::<String>().map(String::as_str),
            Some(OVERFLOW)
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn denied_subscription_preserves_concurrent_receive_failure() {
    timeout(Duration::from_secs(5), async {
        const DENIED: &str = "[PermissionDenied] subscription lacks a permit";
        const OVERFLOW: &str = "[NetworkError] websocket incoming queue overflow";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let mut exchange = TestWsCore {
            exchange: crate::Exchange::new(None),
        };
        exchange.set_ws_max_queued_messages(NonZeroUsize::new(1));
        let key = client_key_of(&exchange.client(url.as_str())).unwrap();
        let old = get_client(&key).unwrap();
        let reader = old.clone();
        exchange.set_ws_send_hook(Some(Arc::new(move |hook_url, text| {
            // Exercise the reader's overflow path before the hook returns.
            assert!(dispatch_data(
                &reader,
                WsMessage::Text("first".into()),
                true,
            ));
            assert!(!dispatch_data(
                &reader,
                WsMessage::Text("overflow".into()),
                true,
            ));
            deny_ws_send(hook_url, text)
        })));
        let ((), _old_peer) = tokio::join!(
            assert_ws_error(
                exchange.watch(url.as_str(), "ticker", "denied", "ticker", Value::Null),
                DENIED,
            ),
            accept_peer(&listener),
        );
        assert_eq!(old.connection_failure(), Some(OVERFLOW));

        exchange.set_ws_send_hook(None);
        let fresh_peer = tokio::spawn(async move {
            let mut peer = accept_peer(&listener).await;
            answer_watch(&mut peer, "retry").await;
            peer
        });
        assert_ws_error(
            exchange.watch(url.as_str(), "ticker", "retry", "ticker", Value::Null),
            OVERFLOW,
        )
        .await;
        assert!(get_client_for_epoch(&key, old.connection_epoch()).is_some());

        let result = exchange
            .watch(url.as_str(), "ticker", "retry", "ticker", Value::Null)
            .await;
        assert_eq!(result, Value::from("sent"));
        assert_ne!(
            get_client(&key).unwrap().connection_epoch(),
            old.connection_epoch()
        );
        fresh_peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reopening_denied_flight_waits_for_retry_outcome() {
    let url = "ws://retry-denied-flight.test";
    let mut exchange = TestWsCore {
        exchange: crate::Exchange::new(None),
    };
    exchange.set_ws_send_hook(Some(Arc::new(deny_ws_send)));
    let handle = ClientHandle::from_value(exchange.client(url));
    get_client(&client_key_of(&handle.as_value()).unwrap())
        .unwrap()
        .mock_enable();
    assert!(handle.future("ticker").led);
    let denied_follower = handle.future("ticker");
    let reason = "[PermissionDenied] subscription lacks a permit";
    assert_ws_error(
        exchange.watch(url, "ticker", "subscribe", "ticker", Value::Null),
        reason,
    )
    .await;
    assert_ws_error(ws_await_flight(denied_follower), reason).await;

    let retry = handle.future("ticker");
    assert!(retry.led);
    let follower = handle.future("ticker");
    assert!(!follower.led);
    let mut waiting = std::pin::pin!(ws_await_flight(follower));
    assert!(futures::poll!(&mut waiting).is_pending());
    retry.resolve("accepted", "ticker");
    assert_eq!(waiting.await, Value::from("accepted"));
}
