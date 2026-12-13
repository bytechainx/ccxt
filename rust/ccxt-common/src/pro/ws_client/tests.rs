//! [INPUT]: 依赖 ws_client 注册表、传输层、句柄层与本地回环 WebSocket 服务
//! [OUTPUT]: 验证订阅、raw hook 隔离、队列溢出与连接代次失效
//! [POS]: ws_client 单元测试子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::raw_hook::client_key_of;
use super::*;
use crate::RawResponseKind;
use futures::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message as WsMessage;

// ral-51s: a typed `&str` / `Option<&str>` key writes the same entry the boxed `&Value` key wrote
#[test]
fn add_subscription_str_key_matches_the_boxed_key() {
    let mut boxed = ClientHandle::from_value(Value::Null);
    boxed.subscriptions = Value::Map(Default::default());
    let mut typed = ClientHandle::from_value(Value::Null);
    typed.subscriptions = Value::Map(Default::default());
    let key = String::from("unsubscribe:7");
    boxed.add_subscription(&Value::from(key.as_str()), Value::Bool(true));
    typed.add_subscription(key.as_str(), Value::Bool(true));
    assert_eq!(boxed.subscriptions, typed.subscriptions);
    assert!(typed.has_subscription(key.as_str()));
    boxed.add_subscription(&Value::Null, Value::Int(1));
    typed.add_subscription(None::<&str>, Value::Int(1));
    assert_eq!(boxed.subscriptions, typed.subscriptions);
}

async fn spawn_mock_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            if let Some(Ok(WsMessage::Text(sub))) = ws.next().await {
                assert!(sub.contains("subscribe"), "expected subscribe, got {sub}");
            }
            for px in ["100.5", "101.0", "101.5"] {
                let msg =
                    format!("{{\"channel\":\"ticker\",\"symbol\":\"BTC/USDT\",\"last\":\"{px}\"}}");
                ws.send(WsMessage::Text(msg)).await.unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let _ = ws.close(None).await;
        }
    });
    format!("ws://{addr}")
}

#[test]
fn value_reset_rejects_pending_futures() {
    let url = "ws://reset-with-error.test";
    mock_setup(url);
    let client = get_client(url).expect("mock client");
    client.note_futures(&["pending".to_string(), "delivered".to_string()]);
    client.resolve("delivered", Value::Str("payload".into()));

    let handle = client_value(url);
    let error = Value::Str("[InvalidNonce] gap detected".into());
    value_reset(&handle, error.clone());

    assert_eq!(
        client.take_settled(&["pending".to_string()]),
        Some(Err(error))
    );
    assert_eq!(
        client.take_settled(&["delivered".to_string()]),
        Some(Ok(Value::Str("payload".into())))
    );
    assert!(!client.has_pending_futures());

    client.note_futures(&["pending2".to_string()]);
    value_reset(&handle, Value::Null);
    assert_eq!(client.take_settled(&["pending2".to_string()]), None);
    assert!(!client.has_pending_futures());

    drop_client(url);
}

#[tokio::test]
async fn upgrade_request_carries_option_headers() {
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<Option<String>>();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut seen = None;
            let callback = |req: &Request, resp: Response| {
                seen = req
                    .headers()
                    .get("X-Gate-Size-Decimal")
                    .map(|v| v.to_str().unwrap().to_string());
                Ok(resp)
            };
            let ws = tokio_tungstenite::accept_hdr_async(stream, callback)
                .await
                .unwrap();
            let _ = tx.send(seen);
            drop(ws);
        }
    });
    let url = format!("ws://{addr}");
    let headers = vec![("X-Gate-Size-Decimal".to_string(), "1".to_string())];
    ensure_client_with_headers(&url, &headers, None, true)
        .await
        .expect("connect");
    assert_eq!(rx.await.unwrap().as_deref(), Some("1"));
    drop_client(&url);
}

#[tokio::test]
async fn transport_roundtrip() {
    let url = spawn_mock_server().await;
    let client = ensure_client(&url, None, true).await.expect("connect");

    assert!(client.subscribe_once("ticker:BTC/USDT", Value::Null));
    assert!(!client.subscribe_once("ticker:BTC/USDT", Value::Null));
    assert!(client.send_text("{\"op\":\"subscribe\",\"channel\":\"ticker\"}".to_string()));

    let mut lasts = Vec::new();
    while lasts.len() < 3 {
        let msg = client.next_message().await.expect("message before close");
        let last = crate::get_value(&msg, &Value::Str("last".into()));
        if let Value::Str(s) = &last {
            client.resolve("ticker", Value::Str(s.clone()));
        }
        if let Some(Ok(Value::Str(v))) = client.take_settled(&["ticker".to_string()]) {
            lasts.push(v);
        }
    }
    assert_eq!(lasts, vec!["100.5", "101.0", "101.5"]);

    let subs = client.subscriptions_value();
    assert!(crate::runtime::is_true(&crate::get_value(
        &subs,
        &Value::Str("ticker:BTC/USDT".into())
    )));

    drop_client(&url);
}

#[tokio::test]
async fn outgoing_overflow_closes_only_the_exhausted_epoch() {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            assert!(matches!(ws.next().await, Some(Ok(WsMessage::Close(_)))));
            let (stream, _) = listener.accept().await.unwrap();
            let mut fresh = tokio_tungstenite::accept_async(stream).await.unwrap();
            assert_eq!(
                fresh.next().await.unwrap().unwrap(),
                WsMessage::Text("fresh".into())
            );
        });

        let mut scope = None;
        RawWsHook::set_queue_limit(&mut scope, NonZeroUsize::new(2));
        let connect = || ensure_client_for_exchange(&url, &[], None, true, true, scope.as_ref());
        let old = connect().await.unwrap();
        let handle = ClientHandle::from_value(old.to_client_value());
        assert!(handle.future("depth").led);
        let mut waiting = Box::pin(ws_await_flight(handle.future("depth")));
        assert!(futures::poll!(&mut waiting).is_pending());

        // The writer cannot drain during these synchronous calls on a current-thread runtime.
        assert!(old.send_text("first".into()));
        assert!(old.send_text("second".into()));
        let error = "[NetworkError] websocket outgoing queue overflow";
        assert_eq!(old.try_send_text("overflow".into()), Err(error));
        assert_eq!(old.connection_failure(), Some(error));
        assert!(old.is_closed());
        assert_eq!(old.next_message().await, None);
        old.reset();
        let Err(observed) = connect().await else {
            panic!("missing terminal error")
        };
        assert_eq!(observed, error);
        let fresh = connect().await.unwrap();
        assert_ne!(fresh.connection_epoch(), old.connection_epoch());
        assert_eq!(old.try_send_text("stale".into()), Err(error));
        assert!(fresh.send_text("fresh".into()));
        let failure = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(waiting))
            .await
            .unwrap_err();
        assert_eq!(failure.downcast_ref::<String>(), Some(&observed));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn slow_raw_hook_overflow_signals_gap_before_the_hook_returns() {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (hook_entered, entered) = tokio::sync::oneshot::channel();
        let (release_hook, release) = tokio::sync::oneshot::channel();
        let first_callback = std::sync::Mutex::new(Some((hook_entered, release)));
        let mut scope = None;
        RawWsHook::set_queue_limit(&mut scope, NonZeroUsize::new(2));
        RawWsHook::set(
            &mut scope,
            Some(Arc::new(move |_, payload| {
                let (hook_entered, release) = first_callback
                    .lock()
                    .unwrap()
                    .take()
                    .expect("queued callbacks must be discarded after overflow");
                assert_eq!(payload.bytes(), b"0");
                hook_entered.send(()).unwrap();
                let _ = release.blocking_recv();
            })),
        );
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.send(WsMessage::Text("0".into())).await.unwrap();
            entered.await.unwrap();
            for number in 1..=4 {
                ws.send(WsMessage::Text(number.to_string())).await.unwrap();
            }
            assert!(matches!(ws.next().await, Some(Ok(WsMessage::Close(_)))));
        });
        let client = ensure_client_for_exchange(&url, &[], None, true, true, scope.as_ref())
            .await
            .unwrap();
        assert_eq!(client.next_message().await, None);
        let error = "[NetworkError] websocket raw frame queue overflow";
        assert_eq!(client.take_settled(&[]), Some(Err(Value::from(error))));
        assert_eq!(client.connection_failure(), Some(error));
        assert!(client.is_closed());
        server.await.unwrap();
        release_hook.send(()).unwrap();
    })
    .await
    .unwrap();
}

struct TestWsCore {
    exchange: crate::exchange::Exchange,
}
impl std::ops::Deref for TestWsCore {
    type Target = crate::exchange::Exchange;
    fn deref(&self) -> &Self::Target {
        &self.exchange
    }
}
impl std::ops::DerefMut for TestWsCore {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.exchange
    }
}
impl crate::exchange::DerivedExchange for TestWsCore {}
impl crate::exchange_generated::ExchangeBase for TestWsCore {
    fn call_dynamic<'a>(
        &'a mut self,
        method: &'a str,
        args: Vec<Value>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Value> + Send + 'a>> {
        Box::pin(async move {
            match method {
                "handle_message" => {
                    let client = args.first().cloned().unwrap_or(Value::Null);
                    let message = args.get(1).cloned().unwrap_or(Value::Null);
                    let last = crate::get_value(&message, &Value::Str("last".into()));
                    client.resolve(last, "ticker");
                    Value::Null
                }
                _ => self.call_dynamic_base(method, args).await,
            }
        })
    }
}

#[tokio::test]
async fn watch_drive_loop_end_to_end() {
    use crate::exchange::ExchangeRuntime;
    let url = spawn_mock_server().await;
    let mut core = TestWsCore {
        exchange: crate::exchange::Exchange::new(None),
    };
    let result = ExchangeRuntime::watch(
        &mut core,
        url.as_str(),
        "ticker",
        Value::Str("{\"op\":\"subscribe\",\"channel\":\"ticker\"}".into()),
        "ticker",
        Value::Null,
    )
    .await;
    assert_eq!(result, Value::Str("100.5".into()));
    drop_client(&url);
}

#[tokio::test]
async fn raw_hook_receives_original_messages_before_json_and_decompression() {
    use std::io::Write;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::protocol::frame::{
        coding::{Data, OpCode},
        Frame,
    };

    let text = " {\"i\":9007199254740993, \"p\":0.0000001234500} \n";
    let invalid = " {\"broken\":] } \n";
    let binary = b" {\"last\":\"102.0\"} \n";
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(binary).unwrap();
    let compressed = gzip.finish().unwrap();
    let sent = compressed.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (first, rest) = text.as_bytes().split_at(9);
        ws.send(WsMessage::Frame(Frame::message(
            first.to_vec(),
            OpCode::Data(Data::Text),
            false,
        )))
        .await
        .unwrap();
        ws.send(WsMessage::Ping(vec![0x15])).await.unwrap();
        ws.send(WsMessage::Frame(Frame::message(
            rest.to_vec(),
            OpCode::Data(Data::Continue),
            true,
        )))
        .await
        .unwrap();
        ws.send(WsMessage::Text(invalid.to_owned())).await.unwrap();
        ws.send(WsMessage::Binary(sent)).await.unwrap();
        ws.close(None).await.unwrap();
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let mut hook = None;
    RawWsHook::set(
        &mut hook,
        Some(Arc::new(move |kind, payload| {
            captured
                .lock()
                .unwrap()
                .push((kind, payload.bytes().to_vec()));
        })),
    );

    tokio::time::timeout(Duration::from_secs(5), async {
        let client = ensure_client_for_exchange(&url, &[], None, true, true, hook.as_ref())
            .await
            .unwrap();
        let message = client.next_message().await.unwrap();
        assert_eq!(
            crate::get_value(&message, &Value::from("i")),
            Value::Int(9007199254740993)
        );
        assert_eq!(client.next_message().await, Some(Value::from(invalid)));
        let message = client.next_message().await.unwrap();
        assert_eq!(
            crate::get_value(&message, &Value::from("last")),
            Value::from("102.0")
        );
        assert_eq!(client.next_message().await, None);
        server.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (RawResponseKind::WebSocketText, text.as_bytes().to_vec()),
            (RawResponseKind::WebSocketText, invalid.as_bytes().to_vec()),
            (RawResponseKind::WebSocketBinary, compressed),
        ]
    );
}

#[tokio::test]
async fn raw_hook_is_isolated_by_exchange_at_the_same_url_and_can_be_disabled() {
    use crate::exchange::ExchangeRuntime;
    use std::sync::Mutex;
    use std::time::Duration;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (resume, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut enabled = tokio_tungstenite::accept_async(stream).await.unwrap();
        assert_eq!(
            enabled.next().await.unwrap().unwrap(),
            WsMessage::Text("enabled".into())
        );
        enabled
            .send(WsMessage::Text("{\"last\":\"first\"}".into()))
            .await
            .unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut other = tokio_tungstenite::accept_async(stream).await.unwrap();
        assert_eq!(
            other.next().await.unwrap().unwrap(),
            WsMessage::Text("other".into())
        );
        other
            .send(WsMessage::Text("{\"last\":\"other\"}".into()))
            .await
            .unwrap();

        wait.await.unwrap();
        enabled
            .send(WsMessage::Text("{\"last\":\"after-disable\"}".into()))
            .await
            .unwrap();
        assert!(matches!(
            enabled.next().await,
            Some(Ok(WsMessage::Close(_)))
        ));
        other.close(None).await.unwrap();
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let mut enabled = TestWsCore {
        exchange: crate::exchange::Exchange::new(None),
    };
    let mut other = TestWsCore {
        exchange: crate::exchange::Exchange::new(None),
    };
    enabled.set_raw_response_hook(Some(Arc::new(move |_, payload| {
        captured.lock().unwrap().push(payload.bytes().to_vec());
    })));

    tokio::time::timeout(Duration::from_secs(5), async {
        let first = enabled
            .watch(
                url.as_str(),
                "ticker",
                Value::from("enabled"),
                "ticker",
                Value::Null,
            )
            .await;
        assert_eq!(first, Value::from("first"));
        let second = other
            .watch(
                url.as_str(),
                "ticker",
                Value::from("other"),
                "ticker",
                Value::Null,
            )
            .await;
        assert_eq!(second, Value::from("other"));
        enabled.set_raw_response_hook(None);
        resume.send(()).unwrap();
        let third = enabled
            .watch(url.as_str(), "ticker", Value::Null, "ticker", Value::Null)
            .await;
        assert_eq!(third, Value::from("after-disable"));
        drop(enabled);
        server.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        vec![b"{\"last\":\"first\"}".to_vec()]
    );
}

#[tokio::test]
async fn dropping_hooked_exchange_settles_pending_ws_flight_without_panic() {
    use crate::exchange::ExchangeRuntime;
    use std::time::Duration;

    let url = "ws://drop-settle-flight.test";
    let mut exchange = TestWsCore {
        exchange: crate::exchange::Exchange::new(None),
    };
    exchange.set_raw_response_hook(Some(Arc::new(|_, _| {})));

    let handle = exchange.client(url);
    let leader = handle.future("auth");
    assert!(leader.led);
    let follower = handle.future("auth");
    assert!(!follower.led);
    let client_key = client_key_of(&handle).expect("private client key");
    let client = get_client(&client_key).expect("private client state");

    let waiter = tokio::spawn(ws_await_flight(follower.clone()));
    let reader = tokio::spawn({
        let client = client.clone();
        async move { client.next_message().await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 销毁采集实例时必须先结算等待者，不能触发 "no ws client state" panic。
    drop(exchange);

    let flight_result = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("flight waiter must wake promptly on drop")
        .expect("flight waiter must not panic");
    assert_eq!(flight_result, Value::Null);

    let msg_result = tokio::time::timeout(Duration::from_secs(2), reader)
        .await
        .expect("next_message must wake promptly on drop")
        .expect("next_message must not panic");
    assert_eq!(msg_result, None);

    // 连接移除后再次等待同一 flight 也应返回一致的关闭结果 Null。
    assert_eq!(ws_await_flight(follower).await, Value::Null);
}

#[tokio::test]
async fn nested_watch_on_same_url_with_distinct_instances_drives_both() {
    use crate::exchange::ExchangeRuntime;
    use std::sync::Mutex;
    use std::time::Duration;

    struct NestedParentCore {
        exchange: crate::exchange::Exchange,
        child: Option<TestWsCore>,
        shared_url: String,
    }
    impl std::ops::Deref for NestedParentCore {
        type Target = crate::exchange::Exchange;
        fn deref(&self) -> &Self::Target {
            &self.exchange
        }
    }
    impl std::ops::DerefMut for NestedParentCore {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.exchange
        }
    }
    impl crate::exchange::DerivedExchange for NestedParentCore {}
    impl crate::exchange_generated::ExchangeBase for NestedParentCore {
        fn call_dynamic<'a>(
            &'a mut self,
            method: &'a str,
            args: Vec<Value>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Value> + Send + 'a>> {
            Box::pin(async move {
                match method {
                    "handle_message" => {
                        let client = args.first().cloned().unwrap_or(Value::Null);
                        let message = args.get(1).cloned().unwrap_or(Value::Null);
                        let outer_val = crate::get_value(&message, &Value::Str("last".into()));
                        let url = self.shared_url.clone();
                        let inner_val = self
                            .child
                            .as_mut()
                            .unwrap()
                            .watch(
                                url.as_str(),
                                "ticker",
                                Value::from("sub-b"),
                                "ticker",
                                Value::Null,
                            )
                            .await;
                        client.resolve(Value::Array(vec![outer_val, inner_val]), "outer");
                        Value::Null
                    }
                    _ => self.call_dynamic_base(method, args).await,
                }
            })
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream_a, _) = listener.accept().await.unwrap();
        let mut ws_a = tokio_tungstenite::accept_async(stream_a).await.unwrap();
        assert_eq!(
            ws_a.next().await.unwrap().unwrap(),
            WsMessage::Text("sub-a".into())
        );
        ws_a.send(WsMessage::Text("{\"last\":\"from-a\"}".into()))
            .await
            .unwrap();

        let (stream_b, _) = listener.accept().await.unwrap();
        let mut ws_b = tokio_tungstenite::accept_async(stream_b).await.unwrap();
        assert_eq!(
            ws_b.next().await.unwrap().unwrap(),
            WsMessage::Text("sub-b".into())
        );
        ws_b.send(WsMessage::Text("{\"last\":\"from-b\"}".into()))
            .await
            .unwrap();

        assert!(matches!(ws_b.next().await, Some(Ok(WsMessage::Close(_)))));
        assert!(matches!(ws_a.next().await, Some(Ok(WsMessage::Close(_)))));
    });

    let seen_a = Arc::new(Mutex::new(Vec::new()));
    let cap_a = Arc::clone(&seen_a);
    let seen_b = Arc::new(Mutex::new(Vec::new()));
    let cap_b = Arc::clone(&seen_b);

    let mut child = TestWsCore {
        exchange: crate::exchange::Exchange::new(None),
    };
    child.set_raw_response_hook(Some(Arc::new(move |_, payload| {
        cap_b.lock().unwrap().push(payload.bytes().to_vec());
    })));
    let mut parent = NestedParentCore {
        exchange: crate::exchange::Exchange::new(None),
        child: Some(child),
        shared_url: url.clone(),
    };
    parent.set_raw_response_hook(Some(Arc::new(move |_, payload| {
        cap_a.lock().unwrap().push(payload.bytes().to_vec());
    })));

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        parent.watch(
            url.as_str(),
            "outer",
            Value::from("sub-a"),
            "outer",
            Value::Null,
        ),
    )
    .await
    .expect("nested watch on distinct instances must not hang");

    assert_eq!(
        result,
        Value::Array(vec![Value::from("from-a"), Value::from("from-b")])
    );
    drop(parent);
    server.await.unwrap();
    assert_eq!(
        *seen_a.lock().unwrap(),
        vec![b"{\"last\":\"from-a\"}".to_vec()]
    );
    assert_eq!(
        *seen_b.lock().unwrap(),
        vec![b"{\"last\":\"from-b\"}".to_vec()]
    );
}

#[tokio::test]
async fn flight_elects_one_leader_and_registers_it() {
    let url = "flight-test-election";
    let c = ensure_slot(url);
    assert!(c.flight_begin("authenticate:future"), "first caller leads");
    assert!(
        !c.flight_begin("authenticate:future"),
        "second caller follows"
    );
    assert!(in_op_futures(&c, "authenticate:future"));
    drop_client(url);
}

#[tokio::test]
async fn flight_settle_wakes_waiters_and_reopens() {
    let url = "flight-test-settle";
    let c = ensure_slot(url);
    assert!(c.flight_begin("auth"));
    c.resolve("auth", Value::Str("listen-key".into()));
    assert_eq!(
        ws_await_flight(&flight_handle(url, "auth", false)).await,
        Value::Str("listen-key".into())
    );
    assert_eq!(
        ws_await_flight(&flight_handle(url, "auth", false)).await,
        Value::Str("listen-key".into())
    );
    assert!(!in_op_futures(&c, "auth"));
    assert!(c.flight_begin("auth"), "a settled flight re-elects");
    drop_client(url);
}

#[tokio::test]
async fn flight_follower_waits_for_the_leader() {
    let url = "flight-test-wait";
    let c = ensure_slot(url);
    assert!(c.flight_begin("auth"));
    let settler = {
        let c = c.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            c.resolve("auth", Value::Str("late".into()));
        })
    };
    let started = std::time::Instant::now();
    let got = ws_await_flight(&flight_handle(url, "auth", false)).await;
    assert_eq!(got, Value::Str("late".into()));
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(50),
        "waited for the leader"
    );
    settler.await.unwrap();
    drop_client(url);
}

#[tokio::test]
async fn a_leader_never_blocks_on_its_own_flight() {
    let url = "flight-test-leader";
    let c = ensure_slot(url);
    let led = c.flight_begin("authenticated");
    assert!(led);
    let started = std::time::Instant::now();
    assert_eq!(
        ws_await_flight(&flight_handle(url, "authenticated", led)).await,
        Value::Null
    );
    assert!(
        started.elapsed() < std::time::Duration::from_millis(200),
        "returned at once"
    );
    c.resolve("authenticated", Value::Bool(true));
    let led2 = c.flight_begin("authenticated");
    assert_eq!(
        ws_await_flight(&flight_handle(url, "authenticated", led2)).await,
        Value::Bool(true),
        "a re-lead with no new work reports the last value"
    );
    drop_client(url);
}

#[tokio::test]
async fn flight_handle_without_a_flight_returns_null() {
    let url = "flight-test-missing";
    ensure_slot(url);
    assert_eq!(
        ws_await_flight(&flight_handle(url, "nope", false)).await,
        Value::Null
    );
    drop_client(url);
}

fn in_op_futures(c: &Arc<ClientState>, hash: &str) -> bool {
    !matches!(
        crate::get_value(&c.futures_value(), &Value::Str(hash.to_string().into())),
        Value::Null
    )
}

#[tokio::test]
async fn parse_helpers() {
    assert!(matches!(parse_text("{\"a\":1}"), Value::Dict(_)));
    assert_eq!(parse_text("pong"), Value::Str("pong".into()));
    use std::io::Write;
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(b"{\"x\":true}").unwrap();
    let gz = e.finish().unwrap();
    assert!(matches!(parse_binary(&gz), Value::Dict(_)));
}

#[test]
fn raw_binary_frames_stay_bytes() {
    let frame: Vec<u8> = vec![
        0x10, 0x00, 0x28, 0x00, 0x01, 0x00, 0x02, 0x00, 0x41, 0x42, 0x43, 0x01,
    ];
    assert!(std::str::from_utf8(&frame).is_ok());
    assert_eq!(
        parse_raw_binary(&frame),
        crate::exchange_stubs::bytes_to_value(&frame)
    );
    assert!(matches!(parse_raw_binary(b"{\"x\":true}"), Value::Dict(_)));
}
