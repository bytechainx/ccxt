//! D-7 regressions at the Rust WebSocket transport boundary.

#![cfg(all(feature = "binance", feature = "binanceusdm", feature = "binancecoinm"))]

use ccxt_base::pro::ws_client::{
    client_value, drop_client, ensure_client, get_client, ClientHandle,
};
use ccxt_base::{get_value, ExchangeRuntime, RawResponseKind, Value};
use ccxt_pro::pro::binanceusdm::Binanceusdm;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn disconnected_generation_cannot_send_or_settle_reconnected_client() {
    timeout(TIMEOUT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut first = tokio_tungstenite::accept_async(socket).await.unwrap();
            assert_eq!(
                first.next().await.unwrap().unwrap().into_text().unwrap(),
                "start"
            );
            first.close(None).await.unwrap();

            let (socket, _) = listener.accept().await.unwrap();
            let mut second = tokio_tungstenite::accept_async(socket).await.unwrap();
            assert_eq!(
                second.next().await.unwrap().unwrap().into_text().unwrap(),
                "fresh"
            );
            second
                .send(Message::Text(r#"{"result":null,"id":2}"#.to_owned()))
                .await
                .unwrap();
        });
        let first = ensure_client(&url, None, true).await.unwrap();
        let stale = ClientHandle::from_value(client_value(&url));
        assert!(first.send_text("start".to_owned()));
        assert!(first.next_message().await.is_none());
        assert!(first.is_closed());
        assert!(!first.is_connected());
        assert!(!first.send_text("revoked".to_owned()));

        let second = ensure_client(&url, None, true).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(second.is_connected());
        let hashes = ["depth".to_owned()];
        second.note_futures(&hashes);
        first.resolve("depth", Value::from("old direct ACK"));
        first.reject("depth", Value::from("old direct error"));
        stale.resolve(Value::from("old dispatch ACK"), "depth");
        stale.reject(Value::from("old dispatch error"), "depth");
        stale.send(&[Value::from("stale dispatch")]);
        assert!(second.take_settled(&hashes).is_none());
        assert!(!first.send_text("stale".to_owned()));
        assert!(second.send_text("fresh".to_owned()));
        let ack = second.next_message().await.unwrap();
        assert_eq!(ack.to_json(), json!({"result":null,"id":2}));
        assert!(second.take_settled(&hashes).is_none());
        server.await.unwrap();
        drop_client(&url);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn partial_queue_overflow_preserves_raw_frames_and_leaves_rpi_socket_usable() {
    timeout(TIMEOUT, async {
        const PARTIAL_1: &str = r#" {"stream":"btcusdt@depth5@100ms", "data":{"e":"depthUpdate","u":1,"b":[["1.00","2.0"]]}} "#;
        const PARTIAL_2: &str = r#" {"stream":"btcusdt@depth5@100ms", "data":{"e":"depthUpdate","u":2,"b":[["1.00","3.0"]]}} "#;
        const RPI: &str = r#" {"stream":"btcusdt@rpiDepth@500ms", "data":{"e":"depthUpdate","u":900,"b":[["4.00","5.0"]]}} "#;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("ws://{}", listener.local_addr().unwrap());
        let partial_url = format!("{host}/partial");
        let rpi_url = format!("{host}/rpi");
        let (partial_ready, partial_subscribed) = oneshot::channel();
        let (rpi_ready, rpi_subscribed) = oneshot::channel();
        let partial_request = json!({"method":"SUBSCRIBE","params":["btcusdt@depth5@100ms"],"id":1});
        let rpi_request = json!({"method":"SUBSCRIBE","params":["btcusdt@rpiDepth@500ms"],"id":2});
        let expected_partial = partial_request.clone();
        let expected_rpi = rpi_request.clone();
        let (release_frames, release) = oneshot::channel();
        let (partial_closed, overflow_observed) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut partial = tokio_tungstenite::accept_async(socket).await.unwrap();
            let subscription = partial.next().await.unwrap().unwrap().into_text().unwrap();
            let subscription: serde_json::Value = serde_json::from_str(&subscription).unwrap();
            assert_eq!(subscription, expected_partial);
            partial_ready.send(()).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut rpi = tokio_tungstenite::accept_async(socket).await.unwrap();
            let subscription = rpi.next().await.unwrap().unwrap().into_text().unwrap();
            let subscription: serde_json::Value = serde_json::from_str(&subscription).unwrap();
            assert_eq!(subscription, expected_rpi);
            rpi_ready.send(()).unwrap();
            release.await.unwrap();
            // Keep the socket open. Only the configured overflow may close it.
            for frame in [PARTIAL_1, PARTIAL_2] {
                partial.send(Message::Text(frame.to_owned())).await.unwrap();
            }
            assert!(matches!(partial.next().await, Some(Ok(Message::Close(_)))));
            partial_closed.send(()).unwrap();
            assert_eq!(rpi.next().await.unwrap().unwrap().into_text().unwrap(), "ready");
            rpi.send(Message::Text(RPI.to_owned())).await.unwrap();
        });

        let mut exchange = Binanceusdm::new(None);
        exchange.set_ws_max_queued_messages(NonZeroUsize::new(1));
        let captured = Arc::new(Mutex::new(Vec::new()));
        let receipts = Arc::clone(&captured);
        exchange.set_raw_response_hook(Some(Arc::new(move |kind, payload| {
            receipts.lock().unwrap().push((kind, payload.bytes().to_vec()));
        })));
        let mut watch = Box::pin(exchange.ws_run(
            partial_url.clone(),
            vec!["partial-depth".to_owned()],
            Value::from(partial_request),
            vec!["partial-depth".to_owned()],
            Value::Null,
        ));
        tokio::select! {
            result = &mut watch => panic!("partial watch unexpectedly resolved: {result:?}"),
            subscribed = partial_subscribed => subscribed.unwrap(),
        }
        // Suspend the consumer, with the actual transport still receiving.
        drop(watch);
        let tagged = get_value(&exchange.clients, partial_url.as_str());
        let key = get_value(&tagged, "__ws_client_key");
        let partial = get_client(key.as_str().unwrap()).unwrap();
        let mut watch = Box::pin(exchange.ws_run(
            rpi_url.clone(),
            vec!["rpi-depth".to_owned()],
            Value::from(rpi_request),
            vec!["rpi-depth".to_owned()],
            Value::Null,
        ));
        tokio::select! {
            result = &mut watch => panic!("RPI watch unexpectedly resolved: {result:?}"),
            subscribed = rpi_subscribed => subscribed.unwrap(),
        }
        drop(watch);
        let tagged = get_value(&exchange.clients, rpi_url.as_str());
        let key = get_value(&tagged, "__ws_client_key");
        let rpi = get_client(key.as_str().unwrap()).unwrap();
        assert!(partial.is_connected());
        assert!(rpi.is_connected());
        release_frames.send(()).unwrap();
        overflow_observed.await.unwrap();
        assert!(partial.is_closed());
        assert!(rpi.is_connected());
        assert_eq!(
            partial.take_settled(&["partial-depth".to_owned()]),
            Some(Err(Value::from("[NetworkError] websocket incoming queue overflow")))
        );
        assert!(partial.next_message().await.is_none());
        assert!(!partial.send_text("overflowed".to_owned()));
        assert!(rpi.send_text("ready".to_owned()));
        let event = rpi.next_message().await.unwrap().to_json();
        assert_eq!(event, serde_json::from_str::<serde_json::Value>(RPI).unwrap());
        assert_eq!(*captured.lock().unwrap(), vec![
            (RawResponseKind::WebSocketText, PARTIAL_1.as_bytes().to_vec()),
            (RawResponseKind::WebSocketText, PARTIAL_2.as_bytes().to_vec()),
            (RawResponseKind::WebSocketText, RPI.as_bytes().to_vec()),
        ]);
        server.await.unwrap();
    })
    .await
    .unwrap();
}
