//! 通过本机 WebSocket 和 HTTP 服务验证 Binance 外部订单簿快照。

#![cfg(feature = "binance")]

use ccxt_pro::pro::binance::Binance;
use ccxt_pro::{get_value, ExchangeBase, Value};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value as Json};
use std::future::Future;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const SYMBOL: &str = "BTC/USDT";
const OTHER_SYMBOL: &str = "ETH/USDT";
const SNAPSHOT_TIMESTAMP: i64 = 1793183925000;
const REST_SNAPSHOT: &str = r#"{"lastUpdateId":200,"bids":[["99","9"]],"asks":[["102","8"]]}"#;

type DepthUpdate = (i64, i64, Result<(), &'static str>);

fn spot_exchange(ws_url: &str, http_url: &str) -> Binance {
    let mut exchange = Binance::new(None);
    exchange.urls = Value::from(json!({"api": {
        "ws": {"spot": ws_url},
        "public": http_url,
    }}));
    exchange.set_markets(
        Value::from(json!([
            {
                "id": "BTCUSDT", "lowercaseId": "btcusdt", "symbol": SYMBOL,
                "base": "BTC", "quote": "USDT", "type": "spot", "spot": true, "active": true,
            },
            {
                "id": "ETHUSDT", "lowercaseId": "ethusdt", "symbol": OTHER_SYMBOL,
                "base": "ETH", "quote": "USDT", "type": "spot", "spot": true, "active": true,
            },
        ])),
        &[],
    );
    exchange
}

async fn check_snapshot(
    snapshot: Option<Json>,
    expects_rest: bool,
    expected_nonce: i64,
    expected_bid_amount: f64,
    updates: &[DepthUpdate],
) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}/stream", ws_listener.local_addr().unwrap());
    let mut exchange = spot_exchange(
        &ws_url,
        &format!("http://{}/api/v3", http_listener.local_addr().unwrap()),
    );

    let (stop_http, mut stopped) = oneshot::channel();
    let http_server = tokio::spawn(async move {
        let mut requests = Vec::new();
        loop {
            // 停止时仍优先接收已经排队的请求，避免漏计。
            let (socket, _) = tokio::select! {
                biased;
                accepted = http_listener.accept() => accepted.unwrap(),
                _ = &mut stopped => return requests,
            };
            let mut stream = BufReader::new(socket);
            let mut lines = (&mut stream).lines();
            requests.push(lines.next_line().await.unwrap().unwrap());
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{REST_SNAPSHOT}",
                REST_SNAPSHOT.len(),
            );
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });

    let (captured, frame) = oneshot::channel();
    let (send_diff, mut diffs) = mpsc::channel(1);
    let ws_server = tokio::spawn(async move {
        let (socket, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        let subscription = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let request: Json = serde_json::from_str(&subscription).unwrap();
        let ack = json!({"result": null, "id": request["id"]});
        captured.send(request).unwrap();
        ws.send(Message::Text(ack.to_string())).await.unwrap();

        // 等每次 watch 调用请求下一帧，避免后续增量抢在前一次断言之前。
        while let Some((first, last)) = diffs.recv().await {
            let diff = json!({
                "e": "depthUpdate", "E": 1793183925372_i64, "s": "BTCUSDT",
                "U": first, "u": last, "b": [["100", "3"]], "a": [["101", "4"]],
            });
            ws.send(Message::Text(diff.to_string())).await.unwrap();
        }
    });

    let expected_timestamp = snapshot
        .as_ref()
        .and_then(|snapshot| snapshot["timestamp"].as_i64());
    let params = Value::from(match snapshot {
        Some(snapshot) => json!({"snapshot": snapshot}),
        None => json!({}),
    });
    let (request, initial) =
        tokio::join!(frame, exchange.watch_order_book(SYMBOL, Some(5), params));
    let request = request.unwrap();
    assert!(request["id"].is_u64());
    assert_eq!(
        request,
        json!({"method": "SUBSCRIBE", "params": ["btcusdt@depth@100ms"], "id": request["id"]}),
        "WS 订阅帧泄露了订阅元数据",
    );

    let initial = initial.unwrap();
    assert_eq!(initial.symbol.as_deref(), Some(SYMBOL));
    assert_eq!(initial.timestamp, expected_timestamp);
    assert_eq!(initial.nonce, Some(expected_nonce));
    assert_eq!(initial.bids, [[99.0, expected_bid_amount]]);
    assert_eq!(initial.asks, [[102.0, 8.0]]);
    assert!(initial.raw.to_json().get("snapshotNonce").is_none());

    let client = exchange.client(format!("{ws_url}/0").as_str());
    let subscription = get_value(
        &get_value(&client, "subscriptions"),
        format!("orderbook::{SYMBOL}").as_str(),
    );
    let fields = subscription.as_map().expect("订单簿订阅已被移除");
    assert_eq!(
        fields.get("id"),
        Some(&Value::from(request["id"].to_string()))
    );
    assert!(
        !fields.contains_key("snapshot"),
        "订阅仍持有已消费的外部快照"
    );
    assert_eq!(
        fields.get("snapshotNonce"),
        (!expects_rest)
            .then_some(Value::Int(expected_nonce))
            .as_ref()
    );

    for &(first, last, expected) in updates {
        send_diff.send((first, last)).await.unwrap();
        let updated = exchange
            .watch_order_book(SYMBOL, Some(5), Value::Null)
            .await;
        match expected {
            Ok(()) => {
                let updated = updated.unwrap();
                assert_eq!(updated.nonce, Some(last));
                assert_eq!(updated.bids, [[100.0, 3.0], [99.0, expected_bid_amount]]);
                assert_eq!(updated.asks, [[101.0, 4.0], [102.0, 8.0]]);
            }
            Err(kind) => assert_eq!(updated.unwrap_err().kind, kind),
        }
    }
    drop(send_diff);
    ws_server.await.unwrap();
    stop_http.send(()).unwrap();
    let requests = http_server.await.unwrap();
    if expects_rest {
        assert_eq!(
            requests,
            ["GET /api/v3/depth?symbol=BTCUSDT&limit=5 HTTP/1.1"]
        );
    } else {
        assert!(requests.is_empty(), "外部快照触发了 REST 请求 {requests:?}");
    }
}

fn run_snapshot_test(test: impl Future<Output = ()> + Send + 'static) {
    // Binance 的生成分派在 debug 构建中需要比测试线程默认值更大的栈。
    let thread = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                timeout(Duration::from_secs(5), test)
                    .await
                    .expect("本机订单簿回放超时");
            });
        })
        .unwrap();
    if let Err(payload) = thread.join() {
        std::panic::resume_unwind(payload);
    }
}

#[test]
fn external_snapshot_stays_off_wire_and_bootstraps_without_rest() {
    run_snapshot_test(check_snapshot(
        Some(json!({"symbol": SYMBOL, "nonce": 100, "bids": [[99, 1]], "asks": [[102, 8]]})),
        false,
        100,
        1.0,
        &[(101, 102, Ok(()))],
    ));
}

#[test]
fn missing_external_snapshot_fetches_rest_snapshot() {
    run_snapshot_test(check_snapshot(None, true, 200, 9.0, &[(201, 202, Ok(()))]));
}

#[test]
fn non_dictionary_snapshot_stays_off_wire_and_fetches_rest_snapshot() {
    run_snapshot_test(check_snapshot(
        Some(json!([])),
        true,
        200,
        9.0,
        &[(201, 202, Ok(()))],
    ));
}

#[test]
fn external_snapshot_with_timestamp_accepts_only_first_overlapping_update() {
    run_snapshot_test(check_snapshot(
        Some(
            json!({"symbol": SYMBOL, "nonce": 100, "timestamp": SNAPSHOT_TIMESTAMP,
            "bids": [[99, 1]], "asks": [[102, 8]]}),
        ),
        false,
        100,
        1.0,
        &[
            (98, 105, Ok(())),
            (106, 108, Ok(())),
            (107, 110, Err("ChecksumError")),
        ],
    ));
}

#[test]
fn external_snapshot_with_timestamp_rejects_first_update_with_gap() {
    run_snapshot_test(check_snapshot(
        Some(
            json!({"symbol": SYMBOL, "nonce": 100, "timestamp": SNAPSHOT_TIMESTAMP,
            "bids": [[99, 1]], "asks": [[102, 8]]}),
        ),
        false,
        100,
        1.0,
        &[(102, 105, Err("ChecksumError"))],
    ));
}

#[test]
fn external_snapshot_without_symbol_uses_watched_market() {
    run_snapshot_test(check_snapshot(
        Some(json!({"nonce": 100, "bids": [[99, 1]], "asks": [[102, 8]]})),
        false,
        100,
        1.0,
        &[(101, 102, Ok(()))],
    ));
}

#[test]
fn external_snapshot_with_null_symbol_uses_watched_market() {
    run_snapshot_test(check_snapshot(
        Some(json!({"symbol": null, "nonce": 100, "bids": [[99, 1]], "asks": [[102, 8]]})),
        false,
        100,
        1.0,
        &[(101, 102, Ok(()))],
    ));
}

async fn check_invalid_snapshots(symbols: &[&str], snapshots: &[Json], expected_error: &str) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut exchange = spot_exchange(
        &format!("ws://{}/stream", ws_listener.local_addr().unwrap()),
        &format!("http://{}/api/v3", http_listener.local_addr().unwrap()),
    );
    for snapshot in snapshots {
        let result = timeout(
            Duration::from_millis(250),
            exchange.watch_order_book_for_symbols(
                symbols.iter().map(|symbol| (*symbol).to_owned()).collect(),
                Some(5),
                Value::from(json!({"snapshot": snapshot})),
            ),
        );
        tokio::select! {
            biased;
            _ = http_listener.accept() => panic!("无效快照触发了 REST 请求 {snapshot}"),
            _ = ws_listener.accept() => panic!("无效快照建立了 WS 连接 {snapshot}"),
            result = result => assert_eq!(result.expect("无效快照未快速报错").unwrap_err().kind, expected_error, "{snapshot}"),
        }
    }
}

#[test]
fn external_snapshot_requires_integer_nonce() {
    run_snapshot_test(async {
        check_invalid_snapshots(
            &[SYMBOL],
            &[
                json!({}),
                json!({"nonce": null}),
                json!({"nonce": "100"}),
                json!({"nonce": 100.5}),
                json!({"nonce": true}),
                json!({"nonce": 9007199254740992.0}),
            ],
            "ArgumentsRequired",
        )
        .await;
    });
}

#[test]
fn external_snapshot_rejects_multiple_symbols() {
    run_snapshot_test(async {
        check_invalid_snapshots(
            &[SYMBOL, OTHER_SYMBOL],
            &[json!({"nonce": 100})],
            "BadRequest",
        )
        .await;
    });
}

#[test]
fn external_snapshot_rejects_symbol_mismatch() {
    run_snapshot_test(async {
        check_invalid_snapshots(
            &[SYMBOL],
            &[
                json!({"symbol": OTHER_SYMBOL, "nonce": 100}),
                json!({"symbol": 123, "nonce": 100}),
            ],
            "BadRequest",
        )
        .await;
    });
}
