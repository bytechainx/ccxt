//! [INPUT]: 依赖 Binance 三个 Pro Core 与本机 WebSocket 回放服务
//! [OUTPUT]: 验证 watchTicker 的订阅、原始载荷和归一化结果
//! [POS]: BC-10 的 Binance Pro 接收路径回归测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(feature = "binance", feature = "binanceusdm", feature = "binancecoinm"))]

use ccxt_base::{RawPayload, RawResponseKind};
use ccxt_pro::pro::{binance::Binance, binancecoinm::Binancecoinm, binanceusdm::Binanceusdm};
use ccxt_pro::{get_value, ExchangeRuntime, Value};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{Callback, ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::Message;

struct ExpectedPath(String);

impl Callback for ExpectedPath {
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        assert_eq!(request.uri().path(), self.0);
        Ok(response)
    }
}

async fn assert_watch_ticker(
    mut exchange: impl ExchangeRuntime,
    market_id: &str,
    symbol: &str,
    quote: &str,
    settle: Option<&str>,
    ws_path: &str,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("ws://{}", listener.local_addr().unwrap());
    exchange.urls = Value::from(json!({"api": {"ws": {
        "spot": format!("{host}/ws"),
        "linear": format!("{host}/ws"),
        "inverse": format!("{host}/ws"),
    }}}));
    let spot = settle.is_none();
    let inverse = settle == Some("BTC");
    exchange.set_markets(Value::from(json!([{
        "id": market_id, "lowercaseId": market_id.to_ascii_lowercase(),
        "symbol": symbol, "base": "BTC", "quote": quote, "settle": settle,
        "type": if spot { "spot" } else { "swap" }, "active": true,
        "spot": spot, "swap": !spot, "contract": !spot,
        "linear": !spot && !inverse, "inverse": inverse,
        "contractSize": if inverse { 100 } else { 1 },
    }])), &[]);

    let raw = format!(
        " \n{{\"e\":\"24hrTicker\",\"E\":1793183925372,\"s\":\"{market_id}\",\"c\":\"102.50000000\",\"n\":9007199254740993,\"v\":\"5.000\",\"q\":\"1.2500\"}} \n"
    );
    let raw_sent = raw.clone();
    let expected_path = ExpectedPath(ws_path.to_owned());
    let expected_subscription = format!("{}@ticker", market_id.to_ascii_lowercase());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_hdr_async(socket, expected_path)
            .await
            .unwrap();
        let subscribe = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let subscribe: serde_json::Value = serde_json::from_str(&subscribe).unwrap();
        assert_eq!(subscribe["method"], "SUBSCRIBE");
        assert_eq!(subscribe["params"], json!([expected_subscription]));
        ws.send(Message::Text(raw_sent)).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Close(_)))));
    });

    let receipts = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&receipts);
    exchange.set_raw_response_hook(Some(Arc::new(move |kind, payload| {
        output.lock().unwrap().push((kind, payload.bytes().to_vec(), payload.sha256()));
    })));

    tokio::time::timeout(Duration::from_secs(5), async {
        let ticker = exchange.call_dynamic("watch_ticker", vec![Value::from(symbol)]).await;
        assert_eq!(get_value(&ticker, "symbol"), Value::from(symbol));
        assert_eq!(get_value(&ticker, "last").as_f64(), Some(102.5));
        drop(exchange);
        server.await.unwrap();
    }).await.unwrap();
    assert_eq!(*receipts.lock().unwrap(), vec![(
        RawResponseKind::WebSocketText, raw.as_bytes().to_vec(), RawPayload::new(raw.as_bytes()).sha256(),
    )]);
}

fn run_ws_test<F>(future: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    // 生成的 `ccxt_pro::pro::binance::Binance::call_dynamic` 在 debug 构建下单帧约 973 KiB；
    // 嵌套调用链 `call_dynamic("watch_ticker")` -> `ws_handle_message` ->
    // `call_dynamic("handle_message")` 会超出 cargo test 默认 2 MiB 线程栈，故使用 8 MiB 栈。
    let handle = std::thread::Builder::new()
        .name("binance-raw-ws".to_string())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            runtime.block_on(future);
        })
        .expect("spawn ws test thread");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

#[test]
fn binance_spot_watch_ticker_captures_raw_message() {
    run_ws_test(async {
        assert_watch_ticker(Binance::new(None), "BTCUSDT", "BTC/USDT", "USDT", None, "/ws/0").await;
    });
}

#[test]
fn binance_usdm_watch_ticker_captures_raw_message() {
    run_ws_test(async {
        assert_watch_ticker(
            Binanceusdm::new(None),
            "BTCUSDT",
            "BTC/USDT:USDT",
            "USDT",
            Some("USDT"),
            "/market/ws/0",
        )
        .await;
    });
}

#[test]
fn binance_coinm_watch_ticker_captures_raw_message() {
    run_ws_test(async {
        assert_watch_ticker(
            Binancecoinm::new(None),
            "BTCUSD_PERP",
            "BTC/USD:BTC",
            "USD",
            Some("BTC"),
            "/ws/0",
        )
        .await;
    });
}
