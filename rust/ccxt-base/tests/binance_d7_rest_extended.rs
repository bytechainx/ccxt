//! [INPUT]: Binance 隐式 REST 路由、发送门禁、解码前回调与无损解析入口。
//! [OUTPUT]: 验证回环请求、拒绝行为、响应头以及行情字段的原始字面量。
//! [POS]: ccxt-base 的 D-7 REST 扩展负例回归入口。
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(
    feature = "engine",
    feature = "binance",
    feature = "binanceusdm",
    feature = "binancecoinm"
))]

use ccxt_base::binance_lossless::{BinanceLossless, BinanceMarketData};
use ccxt_base::exchanges::binance::Binance;
use ccxt_base::types::Market;
use ccxt_base::{
    get_value, ExchangeError, ExchangeRuntime, LosslessJson, RawPayload, RawResponseKind, Value,
};
use futures::FutureExt;
use serde_json::{json, Value as Json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(5);
const ORIGIN: &str = "http://127.0.0.1:0";
const API_KEY: &str = "loopback-test-key";

type Query<'a> = &'a [(&'a str, &'a str)];
type Route<'a> = (&'a str, &'a str);
type LexemeProbes = &'static [(&'static str, &'static str)];

const BTCUSDT: Query<'_> = &[("symbol", "BTCUSDT")];
const EXCHANGE_INFO: Route<'_> = ("fapi_public_get_exchange_info", "/fapi/v1/exchangeInfo");
const AGG_TRADES: Route<'_> = ("fapi_public_get_agg_trades", "/fapi/v1/aggTrades");
const KLINES: Route<'_> = ("fapi_public_get_klines", "/fapi/v1/klines");
const DEPTH: Route<'_> = ("fapi_public_get_depth", "/fapi/v1/depth");

struct Reply<'a> {
    status: &'a str,
    headers: &'a str,
    body: &'a [u8],
}

impl<'a> Reply<'a> {
    fn ok(body: &'a [u8]) -> Self {
        Self {
            status: "200 OK",
            headers: "",
            body,
        }
    }
}

struct Receipt {
    kind: RawResponseKind,
    bytes: Vec<u8>,
    received_at: Instant,
}

async fn loopback() -> (Binance, TcpListener) {
    let listener = timeout(TIMEOUT, TcpListener::bind("127.0.0.1:0"))
        .await
        .unwrap()
        .unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let mut exchange = Binance::new(Some(Value::from(json!({
        "httpProxy": proxy,
        "enableRateLimit": false,
        "apiKey": API_KEY,
        "secret": "loopback-test-secret"
    }))));
    // 代理是唯一有监听器的地址。请求即使绕过代理也只会访问回环。
    exchange.urls = Value::from(json!({"api": {
        "public": format!("{ORIGIN}/api/v3"),
        "private": format!("{ORIGIN}/api/v3"),
        "fapiPublic": format!("{ORIGIN}/fapi/v1"),
        "fapiPublicV2": format!("{ORIGIN}/fapi/v2"),
        "fapiPrivateV2": format!("{ORIGIN}/fapi/v2"),
        "dapiPublic": format!("{ORIGIN}/dapi/v1"),
        "eapiPublic": format!("{ORIGIN}/eapi/v1")
    }}));
    (exchange, listener)
}

fn params(query: Query<'_>) -> Value {
    Value::Map(
        query
            .iter()
            .map(|&(key, value)| (key.to_owned(), Value::from(value)))
            .collect(),
    )
}

// accept、读写和客户端请求共享 implicit_reply 的 5 秒预算。
async fn serve(listener: &TcpListener, path: &str, query: Query<'_>, reply: Reply<'_>) -> String {
    let (socket, _) = listener.accept().await.unwrap();
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    socket.read_line(&mut line).await.unwrap();
    let target = line
        .strip_prefix("GET ")
        .and_then(|target| target.strip_suffix(" HTTP/1.1\r\n"))
        .unwrap_or_else(|| panic!("无效的请求行 {line:?}"));
    let (actual_path, actual_query) = target.split_once('?').unwrap_or((target, ""));
    assert_eq!(actual_path, format!("{ORIGIN}{path}"));
    if path.ends_with("/indexPriceKlines") {
        assert!(line.contains("pair="), "{line:?}");
        assert!(!line.contains("symbol="), "{line:?}");
    }
    let mut actual: Vec<_> = actual_query
        .split_terminator('&')
        .map(|parameter| parameter.split_once('=').unwrap())
        .collect();
    let mut expected = query.to_vec();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected, "{line:?}");
    let target = target.to_owned();
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
    }
    let Reply {
        status,
        headers,
        body,
    } = reply;
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
        body.len()
    );
    socket.get_mut().write_all(head.as_bytes()).await.unwrap();
    socket.get_mut().write_all(body).await.unwrap();
    target
}

async fn implicit_reply(
    exchange: &mut Binance,
    listener: &TcpListener,
    (endpoint, path): Route<'_>,
    query: Query<'_>,
    reply: Reply<'_>,
) -> ccxt_base::Result<(Value, String)> {
    let (response, target) = timeout(TIMEOUT, async {
        tokio::join!(
            exchange.implicit_api_call(endpoint, params(query)),
            serve(listener, path, query, reply),
        )
    })
    .await
    .unwrap_or_else(|error| panic!("{endpoint} 回环请求超时 {error}"));
    response.map(|value| (value, target))
}

fn capture_responses(exchange: &mut Binance) -> Arc<Mutex<Vec<Receipt>>> {
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&receipts);
    exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
        recorded.lock().unwrap().push(Receipt {
            kind,
            bytes: raw.bytes().to_vec(),
            received_at: Instant::now(),
        });
    })));
    receipts
}

fn take_receipt(receipts: &Mutex<Vec<Receipt>>, status: u16, body: &[u8]) -> Receipt {
    let mut receipts = receipts.lock().unwrap();
    assert_eq!(receipts.len(), 1);
    let receipt = receipts.pop().unwrap();
    assert_eq!(receipt.kind, RawResponseKind::Rest { status });
    assert_eq!(receipt.bytes, body);
    receipt
}

fn assert_no_connection(listener: &TcpListener) {
    assert!(timeout(TIMEOUT, listener.accept()).now_or_never().is_none());
}

#[tokio::test]
async fn exchange_info_pagination_and_depth_each_require_send_admission() {
    let (mut exchange, listener) = loopback().await;
    let agg_query = |from| [("symbol", "BTCUSDT"), ("fromId", from), ("limit", "1")];
    let klines_query = |start| {
        [
            ("symbol", "BTCUSDT"),
            ("interval", "1m"),
            ("startTime", start),
            ("limit", "1"),
        ]
    };
    let pages: [(Route<'_>, Query<'_>, &[u8]); 6] = [
        (EXCHANGE_INFO, &[], br#"{"symbols":[]}"#),
        (AGG_TRADES, &agg_query("41"), br#"[{"a":41}]"#),
        (AGG_TRADES, &agg_query("42"), br#"[{"a":42}]"#),
        (
            KLINES,
            &klines_query("1700000040000"),
            br#"[[1700000040000,"2","3","1","2","5"]]"#,
        ),
        (
            KLINES,
            &klines_query("1700000100000"),
            br#"[[1700000100000,"2","3","1","2","6"]]"#,
        ),
        (DEPTH, BTCUSDT, br#"{"lastUpdateId":7,"bids":[],"asks":[]}"#),
    ];
    let remaining = AtomicUsize::new(pages.len());
    let revoked = Arc::new(AtomicBool::new(false));
    let revoke_state = Arc::clone(&revoked);
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&attempts);
    exchange.set_rest_send_hook(Some(Arc::new(move |request| {
        assert_eq!(request.method().as_str(), "GET");
        recorded.lock().unwrap().push(request.url().to_string());
        if revoke_state.load(Ordering::SeqCst) {
            return Err(ExchangeError::new("PermissionDenied", "permit revoked"));
        }
        loop {
            let current = remaining.load(Ordering::SeqCst);
            let Some(next) = current.checked_sub(1) else {
                return Err(ExchangeError::new("PermissionDenied", "quota exhausted"));
            };
            if remaining
                .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(());
            }
        }
    })));

    for (index, (route, query, body)) in pages.iter().copied().enumerate() {
        let (decoded, sent) =
            implicit_reply(&mut exchange, &listener, route, query, Reply::ok(body))
                .await
                .unwrap();
        assert_eq!(
            decoded.to_json(),
            serde_json::from_slice::<Json>(body).unwrap()
        );
        let attempts = attempts.lock().unwrap();
        assert_eq!(attempts.len(), index + 1);
        assert_eq!(attempts[index], sent);
    }
    let ((endpoint, _), query, _) = pages[2];
    let exhausted = timeout(TIMEOUT, exchange.implicit_api_call(endpoint, params(query)))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(exhausted.kind, "PermissionDenied");
    assert!(exhausted.message.contains("quota exhausted"));
    assert_no_connection(&listener);

    revoked.store(true, Ordering::SeqCst);
    for ((endpoint, _), query, _) in [pages[0], pages[4], pages[5]] {
        let denied = timeout(TIMEOUT, exchange.implicit_api_call(endpoint, params(query)))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(denied.kind, "PermissionDenied");
        assert!(denied.message.contains("permit revoked"));
        assert_no_connection(&listener);
    }
    assert_eq!(attempts.lock().unwrap().len(), pages.len() + 4);
}

#[tokio::test]
async fn denied_signed_account_routes_open_no_connections() {
    let (mut exchange, listener) = loopback().await;
    let paths = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&paths);
    exchange.set_rest_send_hook(Some(Arc::new(move |request| {
        assert_eq!(request.method().as_str(), "GET");
        assert_eq!(request.headers()["x-mbx-apikey"].to_str().unwrap(), API_KEY);
        assert!(request
            .url()
            .query_pairs()
            .any(|(key, value)| key == "signature" && !value.is_empty()));
        recorded
            .lock()
            .unwrap()
            .push(request.url().path().to_owned());
        Err(ExchangeError::new(
            "PermissionDenied",
            "private route denied",
        ))
    })));
    for endpoint in ["private_get_account", "fapi_private_v2_get_account"] {
        let denied = timeout(TIMEOUT, exchange.implicit_api_call(endpoint, params(&[])))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(denied.kind, "PermissionDenied");
        assert_no_connection(&listener);
    }
    assert_eq!(
        paths.lock().unwrap().as_slice(),
        ["/api/v3/account", "/fapi/v2/account"]
    );
}

#[tokio::test]
async fn five_klines_routes_keep_wire_parameters_and_cross_family_market_identity() {
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    let body = br#" [[1700000040000,"96534.123456789012345678","96535","96533","96534","3.5",1700000099999,"0.0035",1,"0","0","0"]] "#;
    for family in ["fapi", "dapi"] {
        // 两类标的都经过每个路由，成交量索引随 market 的 inverse 属性切换。
        for (id, pair, symbol, inverse, volume) in [
            ("BTCUSDT", "BTCUSDT", "BTC/USDT:USDT", false, 3.5),
            ("BTCUSD_PERP", "BTCUSD", "BTC/USD:BTC", true, 0.0035),
        ] {
            let market = Market::from_value(Value::from(
                json!({"id": id, "symbol": symbol, "inverse": inverse}),
            ));
            for (name, route, instrument) in [
                ("klines", "klines", ("symbol", id)),
                ("continuous_klines", "continuousKlines", ("pair", pair)),
                ("index_price_klines", "indexPriceKlines", ("pair", pair)),
                ("mark_price_klines", "markPriceKlines", ("symbol", id)),
                ("premium_index_klines", "premiumIndexKlines", ("symbol", id)),
            ] {
                let endpoint = format!("{family}_public_get_{name}");
                let path = format!("/{family}/v1/{route}");
                let mut query = vec![instrument, ("interval", "1m")];
                if route == "continuousKlines" {
                    query.push(("contractType", "PERPETUAL"));
                }
                implicit_reply(
                    &mut exchange,
                    &listener,
                    (&endpoint, &path),
                    &query,
                    Reply::ok(body),
                )
                .await
                .unwrap();
                let receipt = take_receipt(&receipts, 200, body);
                let replay = exchange
                    .parse_market_data_lossless(
                        BinanceMarketData::Klines,
                        RawPayload::new(&receipt.bytes),
                        Some(&market),
                        None,
                    )
                    .unwrap();
                assert_eq!(
                    replay.decimal_lexeme("/0/1").as_deref(),
                    Some("96534.123456789012345678")
                );
                let normalized = replay.normalized.to_json();
                assert_eq!(normalized[0].as_array().unwrap().len(), 6);
                assert_eq!(normalized[0][0], 1700000040000_i64);
                assert_eq!(normalized[0][5], volume, "{path} {id}");
            }
        }
    }
}

#[tokio::test]
async fn funding_history_preserves_exact_empty_and_missing_mark_price() {
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    let body = br#" [
      {"symbol":"BTCUSDT","fundingTime":1700006400000,"fundingRate":"0.0001","markPrice":"96534.123456789012345678"},
      {"symbol":"BTCUSDT","fundingTime":1569888000000,"fundingRate":"0.0001","markPrice":""},
      {"symbol":"BTCUSDT","fundingTime":1569859200000,"fundingRate":"0.0001"}
    ] "#;
    implicit_reply(
        &mut exchange,
        &listener,
        ("fapi_public_get_funding_rate", "/fapi/v1/fundingRate"),
        BTCUSDT,
        Reply::ok(body),
    )
    .await
    .unwrap();
    let receipt = take_receipt(&receipts, 200, body);
    let info: LosslessJson<'_> = RawPayload::new(&receipt.bytes).json().unwrap();
    let price = info.pointer("/0/markPrice").unwrap();
    assert_eq!(price.lexeme(), r#""96534.123456789012345678""#);
    assert_eq!(
        price.decimal_lexeme().as_deref(),
        Some("96534.123456789012345678")
    );
    let empty = info.pointer("/1/markPrice").unwrap();
    assert_eq!(empty.lexeme(), r#""""#);
    assert!(empty.decimal_lexeme().is_none());
    assert!(info.pointer("/2/markPrice").is_none());
}

#[tokio::test]
async fn spot_book_ticker_distinguishes_missing_zero_and_large_source_time() {
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    for event_time in [None, Some(0), Some(9_007_199_254_740_995_i64)] {
        let mut ticker =
            json!({"symbol":"BTCUSDT","bidPrice":"4","bidQty":"1","askPrice":"5","askQty":"2"});
        if let Some(time) = event_time {
            ticker["time"] = json!(time);
        }
        let body = serde_json::to_vec(&ticker).unwrap();
        let started = Instant::now();
        implicit_reply(
            &mut exchange,
            &listener,
            ("public_get_ticker_book_ticker", "/api/v3/ticker/bookTicker"),
            BTCUSDT,
            Reply::ok(&body),
        )
        .await
        .unwrap();
        let receipt = take_receipt(&receipts, 200, &body);
        assert!((started..=Instant::now()).contains(&receipt.received_at));
        let replay = exchange
            .parse_market_data_lossless(
                BinanceMarketData::BookTicker,
                RawPayload::new(&receipt.bytes),
                None,
                None,
            )
            .unwrap();
        let wire_time = event_time.map(|time| time.to_string());
        assert_eq!(
            replay.info.pointer("/time").map(LosslessJson::lexeme),
            wire_time.as_deref()
        );
        assert_eq!(
            replay.normalized.to_json().get("timestamp"),
            Some(&json!(event_time))
        );
    }
}

#[tokio::test]
async fn anomalous_weight_headers_and_bodies_are_exposed_verbatim() {
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    let price = br#" {"symbol":"BTCUSDT","price":"96534.00","time":1700000000001} "#;
    let book = br#" {"symbol":"BTCUSDT","bidPrice":"96534.00","bidQty":"1","askPrice":"96535.00","askQty":"2","time":1700000000002} "#;
    for (endpoint, path, headers, weight, body) in [
        (
            "fapi_public_v2_get_ticker_price",
            "/fapi/v2/ticker/price",
            "X-MBX-USED-WEIGHT-1M: -7\r\n",
            "-7",
            price.as_slice(),
        ),
        (
            "fapi_public_get_ticker_book_ticker",
            "/fapi/v1/ticker/bookTicker",
            "X-MBX-USED-WEIGHT-1M: 18446744073709551616\r\nX-MBX-USED-WEIGHT-1M: invalid\r\n",
            "18446744073709551616, invalid",
            book.as_slice(),
        ),
    ] {
        let (decoded, _) = implicit_reply(
            &mut exchange,
            &listener,
            (endpoint, path),
            BTCUSDT,
            Reply {
                headers,
                ..Reply::ok(body)
            },
        )
        .await
        .unwrap();
        assert_eq!(decoded.to_json()["symbol"], "BTCUSDT");
        take_receipt(&receipts, 200, body);
        assert_eq!(
            get_value(&exchange.last_response_headers, "x-mbx-used-weight-1m").as_str(),
            Some(weight)
        );
    }
}

#[tokio::test]
async fn http_date_retry_after_survives_429_and_418_with_raw_error_body() {
    const RETRY_AFTER: &str = "Wed, 21 Oct 2026 07:28:00 GMT";
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    exchange.set_rest_send_hook(Some(Arc::new(|_| Ok(()))));
    let headers = format!("Retry-After: {RETRY_AFTER}\r\n");
    for (code, status, kind, body) in [
        (
            429,
            "429 Too Many Requests",
            "RateLimitExceeded",
            br#" {"code":-1003,"msg":"slow down"} "#.as_slice(),
        ),
        (
            418,
            "418 I'm a teapot",
            "DDoSProtection",
            br#" {"code":-1003,"msg":"temporarily banned"} "#.as_slice(),
        ),
    ] {
        let result = implicit_reply(
            &mut exchange,
            &listener,
            DEPTH,
            BTCUSDT,
            Reply {
                status,
                headers: &headers,
                body,
            },
        )
        .await;
        let returned_at = Instant::now();
        assert_eq!(result.unwrap_err().kind, kind);
        let receipt = take_receipt(&receipts, code, body);
        assert!(receipt.received_at <= returned_at);
        assert_eq!(
            get_value(&exchange.last_response_headers, "retry-after").as_str(),
            Some(RETRY_AFTER)
        );
        assert_no_connection(&listener);
    }
}

#[tokio::test]
async fn agg_trades_and_options_preserve_large_ids_and_signed_decimal_lexemes() {
    let (mut exchange, listener) = loopback().await;
    let receipts = capture_responses(&mut exchange);
    let agg_trades = br#" [ {"a":9007199254740995,"f":9007199254740997,"l":9007199254740999,"p":"96534.123456789012345678","q":"0.000000000000000001","T":1700000000001,"m":false} ] "#;
    let options = br#" [{"id":9007199254741001,"symbol":"BTC-261225-100000-C","optionSide":"CALL","side":-1,"qty":"-0.005000000000000001","price":"4.00","time":1700000000002}] "#;
    for (endpoint, path, symbol, kind, body, digest) in [
        (
            "fapi_public_get_agg_trades",
            "/fapi/v1/aggTrades",
            "BTCUSDT",
            BinanceMarketData::AggTrades,
            agg_trades.as_slice(),
            "937a6e193e8e6bb9b6f5d1e8dbabbc3d965765dd9141377241d5f0a7903915f4",
        ),
        (
            "eapi_public_get_trades",
            "/eapi/v1/trades",
            "BTC-261225-100000-C",
            BinanceMarketData::Trades,
            options.as_slice(),
            "93fa31a50e9d47a0897cdd196d9f7cadea2a81723d8e9d715e725ef1391e6e21",
        ),
    ] {
        implicit_reply(
            &mut exchange,
            &listener,
            (endpoint, path),
            &[("symbol", symbol)],
            Reply::ok(body),
        )
        .await
        .unwrap();
        let receipt = take_receipt(&receipts, 200, body);
        let replay = exchange
            .parse_market_data_lossless(kind, RawPayload::new(&receipt.bytes), None, None)
            .unwrap();
        assert_eq!(replay.raw.bytes(), body);
        assert_eq!(replay.sha256_hex(), digest);
        let (ids, decimals): (LexemeProbes, LexemeProbes) = match kind {
            BinanceMarketData::AggTrades => (
                &[
                    ("/0/a", "9007199254740995"),
                    ("/0/f", "9007199254740997"),
                    ("/0/l", "9007199254740999"),
                ],
                &[
                    ("/0/p", "96534.123456789012345678"),
                    ("/0/q", "0.000000000000000001"),
                ],
            ),
            _ => (
                &[("/0/id", "9007199254741001")],
                &[("/0/qty", "-0.005000000000000001")],
            ),
        };
        for &(pointer, expected) in ids {
            assert_eq!(replay.raw_lexeme(pointer), Some(expected));
            assert_eq!(replay.decimal_lexeme(pointer).as_deref(), Some(expected));
        }
        for &(pointer, expected) in decimals {
            assert_eq!(
                replay.raw_lexeme(pointer),
                Some(format!("\"{expected}\"").as_str())
            );
            assert_eq!(replay.decimal_lexeme(pointer).as_deref(), Some(expected));
        }
        assert_eq!(
            replay.normalized.to_json()[0]["id"].as_str(),
            Some(ids[0].1)
        );
    }
}
