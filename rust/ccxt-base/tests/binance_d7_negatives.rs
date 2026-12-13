//! D-7 offline regressions for Binance raw data, identity, and REST dispatch.

#![cfg(all(
    feature = "engine",
    feature = "binance",
    feature = "binanceusdm",
    feature = "binancecoinm"
))]

use ccxt_base::binance_lossless::{BinanceLossless, BinanceMarketData};
use ccxt_base::exchange_generated::ExchangeBase;
use ccxt_base::exchanges::{binance::Binance, binancecoinm::Binancecoinm};
use ccxt_base::{ExchangeError, ExchangeRuntime, RawPayload, RawResponseKind, Value};
use futures::FutureExt;
use serde_json::{json, Value as Json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(5);

async fn read_request(listener: &TcpListener, target: &str) -> TcpStream {
    let (socket, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("GET {target} HTTP/1.1\r\n"));
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            return reader.into_inner();
        }
    }
}

async fn respond(listener: &TcpListener, target: &str, status: &str, headers: &str, body: &[u8]) {
    let mut socket = read_request(listener, target).await;
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}

async fn loopback() -> (Binance, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let exchange = Binance::new(Some(Value::from(json!({ "httpProxy": proxy }))));
    (exchange, listener)
}

#[tokio::test]
async fn options_trade_batch_preserves_wire_bytes_order_and_ids() {
    // Insignificant whitespace and escaped digits distinguish wire bytes from a JSON round trip.
    let wire = br#" [
      { "symbol":"BTC-261225-100000-C", "id":9007199254740993, "optionSide":"CALL", "side":-1, "qty":"-0.1250", "price":"4.00" },
      { "symbol":"BTC-261225-100000-C", "id":"900719925474099\u0035", "optionSide":"CALL", "side":1, "qty":"0.1250", "price":"4.00", "time":1700000000001 }
    ] "#;
    let (mut exchange, listener) = loopback().await;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let receipts = Arc::clone(&captured);
    exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
        receipts
            .lock()
            .unwrap()
            .push((kind, raw.bytes().to_vec(), Instant::now()));
    })));
    let target = "http://eapi.binance.invalid/eapi/v1/trades?symbol=BTC-261225-100000-C";
    let started = Instant::now();
    let (parsed, ()) = timeout(TIMEOUT, async {
        tokio::join!(
            exchange.fetch_typed(target, "GET", Default::default(), None),
            respond(&listener, target, "200 OK", "", wire),
        )
    })
    .await
    .unwrap();
    assert_ne!(
        serde_json::to_vec(&parsed.unwrap().to_json()).unwrap(),
        wire
    );
    let captured = captured.lock().unwrap();
    let [(kind, bytes, received_at)] = captured.as_slice() else {
        panic!(
            "expected one HTTP receipt for both events, got {}",
            captured.len()
        );
    };
    assert_eq!(*kind, RawResponseKind::Rest { status: 200 });
    assert_eq!(bytes, wire);
    assert!(*received_at >= started);
    let replay = exchange
        .parse_market_data_lossless(
            BinanceMarketData::Trades,
            RawPayload::new(bytes),
            None,
            None,
        )
        .unwrap();
    let normalized = replay.normalized.to_json();
    assert_eq!(normalized.as_array().unwrap().len(), 2);
    assert_eq!(
        replay.info.pointer("/0/id").unwrap().lexeme(),
        "9007199254740993"
    );
    assert_eq!(
        replay.info.pointer("/1/id").unwrap().lexeme(),
        r#""900719925474099\u0035""#
    );
    assert_eq!(normalized[0]["id"], "9007199254740993");
    assert_eq!(normalized[1]["id"], "9007199254740995");
    assert_eq!(
        replay
            .info
            .pointer("/0/qty")
            .unwrap()
            .decimal_lexeme()
            .as_deref(),
        Some("-0.1250")
    );
    assert_eq!(normalized[0]["side"], "sell");
    assert_eq!(normalized[0]["amount"], 0.125);
    assert_eq!(normalized[1]["side"], "buy");
    assert!(replay.info.pointer("/0/time").is_none());
    assert_eq!(normalized[0].get("timestamp"), Some(&Json::Null));
    assert_eq!(normalized[1]["timestamp"], 1700000000001_i64);
}

#[test]
fn coinm_contract_count_lexemes_preserve_signed_bounds_and_fractional_input() {
    let exchange = Binancecoinm::new(None);
    for (raw_qty, lexeme, count) in [
        (r#""-3""#, "-3", Some(-3)),
        ("0", "0", Some(0)),
        (
            "-9223372036854775808",
            "-9223372036854775808",
            Some(i64::MIN),
        ),
        ("9223372036854775807", "9223372036854775807", Some(i64::MAX)),
        ("9223372036854775808", "9223372036854775808", None),
        (r#""1.5""#, "1.5", None),
    ] {
        let wire = format!(
            r#"[{{"id":7,"symbol":"BTCUSD_PERP","qty":{raw_qty},"price":"50000","baseQty":"0.006","isBuyerMaker":false}}]"#
        );
        let replay = exchange
            .parse_market_data_lossless(
                BinanceMarketData::Trades,
                RawPayload::new(wire.as_bytes()),
                None,
                None,
            )
            .unwrap();
        let qty = replay.info.pointer("/0/qty").unwrap();
        assert_eq!(qty.lexeme(), raw_qty);
        let exact_qty = qty.decimal_lexeme().unwrap();
        assert_eq!(exact_qty, lexeme);
        assert_eq!(exact_qty.parse::<i64>().ok(), count);
        assert_eq!(
            replay.info.pointer("/0/baseQty").unwrap().lexeme(),
            r#""0.006""#
        );
        if count == Some(-3) {
            let trade = replay.normalized.to_json();
            assert_eq!(trade[0]["amount"].as_f64(), Some(-3.0));
            assert_eq!(trade[0]["side"], "buy");
        }
    }
}

#[test]
fn missing_zero_and_changed_fields_have_distinct_raw_evidence() {
    let exchange = Binance::new(None);
    let wire = br#"[
      {"symbol":"BTCUSDT", "openInterest":"0"},
      {"symbol":"BTCUSDT", "openInterest":"0.000", "referencePrice":"0.000"},
      {"symbol":"BTCUSDT", "openInterest":{"value":"1.2500"}, "referencePrice":null, "unknown/v2":{"~unit":"contracts"}}
    ]"#;
    let replay = exchange
        .parse_market_data_lossless(
            BinanceMarketData::OpenInterest,
            RawPayload::new(wire),
            None,
            None,
        )
        .unwrap();
    assert_eq!(replay.raw.bytes(), wire);
    assert!(replay.info.pointer("/0/referencePrice").is_none());
    assert_eq!(
        replay
            .info
            .pointer("/1/referencePrice")
            .unwrap()
            .decimal_lexeme()
            .as_deref(),
        Some("0.000")
    );
    assert_eq!(
        replay.info.pointer("/2/referencePrice").unwrap().lexeme(),
        "null"
    );
    assert!(replay
        .info
        .pointer("/2/openInterest")
        .unwrap()
        .decimal_lexeme()
        .is_none());
    assert_eq!(
        replay
            .info
            .pointer("/2/openInterest/value")
            .unwrap()
            .lexeme(),
        r#""1.2500""#
    );
    assert_eq!(
        replay
            .info
            .pointer("/2/unknown~1v2/~0unit")
            .unwrap()
            .lexeme(),
        r#""contracts""#
    );
    let normalized = replay.normalized.to_json();
    assert!(normalized[0]["info"].get("referencePrice").is_none());
    assert_eq!(normalized[1]["info"]["referencePrice"], "0.000");
    assert_eq!(normalized[0]["openInterestAmount"].as_f64(), Some(0.0));
    assert_eq!(normalized[2].get("openInterestAmount"), Some(&Json::Null));
}

#[tokio::test]
async fn cross_host_product_uses_resolved_market_identity() {
    let (mut exchange, listener) = loopback().await;
    exchange.set_markets(Value::from(json!([
        {"id":"BTCUSD_PERP","symbol":"BTC/USD:BTC","base":"BTC","quote":"USD","settle":"BTC","type":"swap","contract":true,"swap":true,"inverse":true,"linear":false},
        {"id":"BTCUSDT","symbol":"BTC/USDT:USDT","base":"BTC","quote":"USDT","settle":"USDT","type":"swap","contract":true,"swap":true,"inverse":false,"linear":true}
    ])), &[]);
    for (target, symbol, wire, expected_volume) in [
        (
            "http://fapi.binance.invalid/fapi/v1/openInterest?symbol=BTCUSD_PERP",
            "BTC/USD:BTC",
            br#"{"symbol":"BTCUSD_PERP","openInterest":"3"}"#.as_slice(),
            None,
        ),
        (
            "http://dapi.binance.invalid/dapi/v1/openInterest?symbol=BTCUSDT",
            "BTC/USDT:USDT",
            br#"{"symbol":"BTCUSDT","openInterest":"3"}"#.as_slice(),
            Some(3.0),
        ),
    ] {
        let receipt = Arc::new(Mutex::new(None));
        let recorded = Arc::clone(&receipt);
        exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
            *recorded.lock().unwrap() = Some((kind, raw.bytes().to_vec()));
        })));
        let (response, ()) = timeout(TIMEOUT, async {
            tokio::join!(
                exchange.fetch_typed(target, "GET", Default::default(), None),
                respond(&listener, target, "200 OK", "", wire)
            )
        })
        .await
        .unwrap();
        response.unwrap();
        let (kind, bytes) = receipt.lock().unwrap().take().unwrap();
        assert_eq!(kind, RawResponseKind::Rest { status: 200 });
        assert_eq!(bytes, wire);
        let market = exchange.market(symbol).unwrap();
        let replay = exchange
            .parse_market_data_lossless(
                BinanceMarketData::OpenInterest,
                RawPayload::new(&bytes),
                Some(&market),
                None,
            )
            .unwrap();
        let normalized = replay.normalized.to_json();
        assert_eq!(normalized["symbol"], symbol);
        assert_eq!(normalized["baseVolume"].as_f64(), expected_volume);
        if expected_volume.is_none() {
            assert_eq!(normalized.get("baseVolume"), Some(&Json::Null));
        }
    }
}

#[tokio::test]
async fn permit_is_checked_for_each_attempt_and_denial_sends_nothing() {
    let (mut exchange, listener) = loopback().await;
    let permit = Arc::new(AtomicBool::new(true));
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&attempts);
    let granted = Arc::clone(&permit);
    exchange.set_rest_send_hook(Some(Arc::new(move |request| {
        recorded
            .lock()
            .unwrap()
            .push((request.method().to_string(), request.url().to_string()));
        if granted.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(ExchangeError::new("PermissionDenied", "permit revoked"))
        }
    })));
    let target = "http://fapi.binance.invalid/fapi/v1/depth?symbol=BTCUSDT";
    let receipt = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&receipt);
    exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
        recorded.lock().unwrap().push((kind, raw.bytes().to_vec()));
    })));
    let body = br#" {"code":-1003,"msg":"slow down"} "#;
    for (status, line, kind, retry_after) in [
        (429, "429 Too Many Requests", "RateLimitExceeded", "2"),
        (418, "418 I'm a teapot", "DDoSProtection", "120"),
    ] {
        let headers = format!("Retry-After: {retry_after}\r\n");
        let (result, ()) = timeout(TIMEOUT, async {
            tokio::join!(
                exchange.fetch_typed(target, "GET", Default::default(), None),
                respond(&listener, target, line, &headers, body),
            )
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind, kind);
        assert_eq!(
            ccxt_base::get_value(&exchange.last_response_headers, "retry-after").as_str(),
            Some(retry_after)
        );
        assert_eq!(
            receipt.lock().unwrap().last(),
            Some(&(RawResponseKind::Rest { status }, body.to_vec()))
        );
        assert!(listener.accept().now_or_never().is_none());
    }
    let queued = exchange.fetch_typed(target, "GET", Default::default(), None);
    permit.store(false, Ordering::SeqCst);
    assert_eq!(
        timeout(TIMEOUT, queued).await.unwrap().unwrap_err().kind,
        "PermissionDenied"
    );
    assert!(listener.accept().now_or_never().is_none());
    assert_eq!(receipt.lock().unwrap().len(), 2);
    assert_eq!(
        *attempts.lock().unwrap(),
        vec![("GET".to_owned(), target.to_owned()); 3]
    );
}

#[tokio::test]
async fn implicit_endpoint_retry_consumes_a_new_permit_and_expiry_blocks_the_next_send() {
    let (mut exchange, listener) = loopback().await;
    exchange.urls = Value::from(json!({ "api": {
        "fapiPublic": "http://fapi.binance.invalid/fapi/v1"
    }}));
    let attempts = Arc::new(AtomicUsize::new(0));
    let admitted = Arc::clone(&attempts);
    let deadline = Arc::new(Mutex::new(Instant::now() + TIMEOUT));
    let permit_deadline = Arc::clone(&deadline);
    let target = "http://fapi.binance.invalid/fapi/v1/depth?symbol=BTCUSDT";
    exchange.set_rest_send_hook(Some(Arc::new(move |request| {
        assert_eq!(request.url().as_str(), target);
        if Instant::now() >= *permit_deadline.lock().unwrap() {
            return Err(ExchangeError::new(
                "RequestTimeout",
                "permit deadline elapsed",
            ));
        }
        let attempt = admitted.fetch_add(1, Ordering::SeqCst);
        assert!(attempt < 2, "unexpected attempt consumed a third permit");
        Ok(())
    })));
    let params = Value::from(json!({ "symbol": "BTCUSDT" }));
    let (response, ()) = timeout(TIMEOUT, async {
        tokio::join!(
            async {
                let refusal = exchange
                    .implicit_api_call("fapi_public_get_depth", params.clone())
                    .await;
                assert_eq!(refusal.unwrap_err().kind, "RateLimitExceeded");
                exchange
                    .implicit_api_call("fapi_public_get_depth", params.clone())
                    .await
            },
            async {
                respond(
                    &listener,
                    target,
                    "429 Too Many Requests",
                    "Retry-After: 0\r\n",
                    b"{}",
                )
                .await;
                respond(&listener, target, "200 OK", "", br#"{"lastUpdateId":42}"#).await;
            },
        )
    })
    .await
    .unwrap();
    assert_eq!(response.unwrap().to_json(), json!({"lastUpdateId":42}));
    let queued = exchange.implicit_api_call("fapi_public_get_depth", params);
    *deadline.lock().unwrap() = Instant::now();
    assert_eq!(
        timeout(TIMEOUT, queued).await.unwrap().unwrap_err().kind,
        "RequestTimeout"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(listener.accept().now_or_never().is_none());
}

#[tokio::test]
async fn guarded_http_does_not_follow_redirect_and_cancellation_is_not_refunded() {
    let (mut exchange, listener) = loopback().await;
    let charges = Arc::new(AtomicUsize::new(0));
    let charged = Arc::clone(&charges);
    exchange.set_rest_send_hook(Some(Arc::new(move |_| {
        charged.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })));
    let target = "http://fapi.binance.invalid/fapi/v1/depth";
    drop(exchange.fetch_typed(target, "GET", Default::default(), None));
    assert_eq!(charges.load(Ordering::SeqCst), 0);
    assert!(listener.accept().now_or_never().is_none());
    let (result, ()) = timeout(TIMEOUT, async {
        tokio::join!(
            exchange.fetch_typed(target, "GET", Default::default(), None),
            respond(
                &listener,
                target,
                "302 Found",
                "Location: http://fapi.binance.invalid/redirected\r\n",
                b"{}"
            )
        )
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().kind, "ExchangeError");
    assert_eq!(charges.load(Ordering::SeqCst), 1);
    assert!(listener.accept().now_or_never().is_none());

    let mut in_flight = Box::pin(exchange.fetch_typed(target, "GET", Default::default(), None));
    let socket = timeout(TIMEOUT, async {
        tokio::select! {
            result = &mut in_flight => panic!("received an unexpected response: {result:?}"),
            socket = read_request(&listener, target) => socket,
        }
    })
    .await
    .unwrap();
    drop(in_flight);
    let mut reader = BufReader::new(socket);
    assert!(timeout(TIMEOUT, reader.fill_buf())
        .await
        .unwrap()
        .unwrap()
        .is_empty());
    assert_eq!(charges.load(Ordering::SeqCst), 2);
    assert!(listener.accept().now_or_never().is_none());
}
