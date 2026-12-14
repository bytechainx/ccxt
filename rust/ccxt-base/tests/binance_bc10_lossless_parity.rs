// [INPUT]: Binance REST 解码前 hook、无损解析入口与 tests/binance_bc10 夹具子模块。
// [OUTPUT]: 验证回环响应摘要、十进制字面量和既有归一化结果。
// [POS]: ccxt-base 的 BC-10 离线对拍入口。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(
    feature = "engine",
    feature = "binance",
    feature = "binanceusdm",
    feature = "binancecoinm"
))]

mod binance_bc10;

use binance_bc10::{Fixture, ReplayCase, Venue, ARCHIVED_REST, MVA_CASES, WS_DEPTH_SEQUENCE};
use ccxt_base::binance_lossless::{BinanceLossless, BinanceMarketData};
use ccxt_base::exchanges::{
    binance::Binance, binancecoinm::Binancecoinm, binanceusdm::Binanceusdm,
};
use ccxt_base::{ExchangeRuntime, RawPayload, RawResponseKind};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

async fn serve_fixture(listener: &TcpListener, url: &str, path: &str, fixture: &Fixture) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    let target = line
        .strip_prefix("GET ")
        .and_then(|request| request.strip_suffix(" HTTP/1.1\r\n"));
    assert!(
        matches!(target, Some(target) if target == url || target == path),
        "{} 请求行 {line:?}",
        fixture.name
    );
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
    }
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        fixture.bytes.len()
    );
    stream
        .get_mut()
        .write_all(headers.as_bytes())
        .await
        .unwrap();
    stream.get_mut().write_all(fixture.bytes).await.unwrap();
}

async fn assert_replays(cases: &[ReplayCase]) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    // 代理也指向回环地址，覆盖运行环境配置的代理。
    let config = ccxt_base::Value::from(serde_json::json!({ "httpProxy": host }));
    let mut spot = Binance::new(Some(config.clone()));
    let mut usdm = Binanceusdm::new(Some(config.clone()));
    let mut coinm = Binancecoinm::new(Some(config));
    for case in cases {
        match case.venue {
            Venue::Spot => assert_replay(&mut spot, &listener, &host, case).await,
            Venue::UsdM => assert_replay(&mut usdm, &listener, &host, case).await,
            Venue::CoinM => assert_replay(&mut coinm, &listener, &host, case).await,
        }
    }
}

async fn assert_replay(
    exchange: &mut (impl BinanceLossless + ExchangeRuntime),
    listener: &TcpListener,
    host: &str,
    case: &ReplayCase,
) {
    let fixture = &case.fixture;
    let path = case.request_path();
    let url = format!("{host}{path}");
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&events);
    exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
        recorded.lock().unwrap().push((kind, raw.bytes().to_vec()));
    })));
    let (parsed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            exchange.fetch_typed(&url, "GET", Default::default(), None),
            serve_fixture(listener, &url, &path, fixture),
        )
    })
    .await
    .unwrap_or_else(|error| panic!("{} 回环请求超时 {}", fixture.name, error));
    exchange.set_raw_response_hook(None);
    let parsed = parsed.unwrap_or_else(|error| panic!("{} HTTP 解析失败 {}", fixture.name, error));
    let events = events.lock().unwrap();
    let [(kind, bytes)] = events.as_slice() else {
        panic!(
            "{} 预期一条解码前事件，收到 {} 条",
            fixture.name,
            events.len()
        );
    };
    assert_eq!(
        *kind,
        RawResponseKind::Rest { status: 200 },
        "{} 事件类型",
        fixture.name
    );
    let raw = RawPayload::new(bytes);
    assert_raw(fixture, raw);
    let info = raw
        .json()
        .unwrap_or_else(|error| panic!("{} 原始 JSON 解析失败 {}", fixture.name, error));
    let original = std::str::from_utf8(fixture.bytes).unwrap();
    assert_eq!(info.lexeme(), original.trim(), "{} 完整 JSON", fixture.name);
    for &(source_path, _, expected, _) in case.probes {
        let raw_field = info
            .pointer(source_path)
            .unwrap_or_else(|| panic!("{} 缺少源字段 {}", fixture.name, source_path));
        assert_eq!(
            raw_field.lexeme(),
            format!("\"{expected}\""),
            "{} {} JSON 字面量",
            fixture.name,
            source_path
        );
        assert_eq!(
            raw_field.decimal_lexeme().as_deref(),
            Some(expected),
            "{} {} 十进制字面量",
            fixture.name,
            source_path
        );
    }

    // 历史对拍传入空 market，按该口径读取 Coin-M K 线索引 5 的合约张数。
    let replay = exchange
        .parse_market_data_lossless(case.kind, raw, None, Some(case.symbol))
        .unwrap_or_else(|error| panic!("{} 解析失败 {}", fixture.name, error));
    assert_eq!(replay.raw.bytes(), raw.bytes(), "{} 伴生原文", fixture.name);
    assert_eq!(replay.info, info, "{} 伴生 JSON", fixture.name);

    let normalized = replay.normalized.to_json();
    let original_json: Value = serde_json::from_slice(fixture.bytes).unwrap();
    assert_eq!(
        parsed.to_json(),
        original_json,
        "{} HTTP 解码结果",
        fixture.name
    );
    let (entry, original_entry) = match case.kind {
        BinanceMarketData::Trades
        | BinanceMarketData::AggTrades
        | BinanceMarketData::Klines
        | BinanceMarketData::FundingRate => {
            let rows = normalized
                .as_array()
                .unwrap_or_else(|| panic!("{} 缺少归一化列表", fixture.name));
            assert_eq!(rows.len(), 1, "{} 归一化行数", fixture.name);
            (&rows[0], &original_json[0])
        }
        _ => (&normalized, &original_json),
    };
    let timestamp = if matches!(case.kind, BinanceMarketData::Klines) {
        assert_eq!(
            entry.as_array().map(Vec::len),
            Some(6),
            "{} OHLCV 结构",
            fixture.name
        );
        entry.get(0)
    } else {
        assert!(entry.is_object(), "{} 归一化记录", fixture.name);
        entry.get("timestamp")
    };
    let expected_timestamp = case.timestamp.map_or(Value::Null, Value::from);
    assert_eq!(
        timestamp,
        Some(&expected_timestamp),
        "{} 归一化时间",
        fixture.name
    );
    if matches!(case.kind, BinanceMarketData::DepthSnapshot) {
        assert_eq!(
            entry.get("symbol").and_then(Value::as_str),
            Some(case.symbol),
            "{} 交易对",
            fixture.name
        );
        assert_eq!(
            entry.get("nonce"),
            Some(&Value::Null),
            "{} 归一化 nonce",
            fixture.name
        );
    }
    let keeps_info = !matches!(
        case.kind,
        BinanceMarketData::Klines | BinanceMarketData::DepthSnapshot
    );
    assert_eq!(
        entry.get("info"),
        keeps_info.then_some(original_entry),
        "{} 归一化 info",
        fixture.name
    );

    for &(_, result_path, _, legacy) in case.probes {
        let normalized_value = entry
            .pointer(result_path)
            .and_then(Value::as_f64)
            .map(|value| value.to_string());
        assert_eq!(
            normalized_value.as_deref(),
            Some(legacy),
            "{} {} 归一化数值",
            fixture.name,
            result_path
        );
    }
}

fn assert_raw(fixture: &Fixture, raw: RawPayload<'_>) {
    assert_eq!(raw.bytes(), fixture.bytes, "{} 原始响应字节", fixture.name);
    let digest = raw.sha256().map(|byte| format!("{byte:02x}")).join("");
    assert_eq!(digest, fixture.sha256, "{} 归档 SHA-256", fixture.name);
}

#[tokio::test]
async fn mva_replays_all_28_responses_and_44_precision_probes() {
    assert_eq!(MVA_CASES.len(), 28);
    assert_eq!(
        MVA_CASES
            .iter()
            .map(|case| case.probes.len())
            .sum::<usize>(),
        44
    );
    let fixture_names: BTreeSet<_> = MVA_CASES
        .iter()
        .map(|case| case.fixture.name)
        .chain([WS_DEPTH_SEQUENCE.name])
        .collect();
    assert_eq!(fixture_names.len(), 29);
    assert_replays(MVA_CASES).await;
}

#[tokio::test]
async fn archived_testnet_replays_three_rest_bodies() {
    assert_eq!(ARCHIVED_REST.len(), 3);
    assert_eq!(
        ARCHIVED_REST
            .iter()
            .map(|case| case.probes.len())
            .sum::<usize>(),
        6
    );
    assert_replays(ARCHIVED_REST).await;
}

#[test]
fn depth_sequence_preserves_the_29th_fixture_and_original_frames() {
    let raw = RawPayload::new(WS_DEPTH_SEQUENCE.bytes);
    assert_raw(&WS_DEPTH_SEQUENCE, raw);
    let sequence = raw.json().unwrap();
    for (frame, first, last) in [
        ("ws_valid_frame", "1000", "1002"),
        ("ws_gap_frame", "1005", "1008"),
        ("ws_duplicate_equivalent_price_frame", "1009", "1010"),
    ] {
        let entry = sequence.pointer(&format!("/{frame}")).unwrap();
        assert_eq!(entry.pointer("/s").unwrap().lexeme(), r#""BTCUSDT""#);
        assert_eq!(entry.pointer("/U").unwrap().lexeme(), first);
        assert_eq!(entry.pointer("/u").unwrap().lexeme(), last);
    }
    for (path, price) in [
        ("/ws_valid_frame/b/0/0", "96534.100000000000000001"),
        ("/ws_duplicate_equivalent_price_frame/b/0/0", "100.0"),
        ("/ws_duplicate_equivalent_price_frame/b/1/0", "100.00"),
    ] {
        assert_eq!(
            sequence.pointer(path).unwrap().decimal_lexeme().as_deref(),
            Some(price)
        );
    }
}
