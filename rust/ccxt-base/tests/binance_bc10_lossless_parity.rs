// [INPUT]: Binance REST 解码前 hook、无损解析入口与归档响应。
// [OUTPUT]: 验证回环响应摘要、十进制字面量和既有归一化结果。
// [POS]: ccxt-base 的 BC-10 离线对拍入口。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(
    feature = "engine",
    feature = "binance",
    feature = "binanceusdm",
    feature = "binancecoinm"
))]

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

struct Fixture {
    name: &'static str,
    sha256: &'static str,
    bytes: &'static [u8],
}

#[derive(Clone, Copy)]
enum Venue {
    Spot,
    UsdM,
    CoinM,
}

// 源 JSON 指针、归一化记录内指针、源字面量、既有归一化数值。
type Probe = (&'static str, &'static str, &'static str, &'static str);

struct ReplayCase {
    fixture: Fixture,
    venue: Venue,
    kind: BinanceMarketData,
    symbol: &'static str,
    timestamp: Option<i64>,
    probes: &'static [Probe],
}

impl ReplayCase {
    fn request_path(&self) -> String {
        if let Some((_, archive_host_and_path)) = self.fixture.name.split_once("://") {
            let (_, path) = archive_host_and_path.split_once('/').unwrap();
            return format!("/{path}");
        }
        let prefix = match self.venue {
            Venue::Spot => "/api/v3",
            Venue::UsdM => "/fapi/v1",
            Venue::CoinM => "/dapi/v1",
        };
        let endpoint = match self.kind {
            BinanceMarketData::Trades => "trades",
            BinanceMarketData::Klines => "klines",
            BinanceMarketData::BookTicker => "ticker/bookTicker",
            BinanceMarketData::Ticker24h => "ticker/24hr",
            BinanceMarketData::DepthSnapshot => "depth",
            BinanceMarketData::MarkPrice => "premiumIndex",
            BinanceMarketData::FundingRate => "fundingRate",
            BinanceMarketData::OpenInterest => "openInterest",
        };
        format!("{prefix}/{endpoint}")
    }
}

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
    // 历史对拍传入空 market，按该口径读取 Coin-M K 线索引 5 的合约张数。
    let replay = exchange
        .parse_market_data_lossless(case.kind, raw, None, Some(case.symbol))
        .unwrap_or_else(|error| panic!("{} 解析失败 {}", fixture.name, error));
    assert_raw(fixture, replay.raw);
    let original = std::str::from_utf8(fixture.bytes).unwrap();
    assert_eq!(
        replay.info.lexeme(),
        original.trim(),
        "{} 完整 JSON",
        fixture.name
    );

    let normalized = replay.normalized.to_json();
    let original_json: Value = serde_json::from_slice(fixture.bytes).unwrap();
    assert_eq!(
        parsed.to_json(),
        original_json,
        "{} HTTP 解码结果",
        fixture.name
    );
    let (entry, original_entry) = match case.kind {
        BinanceMarketData::Trades | BinanceMarketData::Klines | BinanceMarketData::FundingRate => {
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

    for &(source_path, result_path, expected, legacy) in case.probes {
        let raw_field = replay
            .info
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

// ADR-0016 证据包 fixtures-sha256.json 固定合成夹具的原始字节和 SHA-256。
// 2026-12-12 的 observations.json 固定字段字面量与既有归一化值。
const MVA_CASES: &[ReplayCase] = &[
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_trades.json",
            sha256: "586939b76a22b2953d4b3a635fccdb045573153ba653b03e8479e6ec6df500bb",
            bytes: br#"[
  {
    "id": 28457,
    "price": "96534.123456789012345678",
    "qty": "0.000000000000000001",
    "quoteQty": "0.000000000000096534",
    "time": 1733356800123,
    "isBuyerMaker": true,
    "isBestMatch": true
  }
]
"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Trades,
        symbol: "BTC/USDT",
        timestamp: Some(1_733_356_800_123),
        probes: &[
            (
                "/0/price",
                "/price",
                "96534.123456789012345678",
                "96534.123456789",
            ),
            (
                "/0/qty",
                "/amount",
                "0.000000000000000001",
                "0.000000000000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_trades.json",
            sha256: "784c34ba788eda2c690a06b05ceb87eb89151aff49115e453c6653a9501fc274",
            bytes: br#"[
  {
    "id": 9812345,
    "price": "3654.987654321098765432",
    "qty": "12.345000000000000001",
    "quoteQty": "45120.822592592592596265",
    "time": 1733356801456,
    "isBuyerMaker": false
  }
]
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Trades,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_801_456),
        probes: &[
            (
                "/0/price",
                "/price",
                "3654.987654321098765432",
                "3654.987654321099",
            ),
            ("/0/qty", "/amount", "12.345000000000000001", "12.345"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_trades.json",
            sha256: "2e82db8892740d1bfbc532a9e06182750ce677ea730e0fbc089cc766b31cf29c",
            bytes: br#"[
  {
    "id": 77112233,
    "price": "96534.500000000000000001",
    "qty": "100",
    "baseQty": "0.103589908271136226",
    "time": 1733356802789,
    "isBuyerMaker": true
  }
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Trades,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_802_789),
        probes: &[
            ("/0/price", "/price", "96534.500000000000000001", "96534.5"),
            ("/0/qty", "/amount", "100", "100"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_trades.json",
            sha256: "13db5eb7c36decef1cefc8f9db2f55916e96ba33817d60224a7eea19593b5fc9",
            bytes: br#"[
  {
    "id": 77112234,
    "price": "3655.125000000000000009",
    "qty": "25",
    "baseQty": "0.068397113641804315",
    "time": 1733356803100,
    "isBuyerMaker": false
  }
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Trades,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_803_100),
        probes: &[
            ("/0/price", "/price", "3655.125000000000000009", "3655.125"),
            ("/0/qty", "/amount", "25", "25"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_klines.json",
            sha256: "b4ddd15201e5705745fa0e10a3fb5b76a87b0ab38e7cb6c885fb2d9944899f43",
            bytes: br#"[
  [
    1733356800000,
    "96530.100000000000000001",
    "96540.999999999999999999",
    "96520.000000000000000005",
    "96534.123456789012345678",
    "22.190000000000000003",
    1733356859999,
    "2142092.199506172839506173",
    40,
    "10.929000000000000001",
    "1055021.432098765432098765",
    "0"
  ]
]
"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "96534.123456789012345678", "96534.123456789"),
            ("/0/5", "/5", "22.190000000000000003", "22.19"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_klines.json",
            sha256: "9913ddc4b92354c4988cd0cef086d8972ef132e6788cf352a90ccad2d498d1b2",
            bytes: br#"[
  [
    1733356800000,
    "3650.000000000000000001",
    "3660.123456789012345678",
    "3648.500000000000000002",
    "3655.125000000000000009",
    "1205.500000000000000001",
    1733356859999,
    "4406253.187500000000014504",
    88,
    "600.000000000000000000",
    "2193075.000000000000005400",
    "0"
  ]
]
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Klines,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "3655.125000000000000009", "3655.125"),
            ("/0/5", "/5", "1205.500000000000000001", "1205.5"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_klines.json",
            sha256: "919e519ecc9709b992f4a14cb74b9428e97af599a9a5e4abbc78fbbda5c7668e",
            bytes: br#"[
  [
    1733356800000,
    "96530.5",
    "96550.000000000000000001",
    "96500.0",
    "96534.500000000000000001",
    "1500",
    1733356859999,
    "1.553848624066941580",
    55,
    "800",
    "0.828719266169035509",
    "0"
  ]
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "96534.500000000000000001", "96534.5"),
            ("/0/5", "/5", "1500", "1500"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_klines.json",
            sha256: "9da4627efade83c3a83372422649913d7364b318ab4ae326420f448e68ff79a4",
            bytes: br#"[
  [
    1733356800000,
    "3651.0",
    "3658.000000000000000003",
    "3649.0",
    "3655.125000000000000009",
    "600",
    1733356859999,
    "1.641530727403303580",
    31,
    "300",
    "0.820765363701651790",
    "0"
  ]
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Klines,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "3655.125000000000000009", "3655.125"),
            ("/0/5", "/5", "600", "600"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_bookTicker.json",
            sha256: "639a6be3e69999638a7b666681f1c72679df2497ff312bc23a3148fd69de266a",
            bytes: br#"{
  "symbol": "BTCUSDT",
  "bidPrice": "96534.100000000000000001",
  "bidQty": "1.250000000000000002",
  "askPrice": "96534.200000000000000003",
  "askQty": "0.750000000000000004"
}
"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::BookTicker,
        symbol: "BTC/USDT",
        timestamp: None,
        probes: &[
            ("/bidPrice", "/bid", "96534.100000000000000001", "96534.1"),
            ("/askPrice", "/ask", "96534.200000000000000003", "96534.2"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_bookTicker.json",
            sha256: "d30121ca7194f4ec24b3c1c18bd676d37b2d434da45d186b71cdc31d387492db",
            bytes: br#"{
  "symbol": "ETHUSDT",
  "bidPrice": "3655.000000000000000001",
  "bidQty": "10.000000000000000002",
  "askPrice": "3655.100000000000000003",
  "askQty": "5.500000000000000004",
  "time": 1733356805000,
  "u": 400123456
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::BookTicker,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_805_000),
        probes: &[
            ("/bidPrice", "/bid", "3655.000000000000000001", "3655"),
            ("/askPrice", "/ask", "3655.100000000000000003", "3655.1"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_bookTicker.json",
            sha256: "06d902f2ce68857af8cdfca469d037d6bda8230ed8f1b754fd510755205d9c78",
            bytes: br#"{
  "symbol": "BTCUSD_PERP",
  "pair": "BTCUSD",
  "bidPrice": "96534.500000000000000001",
  "bidQty": "45",
  "askPrice": "96535.000000000000000002",
  "askQty": "30",
  "time": 1733356805100
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::BookTicker,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_805_100),
        probes: &[
            ("/bidPrice", "/bid", "96534.500000000000000001", "96534.5"),
            ("/askPrice", "/ask", "96535.000000000000000002", "96535"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_bookTicker.json",
            sha256: "a224adb165cdb80b0a037a7bf1e604516246b4ce2fd10e1ec7771c6e6aca808a",
            bytes: br#"{
  "symbol": "ETHUSD_PERP",
  "pair": "ETHUSD",
  "bidPrice": "3655.100000000000000001",
  "bidQty": "20",
  "askPrice": "3655.200000000000000002",
  "askQty": "18",
  "time": 1733356805200
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::BookTicker,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_805_200),
        probes: &[
            ("/bidPrice", "/bid", "3655.100000000000000001", "3655.1"),
            ("/askPrice", "/ask", "3655.200000000000000002", "3655.2"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_depth_snapshot.json",
            sha256: "448663d96f8657785e07ed36fd37b23df62e70c2476941df24bdfc186d6d14b6",
            bytes: br#"{
  "lastUpdateId": 1000,
  "bids": [
    [
      "96534.100000000000000001",
      "1.500000000000000002"
    ],
    [
      "96534.000000000000000000",
      "2.000000000000000000"
    ]
  ],
  "asks": [
    [
      "96534.200000000000000003",
      "0.800000000000000004"
    ],
    [
      "96534.300000000000000000",
      "1.100000000000000000"
    ]
  ]
}
"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "BTC/USDT",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "96534.100000000000000001",
            "96534.1",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_depth_snapshot.json",
            sha256: "22d5b00a97df70c9bef6c0461670cb0d74ba97e55071c515f88d56fcf34a77bc",
            bytes: br#"{
  "lastUpdateId": 2000,
  "E": 1733356806000,
  "T": 1733356805995,
  "bids": [
    [
      "3655.000000000000000001",
      "10.000000000000000002"
    ]
  ],
  "asks": [
    [
      "3655.100000000000000003",
      "8.500000000000000004"
    ]
  ]
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "ETH/USDT:USDT",
        timestamp: None,
        probes: &[("/bids/0/0", "/bids/0/0", "3655.000000000000000001", "3655")],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_depth_snapshot.json",
            sha256: "847cfd091f637ad7eaeea7425e6579265454469a63b0a88aed3366852fdf1169",
            bytes: br#"{
  "lastUpdateId": 3000,
  "E": 1733356806100,
  "T": 1733356806090,
  "symbol": "BTCUSD_PERP",
  "pair": "BTCUSD",
  "bids": [
    [
      "96534.500000000000000001",
      "50"
    ]
  ],
  "asks": [
    [
      "96535.000000000000000002",
      "40"
    ]
  ]
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "BTC/USD:BTC",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "96534.500000000000000001",
            "96534.5",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_depth_snapshot.json",
            sha256: "377778e3ac652ebab0afbb6131a1922d998783884a021c67467ea81229791d4a",
            bytes: br#"{
  "lastUpdateId": 4000,
  "E": 1733356806200,
  "T": 1733356806190,
  "symbol": "ETHUSD_PERP",
  "pair": "ETHUSD",
  "bids": [
    [
      "3655.100000000000000001",
      "25"
    ]
  ],
  "asks": [
    [
      "3655.200000000000000002",
      "22"
    ]
  ]
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "ETH/USD:ETH",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "3655.100000000000000001",
            "3655.1",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_markPrice.json",
            sha256: "25a8202cfe7a44734431bee496b3c2d0d02008504946cf8921cacfd855c6a557",
            bytes: br#"{
  "symbol": "BTCUSDT",
  "markPrice": "96534.123456789012345678",
  "indexPrice": "96530.987654321098765432",
  "estimatedSettlePrice": "96532.000000000000000001",
  "lastFundingRate": "-0.000123450000000001",
  "interestRate": "0.00010000",
  "nextFundingTime": 1733385600000,
  "time": 1733356810000
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_810_000),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "96534.123456789012345678",
                "96534.123456789",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "-0.000123450000000001",
                "-0.000123450000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_markPrice.json",
            sha256: "3a94da389aaa42f90ef81e41251cb41cf866a32f2dfec766901e93db223cdb93",
            bytes: br#"{
  "symbol": "ETHUSDT",
  "markPrice": "3655.123456789012345678",
  "indexPrice": "3654.987654321098765432",
  "estimatedSettlePrice": "3655.000000000000000001",
  "lastFundingRate": "0.000100000000000001",
  "interestRate": "0.00010000",
  "nextFundingTime": 1733385600000,
  "time": 1733356810100
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_810_100),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "3655.123456789012345678",
                "3655.1234567890124",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "0.000100000000000001",
                "0.000100000000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_markPrice.json",
            sha256: "66d7d5ac90b281fc305473ce106d103ea26d4a55d92014fce28b5d1b9059e457",
            bytes: br#"{
  "symbol": "BTCUSD_PERP",
  "pair": "BTCUSD",
  "markPrice": "96534.500000000000000001",
  "indexPrice": "96531.250000000000000002",
  "estimatedSettlePrice": "96532.500000000000000000",
  "lastFundingRate": "-0.000050000000000009",
  "interestRate": "0.00010000",
  "nextFundingTime": 1733385600000,
  "time": 1733356810200
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_810_200),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "96534.500000000000000001",
                "96534.5",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "-0.000050000000000009",
                "-0.000050000000000009",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_markPrice.json",
            sha256: "c1a9b6eb5f1c964cb9471b52fa63f31e6265ecc3f8676da8ca99fbbff9186b0e",
            bytes: br#"{
  "symbol": "ETHUSD_PERP",
  "pair": "ETHUSD",
  "markPrice": "3655.125000000000000009",
  "indexPrice": "3654.875000000000000003",
  "estimatedSettlePrice": "3655.000000000000000000",
  "lastFundingRate": "0.000075000000000002",
  "interestRate": "0.00010000",
  "nextFundingTime": 1733385600000,
  "time": 1733356810300
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_810_300),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "3655.125000000000000009",
                "3655.125",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "0.000075000000000002",
                "0.000075000000000002",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_fundingRate.json",
            sha256: "772e932c2ac38f4db0dfa2de7b21ebca2fbbf1ae4924326a6edac657625c0299",
            bytes: br#"[
  {
    "symbol": "BTCUSDT",
    "fundingTime": 1733356800000,
    "fundingRate": "-0.000123450000000001",
    "markPrice": "96534.123456789012345678"
  }
]
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::FundingRate,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "-0.000123450000000001",
            "-0.000123450000000001",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_fundingRate.json",
            sha256: "70f7df90fe6b815064b1f7bf980306db4e8d857f0ffefa04848aac71d616faba",
            bytes: br#"[
  {
    "symbol": "ETHUSDT",
    "fundingTime": 1733356800000,
    "fundingRate": "0.000100000000000001",
    "markPrice": "3655.123456789012345678"
  }
]
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::FundingRate,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "0.000100000000000001",
            "0.000100000000000001",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_fundingRate.json",
            sha256: "8805d5e10489a668a9e49fba67405b7c4b189ebc39c15612570df759182f0080",
            bytes: br#"[
  {
    "symbol": "BTCUSD_PERP",
    "fundingTime": 1733356800000,
    "fundingRate": "-0.000050000000000009",
    "markPrice": "96534.500000000000000001"
  }
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::FundingRate,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "-0.000050000000000009",
            "-0.000050000000000009",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_fundingRate.json",
            sha256: "b0795fd97bf5fd9350ab03b9db55d0262df9186554f261cd74146230470b2adc",
            bytes: br#"[
  {
    "symbol": "ETHUSD_PERP",
    "fundingTime": 1733356800000,
    "fundingRate": "0.000075000000000002",
    "markPrice": "3655.125000000000000009"
  }
]
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::FundingRate,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "0.000075000000000002",
            "0.000075000000000002",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_openInterest.json",
            sha256: "b07d214f10e26658428010c5d3b421c7e9e665401391add04aa11c8afb8061d9",
            bytes: br#"{
  "symbol": "BTCUSDT",
  "openInterest": "84521.123456789012345678",
  "time": 1733356815000
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_815_000),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "84521.123456789012345678",
            "84521.123456789",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_openInterest.json",
            sha256: "ad1968f4ed9e650c2a8f60002b58cb19f374072f18a72a11b2092d0a96591b33",
            bytes: br#"{
  "symbol": "ETHUSDT",
  "openInterest": "612345.987654321098765432",
  "time": 1733356815100
}
"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_815_100),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "612345.987654321098765432",
            "612345.9876543211",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_openInterest.json",
            sha256: "d8e2f1f892c28f0f2e142c94bcb984defd3c44f593e550debadf7aa2449951ff",
            bytes: br#"{
  "symbol": "BTCUSD_PERP",
  "pair": "BTCUSD",
  "openInterest": "1234567.000000000000000001",
  "contractType": "PERPETUAL",
  "time": 1733356815200
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_815_200),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "1234567.000000000000000001",
            "1234567",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_openInterest.json",
            sha256: "e256f9a036f25b6c4df72ef4dcb1467072827632936ed98af04ccf2904820739",
            bytes: br#"{
  "symbol": "ETHUSD_PERP",
  "pair": "ETHUSD",
  "openInterest": "987654.500000000000000003",
  "contractType": "PERPETUAL",
  "time": 1733356815300
}
"#,
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_815_300),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "987654.500000000000000003",
            "987654.5",
        )],
    },
];

const WS_DEPTH_SEQUENCE: Fixture = Fixture {
    name: "spot_BTCUSDT_depth_diff_sequence.json",
    sha256: "1ac78e9f9ccac31f4409c339ebabb74789d7aa7be57814cb3625aed791828328",
    bytes: br#"{
  "ws_valid_frame": {
    "e": "depthUpdate",
    "E": 1733356806000,
    "s": "BTCUSDT",
    "U": 1000,
    "u": 1002,
    "b": [
      [
        "96534.100000000000000001",
        "1.750000000000000005"
      ]
    ],
    "a": [
      [
        "96534.200000000000000003",
        "0.000000000000000000"
      ]
    ]
  },
  "ws_gap_frame": {
    "e": "depthUpdate",
    "E": 1733356807000,
    "s": "BTCUSDT",
    "U": 1005,
    "u": 1008,
    "b": [
      [
        "96533.900000000000000000",
        "3.0"
      ]
    ],
    "a": []
  },
  "ws_duplicate_equivalent_price_frame": {
    "e": "depthUpdate",
    "E": 1733356808000,
    "s": "BTCUSDT",
    "U": 1009,
    "u": 1010,
    "b": [
      [
        "100.0",
        "1.0"
      ],
      [
        "100.00",
        "2.0"
      ]
    ],
    "a": []
  }
}
"#,
};

// multichannel-capture-20261020.json 的 body 字符串按归档 body_sha256 配对。
const ARCHIVED_REST: &[ReplayCase] = &[
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binance.vision/api/v3/klines?interval=1m&limit=1&symbol=BTCUSDT",
            sha256: "9e4a675c6341ddbcd9ae6731feb59a076308ac434907e2af2614b57ac9e7f12a",
            bytes: br#"[[1792459380000,"81479.28000000","81479.29000000","81472.83000000","81472.83000000","0.00578000",1792459439999,"470.92667370",8,"0.00078000","63.55191120","0"]]"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USDT",
        timestamp: Some(1_792_459_380_000),
        probes: &[
            ("/0/4", "/4", "81472.83000000", "81472.83"),
            ("/0/5", "/5", "0.00578000", "0.00578"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binance.vision/api/v3/ticker/24hr?symbol=BTCUSDT",
            sha256: "5d5233936870ef97bc3b2cc1d9d847b4e1c6be4a045611a1498e4a1642d1f744",
            bytes: br#"{"symbol":"BTCUSDT","priceChange":"-1055.50000000","priceChangePercent":"-1.279","weightedAvgPrice":"82308.03997527","prevClosePrice":"82498.00000000","lastPrice":"81442.51000000","lastQty":"0.00100000","bidPrice":"81442.50000000","bidQty":"0.82879000","askPrice":"81442.51000000","askQty":"20.62796000","openPrice":"82498.01000000","highPrice":"84601.88000000","lowPrice":"67549.95000000","volume":"680.26892000","quoteVolume":"55991601.46129170","openTime":1792373004254,"closeTime":1792459404254,"firstId":856000,"lastId":925929,"count":69930}"#,
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Ticker24h,
        symbol: "BTC/USDT",
        timestamp: Some(1_792_459_404_254),
        probes: &[
            ("/lastPrice", "/last", "81442.51000000", "81442.51"),
            ("/volume", "/baseVolume", "680.26892000", "680.26892"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binancefuture.com/fapi/v1/ticker/24hr?symbol=BTCUSDT",
            sha256: "55e84da7711a4e0ad7dd7f71b1b4553f971abb39c9bb973ae46d6c60de047045",
            bytes: br#"{"closeTime":1792459403795,"count":245950,"firstId":548596681,"highPrice":"83000.00","lastId":548842631,"lastPrice":"81407.50","lastQty":"0.0098","lowPrice":"81215.30","openPrice":"82439.30","openTime":1792372980000,"priceChange":"-1031.80","priceChangePercent":"-1.252","quoteVolume":"45725245694.09","symbol":"BTCUSDT","volume":"554455.2784","weightedAvgPrice":"82468.77"}"#,
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Ticker24h,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_792_459_403_795),
        probes: &[
            ("/lastPrice", "/last", "81407.50", "81407.5"),
            ("/volume", "/baseVolume", "554455.2784", "554455.2784"),
        ],
    },
];
