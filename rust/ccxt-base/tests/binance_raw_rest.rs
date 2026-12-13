//! [INPUT]: 依赖 Binance 三个 REST Core 与本机 HTTP 回放服务
//! [OUTPUT]: 验证解码前原文、异常响应和实例隔离
//! [POS]: BC-10 的 REST 传输回归测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(feature = "engine", feature = "binanceusdm", feature = "binancecoinm"))]

use ccxt_base::exchanges::{
    binance::Binance, binancecoinm::Binancecoinm, binanceusdm::Binanceusdm,
};
use ccxt_base::runtime::call_typed;
use ccxt_base::{ExchangeRuntime, RawPayload, RawResponseHook, RawResponseKind, Value};
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const DEPTH: &[u8] = b" \n{\"lastUpdateId\":9007199254740993,\"bids\":[[9.87654321098765432100E+4,\"1.000\"]],\"asks\":[],\"label\":\"\xe9\x98\xb6\"}\r\n";
const GZIP_DEPTH: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xffS\xe0\xaaV\xcaI,.\t-HI,I\xf5LQ\xb2\xb24007\xb4\xb4425171\xb0\xb44\xd6QJ\xcaL)V\xb2\x8a\x8e\xb6\xd4\xb307351624\xb0\x84\xb3\x0c\\\xb5Mt\x94\x0c\xf5\x0c\x0c\x0c\x94bcu\x94\x12\x8b\xb3A\x8a\x81\xac\x9c\xc4\xa4\xd4\x1c%+\xa5\x973\xb6)\xd5\xf2r\x01\x00H\xb5\xed\rj\x00\x00\x00";

async fn serve_once(
    status: &str,
    body: &'static [u8],
    gzip: bool,
    expected_path: &'static str,
) -> (Value, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let urls = Value::from(json!({"api": {
        "public": format!("{host}/api/v3"),
        "fapiPublic": format!("{host}/fapi/v1"),
        "dapiPublic": format!("{host}/dapi/v1")
    }}));
    let encoding = if gzip {
        "Content-Encoding: gzip\r\n"
    } else {
        ""
    };
    let headers = format!(
        "HTTP/1.1 {status}\r\n{encoding}Content-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut lines = (&mut stream).lines();
        assert_eq!(
            lines.next_line().await.unwrap().unwrap(),
            format!("GET {expected_path} HTTP/1.1")
        );
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
        }
        stream
            .get_mut()
            .write_all(headers.as_bytes())
            .await
            .unwrap();
        stream.get_mut().write_all(body).await.unwrap();
    });
    (urls, server)
}

type Receipts = Arc<Mutex<Vec<(RawResponseKind, Vec<u8>, [u8; 32])>>>;

fn recorder() -> (RawResponseHook, Receipts) {
    let receipts = Receipts::default();
    let output = Arc::clone(&receipts);
    (
        Arc::new(move |kind, raw| {
            output
                .lock()
                .unwrap()
                .push((kind, raw.bytes().to_vec(), raw.sha256()));
        }),
        receipts,
    )
}

async fn assert_depth(
    mut exchange: impl ExchangeRuntime,
    method: &str,
    path: &'static str,
    gzip: bool,
) {
    let (hook, receipts) = recorder();
    exchange.set_raw_response_hook(Some(hook));
    let body = if gzip { GZIP_DEPTH } else { DEPTH };
    let (urls, server) = serve_once("200 OK", body, gzip, path).await;
    exchange.urls = urls;
    let parsed = exchange.call_method(Value::from(method), &[]).await;
    server.await.unwrap();
    assert_eq!(
        parsed.as_map().unwrap()["lastUpdateId"].as_i64(),
        Some(9_007_199_254_740_993)
    );

    let receipts = receipts.lock().unwrap();
    let [(kind, bytes, digest)] = receipts.as_slice() else {
        panic!("{receipts:?}")
    };
    assert_eq!(*kind, RawResponseKind::Rest { status: 200 });
    assert_eq!(bytes, DEPTH);
    let digest_hex = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        digest_hex,
        "9989f85c12a06427781c6bceb4d0874670fc51ab7069d4d2e5a26c9c330b038a"
    );
    let raw = RawPayload::new(bytes);
    assert!(raw.as_utf8().unwrap().contains('阶'));
    assert_eq!(
        raw.json().unwrap().pointer("/bids/0/0").unwrap().lexeme(),
        "9.87654321098765432100E+4"
    );
}

#[tokio::test]
async fn binance_rest_captures_each_product_line_before_decode() {
    assert_depth(
        Binance::new(None),
        "public_get_depth",
        "/api/v3/depth",
        false,
    )
    .await;
    assert_depth(
        Binanceusdm::new(None),
        "fapi_public_get_depth",
        "/fapi/v1/depth",
        true,
    )
    .await;
    assert_depth(
        Binancecoinm::new(None),
        "dapi_public_get_depth",
        "/dapi/v1/depth",
        false,
    )
    .await;
}

#[tokio::test]
async fn binance_rest_propagates_raw_hook_failure_before_returning_market_data() {
    let (urls, server) = serve_once("200 OK", DEPTH, false, "/api/v3/depth").await;
    let mut exchange = Binance::new(None);
    exchange.urls = urls;
    exchange.set_raw_response_hook(Some(Arc::new(|kind, raw| {
        assert_eq!(kind, RawResponseKind::Rest { status: 200 });
        assert_eq!(raw.bytes(), DEPTH);
        panic!("failed to record REST receipt");
    })));
    let result = call_typed(exchange.public_get_depth(&[])).await;
    let error = result.expect_err("a failed hook must prevent the decoded response");
    assert!(error.to_string().contains("failed to record REST receipt"));
    server.await.unwrap();
}

#[tokio::test]
async fn binance_rest_captures_invalid_utf8_and_http_errors_with_opt_in_isolation() {
    const INVALID: &[u8] = b"{\"broken\":\xff";
    const RATE_LIMIT: &[u8] = b"{\"code\":-1003,\"msg\":\"Too many requests\"}\n";
    let (hook, receipts) = recorder();
    let mut exchange = Binance::new(None);
    exchange.set_raw_response_hook(Some(hook));

    let (urls, server) = serve_once("200 OK", INVALID, false, "/api/v3/depth").await;
    exchange.urls = urls;
    assert!(exchange.public_get_depth(&[]).await.as_str().is_some());
    server.await.unwrap();

    let (urls, server) =
        serve_once("429 Too Many Requests", RATE_LIMIT, false, "/api/v3/depth").await;
    exchange.urls = urls;
    assert!(call_typed(exchange.public_get_depth(&[])).await.is_err());
    server.await.unwrap();

    let (urls, server) = serve_once("200 OK", DEPTH, false, "/api/v3/depth").await;
    let mut separate = Binance::new(None);
    separate.urls = urls;
    separate.public_get_depth(&[]).await;
    server.await.unwrap();

    exchange.set_raw_response_hook(None);
    let (urls, server) = serve_once("200 OK", DEPTH, false, "/api/v3/depth").await;
    exchange.urls = urls;
    exchange.public_get_depth(&[]).await;
    server.await.unwrap();

    {
        let receipts = receipts.lock().unwrap();
        assert_eq!(receipts.len(), 2);
        assert_eq!(receipts[0].0, RawResponseKind::Rest { status: 200 });
        assert_eq!(receipts[0].1, INVALID);
        assert!(RawPayload::new(&receipts[0].1).json().is_err());
        assert_eq!(receipts[1].0, RawResponseKind::Rest { status: 429 });
        assert_eq!(receipts[1].1, RATE_LIMIT);
    }

    // M1 对照：带 UTF-8 BOM 的 JSON 在关闭与开启 hook 时返回一致解析结果，hook 收到含 BOM 完整原字节。
    const BOM_DEPTH: &[u8] = b"\xEF\xBB\xBF{\"lastUpdateId\":9007199254740993,\"bids\":[[\"1.000000000000000001\",\"2\"]],\"asks\":[]}";
    let (urls, server) = serve_once("200 OK", BOM_DEPTH, false, "/api/v3/depth").await;
    let mut off_exchange = Binance::new(None);
    off_exchange.urls = urls;
    let decoded_off = off_exchange.public_get_depth(&[]).await;
    server.await.unwrap();

    let (bom_hook, bom_receipts) = recorder();
    let (urls, server) = serve_once("200 OK", BOM_DEPTH, false, "/api/v3/depth").await;
    let mut on_exchange = Binance::new(None);
    on_exchange.set_raw_response_hook(Some(bom_hook));
    on_exchange.urls = urls;
    let decoded_on = on_exchange.public_get_depth(&[]).await;
    server.await.unwrap();

    assert_eq!(decoded_off, decoded_on);
    assert_eq!(
        decoded_on.as_map().unwrap()["lastUpdateId"].as_i64(),
        Some(9_007_199_254_740_993)
    );
    let bom_receipts = bom_receipts.lock().unwrap();
    assert_eq!(bom_receipts.len(), 1);
    assert_eq!(bom_receipts[0].0, RawResponseKind::Rest { status: 200 });
    assert_eq!(bom_receipts[0].1, BOM_DEPTH);
    let raw = RawPayload::new(&bom_receipts[0].1);
    let info = raw
        .json()
        .expect("the recorded REST body must be readable losslessly");
    assert_eq!(info.lexeme().as_bytes(), &BOM_DEPTH[3..]);
    assert_eq!(
        info.pointer("/bids/0/0")
            .unwrap()
            .decimal_lexeme()
            .as_deref(),
        Some("1.000000000000000001")
    );
}
