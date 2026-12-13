//! [INPUT]: 依赖 Binance 三个 REST Core 与本机 HTTP 回放服务
//! [OUTPUT]: 验证 REST wire 与解压后双边界收据、异常响应、gzip 解压上限和实例隔离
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
    body: &[u8],
    content_encoding: &[&[u8]],
    expected_path: &str,
) -> (Value, JoinHandle<()>) {
    let (host, server) = serve_response(
        status,
        body,
        content_encoding,
        &format!("GET {expected_path} HTTP/1.1"),
        Some("gzip"),
        None,
    )
    .await;
    let urls = Value::from(json!({"api": {
        "public": format!("{host}/api/v3"),
        "fapiPublic": format!("{host}/fapi/v1"),
        "dapiPublic": format!("{host}/dapi/v1")
    }}));
    (urls, server)
}

async fn serve_response(
    status: &str,
    body: &[u8],
    content_encoding: &[&[u8]],
    request_line: &str,
    expected_accept_encoding: Option<&str>,
    expected_range: Option<&str>,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let mut response = format!("HTTP/1.1 {status}\r\n").into_bytes();
    for value in content_encoding {
        response.extend_from_slice(b"Content-Encoding: ");
        response.extend_from_slice(value);
        response.extend_from_slice(b"\r\n");
    }
    response.extend_from_slice(
        format!(
            "Content-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .as_bytes(),
    );
    response.extend_from_slice(body);
    let request_line = request_line.to_owned();
    let expected_accept_encoding = expected_accept_encoding.map(str::to_owned);
    let expected_range = expected_range.map(str::to_owned);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut lines = (&mut stream).lines();
        assert_eq!(lines.next_line().await.unwrap().unwrap(), request_line);
        let mut accept_encoding = None;
        let mut range = None;
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let header = if name.eq_ignore_ascii_case("accept-encoding") {
                    &mut accept_encoding
                } else if name.eq_ignore_ascii_case("range") {
                    &mut range
                } else {
                    continue;
                };
                assert!(header.replace(value.trim().to_owned()).is_none());
            }
        }
        assert_eq!(accept_encoding, expected_accept_encoding);
        assert_eq!(range, expected_range);
        stream.get_mut().write_all(&response).await.unwrap();
    });
    (host, server)
}

#[derive(Debug)]
struct Receipt {
    kind: RawResponseKind,
    bytes: Vec<u8>,
    digest: [u8; 32],
    content_encoding: Vec<Vec<u8>>,
}

type Receipts = Arc<Mutex<Vec<Receipt>>>;

fn recorder() -> (RawResponseHook, Receipts) {
    let receipts = Receipts::default();
    let output = Arc::clone(&receipts);
    (
        Arc::new(move |kind, raw| {
            output.lock().unwrap().push(Receipt {
                kind,
                bytes: raw.bytes().to_vec(),
                digest: raw.sha256(),
                content_encoding: raw.content_encoding().map(<[u8]>::to_vec).collect(),
            });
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
    let (body, encoding): (&[u8], &[&[u8]]) = if gzip {
        (GZIP_DEPTH, &[b"gzip"])
    } else {
        (DEPTH, &[])
    };
    let (urls, server) = serve_once("200 OK", body, encoding, path).await;
    exchange.urls = urls;
    let parsed = exchange.call_method(Value::from(method), &[]).await;
    server.await.unwrap();
    assert_eq!(
        parsed.as_map().unwrap()["lastUpdateId"].as_i64(),
        Some(9_007_199_254_740_993)
    );

    let receipts = receipts.lock().unwrap();
    let [receipt] = receipts.as_slice() else {
        panic!("{receipts:?}")
    };
    assert_eq!(receipt.kind, RawResponseKind::Rest { status: 200 });
    assert_eq!(receipt.bytes, DEPTH);
    assert_eq!(receipt.content_encoding, encoding);
    let digest_hex = receipt
        .digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        digest_hex,
        "9989f85c12a06427781c6bceb4d0874670fc51ab7069d4d2e5a26c9c330b038a"
    );
    let raw = RawPayload::new(&receipt.bytes);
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
    let (urls, server) = serve_once("200 OK", GZIP_DEPTH, &[b"gzip"], "/api/v3/depth").await;
    let mut exchange = Binance::new(None);
    exchange.urls = urls;
    let (wire_hook, wire_receipts) = recorder();
    exchange.set_raw_rest_wire_hook(Some(wire_hook));
    exchange.set_raw_response_hook(Some(Arc::new(|kind, raw| {
        assert_eq!(kind, RawResponseKind::Rest { status: 200 });
        assert_eq!(raw.bytes(), DEPTH);
        panic!("failed to record REST receipt");
    })));
    let result = call_typed(exchange.public_get_depth(&[])).await;
    let error = result.expect_err("a failed hook must prevent the decoded response");
    assert!(error.to_string().contains("failed to record REST receipt"));
    server.await.unwrap();
    let wire_receipts = wire_receipts.lock().unwrap();
    assert_eq!(wire_receipts.len(), 1);
    assert_eq!(wire_receipts[0].bytes, GZIP_DEPTH);
}

#[tokio::test]
async fn binance_rest_wire_hook_panic_stops_before_gzip_decode() {
    for wire in [GZIP_DEPTH, b"invalid gzip"] {
        let (urls, server) = serve_once("200 OK", wire, &[b"gzip"], "/api/v3/depth").await;
        let mut exchange = Binance::new(None);
        exchange.urls = urls;
        exchange.set_raw_rest_wire_hook(Some(Arc::new(move |kind, raw| {
            assert_eq!(kind, RawResponseKind::Rest { status: 200 });
            assert_eq!(raw.bytes(), wire);
            panic!("failed to record REST wire receipt");
        })));
        let (body_hook, body_receipts) = recorder();
        exchange.set_raw_response_hook(Some(body_hook));
        let result = call_typed(exchange.public_get_depth(&[])).await;
        server.await.unwrap();
        let error = result.expect_err("the wire hook failed before gzip validation");
        assert!(error
            .to_string()
            .contains("failed to record REST wire receipt"));
        assert!(body_receipts.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn binance_rest_captures_gzip_wire_then_decoded_body() {
    let mut exchange = Binance::new(None);
    let (hook, receipts) = recorder();
    exchange.set_raw_rest_wire_hook(Some(Arc::clone(&hook)));
    exchange.set_raw_response_hook(Some(hook));
    let (urls, server) = serve_once(
        "200 OK",
        GZIP_DEPTH,
        &[b"identity", b"GZip"],
        "/api/v3/depth",
    )
    .await;
    exchange.urls = urls;
    let parsed = call_typed(exchange.public_get_depth(&[])).await.unwrap();
    server.await.unwrap();
    assert_eq!(
        parsed.as_map().unwrap()["lastUpdateId"].as_i64(),
        Some(9_007_199_254_740_993)
    );

    let receipts = receipts.lock().unwrap();
    let [wire, decoded] = receipts.as_slice() else {
        panic!("{receipts:?}")
    };
    for receipt in [wire, decoded] {
        assert_eq!(receipt.kind, RawResponseKind::Rest { status: 200 });
        assert_eq!(
            receipt.content_encoding,
            [b"identity".to_vec(), b"GZip".to_vec()]
        );
    }
    assert_eq!(wire.bytes, GZIP_DEPTH);
    assert_eq!(wire.digest, RawPayload::new(GZIP_DEPTH).sha256());
    let headers = exchange.last_response_headers.as_map().unwrap();
    assert_eq!(headers["content-encoding"].as_str(), Some("identity, GZip"));
    assert_eq!(
        headers["content-length"].as_str(),
        Some(GZIP_DEPTH.len().to_string().as_str())
    );
    assert_eq!(decoded.bytes, DEPTH);
    let json = RawPayload::new(&decoded.bytes).json().unwrap();
    assert_eq!(
        json.pointer("/bids/0/0")
            .unwrap()
            .decimal_lexeme()
            .as_deref(),
        Some("9.87654321098765432100E+4")
    );
    assert_eq!(
        json.pointer("/bids/0/1")
            .unwrap()
            .decimal_lexeme()
            .as_deref(),
        Some("1.000")
    );
}

async fn assert_encoding_error(wire: &[u8], encoding: &[&[u8]], expected_message: &str) {
    let mut exchange = Binance::new(None);
    let (hook, receipts) = recorder();
    exchange.set_raw_rest_wire_hook(Some(Arc::clone(&hook)));
    exchange.set_raw_response_hook(Some(hook));
    let (urls, server) = serve_once("200 OK", wire, encoding, "/api/v3/depth").await;
    exchange.urls = urls;
    let result = call_typed(exchange.public_get_depth(&[])).await;
    server.await.unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.kind, "BadResponse");
    assert_eq!(error.message, expected_message);
    let receipts = receipts.lock().unwrap();
    let [receipt] = receipts.as_slice() else {
        panic!("expected only the wire receipt: {receipts:?}");
    };
    assert_eq!(receipt.kind, RawResponseKind::Rest { status: 200 });
    assert_eq!(receipt.content_encoding, encoding);
    assert_eq!(receipt.bytes, wire);
}

async fn assert_gzip_error(wire: &[u8], expected_message: &str) {
    assert_encoding_error(wire, &[b"gzip"], expected_message).await;
}

#[tokio::test]
async fn binance_rest_rejects_unsupported_content_encodings_after_wire_receipt() {
    for encoding in [
        &[b"br".as_slice()][..],
        &[b"deflate"],
        &[b"zstd"],
        &[b"gzip, gzip"],
        &[b"gzip", b"gzip"],
    ] {
        assert_encoding_error(GZIP_DEPTH, encoding, "unsupported HTTP Content-Encoding").await;
    }
    assert_encoding_error(GZIP_DEPTH, &[b"gz\xffip"], "invalid HTTP Content-Encoding").await;
}

#[tokio::test]
async fn binance_rest_decodes_content_encoding_aliases_and_multiple_gzip_members() {
    const GZIP_SPACE: &[u8] =
        b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x53\x00\x00\x45\xcf\x6c\xe9\x01\x00\x00\x00";
    let wire = [GZIP_DEPTH, GZIP_SPACE].concat();
    let expected_body = [DEPTH, b" "].concat();
    for encoding in [b"x-gzip".as_slice(), b"gzip, identity", b"GzIp"] {
        let (urls, server) = serve_once("200 OK", &wire, &[encoding], "/api/v3/depth").await;
        let mut exchange = Binance::new(None);
        exchange.urls = urls;
        let (hook, receipts) = recorder();
        exchange.set_raw_rest_wire_hook(Some(Arc::clone(&hook)));
        exchange.set_raw_response_hook(Some(hook));
        let parsed = call_typed(exchange.public_get_depth(&[])).await.unwrap();
        server.await.unwrap();
        assert_eq!(
            parsed.as_map().unwrap()["lastUpdateId"].as_i64(),
            Some(9_007_199_254_740_993)
        );
        let receipts = receipts.lock().unwrap();
        let [wire_receipt, body_receipt] = receipts.as_slice() else {
            panic!("expected wire and body receipts: {receipts:?}");
        };
        for receipt in [wire_receipt, body_receipt] {
            assert_eq!(receipt.kind, RawResponseKind::Rest { status: 200 });
            assert_eq!(receipt.content_encoding, [encoding]);
        }
        assert_eq!(wire_receipt.bytes, wire);
        assert_eq!(body_receipt.bytes, expected_body);
    }
}

#[tokio::test]
async fn binance_rest_rejects_malformed_gzip() {
    assert_gzip_error(b"", "invalid gzip response body").await;
    let mut bad_crc = GZIP_DEPTH.to_vec();
    let crc_offset = bad_crc.len() - 8;
    bad_crc[crc_offset] ^= 1;
    assert_gzip_error(&bad_crc, "invalid gzip response body").await;
    assert_gzip_error(
        &GZIP_DEPTH[..GZIP_DEPTH.len() - 1],
        "invalid gzip response body",
    )
    .await;
    let mut trailing_garbage = GZIP_DEPTH.to_vec();
    trailing_garbage.extend_from_slice(b"garbage");
    assert_gzip_error(&trailing_garbage, "invalid gzip response body").await;
}

#[tokio::test]
async fn binance_rest_rejects_gzip_over_decoded_size_limit() {
    // Each gzip member expands to 64 KiB of JSON whitespace. The final member
    // crosses the 64 MiB budget while leaving a valid JSON document if decoded.
    const GZIP_SPACES: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xed\xc1\x81\x00\x00\x00\x00\x80\x20\x95\xfd\x29\x17\xa9\
        \x0a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6a\x94\x19\x2c\xb4\x00\x00\x01\x00";
    let mut wire = GZIP_SPACES.repeat(1024);
    wire.extend_from_slice(GZIP_DEPTH);
    assert_gzip_error(&wire, "gzip response exceeds 67108864 decoded bytes").await;
}

#[tokio::test]
async fn binance_rest_admission_and_server_see_same_encoding_and_range() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut exchange = Binance::new(None);
    for (headers, encoding, range) in [
        (&[][..], Some("gzip"), None),
        (
            &[("Accept-Encoding", "identity")][..],
            Some("identity"),
            None,
        ),
        (&[("Range", "bytes=0-9")][..], None, Some("bytes=0-9")),
        (
            &[("Accept-Encoding", "identity"), ("Range", "bytes=0-9")][..],
            Some("identity"),
            Some("bytes=0-9"),
        ),
    ] {
        let (host, server) =
            serve_response("200 OK", DEPTH, &[], "GET /depth HTTP/1.1", encoding, range).await;
        let admitted = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&admitted);
        exchange.set_rest_send_hook(Some(Arc::new(move |request| {
            for (name, value) in [("accept-encoding", encoding), ("range", range)] {
                let mut values = request.headers().get_all(name).iter();
                assert_eq!(values.next().map(|value| value.to_str().unwrap()), value);
                assert!(values.next().is_none());
            }
            observed.store(true, Ordering::Relaxed);
            Ok(())
        })));
        let headers = headers
            .iter()
            .map(|&(key, value)| (key.into(), value.into()))
            .collect();
        exchange
            .fetch_typed(&format!("{host}/depth"), "GET", headers, None)
            .await
            .unwrap();
        server.await.unwrap();
        assert!(admitted.load(Ordering::Relaxed));
    }
}

#[tokio::test]
async fn binance_rest_accepts_bodyless_gzip_responses() {
    let mut exchange = Binance::new(None);
    for (method, status_line, status) in [
        ("HEAD", "200 OK", 200),
        ("GET", "204 No Content", 204),
        ("GET", "304 Not Modified", 304),
    ] {
        let (hook, receipts) = recorder();
        exchange.set_raw_rest_wire_hook(Some(Arc::clone(&hook)));
        exchange.set_raw_response_hook(Some(hook));
        let (host, server) = serve_response(
            status_line,
            b"",
            &[b"gzip"],
            &format!("{method} /depth HTTP/1.1"),
            Some("gzip"),
            None,
        )
        .await;
        let result = exchange
            .fetch_typed(&format!("{host}/depth"), method, Default::default(), None)
            .await;
        server.await.unwrap();
        assert_eq!(result.unwrap().as_str(), Some(""));
        let receipts = receipts.lock().unwrap();
        assert_eq!(receipts.len(), 2);
        for receipt in receipts.iter() {
            assert_eq!(receipt.kind, RawResponseKind::Rest { status });
            assert_eq!(receipt.content_encoding, [b"gzip"]);
            assert!(receipt.bytes.is_empty());
        }
    }
}

#[tokio::test]
async fn binance_rest_preserves_http_error_kind_for_empty_gzip() {
    let mut exchange = Binance::new(None);
    for (status_line, status, guarded, error_kind) in [
        ("418 I'm a teapot", 418, false, "DDoSProtection"),
        ("429 Too Many Requests", 429, false, "DDoSProtection"),
        ("429 Too Many Requests", 429, true, "RateLimitExceeded"),
        (
            "503 Service Unavailable",
            503,
            false,
            "ExchangeNotAvailable",
        ),
    ] {
        // Admission has its own 429 classification before Binance's error handler.
        if guarded {
            exchange.set_rest_send_hook(Some(Arc::new(|_| Ok(()))));
        } else {
            exchange.set_rest_send_hook(None);
        }
        let (hook, receipts) = recorder();
        exchange.set_raw_rest_wire_hook(Some(Arc::clone(&hook)));
        exchange.set_raw_response_hook(Some(hook));
        let (urls, server) = serve_once(status_line, b"", &[b"gzip"], "/api/v3/depth").await;
        exchange.urls = urls;
        let result = call_typed(exchange.public_get_depth(&[])).await;
        server.await.unwrap();
        assert_eq!(result.unwrap_err().kind, error_kind);
        let receipts = receipts.lock().unwrap();
        assert_eq!(receipts.len(), 2);
        for receipt in receipts.iter() {
            assert_eq!(receipt.kind, RawResponseKind::Rest { status });
            assert_eq!(receipt.content_encoding, [b"gzip"]);
            assert!(receipt.bytes.is_empty());
        }
    }
}

#[tokio::test]
async fn binance_rest_wire_hook_is_per_instance_and_can_be_removed() {
    let mut exchange = Binance::new(None);
    let mut separate = Binance::new(None);
    let (wire_hook, wire_receipts) = recorder();
    let (body_hook, body_receipts) = recorder();
    exchange.set_raw_rest_wire_hook(Some(wire_hook));
    exchange.set_raw_response_hook(Some(body_hook));

    for instance in [&mut exchange, &mut separate] {
        let (urls, server) = serve_once("200 OK", GZIP_DEPTH, &[b"gzip"], "/api/v3/depth").await;
        instance.urls = urls;
        call_typed(instance.public_get_depth(&[])).await.unwrap();
        server.await.unwrap();
    }
    exchange.set_raw_rest_wire_hook(None);
    let (urls, server) = serve_once("200 OK", GZIP_DEPTH, &[b"gzip"], "/api/v3/depth").await;
    exchange.urls = urls;
    call_typed(exchange.public_get_depth(&[])).await.unwrap();
    server.await.unwrap();

    let wire_receipts = wire_receipts.lock().unwrap();
    assert_eq!(wire_receipts.len(), 1);
    assert_eq!(wire_receipts[0].bytes, GZIP_DEPTH);
    let body_receipts = body_receipts.lock().unwrap();
    assert_eq!(body_receipts.len(), 2);
    assert!(body_receipts.iter().all(|receipt| receipt.bytes == DEPTH));
}

#[tokio::test]
async fn binance_rest_captures_invalid_utf8_and_http_errors_with_opt_in_isolation() {
    const INVALID: &[u8] = b"{\"broken\":\xff";
    const RATE_LIMIT: &[u8] = b"{\"code\":-1003,\"msg\":\"Too many requests\"}\n";
    let (hook, receipts) = recorder();
    let mut exchange = Binance::new(None);
    exchange.set_raw_response_hook(Some(hook));

    let (urls, server) = serve_once("200 OK", INVALID, &[], "/api/v3/depth").await;
    exchange.urls = urls;
    assert!(exchange.public_get_depth(&[]).await.as_str().is_some());
    server.await.unwrap();

    let (urls, server) =
        serve_once("429 Too Many Requests", RATE_LIMIT, &[], "/api/v3/depth").await;
    exchange.urls = urls;
    assert!(call_typed(exchange.public_get_depth(&[])).await.is_err());
    server.await.unwrap();

    let (urls, server) = serve_once("200 OK", DEPTH, &[], "/api/v3/depth").await;
    let mut separate = Binance::new(None);
    separate.urls = urls;
    separate.public_get_depth(&[]).await;
    server.await.unwrap();

    exchange.set_raw_response_hook(None);
    let (urls, server) = serve_once("200 OK", DEPTH, &[], "/api/v3/depth").await;
    exchange.urls = urls;
    exchange.public_get_depth(&[]).await;
    server.await.unwrap();

    {
        let receipts = receipts.lock().unwrap();
        assert_eq!(receipts.len(), 2);
        assert_eq!(receipts[0].kind, RawResponseKind::Rest { status: 200 });
        assert_eq!(receipts[0].bytes, INVALID);
        assert!(RawPayload::new(&receipts[0].bytes).json().is_err());
        assert_eq!(receipts[1].kind, RawResponseKind::Rest { status: 429 });
        assert_eq!(receipts[1].bytes, RATE_LIMIT);
    }

    // M1 对照：带 UTF-8 BOM 的 JSON 在关闭与开启 hook 时返回一致解析结果，hook 收到含 BOM 完整原字节。
    const BOM_DEPTH: &[u8] = b"\xEF\xBB\xBF{\"lastUpdateId\":9007199254740993,\"bids\":[[\"1.000000000000000001\",\"2\"]],\"asks\":[]}";
    let (urls, server) = serve_once("200 OK", BOM_DEPTH, &[], "/api/v3/depth").await;
    let mut off_exchange = Binance::new(None);
    off_exchange.urls = urls;
    let decoded_off = off_exchange.public_get_depth(&[]).await;
    server.await.unwrap();

    let (bom_hook, bom_receipts) = recorder();
    let (urls, server) = serve_once("200 OK", BOM_DEPTH, &[], "/api/v3/depth").await;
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
    assert_eq!(bom_receipts[0].kind, RawResponseKind::Rest { status: 200 });
    assert_eq!(bom_receipts[0].bytes, BOM_DEPTH);
    let raw = RawPayload::new(&bom_receipts[0].bytes);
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
