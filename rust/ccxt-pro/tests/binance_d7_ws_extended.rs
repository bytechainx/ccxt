//! [INPUT]: 依赖 ccxt-pro 顶层导出、Binance 三类 Pro Core 与本机回环夹具
//! [OUTPUT]: 验证 D-7 的逐流许可、无损解析、原始帧保真、深度流隔离、快照门禁与发送溢出
//! [POS]: BC-10 的 Binance Pro 传输边界扩展回归测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![cfg(all(feature = "binance", feature = "binanceusdm", feature = "binancecoinm"))]

use ccxt_base::pro::ws_client::{get_client, ClientState};
use ccxt_pro::pro::{self, binanceusdm::Binanceusdm};
use ccxt_pro::{
    get_value, BinanceLossless, BinanceMarketData, ExchangeError, ExchangeRuntime, RawPayload,
    RawResponseKind, Value, WsSendHook,
};
use futures::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value as Json};
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

const TIMEOUT: Duration = Duration::from_secs(5);

type LoopbackWs = WebSocketStream<TcpStream>;

fn subscribe(stream: &str, id: u64) -> Json {
    json!({"method": "SUBSCRIBE", "params": [stream], "id": id})
}

fn watch_command<'a>(
    exchange: &'a mut Binanceusdm,
    url: &str,
    hash: &str,
    command: &Json,
) -> impl Future<Output = Value> + Send + 'a {
    let hashes = vec![hash.to_owned()];
    exchange.ws_run(
        url.to_owned(),
        hashes.clone(),
        Value::from(command.clone()),
        hashes,
        Value::Null,
    )
}

async fn expect_unsettled_watch<T>(
    watch: impl Future<Output = Value>,
    peer: impl Future<Output = T>,
) -> T {
    tokio::select! {
        result = watch => panic!("收到行情前 watch 已结算：{result:?}"),
        observed = peer => observed,
    }
}

async fn read_command(peer: &mut LoopbackWs) -> Json {
    let text = peer.next().await.unwrap().unwrap().into_text().unwrap();
    serde_json::from_str(&text).unwrap()
}

async fn connect_watch(
    exchange: &mut Binanceusdm,
    listener: &TcpListener,
    url: &str,
    hash: &str,
    command: &Json,
) -> (Arc<ClientState>, LoopbackWs) {
    let peer = expect_unsettled_watch(watch_command(exchange, url, hash, command), async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut peer = accept_async(socket).await.unwrap();
        assert_eq!(read_command(&mut peer).await, *command);
        peer
    })
    .await;
    // 对端确认发帧后停止 watch，保留真实连接供回放直接检查传输队列。
    let tagged = get_value(&exchange.clients, url);
    let key = get_value(&tagged, "__ws_client_key");
    let client = get_client(key.as_str().unwrap_or(url)).unwrap();
    (client, peer)
}

async fn assert_ws_error(watch: impl Future<Output = Value>, expected: &str) {
    let error = AssertUnwindSafe(watch).catch_unwind().await.unwrap_err();
    let message = error
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| error.downcast_ref::<&str>().copied());
    assert_eq!(message, Some(expected));
}

#[test]
fn pro_binance_cores_expose_lossless_agg_trades() {
    fn assert_agg_trades<T: BinanceLossless>(new: impl FnOnce(Option<Value>) -> T) {
        let exchange = new(None);
        let body = br#" [ {"a":9007199254740995,"f":9007199254740997,"l":9007199254740999,"p":"96534.123456789012345678","q":"0.000000000000000001","T":1700000000001,"m":false} ] "#;
        let replay = exchange
            .parse_market_data_lossless(
                BinanceMarketData::AggTrades,
                RawPayload::new(body),
                None,
                None,
            )
            .unwrap();
        assert_eq!(
            replay.normalized.to_json()[0]["id"].as_str(),
            Some("9007199254740995")
        );
        assert_eq!(replay.raw_lexeme("/0/a"), Some("9007199254740995"));
        assert_eq!(
            replay.raw_lexeme("/0/p"),
            Some(r#""96534.123456789012345678""#)
        );
        assert_eq!(
            replay.decimal_lexeme("/0/p").as_deref(),
            Some("96534.123456789012345678")
        );
        assert_eq!(
            replay.sha256_hex(),
            "937a6e193e8e6bb9b6f5d1e8dbabbc3d965765dd9141377241d5f0a7903915f4"
        );
    }

    assert_agg_trades(pro::binance::Binance::new);
    assert_agg_trades(pro::binanceusdm::Binanceusdm::new);
    assert_agg_trades(pro::binancecoinm::Binancecoinm::new);
}

#[tokio::test]
async fn ws_send_hook_requires_current_permit_for_each_non_depth_stream() {
    timeout(TIMEOUT, async {
        const TRADE: &str = "btcusdt@trade";
        const TICKER: &str = "btcusdt@ticker";
        const DENIED: &str = "[PermissionDenied] non-depth ws not approved";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/market/ws", listener.local_addr().unwrap());
        let mut exchange = Binanceusdm::new(None);
        let approved = Arc::new(Mutex::new(HashSet::new()));
        let permits = Arc::clone(&approved);
        let hook: WsSendHook = Arc::new(move |_, text| {
            let command: Json = serde_json::from_str(text).unwrap();
            if command["method"] == "SUBSCRIBE" {
                let approved = permits.lock().unwrap();
                for stream in command["params"].as_array().unwrap() {
                    let stream = stream.as_str().unwrap();
                    let depth = stream.contains("@depth") || stream.contains("@rpiDepth");
                    if !depth && !approved.contains(stream) {
                        return Err(ExchangeError::new(
                            "PermissionDenied",
                            "non-depth ws not approved",
                        ));
                    }
                }
            }
            Ok(())
        });
        exchange.set_ws_send_hook(Some(hook));

        let control = json!({"method": "LIST_SUBSCRIPTIONS", "id": 0});
        let (client, mut peer) =
            connect_watch(&mut exchange, &listener, &url, "control", &control).await;
        assert_ws_error(
            watch_command(&mut exchange, &url, TRADE, &subscribe(TRADE, 1)),
            DENIED,
        )
        .await;
        // 控制命令在同一发送队列排队。对端先读到它，证明此前没有订阅帧。
        let probe = json!({"method": "LIST_SUBSCRIPTIONS", "id": 2});
        assert!(client.send_text(probe.to_string()));
        assert_eq!(read_command(&mut peer).await, probe);

        approved.lock().unwrap().insert(TRADE);
        let retry = subscribe(TRADE, 3);
        let observed = expect_unsettled_watch(
            watch_command(&mut exchange, &url, TRADE, &retry),
            read_command(&mut peer),
        )
        .await;
        assert_eq!(observed, retry);

        approved.lock().unwrap().clear();
        assert_ws_error(
            watch_command(&mut exchange, &url, TICKER, &subscribe(TICKER, 4)),
            DENIED,
        )
        .await;
        let probe = json!({"method": "LIST_SUBSCRIPTIONS", "id": 5});
        assert!(client.send_text(probe.to_string()));
        assert_eq!(read_command(&mut peer).await, probe);

        let depth = "btcusdt@depth@100ms";
        let command = subscribe(depth, 6);
        let observed = expect_unsettled_watch(
            watch_command(&mut exchange, &url, depth, &command),
            read_command(&mut peer),
        )
        .await;
        assert_eq!(observed, command);
        drop(exchange);
        assert!(matches!(peer.next().await, Some(Ok(Message::Close(_)))));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn raw_ws_binary_hook_captures_gzip_bytes_before_decompression() {
    timeout(TIMEOUT, async {
        // 固定 gzip 夹具解压为带空白的 {"result":null,"id":7}。
        const GZIP: &[u8] = &[
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x53, 0xa8, 0x56, 0x2a,
            0x4a, 0x2d, 0x2e, 0xcd, 0x29, 0x51, 0xb2, 0xca, 0x2b, 0xcd, 0xc9, 0xd1, 0x51, 0xca,
            0x4c, 0x51, 0xb2, 0x32, 0xaf, 0x55, 0xe0, 0x02, 0x00, 0x26, 0x14, 0x4b, 0x7a, 0x19,
            0x00, 0x00, 0x00,
        ];
        const SHA256: [u8; 32] = [
            0x34, 0xc6, 0x80, 0x7b, 0x7d, 0x65, 0x84, 0x61, 0x9b, 0xd4, 0x49, 0x6a, 0xb5, 0x07,
            0x17, 0x09, 0xe6, 0x20, 0x5a, 0xe6, 0x4e, 0xa2, 0x92, 0x01, 0x25, 0x23, 0x0a, 0x2a,
            0x09, 0xa1, 0x2f, 0xf0,
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let mut exchange = Binanceusdm::new(None);
        let receipts = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&receipts);
        exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
            captured
                .lock()
                .unwrap()
                .push((kind, raw.bytes().to_vec(), raw.sha256()));
        })));
        let stream = "btcusdt@depth@100ms";
        let (client, mut peer) = connect_watch(
            &mut exchange,
            &listener,
            &url,
            stream,
            &subscribe(stream, 7),
        )
        .await;
        peer.send(Message::Binary(GZIP.to_vec())).await.unwrap();
        assert_eq!(
            client.next_message().await.unwrap().to_json(),
            json!({"result": null, "id": 7})
        );
        assert_eq!(
            *receipts.lock().unwrap(),
            vec![(RawResponseKind::WebSocketBinary, GZIP.to_vec(), SHA256)]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn combined_stream_preserves_multiple_raw_events_and_decimal_lexemes() {
    timeout(TIMEOUT, async {
        const DEPTH: &str = r#"
  { "stream": "btcusdt@depth@100ms", "data": {
    "e":"depthUpdate", "U":9007199254740993,"u":9007199254740995,
    "b":[["96534.100000000000000001","1"]], "a":[["100.0","1"],["100.00","2"]]
  } }
 "#;
        const TRADE: &str = r#" { "stream":"btcusdt@aggTrade", "data": {
    "e":"aggTrade", "a":9007199254740997, "p":"96534.100000000000000002"
  } } "#;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/stream", listener.local_addr().unwrap());
        let mut exchange = Binanceusdm::new(None);
        let receipts = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&receipts);
        exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
            captured.lock().unwrap().push((kind, raw.bytes().to_vec()));
        })));
        let subscription = json!({
            "method": "SUBSCRIBE",
            "params": ["btcusdt@depth@100ms", "btcusdt@aggTrade"],
            "id": 1,
        });
        let (client, mut peer) =
            connect_watch(&mut exchange, &listener, &url, "combined", &subscription).await;
        for frame in [DEPTH, TRADE] {
            peer.send(Message::Text(frame.to_owned())).await.unwrap();
        }
        for stream in ["btcusdt@depth@100ms", "btcusdt@aggTrade"] {
            let event = client.next_message().await.unwrap();
            assert_eq!(get_value(&event, "stream").as_str(), Some(stream));
        }

        let receipts = receipts.lock().unwrap();
        let [(depth_kind, depth), (trade_kind, trade)] = receipts.as_slice() else {
            panic!(
                "Combined Stream 应捕获两条原始帧，实际收到 {} 条",
                receipts.len()
            );
        };
        assert_eq!(*depth_kind, RawResponseKind::WebSocketText);
        assert_eq!(*trade_kind, RawResponseKind::WebSocketText);
        assert_eq!(depth, DEPTH.as_bytes());
        assert_eq!(trade, TRADE.as_bytes());
        let depth = RawPayload::new(depth).json().unwrap();
        let trade = RawPayload::new(trade).json().unwrap();
        for (payload, pointer, exact) in [
            (depth, "/data/U", "9007199254740993"),
            (depth, "/data/u", "9007199254740995"),
            (depth, "/data/b/0/0", "96534.100000000000000001"),
            (depth, "/data/b/0/1", "1"),
            (depth, "/data/a/0/0", "100.0"),
            (depth, "/data/a/0/1", "1"),
            (depth, "/data/a/1/0", "100.00"),
            (depth, "/data/a/1/1", "2"),
            (trade, "/data/a", "9007199254740997"),
            (trade, "/data/p", "96534.100000000000000002"),
        ] {
            assert_eq!(
                payload
                    .pointer(pointer)
                    .unwrap()
                    .decimal_lexeme()
                    .as_deref(),
                Some(exact),
                "{pointer}"
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn partial_rpi_and_diff_depth_keep_streams_and_payloads_isolated() {
    timeout(TIMEOUT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("ws://{}", listener.local_addr().unwrap());
        let mut exchange = Binanceusdm::new(None);
        let receipts = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&receipts);
        exchange.set_raw_response_hook(Some(Arc::new(move |kind, raw| {
            assert_eq!(kind, RawResponseKind::WebSocketText);
            captured.lock().unwrap().push(raw.bytes().to_vec());
        })));
        let mut sessions = Vec::new();
        for (path, stream, id, data) in [
            (
                "partial",
                "btcusdt@depth5@100ms",
                1,
                r#"{"e":"depthUpdate","u":51,"b":[["100.0","1"]],"a":[]}"#,
            ),
            (
                "rpi",
                "btcusdt@rpiDepth@500ms",
                2,
                r#"{"e":"depthUpdate","U":69,"u":70,"b":[],"a":[["101.00","2"]]}"#,
            ),
            (
                "diff",
                "btcusdt@depth@100ms",
                3,
                r#"{"e":"depthUpdate","U":90,"u":92,"pu":89,"b":[["99.000","0"]],"a":[]}"#,
            ),
        ] {
            let url = format!("{host}/{path}");
            let (client, peer) = connect_watch(
                &mut exchange,
                &listener,
                &url,
                stream,
                &subscribe(stream, id),
            )
            .await;
            let frame = format!(r#" {{ "stream":"{stream}", "data":{data} }} "#);
            sessions.push((client, peer, frame));
        }
        for (_, peer, frame) in sessions.iter_mut().rev() {
            peer.send(Message::Text(frame.clone())).await.unwrap();
        }
        let mut expected = Vec::new();
        for (client, _, frame) in &sessions {
            let event = client.next_message().await.unwrap();
            assert_eq!(
                event.to_json(),
                serde_json::from_str::<Json>(frame).unwrap()
            );
            assert!(client.next_message().now_or_never().is_none());
            expected.push(frame.as_bytes().to_vec());
        }
        // 三条 TCP 连接之间没有到达顺序约定。
        let mut receipts = receipts.lock().unwrap();
        receipts.sort_unstable();
        expected.sort_unstable();
        assert_eq!(*receipts, expected);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pro_rest_snapshot_is_denied_before_connecting() {
    timeout(TIMEOUT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let target = format!("{host}/fapi/v1/depth?symbol=BTCUSDT&limit=1000");
        // 显式回环代理避免环境代理在门禁退化时把请求转发到外网。
        let mut exchange = Binanceusdm::new(Some(Value::from(json!({"httpProxy": host}))));
        let expected = target.clone();
        exchange.set_rest_send_hook(Some(Arc::new(move |request| {
            assert_eq!(request.method().as_str(), "GET");
            assert_eq!(request.url().as_str(), expected);
            Err(ExchangeError::new(
                "PermissionDenied",
                "REST snapshot not approved",
            ))
        })));
        let error = tokio::select! {
            biased;
            connection = listener.accept() => panic!("快照门禁拒绝前建立了 HTTP 连接：{connection:?}"),
            result = exchange.fetch_typed(&target, "GET", Default::default(), None) => result.unwrap_err(),
        };
        assert_eq!(error.kind, "PermissionDenied");
        assert_eq!(error.message, "REST snapshot not approved");
        assert!(listener.accept().now_or_never().is_none());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn outgoing_overflow_closes_old_generation_and_allows_reconnect() {
    timeout(TIMEOUT, async {
        const OVERFLOW: &str = "[NetworkError] websocket outgoing queue overflow";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let mut exchange = Binanceusdm::new(None);
        exchange.set_ws_max_queued_messages(NonZeroUsize::new(1));
        let stream = "btcusdt@depth@100ms";
        let (old, mut peer) = connect_watch(
            &mut exchange,
            &listener,
            &url,
            stream,
            &subscribe(stream, 1),
        )
        .await;

        // 两次同步入队之间没有 await，单线程写任务无法提前取走第一条。
        assert!(old.send_text("queued".to_owned()));
        assert_eq!(old.try_send_text("overflow".to_owned()), Err(OVERFLOW));
        assert_eq!(old.connection_failure(), Some(OVERFLOW));
        assert!(old.is_closed());
        assert!(!old.is_connected());
        assert!(!old.send_text("stale".to_owned()));
        assert!(old.next_message().await.is_none());
        assert!(matches!(peer.next().await, Some(Ok(Message::Close(_)))));

        let retry = subscribe(stream, 2);
        assert_ws_error(watch_command(&mut exchange, &url, stream, &retry), OVERFLOW).await;
        let (fresh, mut peer) = connect_watch(&mut exchange, &listener, &url, stream, &retry).await;
        assert_ne!(fresh.connection_epoch(), old.connection_epoch());
        assert!(!old.send_text("stale after reconnect".to_owned()));
        let probe = json!({"method": "LIST_SUBSCRIPTIONS", "id": 3});
        assert!(fresh.send_text(probe.to_string()));
        assert_eq!(read_command(&mut peer).await, probe);
    })
    .await
    .unwrap();
}
