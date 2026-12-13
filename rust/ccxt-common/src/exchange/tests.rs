/// Writes `options['cachedCurrencies']`, as Exchange.ts loadMarketsHelper does
/// before its fetchMarkets call.
fn set_cached_currencies(options: &mut Value, currencies: Value) {
    if let Value::Dict(d) = options {
        Arc::make_mut(d).insert("cachedCurrencies".to_string(), currencies);
    }
}

/// Deletes `options['cachedCurrencies']` after fetchMarkets, handing the value back.
fn take_cached_currencies(options: &mut Value) -> Option<Value> {
    match options {
        Value::Dict(d) => Arc::make_mut(d).shift_remove("cachedCurrencies"),
        _ => None,
    }
}

/// `options['cachedCurrencies']` lives only around fetchMarkets.
#[cfg(test)]
mod cached_currencies_tests {
    use super::{set_cached_currencies, take_cached_currencies, Exchange};
    use crate::Value;
    use super::HashMap;

    #[test]
    fn cached_currencies_set_then_removed() {
        let mut ex = Exchange::new(None);
        let mut c = HashMap::new();
        c.insert("BTC".to_string(), Value::Str("x".into()));
        set_cached_currencies(&mut ex.options, Value::Map(c));
        let cached = crate::get_value(&ex.options, &Value::Str("cachedCurrencies".into()));
        assert_eq!(cached.as_map().map(|m| m.len()), Some(1));
        let back = take_cached_currencies(&mut ex.options);
        assert_eq!(back.as_ref().and_then(|v| v.as_map()).map(|m| m.len()), Some(1));
        assert!(crate::get_value(&ex.options, &Value::Str("cachedCurrencies".into())).is_null());
    }
}

/// The User-Agent pick, against the real constructor and `initialize_properties`.
#[cfg(test)]
mod user_agent_tests {
    use super::Exchange;
    use crate::Value;
    use super::HashMap;

    const CHROME: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/62.0.3202.94 Safari/537.36";
    const CHROME39: &str = "Mozilla/5.0 (Windows NT 6.1; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/39.0.2171.71 Safari/537.36";

    fn described(user_agent: Value) -> Value {
        let mut m = HashMap::new();
        m.insert("userAgent".to_string(), user_agent);
        Value::Map(m)
    }

    #[test]
    fn unset_user_agent_falls_back_to_user_agents_chrome() {
        let mut ex = Exchange::new(None);
        assert_eq!(ex.user_agent_str(), Some(CHROME));
        ex.initialize_properties(described(Value::Null));
        assert_eq!(ex.user_agent_str(), Some(CHROME));
    }

    #[test]
    fn described_user_agent_is_applied() {
        let mut ex = Exchange::new(None);
        ex.initialize_properties(described(Value::Str(CHROME39.into())));
        assert_eq!(ex.user_agent_str(), Some(CHROME39));
    }

    #[test]
    fn dict_user_agent_sends_its_header_and_false_sends_none() {
        let mut ex = Exchange::new(None);
        let mut header = HashMap::new();
        header.insert("User-Agent".to_string(), Value::Str("ccxt-test".into()));
        ex.initialize_properties(described(Value::Map(header)));
        assert_eq!(ex.user_agent_str(), Some("ccxt-test"));
        ex.initialize_properties(described(Value::Bool(false)));
        assert_eq!(ex.user_agent_str(), None);
        ex.userAgent = Value::Str("".into());
        assert_eq!(ex.user_agent_str(), None);
    }
}

/// Pins `method_name_to_snake_case` — the transform that decides whether a
/// paginated `this[method](...)` re-entry lands on a `call_dynamic` arm — against
/// the two implementations it must agree with: the transpiler's `toSnakeCase`
/// (`build/rustTranspiler.ts`, which names the arms) and `Exchange::to_snake_case`
/// (which names the implicit-API entries the `_` arm falls through to).
/// Requested in review on #30385.
#[cfg(test)]
mod method_name_snake_case_tests {
    use super::{method_name_to_snake_case, Exchange};
    use crate::Value;

    fn snake(name: &str) -> String {
        method_name_to_snake_case(&Value::Str(name.to_string().into()))
    }

    // The four names the review called out, plus the digit/acronym shapes that
    // are the only places the three transforms could plausibly diverge.
    #[test]
    fn matches_the_transpiler_dispatch_arm_names() {
        // unified methods re-entered by fetchPaginatedCall* — these must hit an arm
        assert_eq!(snake("fetchTransfers"), "fetch_transfers");
        assert_eq!(snake("fetchOHLCV"), "fetch_ohlcv");                 // trailing acronym
        assert_eq!(snake("fetchOpenOrdersWs"), "fetch_open_orders_ws");
        assert_eq!(snake("fetchL2OrderBook"), "fetch_l2_order_book");   // letter+digit token
        assert_eq!(snake("getLeverageTiersPaginated"), "get_leverage_tiers_paginated");
        // implicit endpoints re-entered by fetchWebEndpoint — these must hit the
        // `_` arm's implicit_api lookup, which is keyed by to_snake_case
        assert_eq!(snake("publicGetTicker24hr"), "public_get_ticker24hr"); // NO `_` before a digit
        assert_eq!(snake("webExchangeGetV3Assets"), "web_exchange_get_v3_assets");
        assert_eq!(snake("webApiGetAjaxCoinCoinInfo"), "web_api_get_ajax_coin_coin_info");
        // acronym runs: `[A-Z]+[A-Z][a-z]` splits before the last capital only
        assert_eq!(snake("parseHTTPResponse"), "parse_http_response");
        assert_eq!(snake("fetchOHLCVWs"), "fetch_ohlcv_ws");
        // already-snake and single-token names are pass-through
        assert_eq!(snake("fetch"), "fetch");
        assert_eq!(snake("fetch_transfers"), "fetch_transfers");
    }

    // `method_name_to_snake_case` and `Exchange::to_snake_case` must produce the
    // SAME key, or a dynamic name would snake to something the implicit-api map
    // does not hold. Differential over the shapes above; the full 11k-name sweep
    // over every ts/src method + abstract endpoint also reports zero divergence.
    #[test]
    fn agrees_with_exchange_to_snake_case() {
        for name in [
            "fetchTransfers", "fetchOHLCV", "fetchOpenOrdersWs", "publicGetTicker24hr",
            "fetchL2OrderBook", "webExchangeGetV3Assets", "webApiGetAjaxCoinCoinInfo",
            "parseHTTPResponse", "fetchOHLCVWs", "privatePostSPEIWithdrawal",
            "sapiV3GetAsset", "fapiPublicGetTicker24hr", "publicGet10PublicTickers",
            "fetch", "fetchPositionsRisk", "createOrderWs", "fetchMyLiquidations",
        ] {
            assert_eq!(
                snake(name),
                Exchange::to_snake_case(name),
                "method_name_to_snake_case and Exchange::to_snake_case diverge on {name}",
            );
        }
    }

    // A non-string / empty dynamic name used to snake to "" and then resolve to
    // Value::Null — a silent empty page. It must be loud instead.
    #[test]
    #[should_panic(expected = "NotSupported")]
    fn non_string_method_name_is_loud() {
        let _ = method_name_to_snake_case(&Value::Int(7));
    }

    #[test]
    #[should_panic(expected = "NotSupported")]
    fn empty_method_name_is_loud() {
        let _ = method_name_to_snake_case(&Value::Str(String::new().into()));
    }
}

#[cfg(test)]
mod eip712_int_tests {
    use super::eip712_int_word;
    use num_bigint::BigInt;

    #[test]
    fn uint8_max_ok_and_int8_bounds_ok() {
        assert_eq!(eip712_int_word("uint8", &BigInt::from(255))[31], 255);
        let _ = eip712_int_word("int8", &BigInt::from(127));
        let _ = eip712_int_word("int8", &BigInt::from(-128));
    }

    #[test]
    fn i64_u64_boundaries_ok() {
        let _ = eip712_int_word("int64", &BigInt::from(i64::MAX));
        let _ = eip712_int_word("int64", &BigInt::from(i64::MIN));
        let _ = eip712_int_word("uint64", &BigInt::from(u64::MAX));
    }

    // u64::MAX + 1 (2^64) must fit a uint256 exactly: 0x01 followed by 8 zero
    // bytes, right-aligned → byte index 23.
    #[test]
    fn u64_plus_one_preserved_in_uint256() {
        let n = BigInt::from(u64::MAX) + 1;
        assert_eq!(eip712_int_word("uint256", &n)[23], 1);
    }

    #[test]
    fn negative_int_is_twos_complement() {
        assert_eq!(eip712_int_word("int256", &BigInt::from(-1)), [0xff; 32]);
    }

    #[test]
    #[should_panic(expected = "overflows")]
    fn uint8_overflow_rejected() { let _ = eip712_int_word("uint8", &BigInt::from(256)); }

    #[test]
    #[should_panic(expected = "negative")]
    fn uint_negative_rejected() { let _ = eip712_int_word("uint256", &BigInt::from(-1)); }

    #[test]
    #[should_panic(expected = "out of range")]
    fn int8_overflow_rejected() { let _ = eip712_int_word("int8", &BigInt::from(128)); }

    #[test]
    #[should_panic(expected = "overflows")]
    fn uint64_plus_one_rejected() {
        let _ = eip712_int_word("uint64", &(BigInt::from(u64::MAX) + 1));
    }
}

#[cfg(test)]
mod throttle_tests {
    use super::Exchange;
    use crate::Value;

    #[test]
    fn implicit_api_retains_endpoint_cost_config() {
        let mut by_limit = crate::value::HashMap::new();
        by_limit.insert("cost".to_string(), Value::Int(2));
        by_limit.insert("byLimit".to_string(), Value::List(vec![
            Value::List(vec![Value::Int(100), Value::Int(5)]),
        ]));
        let mut endpoints = crate::value::HashMap::new();
        endpoints.insert("ticker".to_string(), Value::Float(0.1));
        endpoints.insert("depth".to_string(), Value::Map(by_limit.clone()));
        let mut verbs = crate::value::HashMap::new();
        verbs.insert("get".to_string(), Value::Map(endpoints));
        let mut api = crate::value::HashMap::new();
        api.insert("public".to_string(), Value::Map(verbs));
        let mut exchange = Exchange::new(None);
        exchange.api = Value::Map(api);
        exchange.build_implicit_api();
        let ticker_config = &exchange.internals.implicit_api["public_get_ticker"].3;
        assert_eq!(
            crate::get_value(ticker_config, &Value::Str("cost".into())),
            Value::Float(0.1),
            "numeric endpoint costs must be normalized to a config object"
        );
        let depth_config = &exchange.internals.implicit_api["public_get_depth"].3;
        assert_eq!(depth_config, &Value::Map(by_limit), "object endpoint config must be retained");
    }

    // The leaky-bucket limiter must space requests by ~rateLimit ms (real time).
    #[tokio::test]
    async fn spaces_requests_by_rate_limit() {
        let mut ex = Exchange::new(None);
        ex.enableRateLimit = Value::Bool(true);
        ex.rateLimit = Value::Int(15); // 15 ms per token
        let start = std::time::Instant::now();
        for _ in 0..5 { ex.throttle(&[]).await; }
        let elapsed = start.elapsed().as_millis();
        // 1st immediate, next 4 each wait ~15ms → ≥ ~45ms (generous lower bound).
        assert!(elapsed >= 45, "throttle did not space requests: {elapsed}ms");
    }

    // Disabled rate limiting must not sleep at all.
    #[tokio::test]
    async fn disabled_is_noop() {
        let mut ex = Exchange::new(None);
        ex.enableRateLimit = Value::Bool(false);
        ex.rateLimit = Value::Int(1000);
        let start = std::time::Instant::now();
        for _ in 0..5 { ex.throttle(&[]).await; }
        assert!(start.elapsed().as_millis() < 50, "disabled throttle slept");
    }
}

#[cfg(all(test, feature = "engine"))]
mod cow_alias_tests {
    use super::Exchange;
    use crate::Value;
    use crate::runtime::get_array_length;

    // convertOHLCVToTradingView does `result[key].push(...)` on an extracted
    // local — a COW clone in Rust. Without the write-back the result columns
    // stay empty. Assert the data survives (review P0-C).
    #[test]
    fn convert_ohlcv_to_trading_view_preserves_pushes() {
        use crate::exchange_generated::ExchangeBase;
        let ex = super::BaseCore::new(Exchange::new(None));
        let row = Value::List(vec![
            Value::Int(1_700_000_000_000), Value::Int(1), Value::Int(2),
            Value::Int(0), Value::Int(1), Value::Int(10),
        ]);
        let ohlcvs = Value::List(vec![row.clone(), row]);
        let r = ex.convert_ohlcv_to_trading_view(ohlcvs, &[]);
        for key in ["t", "o", "h", "l", "c", "v"] {
            let col = crate::get_value(&r, &Value::Str(key.to_string().into()));
            assert_eq!(get_array_length(&col), Value::Int(2),
                "result['{key}'] lost its pushes — COW write-back failed");
        }
    }
}

#[cfg(test)]
mod http_error_tests {
    use super::{BaseCore, DerivedExchange, Exchange, ExchangeRuntime};
    use crate::Value;
    use futures::FutureExt;
    use std::io::{Read, Write};

    // Answers one request on a local port with the given status line and body.
    fn serve_once(status_line: &'static str, body: &'static str) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let response = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            stream.write_all(response.as_bytes()).unwrap();
        });
        url
    }

    // A venue that reports failures inside a 200 body, the way okx does.
    struct EnvelopeCore {
        exchange: Exchange,
    }
    impl std::ops::Deref for EnvelopeCore {
        type Target = Exchange;
        fn deref(&self) -> &Exchange { &self.exchange }
    }
    impl std::ops::DerefMut for EnvelopeCore {
        fn deref_mut(&mut self) -> &mut Exchange { &mut self.exchange }
    }
    impl DerivedExchange for EnvelopeCore {
        fn handle_errors(&mut self, _code: Value, _reason: Value, _url: Value, _method: Value, _headers: Value, _body: Value, response: Value, _request_headers: Value, _request_body: Value) -> Value {
            let code = crate::get_value(&response, &Value::Str("code".into()));
            if !matches!(code, Value::Null) && code != Value::Str("0".into()) {
                panic!("{}", crate::exchange_errors::create_error("InsufficientFunds", "code 51008"));
            }
            Value::Null
        }
    }
    impl crate::exchange_generated::ExchangeBase for EnvelopeCore {
        fn call_dynamic<'a>(&'a mut self, method: &'a str, args: Vec<Value>)
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Value> + Send + 'a>>
        {
            Box::pin(async move { self.call_dynamic_base(method, args).await })
        }
    }

    async fn fetch_error<C: ExchangeRuntime + Send>(core: &mut C, url: String) -> String {
        let outcome = std::panic::AssertUnwindSafe(core.fetch(Value::Str(url.into()), &[])).catch_unwind().await;
        match outcome {
            Ok(value) => format!("no error, returned {value:?}"),
            Err(payload) => payload.downcast_ref::<String>().cloned().unwrap_or_default(),
        }
    }

    #[tokio::test]
    async fn an_error_in_a_2xx_body_reaches_handle_errors() {
        let url = serve_once("200 OK", r#"{"code":"51008","msg":"Insufficient balance"}"#);
        let mut core = EnvelopeCore { exchange: Exchange::new(None) };
        let error = fetch_error(&mut core, url).await;
        assert!(error.contains("InsufficientFunds"), "{error}");
    }

    #[tokio::test]
    async fn a_status_in_http_exceptions_raises_its_class() {
        let url = serve_once("401 Unauthorized", "{}");
        let mut core = BaseCore::new(Exchange::new(None));
        let error = fetch_error(&mut core, url).await;
        assert!(error.contains("AuthenticationError"), "{error}");
    }

    #[tokio::test]
    async fn a_status_outside_http_exceptions_still_fails() {
        let url = serve_once("402 Payment Required", "{}");
        let mut core = BaseCore::new(Exchange::new(None));
        let error = fetch_error(&mut core, url).await;
        assert!(error.contains("ExchangeError"), "{error}");
    }

    fn serve_once_bytes(status_line: &'static str, body: &'static [u8]) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let head = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len(),
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
        });
        url
    }

    #[tokio::test]
    async fn rest_raw_hook_on_and_off_share_utf8_bom_decoding() {
        use std::sync::{Arc, Mutex};

        const BOM_JSON: &[u8] = b"\xEF\xBB\xBF{\"lastUpdateId\":9007199254740993,\"ok\":true}";

        let mut core_off = BaseCore::new(Exchange::new(None));
        let url_off = serve_once_bytes("200 OK", BOM_JSON);
        let without_hook = core_off
            .fetch_typed(&url_off, "GET", Default::default(), None)
            .await
            .unwrap();

        let captured = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&captured);
        let mut core_on = BaseCore::new(Exchange::new(None));
        core_on.set_raw_response_hook(Some(Arc::new(move |kind, payload| {
            seen.lock().unwrap().push((kind, payload.bytes().to_vec()));
        })));
        let url_on = serve_once_bytes("200 OK", BOM_JSON);
        let with_hook = core_on
            .fetch_typed(&url_on, "GET", Default::default(), None)
            .await
            .unwrap();

        assert_eq!(without_hook, with_hook);
        assert_eq!(
            crate::get_value(&with_hook, &Value::Str("lastUpdateId".into())),
            Value::Int(9_007_199_254_740_993)
        );
        assert_eq!(
            *captured.lock().unwrap(),
            vec![(crate::RawResponseKind::Rest { status: 200 }, BOM_JSON.to_vec())]
        );
    }
}

#[cfg(test)]
mod typed_by_id_tests {
    use super::Exchange;
    use crate::Value;
    use indexmap::IndexMap;

    fn market(id: &str, symbol: &str) -> Value {
        let mut m = IndexMap::new();
        m.insert("id".to_string(), Value::Str(id.to_string().into()));
        m.insert("symbol".to_string(), Value::Str(symbol.to_string().into()));
        Value::Map(m)
    }

    #[test]
    fn by_id_stores_decode_once_and_follow_a_replaced_map() {
        let mut ex = Exchange::new(None);
        let mut by_id = IndexMap::new();
        by_id.insert("BTCUSDT".to_string(), Value::Array(vec![market("BTCUSDT", "BTC/USDT"), market("BTCUSDT", "BTC/USDT:USDT")]));
        ex.markets_by_id = Value::Map(by_id);
        let first = ex.markets_by_id_typed();
        let rows = first.records_by_id("BTCUSDT").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].symbol, "BTC/USDT:USDT");
        assert_eq!(rows[0].id.as_deref(), Some("BTCUSDT"));
        assert!(std::sync::Arc::ptr_eq(&first, &ex.markets_by_id_typed()));
        assert!(first.records_by_id("ETHUSDT").is_none());
        let mut cur = IndexMap::new();
        cur.insert("XBt".to_string(), market("XBt", "BTC"));
        ex.currencies_by_id = Value::Map(cur);
        assert_eq!(ex.currencies_by_id_typed().records_by_id("XBt").unwrap()[0].id.as_deref(), Some("XBt"));
        assert_eq!(ex.currencies_by_id_typed().records_by_id("XBt").unwrap()[0].code, None);
        assert_eq!(ex.currencies_by_id_typed().records_by_id("XBt").unwrap()[0].active, None);
        ex.markets_by_id = Value::Null;
        assert!(ex.markets_by_id_typed().records_by_id("BTCUSDT").is_none());
    }
}

#[cfg(test)]
mod digest_dispatch_tests {
    use super::*;

    const SHA384_HMAC_JEFE: &str = "af45d2e376484031617f78d2b58a6b1b9c7ef464f5a01b47e42ec3736322445e8e2240ca5e69e2c78b3239ecfab21649";

    #[test]
    fn every_hmac_path_supports_sha384() {
        let data = || Value::Str("what do ya want for nothing?".into());
        let key = || Value::Str("Jefe".into());
        let ex = Exchange::new(None);
        let method = ex.hmac(data(), key(), Value::Str("sha384".into()), &[]);
        let free = crate::runtime::hmac(data(), key(), Value::Str("sha384".into()), Value::Str("hex".into()));
        let typed = ex.hmac_typed(b"what do ya want for nothing?", b"Jefe", "SHA384", "hex").unwrap();
        assert_eq!(method, SHA384_HMAC_JEFE); // `hmac` returns String on this branch
        assert_eq!(free, Value::Str(SHA384_HMAC_JEFE.into()));
        assert_eq!(typed, SHA384_HMAC_JEFE);
    }

    #[test]
    fn hash_supports_sha384() {
        let ex = Exchange::new(None);
        assert_eq!(ex.hash_typed(b"abc", "sha384", "hex"),
            "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7");
    }

    #[test]
    fn hex_helpers_match_hex_crate_semantics() {
        assert_eq!(hex_encode([0x00u8, 0xab, 0xff]), "00abff");
        assert_eq!(hex_decode("00ABff"), Some(vec![0x00, 0xab, 0xff]));
        assert_eq!(hex_decode("abc"), None);
        assert_eq!(hex_decode("zz"), None);
        assert_eq!(hex_decode(""), Some(vec![]));
    }
}
