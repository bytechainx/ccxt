// ── derived dispatch re-entry guard ─────────────────────────────────────────
//
// Virtual dispatch itself is now STATIC: `ExchangeBase`'s default methods call
// `DerivedExchange::X(self, ...)` and `self.call_dynamic(...)` directly on the
// concrete Core, with no stored self-pointer (review #1). All that remains here
// is the per-method re-entry guard the async `dispatch_to_derived` default (in
// `exchange_generated::ExchangeBase`) uses so a base method that dispatches its
// own name falls through to the base body instead of looping.

impl Exchange {
    /// Enter the guard for `method`. Returns `false` if `method` is already on
    /// the dispatch stack (re-entry — caller should fall through to the base
    /// body); otherwise pushes it and returns `true`.
    pub fn dispatch_guard_enter(&mut self, method: &str) -> bool {
        if self.internals.dispatch_stack.iter().any(|m| m == method) { return false; }
        self.internals.dispatch_stack.push(method.to_string());
        true
    }

    /// Leave the guard (pop the most-recently entered method).
    pub fn dispatch_guard_exit(&mut self) {
        self.internals.dispatch_stack.pop();
    }
}

// ── ExchangeRuntime: base methods that reach derived overrides ───────────────
//
// A handful of hand-written base methods must call a derived override
// (`sign`, `handle_errors`) or dispatch async-by-name, so they need the
// concrete Core as `Self` to resolve statically (review #1). They live in this
// trait, blanket-impl'd for every `ExchangeBase`, so `self.fetch(...)`,
// `self.request_typed(...)`, … on a Core (or inside an `ExchangeBase` default)
// resolve here. Bodies reach `Exchange` fields via the `DerefMut` bound, other
// base methods via `ExchangeBase`, and pure `impl Exchange` helpers via `Deref`.
/// Coerce a `Value` (string, or list of strings) into a `Vec<String>` of
/// message/subscribe hashes for the WS drive loop.
fn ws_string_list(v: &Value) -> Vec<String> {
    match v {
        Value::Str(s) => vec![s.to_string()],
        Value::Arr(a) => a
            .iter()
            .filter_map(|x| match x {
                Value::Str(s) => Some(s.to_string()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

pub trait ExchangeRuntime: crate::exchange_generated::ExchangeBase {
    /// Install per-instance REST admission. Guarded dispatch returns 418 and
    /// 429 as typed errors and disables automatic redirects and transport retries.
    /// A retry issued by a caller must pass admission again.
    fn set_rest_send_hook(&mut self, hook: Option<RestSendHook>) {
        if self.internals.throttle.rest_send_hook.is_some() != hook.is_some() {
            self.internals.http_client = None;
        }
        self.internals.throttle.rest_send_hook = hook;
    }

    /// Bound the unread data messages on future WebSocket connections for
    /// this instance. Overflow closes the affected socket and discards the
    /// incomplete backlog before the exchange can consume it.
    fn set_ws_max_queued_messages(&mut self, limit: Option<std::num::NonZeroUsize>) {
        crate::pro::ws_client::RawWsHook::set_queue_limit(&mut self.internals.throttle.raw_ws_hook, limit);
    }

    /// 为当前实例安装或清除 REST 与 WebSocket 解码前回调。
    /// 构造时默认关闭。克隆实例需要各自安装回调。
    fn set_raw_response_hook(&mut self, hook: Option<RawResponseHook>) {
        self.internals.throttle.set_raw_response_hook(hook);
    }

    fn fetch(&mut self, url: Value, optional_args: &[Value]) -> impl ::std::future::Future<Output = Value> + Send { async move {
        let url_str = match &url { Value::Str(s) => s.to_string(), _ => crate::runtime::stringify_param(&url).into() };
        let method = optional_args.get(0).cloned().unwrap_or(Value::Str("GET".into()));
        let headers = optional_args.get(1).cloned().unwrap_or(Value::Null);
        let body = optional_args.get(2).cloned().unwrap_or(Value::Null);
        let method_str = match &method { Value::Str(s) => s.to_string(), _ => "GET".to_string().into() };
        let body_str = match &body { Value::Str(s) => Some(s.to_string()), _ => None };
        let headers_map: HashMap<String, String> = match &headers {
            Value::Dict(m) => m.iter().filter_map(|(k, v)| match v {
                Value::Str(s) => Some((k.clone(), s.to_string())),
                _ => None,
            }).collect(),
            _ => HashMap::new(),
        };
        match self.fetch_typed(&url_str, &method_str, headers_map, body_str).await {
            Ok(v) => v,
            // `panic!` is the transpiled error convention — `ExchangeError`'s Display
            // renders `[Kind] message`, which `is_instance` matches on.
            Err(e) => panic!("{}", e),
        }
    } }

    // ── WebSocket (pro) drive loop ──────────────────────────────────────────
    //
    // Port of the runtime side of `Exchange.watch` / `watchMultiple`. These are
    // trait methods (not inherent on `Exchange`) so `self` is the concrete Core
    // and `dispatch_to_derived("handle_message", …)` reaches the venue override.
    //
    // Model: `watch` drives synchronously — it connects, sends the subscribe
    // frame once, then loops reading inbound frames and feeding each to the
    // venue's `handle_message` (which calls `client.resolve(value, hash)`),
    // returning as soon as one of the awaited hashes is settled. A repeated
    // `while true { watch_x().await }` consumer therefore gets one update per
    // call, exactly like the TS Future model. (Concurrently awaiting two streams
    // on the *same* socket via join is a known limitation — each drive loop
    // pulls from the shared frame queue.)

    /// Shared drive loop for `watch` / `watch_multiple`.
    fn ws_run(
        &mut self,
        url: String,
        hashes: Vec<String>,
        message: Value,
        subscribe_hashes: Vec<String>,
        subscription: Value,
    ) -> impl ::std::future::Future<Output = Value> + Send { async move {
        let __ws_proxy = [&self.wsProxy, &self.ws_proxy, &self.wssProxy]
            .iter()
            .find_map(|v| match v { Value::Str(s) if !s.is_empty() => Some(s.to_string()), _ => None });
        // binary frames are decompressed unless the exchange opts out (mexc, paradex)
        let __decompress_binary = !matches!(crate::get_value(&self.options, &Value::Str("decompressBinary".into())), Value::Bool(false));
        // options.ws.options.headers ride on the upgrade request, as in the other ports
        let __ws_options = crate::get_value(&crate::get_value(&self.options, &Value::Str("ws".into())), &Value::Str("options".into()));
        let __ws_headers: Vec<(String, String)> = match crate::get_value(&__ws_options, &Value::Str("headers".into())) {
            Value::Dict(m) => m.iter().filter_map(|(k, v)| match v {
                Value::Str(s) => Some((k.clone(), s.to_string())),
                Value::Int(n) => Some((k.clone(), n.to_string())),
                _ => None,
            }).collect(),
            _ => Vec::new(),
        };
        let client = match crate::pro::ws_client::ensure_client_for_exchange(
            &url, &__ws_headers, __ws_proxy, __decompress_binary, self.validates_server_ssl(),
            self.internals.throttle.raw_ws_hook(),
        ).await {
            Ok(c) => c,
            Err(e) => panic!("{}", e),
        };
        if std::env::var("CCXT_WS_DEBUG").is_ok() {
            eprintln!("[wswait] {:?}", hashes);
        }
        client.note_futures(&hashes);
        // Subscribe once per hash. Send the message if any subscribe hash was
        // newly added, or if none were provided (mirrors TS's
        // `subscribeHashes === undefined || missingSubscriptions.length`).
        let mut send_subscribe = subscribe_hashes.is_empty();
        for sh in &subscribe_hashes {
            if client.subscribe_once(sh, subscription.clone()) {
                send_subscribe = true;
            }
        }
        if send_subscribe && !matches!(message, Value::Null) {
            let payload = match &message {
                Value::Str(s) => s.to_string(),
                v => v.to_json().to_string(),
            };
            client.send_text(payload);
        }
        // Mirror the connection into `self.clients`, the map TS venues iterate
        // to decide whether a stream is still worth keeping alive (binance's
        // `keepAliveListenKey` re-arms only while some client still holds a
        // subscription for the type). The handle serves `subscriptions` /
        // `futures` live from the registry, so this stays coherent as
        // subscriptions come and go.
        crate::runtime::add_element_to_object(
            &mut self.clients,
            &Value::Str(url.clone().into()),
            client.to_client_value(),
        );
        // 按实例连接键（而非裸 URL）判定嵌套驱动，避免同 URL 的不同采集实例跳过各自收包循环。
        let drive_key = client.registry_key().to_owned();
        let driving = WS_DRIVEN_URLS
            .try_with(|v| v.iter().any(|k| k == &drive_key))
            .unwrap_or(false);
        if driving {
            return client.take_settled(&hashes)
                .map(crate::pro::ws_client::unwrap_ws_outcome)
                .unwrap_or(Value::Null);
        }
        // Mark `drive_key` for the duration of this drive so a nested watch on the
        // same instance connection takes the branch above. The inner scope carries
        // the ancestors' keys plus this one, and restores the outer set on the way out.
        let mut keys = WS_DRIVEN_URLS.try_with(|v| v.clone()).unwrap_or_default();
        keys.push(drive_key);
        WS_DRIVEN_URLS
            .scope(keys, self.ws_drive_loop(client, hashes, url.clone()))
            .await
    } }

    /// One inbound frame → the venue's `handle_message`, through the typed
    /// handle this loop owns. Still hands over the untyped view, so generated
    /// handlers keep their untyped `handle_message` signature.
    fn ws_handle_message<'a>(
        &'a mut self,
        client: &'a mut crate::pro::ws_client::ClientHandle,
        message: Value,
    ) -> std::pin::Pin<Box<dyn ::std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            // the base routeMessage of ts/src/base/Exchange.ts: the frame goes to the handler that
            // takes its shape. The port carries raw bytes as an array of byte values, so a
            // non-empty array of them is the binary frame (no venue's json array frame is one).
            let method = match &message {
                Value::Str(_) => "handle_text_message",
                Value::Arr(a) if !a.is_empty() && crate::exchange_stubs::is_byte_array(&message) => "handle_binary_message",
                Value::Arr(_) => "handle_list_message",
                _ => "handle_message",
            };
            let _ = self
                .dispatch_to_derived(method, vec![client.as_value(), message])
                .await;
        })
    }

    /// Read → dispatch → drain loop, split out so `ws_run` can wrap it in the
    /// `WS_DRIVEN_URLS` task-local scope.
    fn ws_drive_loop(
        &mut self,
        client: std::sync::Arc<crate::pro::ws_client::ClientState>,
        hashes: Vec<String>,
        url: String,
    ) -> impl ::std::future::Future<Output = Value> + Send { async move {
        loop {
            // Run coroutines scheduled via spawn/delay, inline (they need
            // &mut self). Drain repeatedly: a coroutine may schedule another
            // (handle_order_book → delay(watch_order_book_snapshot)). Runs at
            // the top of the iteration rather than after the dispatch below so
            // the `continue` on a fired deadline reaches it too.
            loop {
                let batch = crate::exchange_stubs::drain_spawn_queue();
                if batch.is_empty() { break; }
                for (method, args) in batch {
                    if std::env::var("CCXT_WS_DEBUG").is_ok() {
                        eprintln!("[wsdrain] {}", method);
                    }
                    if method == "load_order_book" {
                        self.ws_load_order_book(args).await;
                    } else {
                        let _ = self.dispatch_to_derived(&method, args).await;
                    }
                }
            }
            if let Some(settled) = client.take_settled(&hashes) {
                return crate::pro::ws_client::unwrap_ws_outcome(settled);
            }
            // Bound the read by the earliest pending `delay` deadline, so a
            // periodic coroutine (binance's `keepAliveListenKey`) still fires
            // on a stream that has gone quiet. `next_message` keeps its frames
            // in the client's queue, so timing out drops nothing.
            let next_due = crate::exchange_stubs::next_spawn_due();
            let received = match next_due {
                Some(d) => match tokio::time::timeout(d, client.next_message()).await {
                    Ok(m) => m,
                    // Deadline reached: loop back round to the drain above.
                    Err(_) => continue,
                },
                None => client.next_message().await,
            };
            let msg = match received {
                Some(m) => m,
                None => {
                    if let Some(settled) = client.take_settled(&hashes) {
                        return crate::pro::ws_client::unwrap_ws_outcome(settled);
                    }
                    panic!("[NetworkError] {} websocket connection closed", url);
                }
            };
            if std::env::var("CCXT_WS_DEBUG").is_ok() {
                let n: usize = std::env::var("CCXT_WS_DEBUG").ok()
                    .and_then(|v| v.parse().ok()).filter(|v| *v > 1).unwrap_or(220);
                let s = msg.to_json().to_string();
                eprintln!("[wsmsg] {}", s.chars().take(n).collect::<String>());
            }
            let mut client_handle = crate::pro::ws_client::ClientHandle::from_value(
                client.to_client_value());
            self.ws_handle_message(&mut client_handle, msg).await;
        }
    } }

    /// Base `loadOrderBook`: fetch the REST depth snapshot, splice the buffered
    /// WS cache onto it, and resolve the watcher. Venues spawn this after
    /// buffering enough deltas (bitstamp, …). Runs in the drive loop so it can
    /// reach the venue's `get_cache_index` / `handle_deltas` overrides.
    fn ws_load_order_book(
        &mut self,
        args: Vec<Value>,
    ) -> impl ::std::future::Future<Output = ()> + Send { async move {
        let client = args.get(0).cloned().unwrap_or(Value::Null);
        let message_hash = args.get(1).cloned().unwrap_or(Value::Null);
        let symbol = args.get(2).cloned().unwrap_or(Value::Null);
        let limit = args.get(3).cloned().unwrap_or(Value::Null);
        let params = args.get(4).cloned().unwrap_or(Value::Map(indexmap::IndexMap::new()));
        let err = |id: &Value| Value::Str(format!(
            "[ExchangeError] {} loadOrderBook() failed to synchronize",
            match id { Value::Str(s) => s.as_ref(), _ => "" }).into());
        if !crate::pro::cache::CacheStore::has(&self.orderbooks, &symbol) {
            crate::pro::ws_client::value_reject(&client, err(&self.id), message_hash.as_str());
            return;
        }
        let max_retries: i64 = 3;
        let mut tries = 0;
        while tries < max_retries {
            let mut stored = Value::from(crate::pro::cache::CacheStore::at(&self.orderbooks, &symbol));
            let cache = crate::get_value(&stored, &Value::Str("cache".into()));
            let snapshot = self
                .dispatch_to_derived("fetch_rest_order_book_safe",
                    vec![symbol.clone(), limit.clone(), params.clone()])
                .await
                .unwrap_or(Value::Null);
            let index = self
                .dispatch_to_derived("get_cache_index", vec![snapshot.clone(), cache.clone()])
                .await;
            let idx = match index { Some(Value::Int(n)) => n, _ => -1 };
            if idx >= 0 {
                stored.reset(snapshot);
                let clen = match crate::runtime::get_array_length(&cache) { Value::Int(n) => n, _ => 0 };
                let deltas: Vec<Value> = (idx..clen)
                    .map(|i| crate::get_value(&cache, &Value::Int(i)))
                    .collect();
                self.dispatch_to_derived("handle_deltas", vec![stored.clone(), Value::List(deltas)]).await;
                crate::set_value(&mut stored, &Value::Str("cache".into()), Value::List(Vec::new()));
                crate::pro::ws_client::value_resolve(&client, stored.clone(), message_hash.as_str());
                return;
            }
            tries += 1;
        }
        crate::pro::ws_client::value_reject(&client, err(&self.id), message_hash.as_str());
    } }

    fn watch<'a>(
        &mut self,
        url: impl Into<Option<&'a str>>,
        message_hash: impl Into<Option<&'a str>>,
        message: impl Into<Value>,
        subscribe_hash: impl Into<Option<&'a str>>,
        subscription: impl Into<Value>,
    ) -> impl ::std::future::Future<Output = Value> + Send {
        let hash_s = message_hash.into().unwrap_or("null").to_string();
        let (url_s, message, subscription) = (url.into().unwrap_or("null").to_string(), message.into(), subscription.into());
        let sub_hash_s = match subscribe_hash.into() { Some(s) => s.to_string(), None => hash_s.to_string() };
        async move { self.ws_run(url_s, vec![hash_s], message, vec![sub_hash_s], subscription).await }
    }

    fn watch_multiple<'a>(
        &mut self,
        url: impl Into<Option<&'a str>>,
        message_hashes: impl Into<Value>,
        message: impl Into<Value>,
        subscribe_hashes: impl Into<Value>,
        subscription: impl Into<Value>,
    ) -> impl ::std::future::Future<Output = Value> + Send {
        let (url_s, message_hashes, message) = (url.into().unwrap_or("null").to_string(), message_hashes.into(), message.into());
        let (subscribe_hashes, subscription) = (subscribe_hashes.into(), subscription.into());
        async move {
            let hashes = ws_string_list(&message_hashes);
            self.ws_run(url_s, hashes, message, ws_string_list(&subscribe_hashes), subscription).await
        }
    }

    // Keep the HTTP future out of the generated dispatcher's inline state:
    // market loading can re-enter that dispatcher to calculate request cost.
    fn fetch_typed(
        &mut self,
        url:     &str,
        method:  &str,
        headers: HashMap<String, String>,
        body:    Option<String>,
    ) -> impl ::std::future::Future<Output = Result<Value>> + Send { Box::pin(async move {
        timings_add(1, 0, 0);
        self.last_request_url     = Value::Str(url.to_string().into());
        self.last_request_headers = Value::Map(headers.iter()
            .map(|(k, v)| (k.clone(), Value::Str(v.clone().into())))
            .collect());
        self.last_request_body    = match &body {
            Some(b) => Value::Str(b.clone().into()),
            None    => Value::Null,
        };
        // map iteration is unordered, so sort the fragments for a deterministic pick
        if let Value::Dict(byUrl) = &self.mock_response_by_url {
            let mut fragments: Vec<&String> = byUrl.keys().collect();
            fragments.sort();
            for fragment in &fragments {
                if url.contains(fragment.as_str()) {
                    return Ok(byUrl.get(*fragment).cloned().unwrap_or(Value::Null));
                }
            }
            if let Some(first) = fragments.first() {
                return Ok(byUrl.get(*first).cloned().unwrap_or(Value::Null));
            }
        }
        if !matches!(self.mock_response, Value::Null) {
            return Ok(self.mock_response.clone());
        }
        let proxy_defined = |v: &Value| matches!(v, Value::Str(s) if !s.is_empty());
        let used_proxies = [
            proxy_defined(&self.httpProxy)  || proxy_defined(&self.http_proxy),
            proxy_defined(&self.httpsProxy) || proxy_defined(&self.https_proxy),
            proxy_defined(&self.socksProxy) || proxy_defined(&self.socks_proxy),
        ].iter().filter(|x| **x).count();
        if used_proxies > 1 {
            return Err(ExchangeError::new(
                "InvalidProxySettings",
                format!("{} you have multiple conflicting proxy settings, please use only one from: httpProxy, httpsProxy, socksProxy",
                    match &self.id { Value::Str(s) => s.as_ref(), _ => "" }),
            ));
        }
        let client = self.http_client().clone();
        let method_parsed = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| ExchangeError::new("BadRequest", format!("invalid HTTP method: {method}")))?;
        let mut req = client.request(method_parsed, url);
        for (k, v) in &self.internals.headers { req = req.header(k, v); }
        for (k, v) in &headers                { req = req.header(k, v); }
        if self.is_verbose() {
            eprintln!("[ccxt] {method} {url}");
            for (k, v) in &self.internals.headers { eprintln!("[ccxt]   {k}: {v}"); }
            for (k, v) in &headers                { eprintln!("[ccxt]   {k}: {v}"); }
            if let Some(b) = &body {
                eprintln!("[ccxt]   request body: {b}");
            }
        }
        if let Some(b) = body                 { req = req.body(b); }
        let __http_t0 = std::time::Instant::now();
        let send_hook = self.internals.throttle.rest_send_hook.as_ref();
        let guarded = send_hook.is_some();
        let request = req.build()?;
        if let Some(admit) = send_hook {
            admit(&request)?;
        }
        let resp = client.execute(request).await?;
        let status = resp.status().as_u16();
        let reason = resp.status().canonical_reason().unwrap_or("");
        // expose the response headers the way the other ports do (last_response_headers and
        // the `headers` argument of handle_errors): venues read them, e.g. grvt takes its
        // session cookie and account id from Set-Cookie / X-Grvt-Account-Id on sign-in.
        // reqwest lowercases header names; repeated headers are joined with ", " like node-fetch
        let mut response_headers: HashMap<String, Value> = HashMap::new();
        for name in resp.headers().keys() {
            let joined = resp.headers().get_all(name).iter()
                .filter_map(|v| v.to_str().ok())
                .collect::<Vec<&str>>()
                .join(", ");
            response_headers.insert(name.as_str().to_string(), Value::Str(joined.into()));
        }
        let response_headers_value = Value::Map(response_headers.into_iter().collect());
        self.last_response_headers = response_headers_value.clone();
        let body = resp.bytes().await?;
        if let Some(hook) = self.internals.throttle.raw_response_hook() {
            emit_raw_response(hook, RawResponseKind::Rest { status }, &body);
        }
        let text = decode_rest_body(&body);
        timings_add(0, __http_t0.elapsed().as_nanos() as u64, 0);
        if self.is_verbose() {
            eprintln!("[ccxt] ← {status} {} bytes", text.len());
            const CAP: usize = 16384;
            if text.len() > CAP {
                eprintln!("[ccxt]   response body: {}… ({} bytes total)",
                    &text[..text.char_indices().take_while(|(i, _)| *i < CAP).last().map(|(i, c)| i + c.len_utf8()).unwrap_or(0)],
                    text.len());
            } else {
                eprintln!("[ccxt]   response body: {text}");
            }
        }
        if guarded {
            let kind = match status {
                300..=399 => Some("ExchangeError"),
                418 => Some("DDoSProtection"),
                429 => Some("RateLimitExceeded"),
                _ => None,
            };
            if let Some(kind) = kind {
                return Err(ExchangeError::new(kind, format!("HTTP {status}: {text}")));
            }
        }
        let __json_t0 = std::time::Instant::now();
        let json = match serde_json::from_str::<serde_json::Value>(&text) {
            Ok(j)  => Value::from_json(&j),
            Err(_) => Value::Null,
        };
        timings_add(0, 0, __json_t0.elapsed().as_nanos() as u64);
        // Venues also report failures in a 2xx body, so every response goes through
        // the derived handle_errors; a Null result falls back to httpExceptions.
        let handled = crate::exchange::DerivedExchange::handle_errors(
            self,
            Value::Int(status as i64),
            Value::Str(reason.into()),
            Value::Str(url.to_string().into()),
            Value::Str(method.to_string().into()),
            response_headers_value,
            Value::Str(text.clone().into()),
            json.clone(),
            Value::Null,
            Value::Null,
        );
        if matches!(handled, Value::Null) {
            self.handle_http_status_code(
                Value::Int(status as i64),
                Value::Str(reason.into()),
                Value::Str(url.to_string().into()),
                Value::Str(method.to_string().into()),
                Value::Str(text.clone().into()),
            );
        }
        if status >= 400 {
            return Err(ExchangeError::new(
                if status == 429 { "RateLimitExceeded" }
                else if status >= 500 { "ExchangeNotAvailable" }
                else { "ExchangeError" },
                format!("HTTP {status}: {text}"),
            ));
        }
        if matches!(json, Value::Null) {
            return Ok(Value::Str(text.into()));
        }
        Ok(json)
    }) }

    fn request_typed(&mut self, path: &str, scope_segments: &[String], verb: &str, params: Value, cost: Value) -> impl ::std::future::Future<Output = Result<Value>> + Send { async move {
        // Mock transport responses only; preserve the signed request metadata.
        if matches!(self.mock_response, Value::Null) && matches!(self.mock_response_by_url, Value::Null) {
            self.throttle(&[cost]).await;
        }
        let api_arg = Value::Array(scope_segments.iter().map(|s| Value::Str(s.clone().into())).collect());
        let scope_lookup: String = scope_segments.first().cloned().unwrap_or_default();
        // Static dispatch to the derived exchange's sign override.
        let signed = crate::exchange::DerivedExchange::sign(
            self,
            path,
            &[api_arg, Value::Str(verb.to_string().into()), params.clone(), Value::Null, Value::Null],
        );
        if let Value::Dict(m) = &signed {
            let url = match m.get("url") { Some(Value::Str(s)) => s.to_string(), _ => String::new().into() };
            let method = match m.get("method") { Some(Value::Str(s)) => s.to_string(), _ => verb.to_string().into() };
            let body = match m.get("body") { Some(Value::Str(s)) => Some(s.to_string()), _ => None };
            let headers = match m.get("headers") {
                Some(Value::Dict(h)) => h.iter()
                    .filter_map(|(k, v)| match v { Value::Str(s) => Some((k.clone(), s.to_string())), _ => None })
                    .collect::<HashMap<_, _>>(),
                _ => HashMap::new(),
            };
            if !url.is_empty() {
                return self.fetch_typed(&url, &method, headers, body).await;
            }
        }
        let base = self.url_for_scope(&scope_lookup).ok_or_else(|| ExchangeError::new(
            "BadRequest",
            format!("no URL configured for api scope `{scope_lookup}`"),
        ))?;
        let path_str = self.implode_params(Value::Str(path.to_string().into()), params.clone());
        let consumed_keys = self.extract_path_params(path);
        let remaining_params = match params {
            Value::Dict(m) => {
                let mut keep = HashMap::new();
                let m = Arc::try_unwrap(m).unwrap_or_else(|a| (*a).clone());
                for (k, v) in m {
                    if !consumed_keys.contains(&k) { keep.insert(k, v); }
                }
                Value::Map(keep)
            }
            other => other,
        };
        let mut url = format!("{}/{}", base.trim_end_matches('/'), path_str.trim_start_matches('/'));
        let mut body: Option<String> = None;
        let qs = match &remaining_params {
            Value::Dict(m) if !m.is_empty() => self.urlencode_kv(&remaining_params),
            _ => String::new(),
        };
        if verb == "GET" || verb == "DELETE" {
            if !qs.is_empty() {
                url = format!("{}?{}", url, qs);
            }
        } else if !qs.is_empty() {
            body = Some(qs);
        }
        let mut headers = HashMap::new();
        if scope_lookup != "public" {
            if let Value::Str(k) = &self.apiKey {
                headers.insert("X-MBX-APIKEY".to_string(), k.to_string());
            }
        }
        self.fetch_typed(&url, verb, headers, body).await
    } }

    /// Route an implicit-API method name to `request_typed`.
    fn implicit_api_call(&mut self, name: &str, params: Value) -> impl ::std::future::Future<Output = Result<Value>> + Send { async move {
        if self.internals.implicit_api.is_empty() {
            self.build_implicit_api();
        }
        let entry = self.internals.implicit_api.get(name).cloned();
        let (path, scope_segments, verb, config) = match entry {
            Some(t) => t,
            None => return Err(ExchangeError::new(
                "NotSupported",
                format!("implicit API method {name} not found in api block"),
            )),
        };
        let api = Value::Array(scope_segments.iter().map(|s| Value::Str(s.clone().into())).collect());
        let cost = if matches!(self.enableRateLimit, Value::Bool(true)) {
            self.call_dynamic(
                "calculate_rate_limiter_cost",
                vec![api, Value::Str(verb.clone().into()), Value::Str(path.clone().into()), params.clone(), config],
            ).await
        } else {
            Value::Null
        };
        self.request_typed(&path, &scope_segments, &verb, params, cost).await
    } }

    #[doc(hidden)]
    fn implicit_api_rate_limit_cost(&mut self, name: &str, params: Value) -> impl ::std::future::Future<Output = Result<Value>> + Send { async move {
        if self.internals.implicit_api.is_empty() {
            self.build_implicit_api();
        }
        let (path, scope_segments, verb, config) = self.internals.implicit_api
            .get(name)
            .cloned()
            .ok_or_else(|| ExchangeError::new("NotSupported", format!("implicit API method {name} not found in api block")))?;
        let api = Value::Array(scope_segments.iter().map(|s| Value::Str(s.clone().into())).collect());
        Ok(self.call_dynamic(
            "calculate_rate_limiter_cost",
            vec![api, Value::Str(verb.into()), Value::Str(path.into()), params, config],
        ).await)
    } }

    /// Dispatch an implicit-API method by name (from transpiled `_api.rs`).
    fn call_method(&mut self, name: Value, args: &[Value]) -> impl ::std::future::Future<Output = Value> + Send { async move {
        let n = match name { Value::Str(s) => s, _ => return Value::Null };
        let params = args.get(0).cloned().unwrap_or(Value::Map(HashMap::new()));
        match self.implicit_api_call(&n, params).await {
            Ok(v) => v,
            Err(e) => {
                if matches!(self.verbose, Value::Bool(true)) {
                    eprintln!("[ccxt] {n} failed: {e}");
                }
                panic!("{e}");
            }
        }
    } }

    /// Loads markets (and currencies), dispatching `fetch_markets` /
    /// `fetch_currencies` / `set_markets` to the derived overrides.
    fn load_markets(&mut self, reload: bool, params: impl Into<crate::Params> + Send) -> impl ::std::future::Future<Output = Result<crate::types::Markets>> + Send { async move {
        let _ = params.into();
        let markets = crate::runtime::call_typed(async move {
        let reload_b = reload;
        if !reload_b && !self.markets.is_null() {
            return self.markets.clone();
        }
        let has_fetch_currencies = matches!(
            crate::get_value(&self.has, &Value::Str("fetchCurrencies".into())),
            Value::Bool(true),
        );
        let mut currencies = Value::Null;
        if has_fetch_currencies {
            if let Some(v) = self.dispatch_to_derived("fetch_currencies", Vec::new()).await {
                currencies = v;
            }
            // Exchange.ts loadMarketsHelper: fetchMarkets reads the just-fetched
            // currencies from `options['cachedCurrencies']` (latoken, kraken, bitso, hyperliquid).
            // Moved in and taken back out below: one object, as in JS.
            set_cached_currencies(&mut self.options, std::mem::take(&mut currencies));
        }
        let fetched = self.dispatch_to_derived("fetch_markets", Vec::new()).await;
        if let Some(c) = take_cached_currencies(&mut self.options) {
            currencies = c;
        }
        let fetched = match fetched {
            Some(v) => v,
            None => return Value::Null,
        };
        if matches!(fetched, Value::Null) {
            return self.markets.clone();
        }
        let preloaded_non_empty = matches!(&self.currencies, Value::Dict(m) if !m.is_empty());
        let currencies_arg = if matches!(&currencies, Value::Dict(m) if !m.is_empty()) {
            currencies
        } else if preloaded_non_empty {
            self.currencies.clone()
        } else {
            crate::exchange_stubs::synthesize_currencies_from_markets(&fetched, &self.precisionMode)
        };
        let is_prediction = matches!(
            crate::get_value(&self.has, &Value::Str("prediction".into())),
            Value::Bool(true),
        );
        if is_prediction {
            let _ = self.dispatch_to_derived("set_markets", vec![fetched, currencies_arg]).await;
        } else {
            <Self as crate::exchange_generated::ExchangeBase>::set_markets(self, fetched, &[currencies_arg]);
        }
        // Index markets_by_id by the secondary id (`id2`, e.g. apex's
        // crossSymbolName) too, so a WS handler that resolves a market from the
        // id2-based stream id (`safeMarket(data['s'])`) reaches the unified
        // symbol instead of a synthetic one.
        let markets_snapshot = self.markets.clone();
        if let Value::Dict(markets) = &markets_snapshot {
            if let Value::Dict(by_id_arc) = &self.markets_by_id {
                let mut by_id = (**by_id_arc).clone();
                for market in markets.values() {
                    let id  = crate::get_value(market, &Value::Str("id".into()));
                    let id2 = crate::get_value(market, &Value::Str("id2".into()));
                    if let (Value::Str(id2s), Value::Str(ids)) = (&id2, &id) {
                        if id2s != ids && !id2s.is_empty() && !by_id.contains_key(id2s.as_ref()) {
                            by_id.insert(id2s.to_string(), Value::List(vec![market.clone()]));
                        }
                    }
                }
                self.markets_by_id = Value::Map(by_id);
            }
        }
        let _ = (self.markets_by_id_typed(), self.currencies_by_id_typed());
        self.markets.clone()
        }).await?;
        Ok(crate::types::FromRaw::from_raw(markets))
    } }

    // ── super.X() shims — call the BASE (ExchangeBase) method, fully-qualified
    // so a derived override is bypassed (that is what `super.X()` means).
    fn super_describe(&self) -> Value {
        <Self as crate::exchange_generated::ExchangeBase>::describe(self)
    }
    fn super_set_sandbox_mode(&mut self, enabled: Value) {
        crate::types::IntoRaw::into_raw(<Self as crate::exchange_generated::ExchangeBase>::set_sandbox_mode(self, enabled.is_truthy()));
    }
    fn super_safe_market(&self, id: Value, market: Option<&crate::types::Market>, delim: Value, market_type: Value) -> crate::types::Market {
        <Self as crate::exchange_generated::ExchangeBase>::safe_market(self, id, market, &[delim, market_type])
    }
    fn super_handle_market_type_and_params(&self, method_name: Value, market: Option<&crate::types::Market>, params: Value, default_value: Value) -> Value {
        <Self as crate::exchange_generated::ExchangeBase>::handle_market_type_and_params(self, method_name, market, &[params, default_value])
    }
    fn super_market(&self, symbol: Value) -> Value {
        crate::types::IntoRaw::into_raw(<Self as crate::exchange_generated::ExchangeBase>::market_non_virtual(self, symbol.as_str().unwrap_or_default()))
    }
    fn super_amount_to_precision(&self, symbol: Value, amount: Value) -> Option<String> {
        <Self as crate::exchange_generated::ExchangeBase>::amount_to_precision(self, symbol, amount)
    }
    fn super_handle_margin_mode_and_params(&self, method_name: Value, params: Value, default_value: Value) -> Value {
        <Self as crate::exchange_generated::ExchangeBase>::handle_margin_mode_and_params(self, method_name, &[params, default_value])
    }
    fn super_safe_currency_code(&self, currency_id: Value, currency: Option<&crate::types::Currency>) -> Option<String> {
        <Self as crate::exchange_generated::ExchangeBase>::safe_currency_code(self, currency_id, currency)
    }
    fn super_set_markets(&mut self, markets: Value, currencies: Value) -> Value {
        <Self as crate::exchange_generated::ExchangeBase>::set_markets(self, markets, &[currencies])
    }
    fn super_network_id_to_code(&self, optional_args: &[Value]) -> Option<String> {
        <Self as crate::exchange_generated::ExchangeBase>::network_id_to_code(self, optional_args)
    }
    fn super_network_code_to_id(&self, network_code: Value, optional_args: &[Value]) -> Value {
        <Self as crate::exchange_generated::ExchangeBase>::network_code_to_id(self, network_code, optional_args)
    }
    fn super_fetch_deposit_address(&mut self, code: Value, params: Value) -> impl ::std::future::Future<Output = Value> + Send { async move {
        let typed = <Self as crate::exchange_generated::ExchangeBase>::fetch_deposit_address(self, code.as_str().unwrap_or_default(), params).await;
        crate::types::IntoRaw::into_raw(typed)
    } }
    fn super_load_markets(&mut self, reload: Value, params: Value) -> impl ::std::future::Future<Output = Value> + Send { async move {
        crate::types::IntoRaw::into_raw(<Self as ExchangeRuntime>::load_markets(self, reload.is_truthy(), params).await)
    } }
    // `self.X(..)` for the trait slots with no ExchangeBase method, so an override printed only in the trait impl stays callable.
    fn parse_deposit(&self, tx: Value, currency: Option<&crate::types::Currency>) -> Value { DerivedExchange::parse_deposit(self, tx, currency) }
    fn parse_withdrawal(&self, tx: Value, currency: Option<&crate::types::Currency>) -> Value { DerivedExchange::parse_withdrawal(self, tx, currency) }
    fn parse_bid_ask(&self, bidask: Value, price_key: Value, amount_key: Value, market: Option<&crate::types::Market>) -> Value { DerivedExchange::parse_bid_ask(self, bidask, price_key, amount_key, market) }
    fn parse_my_trade(&self, trade: Value, market: Option<&crate::types::Market>) -> Value { DerivedExchange::parse_my_trade(self, trade, market) }
}

impl<T: crate::exchange_generated::ExchangeBase> ExchangeRuntime for T {}
