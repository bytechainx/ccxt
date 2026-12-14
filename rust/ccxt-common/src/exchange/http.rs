// [INPUT]: 依赖 Exchange 状态、REST 发送准入 Hook、reqwest 与 JSON 解码
// [OUTPUT]: 提供统一 REST 请求发送、响应处理与传输计时
// [POS]: 通过 include! 纳入 Exchange 的 HTTP 实现
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

// HTTP operations keep the concrete exchange type for derived dispatch.

fn fetch_impl<'exchange, 'args, E: ExchangeRuntime>(
    exchange: &'exchange mut E,
    url: Value,
    optional_args: &'args [Value],
) -> impl ::std::future::Future<Output = Value> + Send + use<'exchange, 'args, E> {
    async move {
        let url_str = match &url {
            Value::Str(s) => s.to_string(),
            _ => crate::runtime::stringify_param(&url).into(),
        };
        let method = optional_args
            .get(0)
            .cloned()
            .unwrap_or(Value::Str("GET".into()));
        let headers = optional_args.get(1).cloned().unwrap_or(Value::Null);
        let body = optional_args.get(2).cloned().unwrap_or(Value::Null);
        let method_str = match &method {
            Value::Str(s) => s.to_string(),
            _ => "GET".to_string().into(),
        };
        let body_str = match &body {
            Value::Str(s) => Some(s.to_string()),
            _ => None,
        };
        let headers_map: HashMap<String, String> = match &headers {
            Value::Dict(m) => m
                .iter()
                .filter_map(|(k, v)| match v {
                    Value::Str(s) => Some((k.clone(), s.to_string())),
                    _ => None,
                })
                .collect(),
            _ => HashMap::new(),
        };
        match exchange
            .fetch_typed(&url_str, &method_str, headers_map, body_str)
            .await
        {
            Ok(v) => v,
            // `panic!` is the transpiled error convention — `ExchangeError`'s Display
            // renders `[Kind] message`, which `is_instance` matches on.
            Err(e) => panic!("{}", e),
        }
    }
}

fn fetch_typed_impl<'exchange, 'url, 'method, E: ExchangeRuntime>(
    exchange: &'exchange mut E,
    url: &'url str,
    method: &'method str,
    headers: HashMap<String, String>,
    body: Option<String>,
) -> impl ::std::future::Future<Output = Result<Value>> + Send + use<'exchange, 'url, 'method, E> {
    Box::pin(async move {
        timings_add(1, 0, 0);
        exchange.last_request_url = Value::Str(url.to_string().into());
        exchange.last_request_headers = Value::Map(
            headers
                .iter()
                .map(|(k, v)| (k.clone(), Value::Str(v.clone().into())))
                .collect(),
        );
        exchange.last_request_body = match &body {
            Some(b) => Value::Str(b.clone().into()),
            None => Value::Null,
        };
        // map iteration is unordered, so sort the fragments for a deterministic pick
        if let Value::Dict(byUrl) = &exchange.mock_response_by_url {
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
        if !matches!(exchange.mock_response, Value::Null) {
            return Ok(exchange.mock_response.clone());
        }
        let proxy_defined = |v: &Value| matches!(v, Value::Str(s) if !s.is_empty());
        let used_proxies = [
            proxy_defined(&exchange.httpProxy) || proxy_defined(&exchange.http_proxy),
            proxy_defined(&exchange.httpsProxy) || proxy_defined(&exchange.https_proxy),
            proxy_defined(&exchange.socksProxy) || proxy_defined(&exchange.socks_proxy),
        ]
        .iter()
        .filter(|x| **x)
        .count();
        if used_proxies > 1 {
            return Err(ExchangeError::new(
            "InvalidProxySettings",
            format!("{} you have multiple conflicting proxy settings, please use only one from: httpProxy, httpsProxy, socksProxy",
                match &exchange.id { Value::Str(s) => s.as_ref(), _ => "" }),
        ));
        }
        let client = exchange.http_client().clone();
        let method_parsed = reqwest::Method::from_bytes(method.as_bytes()).map_err(|_| {
            ExchangeError::new("BadRequest", format!("invalid HTTP method: {method}"))
        })?;
        let mut req = client.request(method_parsed, url);
        for (k, v) in &exchange.internals.headers {
            req = req.header(k, v);
        }
        for (k, v) in &headers {
            req = req.header(k, v);
        }
        if exchange.is_verbose() {
            eprintln!("[ccxt] {method} {url}");
            for (k, v) in &exchange.internals.headers {
                eprintln!("[ccxt]   {k}: {v}");
            }
            for (k, v) in &headers {
                eprintln!("[ccxt]   {k}: {v}");
            }
            if let Some(b) = &body {
                eprintln!("[ccxt]   request body: {b}");
            }
        }
        if let Some(b) = body {
            req = req.body(b);
        }
        let __http_t0 = std::time::Instant::now();
        let send_hook = exchange.internals.throttle.rest_send_hook.as_ref();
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
            let joined = resp
                .headers()
                .get_all(name)
                .iter()
                .filter_map(|v| v.to_str().ok())
                .collect::<Vec<&str>>()
                .join(", ");
            response_headers.insert(name.as_str().to_string(), Value::Str(joined.into()));
        }
        let response_headers_value = Value::Map(response_headers.into_iter().collect());
        exchange.last_response_headers = response_headers_value.clone();
        let body = resp.bytes().await?;
        if let Some(hook) = exchange.internals.throttle.raw_response_hook() {
            emit_raw_response(hook, RawResponseKind::Rest { status }, &body);
        }
        let text = decode_rest_body(&body);
        timings_add(0, __http_t0.elapsed().as_nanos() as u64, 0);
        if exchange.is_verbose() {
            eprintln!("[ccxt] ← {status} {} bytes", text.len());
            const CAP: usize = 16384;
            if text.len() > CAP {
                eprintln!(
                    "[ccxt]   response body: {}… ({} bytes total)",
                    &text[..text
                        .char_indices()
                        .take_while(|(i, _)| *i < CAP)
                        .last()
                        .map(|(i, c)| i + c.len_utf8())
                        .unwrap_or(0)],
                    text.len()
                );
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
            Ok(j) => Value::from_json(&j),
            Err(_) => Value::Null,
        };
        timings_add(0, 0, __json_t0.elapsed().as_nanos() as u64);
        // Venues also report failures in a 2xx body, so every response goes through
        // the derived handle_errors; a Null result falls back to httpExceptions.
        let handled = crate::exchange::DerivedExchange::handle_errors(
            exchange,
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
            exchange.handle_http_status_code(
                Value::Int(status as i64),
                Value::Str(reason.into()),
                Value::Str(url.to_string().into()),
                Value::Str(method.to_string().into()),
                Value::Str(text.clone().into()),
            );
        }
        if status >= 400 {
            return Err(ExchangeError::new(
                if status == 429 {
                    "RateLimitExceeded"
                } else if status >= 500 {
                    "ExchangeNotAvailable"
                } else {
                    "ExchangeError"
                },
                format!("HTTP {status}: {text}"),
            ));
        }
        if matches!(json, Value::Null) {
            return Ok(Value::Str(text.into()));
        }
        Ok(json)
    })
}

fn request_typed_impl<'exchange, 'path, 'scope, 'verb, E: ExchangeRuntime>(
    exchange: &'exchange mut E,
    path: &'path str,
    scope_segments: &'scope [String],
    verb: &'verb str,
    params: Value,
    cost: Value,
) -> impl ::std::future::Future<Output = Result<Value>> + Send + use<'exchange, 'path, 'scope, 'verb, E>
{
    async move {
        // Mock transport responses only; preserve the signed request metadata.
        if matches!(exchange.mock_response, Value::Null)
            && matches!(exchange.mock_response_by_url, Value::Null)
        {
            exchange.throttle(&[cost]).await;
        }
        let api_arg = Value::Array(
            scope_segments
                .iter()
                .map(|s| Value::Str(s.clone().into()))
                .collect(),
        );
        let scope_lookup: String = scope_segments.first().cloned().unwrap_or_default();
        // Static dispatch to the derived exchange's sign override.
        let signed = crate::exchange::DerivedExchange::sign(
            exchange,
            path,
            &[
                api_arg,
                Value::Str(verb.to_string().into()),
                params.clone(),
                Value::Null,
                Value::Null,
            ],
        );
        if let Value::Dict(m) = &signed {
            let url = match m.get("url") {
                Some(Value::Str(s)) => s.to_string(),
                _ => String::new().into(),
            };
            let method = match m.get("method") {
                Some(Value::Str(s)) => s.to_string(),
                _ => verb.to_string().into(),
            };
            let body = match m.get("body") {
                Some(Value::Str(s)) => Some(s.to_string()),
                _ => None,
            };
            let headers = match m.get("headers") {
                Some(Value::Dict(h)) => h
                    .iter()
                    .filter_map(|(k, v)| match v {
                        Value::Str(s) => Some((k.clone(), s.to_string())),
                        _ => None,
                    })
                    .collect::<HashMap<_, _>>(),
                _ => HashMap::new(),
            };
            if !url.is_empty() {
                return exchange.fetch_typed(&url, &method, headers, body).await;
            }
        }
        let base = exchange.url_for_scope(&scope_lookup).ok_or_else(|| {
            ExchangeError::new(
                "BadRequest",
                format!("no URL configured for api scope `{scope_lookup}`"),
            )
        })?;
        let path_str = exchange.implode_params(Value::Str(path.to_string().into()), params.clone());
        let consumed_keys = exchange.extract_path_params(path);
        let remaining_params = match params {
            Value::Dict(m) => {
                let mut keep = HashMap::new();
                let m = Arc::try_unwrap(m).unwrap_or_else(|a| (*a).clone());
                for (k, v) in m {
                    if !consumed_keys.contains(&k) {
                        keep.insert(k, v);
                    }
                }
                Value::Map(keep)
            }
            other => other,
        };
        let mut url = format!(
            "{}/{}",
            base.trim_end_matches('/'),
            path_str.trim_start_matches('/')
        );
        let mut body: Option<String> = None;
        let qs = match &remaining_params {
            Value::Dict(m) if !m.is_empty() => exchange.urlencode_kv(&remaining_params),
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
            if let Value::Str(k) = &exchange.apiKey {
                headers.insert("X-MBX-APIKEY".to_string(), k.to_string());
            }
        }
        exchange.fetch_typed(&url, verb, headers, body).await
    }
}

fn implicit_api_call_impl<'exchange, 'name, E: ExchangeRuntime>(
    exchange: &'exchange mut E,
    name: &'name str,
    params: Value,
) -> impl ::std::future::Future<Output = Result<Value>> + Send + use<'exchange, 'name, E> {
    async move {
        if exchange.internals.implicit_api.is_empty() {
            exchange.build_implicit_api();
        }
        let entry = exchange.internals.implicit_api.get(name).cloned();
        let (path, scope_segments, verb, config) = match entry {
            Some(t) => t,
            None => {
                return Err(ExchangeError::new(
                    "NotSupported",
                    format!("implicit API method {name} not found in api block"),
                ))
            }
        };
        let api = Value::Array(
            scope_segments
                .iter()
                .map(|s| Value::Str(s.clone().into()))
                .collect(),
        );
        let cost = if matches!(exchange.enableRateLimit, Value::Bool(true)) {
            exchange
                .call_dynamic(
                    "calculate_rate_limiter_cost",
                    vec![
                        api,
                        Value::Str(verb.clone().into()),
                        Value::Str(path.clone().into()),
                        params.clone(),
                        config,
                    ],
                )
                .await
        } else {
            Value::Null
        };
        exchange
            .request_typed(&path, &scope_segments, &verb, params, cost)
            .await
    }
}

fn implicit_api_rate_limit_cost_impl<'exchange, 'name, E: ExchangeRuntime>(
    exchange: &'exchange mut E,
    name: &'name str,
    params: Value,
) -> impl ::std::future::Future<Output = Result<Value>> + Send + use<'exchange, 'name, E> {
    async move {
        if exchange.internals.implicit_api.is_empty() {
            exchange.build_implicit_api();
        }
        let (path, scope_segments, verb, config) = exchange
            .internals
            .implicit_api
            .get(name)
            .cloned()
            .ok_or_else(|| {
                ExchangeError::new(
                    "NotSupported",
                    format!("implicit API method {name} not found in api block"),
                )
            })?;
        let api = Value::Array(
            scope_segments
                .iter()
                .map(|s| Value::Str(s.clone().into()))
                .collect(),
        );
        Ok(exchange
            .call_dynamic(
                "calculate_rate_limiter_cost",
                vec![
                    api,
                    Value::Str(verb.into()),
                    Value::Str(path.into()),
                    params,
                    config,
                ],
            )
            .await)
    }
}
