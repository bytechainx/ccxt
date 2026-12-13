// ---------------------------------------------------------------------------
// I/O: the router HTTP client
// ---------------------------------------------------------------------------

/// The query keys forwarded to GET /route, in a fixed order so that two ports
/// build a byte-identical URL.
const ROUTE_QUERY_KEYS: [&str; 14] = [
    "amountIn", "amountOut", "strategy", "maxVenues", "bridges", "exchanges", "balances",
    "balanceMode", "includeQuotes", "includeFees", "certified", "requireFullFill",
    "hopPenaltyBps", "minLegNotional",
];

impl<V: RouterVenue> OrderRouter<V> {
    /// Percent-encodes exactly what JavaScript's `encodeURIComponent` leaves
    /// alone, so six ports produce the same URL byte for byte.
    ///
    /// Deliberately not `urlencoding::encode`: that is `application/x-www-form-
    /// urlencoded`, which escapes `!`, `'`, `(`, `)`, `*` and renders a space as
    /// `+`. `encodeURIComponent` does neither. A route whose bridge list or
    /// balances string contains any of those would sign a different URL here
    /// than in the other five.
    fn encode_uri_component(text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        for byte in text.as_bytes() {
            let c = *byte;
            let unreserved = c.is_ascii_alphanumeric()
                || matches!(c, b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')');
            if unreserved {
                out.push(c as char);
            } else {
                out.push_str(&format!("%{:02X}", c));
            }
        }
        out
    }

    /// Renders one query parameter's value the way the other five ports do.
    fn query_text(&self, value: &Value) -> RouterResult<String> {
        Ok(match value {
            Value::Bool(flag) => (if *flag { "true" } else { "false" }).to_string(),
            Value::Int(n) => self.format_number(*n as f64)?,
            Value::Float(n) => self.format_number(*n)?,
            Value::Arr(items) => items
                .iter()
                .map(|item| match item {
                    Value::Str(s) => s.to_string(),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<String>>()
                .join(","),
            Value::Str(s) => s.to_string(),
            //  REFUSED rather than debug-formatted. This used to end in `format!("{other:?}")`,
            //  which renders a map as Rust's own debug form and ships it: the server then
            //  rejects a value naming neither what was sent nor what was wanted. `balances` is
            //  the one param with a meaningful map form and it is rendered before it gets here.
            other => {
                return Err(bad_request(&format!(
                    "OrderRouter: a route parameter must be a string, number, boolean or list; got {other:?}"
                )))
            }
        })
    }

    /// Refuses neither-or-both amounts before a byte reaches the wire.
    ///
    /// Shared by `fetch_route` and `watch_route` because the service runs ONE parser
    /// for both and they must not disagree about what is valid.
    pub fn assert_route_amounts(params: &Value, method: &str) -> RouterResult<()> {
        let has_amount_in = field(params, "amountIn").is_some();
        let has_amount_out = field(params, "amountOut").is_some();
        if has_amount_in == has_amount_out {
            return Err(bad_request(&format!(
                "{method} requires exactly one of amountIn or amountOut"
            )));
        }
        Ok(())
    }

    /// Builds the wss url for `GET /stream/route`, refusing what the endpoint refuses.
    pub fn stream_url(&self, from_asset: &str, to_asset: &str, params: &Value) -> RouterResult<String> {
        if from_asset.is_empty() || to_asset.is_empty() {
            return Err(arguments_required("watchRoute requires fromAsset and toAsset"));
        }
        Self::assert_route_amounts(params, "watchRoute")?;
        // REFUSED HERE, not by the server closing the socket on us. A stream is held open
        // for minutes and carries no channel to update the holdings it was opened with, so
        // every frame after the first would price a portfolio the caller may already have
        // traded away.
        if field(params, "balances").is_some() {
            return Err(bad_request(
                "OrderRouter: /stream/route does not accept balances — a socket outlives the holdings it was opened with. Use fetch_route",
            ));
        }
        if field(params, "balanceMode").is_some() {
            return Err(bad_request(
                "OrderRouter: /stream/route does not accept balanceMode, because it does not accept balances. Use fetch_route",
            ));
        }
        // the same venue filter fetch_route applies. A router built with venues can only
        // execute on those, so a stream that quoted the rest would hand back routes its own
        // executor must refuse. The caller's own exchanges parameter still wins.
        let scoped_params: Value;
        let params = if !self.venues.is_empty() && field(params, "exchanges").is_none() {
            let mut scoped = params.as_map().cloned().unwrap_or_default();
            let stored_ids: Vec<String> = self.venues.keys().cloned().collect();
            scoped.insert("exchanges".to_string(), Value::from(stored_ids.join(",")));
            scoped_params = Value::map(scoped);
            &scoped_params
        } else {
            params
        };
        // includeQuotes is deliberately NOT defaulted: the service defaults it to false on
        // this endpoint and true on the REST one, and the query builder omits what the
        // caller did not set.
        let mut query = format!(
            "from={}&to={}",
            Self::encode_uri_component(&from_asset.to_uppercase()),
            Self::encode_uri_component(&to_asset.to_uppercase())
        );
        for key in ROUTE_QUERY_KEYS.iter() {
            let value = match field(params, key) {
                Some(found) => found,
                None => continue,
            };
            let text = self.query_text(value)?;
            query.push('&');
            query.push_str(key);
            query.push('=');
            query.push_str(&Self::encode_uri_component(&text));
        }
        let base = if let Some(rest) = self.base_url.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = self.base_url.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            self.base_url.clone()
        };
        Ok(format!("{base}/stream/route?{query}"))
    }

    /// Maps a websocket close code onto the error the same refusal raises over REST.
    /// `None` for an ordinary close.
    pub fn stream_close_error(&self, code: u16, last_frame: &Value) -> Option<ExchangeError> {
        if code == 1008 {
            // the service sends ONE json frame carrying the same `error` string the REST
            // endpoint would have answered a 400 with — including a bridged exact-out,
            // which REST refuses as a 501. Same refusal, same error.
            let message = self.string_at(last_frame, "error", "the router rejected the stream request");
            return Some(bad_request(&format!("OrderRouter: {message}")));
        }
        if code == 1013 {
            // try again later: the cache was cold when the socket was accepted. A stream
            // carries no status codes once open, so this is the only way the service can say
            // what a REST 503 says — and it is the same retry, not a fault.
            let message = self.string_at(last_frame, "error", "the router cache is cold");
            let cold = self.cold_cache_suffix(last_frame);
            return Some(ExchangeError::new(
                "ExchangeNotAvailable",
                format!("OrderRouter: {message}{cold}"),
            ));
        }
        if code == 1000 || code == 1005 || code == 0 {
            // a clean close, or one with no code, which is what a caller-requested stop
            // looks like from here
            return None;
        }
        Some(ExchangeError::new(
            "ExchangeNotAvailable",
            format!("OrderRouter: the route stream closed with code {code}"),
        ))
    }

    /// The same route as `fetch_route`, pushed over a websocket whenever any market it
    /// depends on moves.
    ///
    /// BLOCKS until the stream ends: `on_route` is how you read it. Return `"stop"` from the
    /// hook to close the socket cleanly; the call then returns the last route it saw. Every
    /// frame is stamped with the same client-side keys `fetch_route` stamps, so it can go
    /// straight into `build_execution_plan`.
    ///
    /// `balances` and `balanceMode` are refused — see `stream_url` for why — and
    /// `includeQuotes` is left to the endpoint's own default, which is false here.
    ///
    /// Unlike `execute`'s step hook, this one is a plain parameter rather than something
    /// stored on the client: nothing here has to survive in a `Value`, so the closed-enum
    /// workaround `set_on_step` needs does not apply.
    pub async fn watch_route(
        &self,
        from_asset: &str,
        to_asset: &str,
        params: &Value,
        on_route: &mut dyn FnMut(&Value) -> String,
    ) -> RouterResult<Value> {
        use futures::StreamExt;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        use tokio_tungstenite::tungstenite::Message;

        self.ensure_raw_http_allowed()?;
        // built BEFORE the socket, so a refusal this client can make itself costs no
        // connection
        let url = self.stream_url(from_asset, to_asset, params)?;
        let mut request = url.as_str().into_client_request().map_err(|e| {
            ExchangeError::new("ExchangeNotAvailable", format!("OrderRouter: {e}"))
        })?;
        {
            let headers = request.headers_mut();
            // omitted entirely when absent: an empty x-api-key reads as a malformed
            // credential to a server that still authenticates, not as an anonymous caller
            if !self.api_key.is_empty() {
                let key = self.api_key.parse().map_err(|_| {
                    bad_request("OrderRouter: the apiKey cannot be sent as a header")
                })?;
                headers.insert("x-api-key", key);
            }
            let request_id = self.string_at(params, "requestId", "");
            if !request_id.is_empty() && request_id.len() <= 200 {
                if let Ok(value) = request_id.parse() {
                    headers.insert("x-request-id", value);
                }
            }
            // a userAgent that is not a valid header value is skipped, like x-request-id
            if !self.user_agent.is_empty() {
                if let Ok(value) = self.user_agent.parse() {
                    headers.insert("user-agent", value);
                }
            }
        }
        let (socket, _response) = match tokio_tungstenite::connect_async(request).await {
            Ok(pair) => pair,
            Err(e) => return Err(self.stream_handshake_error(&e.to_string())),
        };
        let (_write, mut read) = socket.split();
        let upper_from = from_asset.to_uppercase();
        let upper_to = to_asset.to_uppercase();
        let required_full_fill = self.bool_at(params, "requireFullFill", false);
        let mut last_frame = Value::Map(HashMap::new());
        let mut last_route = Value::Map(HashMap::new());
        while let Some(next) = read.next().await {
            let message = match next {
                Ok(found) => found,
                Err(_) => break,
            };
            match message {
                Message::Close(frame) => {
                    let code = frame.map(|f| u16::from(f.code)).unwrap_or(0);
                    return match self.stream_close_error(code, &last_frame) {
                        Some(failure) => Err(failure),
                        None => Ok(last_route),
                    };
                }
                Message::Text(text) => {
                    let parsed: serde_json::Value = serde_json::from_str(&text)
                        .map_err(|_| exchange_error("OrderRouter stream sent a non-JSON frame"))?;
                    let mut frame = Value::from_json(&parsed);
                    // Held whether or not it looks like a route: a REFUSAL arrives as one
                    // ordinary frame and only the close code that follows says it was one.
                    last_frame = frame.clone();
                    if !self.string_at(&frame, "error", "").is_empty() {
                        // not a route — wait for the close code to say which refusal it is
                        continue;
                    }
                    // the same client-side stamps fetch_route applies, for the same reason:
                    // every frame is a route build_execution_plan may be handed
                    Self::put(&mut frame, "clientRequestedFrom", Value::Str(upper_from.clone().into()));
                    Self::put(&mut frame, "clientRequestedTo", Value::Str(upper_to.clone().into()));
                    Self::put(
                        &mut frame,
                        "clientRequestedRequireFullFill",
                        Value::Bool(required_full_fill),
                    );
                    last_route = frame.clone();
                    if on_route(&frame) == "stop" {
                        return Ok(last_route);
                    }
                }
                _ => {
                    // ping/pong/binary: tungstenite answers pings itself, and this endpoint
                    // sends nothing binary
                }
            }
        }
        // the stream ended without a close frame
        match self.stream_close_error(0, &last_frame) {
            Some(failure) => Err(failure),
            None => Ok(last_route),
        }
    }

    /// Maps a failed websocket upgrade onto the same error the REST path raises for that
    /// status. 401, 429 and 503 happen BEFORE the upgrade, so they never arrive as close
    /// codes, and the transport reports them only as text.
    pub fn stream_handshake_error(&self, message: &str) -> ExchangeError {
        if message.contains("401") {
            return ExchangeError::new("AuthenticationError", "OrderRouter: unauthorized".to_string());
        }
        if message.contains("403") {
            //  same ipv4-only refusal as the REST path, and the same reason not to call it an
            //  authentication failure: this service has no credential to get wrong
            return ExchangeError::new("PermissionDenied", "OrderRouter: the router resolved this client to a non-IPv4 address and refused it; reach it over IPv4".to_string());
        }
        if message.contains("429") {
            return ExchangeError::new("RateLimitExceeded", "OrderRouter: rate limit exceeded".to_string());
        }
        ExchangeError::new("ExchangeNotAvailable", format!("OrderRouter: {message}"))
    }

    /// Builds the fully-formed `/route` url, including the query string.
    ///
    /// Split out from `fetch_route` so the URL construction — the part that has
    /// to be byte-identical across six languages — is testable without a
    /// network.
    pub fn build_route_url(
        &self,
        from_asset: &str,
        to_asset: &str,
        params: &Value,
    ) -> RouterResult<String> {
        if from_asset.is_empty() || to_asset.is_empty() {
            return Err(arguments_required("fetchRoute requires fromAsset and toAsset"));
        }
        Self::assert_route_amounts(params, "fetchRoute")?;
        let mut query = format!(
            "from={}&to={}",
            Self::encode_uri_component(&from_asset.to_uppercase()),
            Self::encode_uri_component(&to_asset.to_uppercase())
        );
        for key in ROUTE_QUERY_KEYS.iter() {
            let value = match field(params, key) {
                Some(found) => found,
                None => continue,
            };
            let text = self.query_text(value)?;
            query.push('&');
            query.push_str(key);
            query.push('=');
            query.push_str(&Self::encode_uri_component(&text));
        }
        Ok(format!("{}/route?{}", self.base_url, query))
    }

    /// Builds the `POST /route` JSON body — the same fields as the query
    /// string, by the same names.
    ///
    /// HOLDINGS NEVER TRAVEL IN A URL. The service scrubs balances out of its
    /// own logs, but a URL does not stay inside that process: the standard
    /// deployment puts a reverse proxy in front, and nginx, an ALB and a CDN all
    /// log the full request line by default. So do browser history and
    /// client-side tracing, and a `Referer` carries it off-origin. None of that
    /// is reachable from the router, and no amount of in-process redaction fixes
    /// it — the fix is for the wallet not to be in the URL.
    pub fn build_route_body(
        &self,
        from_asset: &str,
        to_asset: &str,
        params: &Value,
    ) -> RouterResult<Value> {
        if from_asset.is_empty() || to_asset.is_empty() {
            return Err(arguments_required("fetchRoute requires fromAsset and toAsset"));
        }
        Self::assert_route_amounts(params, "fetchRoute")?;
        let mut body = Value::Dict(Arc::new(HashMap::new()));
        Self::put(&mut body, "from", Value::Str(from_asset.to_uppercase().into()));
        Self::put(&mut body, "to", Value::Str(to_asset.to_uppercase().into()));
        for key in ROUTE_QUERY_KEYS.iter() {
            let value = match field(params, key) {
                Some(found) => found,
                None => continue,
            };
            // numbers and booleans travel as themselves — the body is JSON and
            // the service's own schema types amountIn as a number. Everything
            // else uses the same text form the query string uses, so one handler
            // reads both verbs.
            //  balances FIRST, before the number/boolean shortcut: a numeric balances is not
            //  a wallet, and letting it through as a JSON number sent it to the server to be
            //  refused there.
            let encoded = if *key == "balances" {
                Value::Str(self.render_balances(value)?.into())
            } else {
                match value {
                    Value::Bool(flag) => Value::Bool(*flag),
                    Value::Int(n) => Value::Int(*n),
                    Value::Float(n) => Value::Float(*n),
                    other => Value::Str(self.query_text(other)?.into()),
                }
            };
            Self::put(&mut body, key, encoded);
        }
        Ok(body)
    }

    /// Asks the router how to convert one asset into another, over the venues
    /// and bridges it has live books for.
    ///
    /// An unroutable pair comes back as a RouteResult carrying an
    /// `unroutableReason`, NOT as an error: refusing to quote is a deliberate
    /// outcome, not a failure.
    pub async fn fetch_route(
        &self,
        from_asset: &str,
        to_asset: &str,
        params: &Value,
    ) -> RouterResult<Value> {
        self.ensure_raw_http_allowed()?;
        //  THE STORED VENUES ANSWER TWO QUESTIONS HERE, and a caller-supplied value wins both.
        //  `exchanges` is cheap and always right: a route naming a venue you hold no keys for
        //  is not a route you can take. `balances` reads every venue's wallet, so it happens
        //  only when venues were installed and the caller supplied none of their own.
        let owned_params;
        let params = if self.venues.is_empty() {
            params
        } else {
            let mut map = match params.as_map() {
                Some(existing) => existing.clone(),
                None => HashMap::new(),
            };
            if field(params, "exchanges").is_none() {
                let ids: Vec<String> = self.venues.keys().cloned().collect();
                map.insert("exchanges".into(), Value::Str(ids.join(",").into()));
            }
            if self.track_balances && field(params, "balances").is_none() {
                map.insert("balances".into(), Value::Str(self.load_balances(false).await?.into()));
            }
            owned_params = Value::Map(map);
            &owned_params
        };
        // A request carrying no holdings still goes as a GET: cacheable,
        // linkable, and what every existing caller already uses. One that
        // carries them is POSTed — see build_route_body for why.
        let sends_balances = field(params, "balances").is_some();
        // an audit id the caller chose, so their log and the router's decision log can be
        // joined. The service mints one when this is absent, and echoes whichever it used.
        let request_id = self.string_at(params, "requestId", "");
        let mut route = if sends_balances {
            let body = self.build_route_body(from_asset, to_asset, params)?;
            self.request(&format!("{}/route", self.base_url), "POST", &body, &request_id).await?
        } else {
            let url = self.build_route_url(from_asset, to_asset, params)?;
            self.request(&url, "GET", &Value::Null, &request_id).await?
        };
        if sends_balances {
            // CHECKED HERE, not only in fetch_route_with_balances. `balances` is a
            // documented parameter of this method, and a caller who passes it directly was
            // getting no verification at all — the same silent failure, one call lower down.
            self.assert_balances_applied(&route, params)?;
        }
        // What THIS CLIENT asked for, stamped client-side so check_execution_plan_safety can
        // tell a flag that was honoured from one that was lost in transit. requireFullFill is
        // the one route parameter that fails OPEN.
        Self::put(
            &mut route,
            "clientRequestedRequireFullFill",
            Value::Bool(self.bool_at(params, "requireFullFill", false)),
        );
        // Stamp what THIS CLIENT asked for, client-side, so build_execution_plan
        // can check the answer against the question. Everything else in the
        // response — from, to, pair, side — is the server's word for it, and the
        // plan used to trust all of it: a compromised or simply buggy router
        // could name any real market and the safety checks, which only test
        // internal consistency against that market, would pass it under the
        // 25 USD cap.
        Self::put(&mut route, "clientRequestedFrom", Value::Str(from_asset.to_uppercase().into()));
        Self::put(&mut route, "clientRequestedTo", Value::Str(to_asset.to_uppercase().into()));
        Ok(route)
    }

    /// Errors unless the router confirmed it read the holdings that were sent.
    pub fn assert_balances_applied(&self, route: &Value, params: &Value) -> RouterResult<()> {
        if !self.bool_at(params, "requireBalancesApplied", true) {
            // the caller opted out, with their eyes open
            return Ok(());
        }
        // /route declares its query without a JSON schema, so a router that predates the
        // balances feature IGNORES them and answers byte-identically to one that never
        // received any.
        if !self.string_at(route, "balancesApplied", "").is_empty() {
            return Ok(());
        }
        // An EMPTY echo is ambiguous on its own: "" is also the honest answer to `balances=`
        // meaning "I hold nothing". balanceEntryCount disambiguates by PRESENCE, not by
        // value — a current server sends 0, a server that never heard of the feature sends
        // nothing at all. This is the case the old check skipped outright.
        if self.number_at(route, "balanceEntryCount", -1.0) >= 0.0 {
            return Ok(());
        }
        Err(exchange_error(
            "OrderRouter did not echo balancesApplied: the balances were ignored, so this route is not funded-aware",
        ))
    }

    /// Renders a retry interval as a message suffix, empty when the service sent
    /// none.
    fn retry_suffix(retry_after: &str) -> String {
        if retry_after.is_empty() {
            return String::new();
        }
        format!(", retry after {retry_after}s")
    }

    /// Renders the book counts a `cache_cold` refusal carries, so a caller can
    /// log why it was refused.
    fn cold_cache_suffix(&self, body: &Value) -> String {
        let total = self.number_at(body, "bookCount", 0.0);
        if total <= 0.0 {
            return String::new();
        }
        let fresh = self.number_at(body, "freshCount", 0.0);
        let needed = self.number_at(body, "minFreshBooksForReady", 0.0);
        match (
            self.format_number(fresh),
            self.format_number(total),
            self.format_number(needed),
        ) {
            (Ok(fresh_text), Ok(total_text), Ok(needed_text)) => {
                format!(" ({fresh_text} of {total_text} books fresh, {needed_text} needed)")
            }
            // a count this class cannot render is a count it will not guess at:
            // the suffix is dropped whole rather than reporting a number that
            // differs from what the other five ports would print
            _ => String::new(),
        }
    }

    // 路由服务连接独立于交易所发包门禁，严格部署需要在打开连接前拒绝它。
    fn ensure_raw_http_allowed(&self) -> RouterResult<()> {
        if self.allow_raw_http {
            return Ok(());
        }
        Err(ExchangeError::new(
            "PermissionDenied",
            "OrderRouter 的直连 HTTP 发包已被 allowRawHttp 禁止",
        ))
    }

    /// Performs the authenticated call and maps router status codes onto ccxt
    /// error kinds.
    pub async fn request(
        &self,
        url: &str,
        method: &str,
        request_body: &Value,
        request_id: &str,
    ) -> RouterResult<Value> {
        self.ensure_raw_http_allowed()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_millis(self.timeout_ms.max(0.0) as u64))
            .build()
            .map_err(|e| ExchangeError::new("ExchangeNotAvailable", format!("OrderRouter could not build an http client: {e}")))?;
        let mut builder = if method == "POST" {
            client
                .post(url)
                .header("Content-Type", "application/json")
                .body(request_body.to_json().to_string())
        } else {
            client.get(url)
        };
        builder = builder.header("Accept", "application/json");
        if !self.api_key.is_empty() {
            builder = builder.header("x-api-key", &self.api_key);
        }
        if !request_id.is_empty() && request_id.len() <= 200 {
            // the service caps this at 200 characters and mints its own when absent, so a
            // longer one is dropped rather than sent and rejected
            builder = builder.header("x-request-id", request_id);
        }
        if !self.user_agent.is_empty() {
            // only when configured: an empty value keeps reqwest's own default rather than
            // sending a blank one. (Browsers forbid setting User-Agent, so the TS port silently
            // drops it there; no such restriction applies here.)
            builder = builder.header("User-Agent", &self.user_agent);
        }
        let response = builder.send().await;
        let response = match response {
            Ok(found) => found,
            Err(e) => {
                if e.is_timeout() {
                    return Err(ExchangeError::new(
                        "RequestTimeout",
                        format!("OrderRouter request timed out after {}ms", self.timeout_ms),
                    ));
                }
                return Err(ExchangeError::new(
                    "ExchangeNotAvailable",
                    format!("OrderRouter request failed: {e}"),
                ));
            }
        };
        let status = response.status().as_u16();
        // READ BEFORE THE BODY. On a 429 or a 503 this is the only number that
        // says how long to wait, and a caller told "unavailable" with no
        // interval retries blind.
        //
        // The two headers are NOT interchangeable and are kept apart on purpose.
        // retry-after answers "how long until this particular refusal clears";
        // x-ratelimit-reset answers "how long until the rate-limit window rolls
        // over", which is the same question ONLY on a 429. Using the window as a
        // fallback for a cold cache would tell a caller to wait a full minute for
        // a cache that repopulates in seconds.
        let header_text = |name: &str| -> String {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string()
        };
        let retry_after = header_text("retry-after");
        let rate_limit_reset = header_text("x-ratelimit-reset");
        let text = response.text().await.map_err(|e| {
            ExchangeError::new("ExchangeNotAvailable", format!("OrderRouter request failed: {e}"))
        })?;
        let parsed: serde_json::Value = serde_json::from_str(&text)
            .map_err(|_| exchange_error("OrderRouter returned a non-JSON body"))?;
        let body = Value::from_json(&parsed);
        if (200..300).contains(&status) {
            return Ok(body);
        }
        // 404 and 501 carry a complete RouteResult explaining the refusal —
        // `no_market` and `exact_out_multi_hop_unsupported` are routing
        // outcomes, and turning them into errors would make the caller parse an
        // error string to recover a structure it already has.
        if (status == 404 || status == 501) && !self.string_at(&body, "unroutableReason", "").is_empty() {
            return Ok(body);
        }
        let message = self.string_at(&body, "error", &format!("http status {status}"));
        if status == 503 {
            // /ready answers 503 WITH ITS ANSWER: a Readiness body saying
            // not_ready and why. That is the result of the probe, not a failure
            // of it — erroring would hide the very counts the caller asked for.
            // Distinguished by shape, exactly as 404 and 501 are above.
            if !self.string_at(&body, "status", "").is_empty() {
                return Ok(body);
            }
            // Every other 503 is cache_cold: the router is alive but has too few
            // fresh books to rank on, typically for a few seconds after a restart
            // while the connectors repopulate. It is a RETRY, and the generic
            // ExchangeError this used to raise made it indistinguishable from a
            // permanent server fault.
            let cold = self.cold_cache_suffix(&body);
            let retry = Self::retry_suffix(&retry_after);
            return Err(ExchangeError::new(
                "ExchangeNotAvailable",
                format!("OrderRouter: {message}{cold}{retry}"),
            ));
        }
        if status == 429 {
            // the window rollover IS the retry interval here, so it stands in when
            // the service sent no retry-after
            let limit_interval = if retry_after.is_empty() { &rate_limit_reset } else { &retry_after };
            let retry = Self::retry_suffix(limit_interval);
            return Err(ExchangeError::new(
                "RateLimitExceeded",
                format!("OrderRouter: {message}{retry}"),
            ));
        }
        if status == 403 {
            //  NOT an authentication failure. The service has no API key; its only 403 is the
            //  ipv4-only refusal, raised before rate limiting when the resolved client address
            //  is not a dotted quad. Calling it an auth error sends the caller looking for a
            //  credential that exists for nobody, while the real remedy goes unsaid.
            return Err(ExchangeError::new(
                "PermissionDenied",
                format!("OrderRouter: {message} — the router resolved this client to a non-IPv4 address and refused it; reach it over IPv4"),
            ));
        }
        let kind = match status {
            400 => "BadRequest",
            401 => "AuthenticationError",
            408 | 504 => "RequestTimeout",
            _ => "ExchangeError",
        };
        Err(ExchangeError::new(kind, format!("OrderRouter: {message}")))
    }

    /// Liveness only — the service answers 200 from the first millisecond of
    /// boot, before a single venue has connected. Use `fetch_readiness` to decide
    /// whether the router can actually price anything.
    pub async fn fetch_health(&self) -> RouterResult<Value> {
        self.request(&format!("{}/health", self.base_url), "GET", &Value::Null, "").await
    }

    /// Whether the router has enough fresh books to rank on, measured with the
    /// same staleness cutoff `/route` uses.
    ///
    /// NOT_READY IS A NORMAL ANSWER: the service replies 503 with the same body
    /// it returns on 200, and this method returns it rather than erroring,
    /// because a caller asking "are you ready" needs the counts that say why not.
    pub async fn fetch_readiness(&self) -> RouterResult<Value> {
        self.request(&format!("{}/ready", self.base_url), "GET", &Value::Null, "").await
    }

    /// Build provenance of the running process. This is what a deploy pipeline
    /// asserts against — `/health` answers 200 from the OLD process just as
    /// happily when a deploy silently no-ops, and `commit` is the only field that
    /// tells the two apart.
    pub async fn fetch_version(&self) -> RouterResult<Value> {
        self.request(&format!("{}/version", self.base_url), "GET", &Value::Null, "").await
    }

    /// The unified symbols the router currently holds a cached book for. A pair
    /// absent from this list cannot be routed no matter how it is spelled.
    pub async fn fetch_symbols(&self) -> RouterResult<Vec<Value>> {
        let response = self.request(&format!("{}/symbols", self.base_url), "GET", &Value::Null, "").await?;
        Ok(self.list_at(&response, "symbols"))
    }

    /// Per-venue connection health. A venue can hold an open socket while its
    /// subscription is silently dead, so read the per-venue update age and not
    /// only the connected flag.
    pub async fn fetch_exchanges_status(&self) -> RouterResult<Vec<Value>> {
        let response = self
            .request(&format!("{}/exchanges/status", self.base_url), "GET", &Value::Null, "")
            .await?;
        Ok(self.list_at(&response, "exchanges"))
    }

    /// The router's own cached L2 book for one venue and symbol — the exact depth
    /// a route was ranked on, which is what makes a surprising route auditable.
    pub async fn fetch_cached_order_book(&self, exchange_id: &str, symbol: &str) -> RouterResult<Value> {
        if exchange_id.is_empty() || symbol.is_empty() {
            return Err(arguments_required("fetchCachedOrderBook requires an exchangeId and a symbol"));
        }
        // the symbol carries a slash and travels as ONE path segment, so it is
        // encoded rather than interpolated: BTC/USDT unencoded would read as two
        // segments and reach a route that does not exist
        let url = format!(
            "{}/orderbook/{}/{}",
            self.base_url,
            Self::encode_uri_component(exchange_id),
            Self::encode_uri_component(symbol)
        );
        self.request(&url, "GET", &Value::Null, "").await
    }
}
