impl Exchange {
    pub fn new(config: Option<Value>) -> Self {
        let mut ex = Exchange {
            // Base-class id (Exchange.ts describe()). A derived exchange's
            // describe() overrides this with its own id.
            id:        Value::Str("Exchange".into()),
            name:      Value::Null,
            countries: Value::Null,
            version:   Value::Null,
            alias:     Value::Bool(false),
            certified: Value::Bool(false),
            pro:       Value::Bool(false),
            hostname:  Value::Null,

            apiKey:        Value::Null,
            secret:        Value::Null,
            password:      Value::Null,
            uid:           Value::Null,
            walletAddress: Value::Null,
            privateKey:    Value::Null,
            twofa:         Value::Null,
            token:         Value::Null,
            login:         Value::Null,
            accountId:     Value::Null,
            // Base-class default (Exchange.ts). Kept when an exchange's
            // describe() doesn't override it — so `checkRequiredCredentials`
            // still works even though `super.describe()` is stubbed.
            requiredCredentials: {
                let mut m = HashMap::new();
                m.insert("apiKey".to_string(),        Value::Bool(true));
                m.insert("secret".to_string(),        Value::Bool(true));
                m.insert("uid".to_string(),           Value::Bool(false));
                m.insert("accountId".to_string(),     Value::Bool(false));
                m.insert("login".to_string(),         Value::Bool(false));
                m.insert("password".to_string(),      Value::Bool(false));
                m.insert("twofa".to_string(),         Value::Bool(false));
                m.insert("privateKey".to_string(),    Value::Bool(false));
                m.insert("walletAddress".to_string(), Value::Bool(false));
                m.insert("token".to_string(),         Value::Bool(false));
                Value::Map(m)
            },

            timeout:              Value::Int(10_000),
            rateLimit:            Value::Int(2_000),
            enableRateLimit:      Value::Bool(true),
            rateLimiterAlgorithm: Value::Str("leakyBucket".into()),
            rollingWindowSize:    Value::Int(60_000),
            tokenBucket:          Value::Map(HashMap::new()),
            userConfig:           Value::Null,
            verbose:              Value::Bool(false),
            isSandboxModeEnabled: Value::Bool(false),
            validateServerSsl:    Value::Bool(true),

            proxy:               Value::Null,
            proxyUrl:            Value::Null,
            proxy_url:           Value::Null,
            proxyUrlCallback:    Value::Null,
            proxy_url_callback:  Value::Null,
            httpProxy:           Value::Null,
            http_proxy:          Value::Null,
            httpProxyCallback:   Value::Null,
            http_proxy_callback: Value::Null,
            httpsProxy:          Value::Null,
            https_proxy:         Value::Null,
            httpsProxyCallback:  Value::Null,
            https_proxy_callback: Value::Null,
            socksProxy:          Value::Null,
            socks_proxy:         Value::Null,
            socksProxyCallback:  Value::Null,
            socks_proxy_callback: Value::Null,
            wsProxy:             Value::Null,
            ws_proxy:            Value::Null,
            wssProxy:            Value::Null,
            wss_proxy:           Value::Null,
            wsSocksProxy:        Value::Null,
            ws_socks_proxy:      Value::Null,

            markets:           Value::Null,
            markets_by_id:     Value::Null,
            currencies:        Value::Map(HashMap::new()),
            currencies_by_id:  Value::Null,
            commonCurrencies:  {
                let mut m = HashMap::new();
                m.insert("XBT".to_string(),   Value::Str("BTC".into()));
                m.insert("BCHSV".to_string(), Value::Str("BSV".into()));
                Value::Map(m)
            },
            baseCurrencies:    Value::Null,
            quoteCurrencies:   Value::Null,
            symbols:           std::sync::Arc::new(Vec::new()),
            ids:               Value::Null,
            codes:             Value::Null,
            timeframes:        Value::Null,
            precision:         Value::Null,
            limits:            base_limits(),
            fees:              base_fees(),
            features:          Value::Null,
            has:               Value::Map(HashMap::new()),
            exceptions:        Value::Null,
            urls:              base_urls(),
            api:               Value::Null,
            // Base-class default `options` (Exchange.ts describe()). Kept
            // when an exchange's describe() omits it — `super.describe()`
            // is stubbed, so it wouldn't otherwise flow through.
            options: {
                let mk = |p: &str, s: &str, d: &str| {
                    let mut e = HashMap::new();
                    e.insert("primary".to_string(),   Value::Str(p.to_string().into()));
                    e.insert("secondary".to_string(), Value::Str(s.to_string().into()));
                    e.insert("default".to_string(),   Value::Str(d.to_string().into()));
                    Value::Map(e)
                };
                let mut repl = HashMap::new();
                repl.insert("ETH".to_string(), mk("ETH", "ERC20", "secondary"));
                repl.insert("CRO".to_string(), mk("CRONOS", "CRC20", "secondary"));
                repl.insert("TRX".to_string(), mk("TRX", "TRC20", "secondary"));
                repl.insert("BTC".to_string(), mk("BTC", "BRC20", "primary"));
                let mut o = HashMap::new();
                o.insert("defaultNetworkCodeReplacements".to_string(), Value::Map(repl));
                Value::Map(o)
            },
            headers:           Value::Map(HashMap::new()),
            accounts:          Value::Null,
            accountsById:      Value::Null,

            orderbooks:    crate::pro::order_book::BookMap::new(),
            orders:        None,
            trades:        crate::pro::cache::CacheMap::new(),
            myTrades:      None,
            positions:     None,
            positionsByType: crate::pro::cache::CacheMap::new(),
            newUpdates:    Value::Bool(true),
            tickers:       Value::Map(HashMap::new()),
            bidsasks:      Value::Map(HashMap::new()),
            ohlcvs:        crate::pro::cache::CacheShelf::new(),
            clients:       Value::Map(HashMap::new()),
            balance:       Value::Map(HashMap::new()),
            liquidations:  None,
            myLiquidations: None,
            fundingRates:  Value::Null,
            triggerOrders: Value::Null,
            transactions:  Value::Map(HashMap::new()),
            reloadingMarkets: Value::Null,
            marketsLoading:   Value::Null,

            last_request_url:           Value::Null,
            last_request_headers:       Value::Null,
            last_request_body:          Value::Null,
            last_http_response:         Value::Null,
            last_response_headers:      Value::Null,
            mock_response:              Value::Null,
            mock_response_by_url:       Value::Null,
            last_json_response:         Value::Null,
            lastRestRequestTimestamp:   Value::Int(0),
            fetchHistoryCache:          Value::List(vec![]),
            fetchHistoryCacheSize:      Value::Int(0),

            paddingMode:                       Value::Null,
            precisionMode:                     Value::Null,
            substituteCommonCurrencyCodes:     Value::Bool(true),
            reduceFees:                        Value::Bool(true),
            minFundingAddressLength:           Value::Int(1),
                        networkAliases:                    Value::Dict(std::sync::Arc::new([("ETH".to_string(), Value::Str("ERC20".into())), ("TRX".to_string(), Value::Str("TRC20".into())), ("BSC".to_string(), Value::Str("BEP20".into())), ("BSC20".to_string(), Value::Str("BEP20".into())), ("CRONOS".to_string(), Value::Str("CRC20".into())), ("ARB".to_string(), Value::Str("ARBITRUM".into())), ("ARBONE".to_string(), Value::Str("ARBITRUM".into())), ("ARBNOVA".to_string(), Value::Str("ARBITRUM_NOVA".into()))].into_iter().collect())),
            MAX_VALUE:                         Value::Float(f64::MAX),
            returnResponseHeaders:             Value::Bool(false),
            httpExceptions:                    base_http_exceptions(),
            status:                            base_status(),

            userAgent:   Value::Null,
            user_agent:  Value::Null,
            userAgents:  {
                let mut m = HashMap::new();
                m.insert("chrome".to_string(), Value::Str("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/62.0.3202.94 Safari/537.36".into()));
                m.insert("chrome39".to_string(), Value::Str("Mozilla/5.0 (Windows NT 6.1; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/39.0.2171.71 Safari/537.36".into()));
                m.insert("chrome100".to_string(), Value::Str("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/100.0.4896.75 Safari/537.36".into()));
                Value::Map(m)
            },

            describe_data:     Value::Null,
            derived_describe:  None,

            internals: Internals::default(),
        };
        if let Some(cfg) = config {
            ex.userConfig = cfg.clone();
            ex.apply_config(&cfg);
        }
        // NOTE: `afterConstruct()` is deliberately NOT run here. In TS the
        // constructor applies describe() and only then calls afterConstruct,
        // so the bits it derives (networksById, the features table, the
        // tokenBucket, the sandbox swap) see the venue's own values. Running
        // it at this point — before the derived Core's describe() has been
        // applied — is what made every venue throttle at the base 2000ms and
        // forced a string of compensations in the generated `init()`. Each
        // Core's `init()` now calls it last; a bare `Exchange` with no derived
        // Core (base unit tests, `BaseCore`) calls `after_construct` itself.
        ex
    }

    /// Apply a merged `describe()` + constructor-config map onto the typed
    /// fields. The Rust counterpart of Go's `initializeProperties`
    /// (`go/v4/exchange_options.go`) and of the TS constructor's
    /// `deepExtend(this, describe(), userConfig)` — which Rust cannot do
    /// directly because `Exchange` is a struct, not a dynamic object.
    ///
    /// Each Core's generated `init()` used to inline ~84 lines of this, which
    /// is why every field carried its own precedence guard: config was applied
    /// in `new()` BEFORE `describe()` ran, so `describe()` had to be stopped
    /// from clobbering it. Here the config is merged over `describe()` first
    /// (Go's `deepExtend(describe, userConfig)`), so last-write-wins is the
    /// precedence rule and no guards are needed.
    ///
    /// Absent keys leave the base default in place — the equivalent of Go's
    /// `SafeString(props, key, default)`.
    pub fn initialize_properties(&mut self, described: Value) {
        let props = if matches!(self.userConfig, Value::Null) {
            described
        } else {
            crate::runtime::deep_merge_dict(&described, &self.userConfig.clone())
        };
        let get = |k: &str| crate::get_value(&props, &Value::Str(k.to_string().into()));
        let assign = |field: &mut Value, v: Value| {
            if !matches!(v, Value::Null) {
                *field = v;
            }
        };
        assign(&mut self.api, get("api"));
        assign(&mut self.urls, get("urls"));
        assign(&mut self.has, get("has"));
        assign(&mut self.hostname, get("hostname"));
        assign(&mut self.version, get("version"));
        assign(&mut self.id, get("id"));
        assign(&mut self.name, get("name"));
        assign(&mut self.exceptions, get("exceptions"));
        assign(&mut self.requiredCredentials, get("requiredCredentials"));
        assign(&mut self.precisionMode, get("precisionMode"));
        assign(&mut self.timeframes, get("timeframes"));
        assign(&mut self.fees, get("fees"));
        assign(&mut self.features, get("features"));
        // `userAgent` (describe() or user config): a string, a `{ 'User-Agent': .. }`
        // dict, or `false` to send none; `userAgents` replaces the base table.
        assign(&mut self.userAgent, get("userAgent"));
        assign(&mut self.userAgents, get("userAgents"));
        let rate_limit = get("rateLimit");
        if matches!(rate_limit, Value::Int(_) | Value::Float(_)) {
            self.rateLimit = rate_limit;
        }
        // `options` and `commonCurrencies` MERGE rather than replace: the base
        // Exchange seeds defaults into both, and describe() only supplies the
        // venue's additions.
        if let Value::Dict(extra) = get("options") {
            let mut merged = match &self.options {
                Value::Dict(m) => (**m).clone(),
                _ => HashMap::new(),
            };
            let extra = Arc::try_unwrap(extra).unwrap_or_else(|a| (*a).clone());
            for (k, v) in extra { merged.insert(k, v); }
            self.options = Value::Map(merged);
        }
        if let Value::Dict(extra) = get("commonCurrencies") {
            let mut merged = match &self.commonCurrencies {
                Value::Dict(m) => (**m).clone(),
                _ => HashMap::new(),
            };
            let extra = Arc::try_unwrap(extra).unwrap_or_else(|a| (*a).clone());
            for (k, v) in extra { merged.insert(k, v); }
            self.commonCurrencies = Value::Map(merged);
        }
        // A venue whose describe() ships its own markets (the hard-coded ones)
        // resolves load_markets without a network call. Guarded on markets not
        // already being loaded, so config-injected markets win.
        let described_markets = get("markets");
        if matches!(&described_markets, Value::Dict(m) if !m.is_empty())
            && matches!(self.markets, Value::Null)
        {
            self.set_markets_inline(described_markets);
        }
        self.build_implicit_api();
    }

    fn apply_config(&mut self, cfg: &Value) {
        use crate::value::safe_string;
        if let Some(v) = safe_string(cfg, "id",       None) { self.id       = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "name",     None) { self.name     = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "hostname", None) { self.hostname = Value::Str(v.into()); }
        let rate_limit = crate::get_value(cfg, &Value::Str("rateLimit".into()));
        if matches!(rate_limit, Value::Int(_) | Value::Float(_)) { self.rateLimit = rate_limit; }
        let timeout = crate::get_value(cfg, &Value::Str("timeout".into()));
        if matches!(timeout, Value::Int(_) | Value::Float(_)) { self.timeout = timeout; }
        let fetch_history_cache_size = crate::get_value(cfg, &Value::Str("fetchHistoryCacheSize".into()));
        if matches!(fetch_history_cache_size, Value::Int(_) | Value::Float(_)) { self.fetchHistoryCacheSize = fetch_history_cache_size; }
        let urls = crate::get_value(cfg, &Value::Str("urls".into()));
        if let Value::Dict(_) = urls { self.urls = deep_merge(&self.urls, &urls); }
        if let Some(v) = safe_string(cfg, "apiKey",        None) { self.apiKey        = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "secret",        None) { self.secret        = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "password",      None) { self.password      = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "uid",           None) { self.uid           = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "walletAddress", None) { self.walletAddress = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "privateKey",    None) { self.privateKey    = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "token",         None) { self.token         = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "login",         None) { self.login         = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "accountId",     None) { self.accountId     = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "httpProxy",     None) { self.httpProxy     = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "httpsProxy",    None) { self.httpsProxy    = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "socksProxy",    None) { self.socksProxy    = Value::Str(v.into()); }
        // WS proxies: the `watch*` transport dials these through an HTTP
        // CONNECT tunnel. Without them here a config-supplied `wsProxy` set
        // the field on nothing and the socket quietly went direct.
        if let Some(v) = safe_string(cfg, "wsProxy",       None) { self.wsProxy       = Value::Str(v.into()); }
        if let Some(v) = safe_string(cfg, "wssProxy",      None) { self.wssProxy      = Value::Str(v.into()); }
        if let Some(b) = crate::value::safe_bool(cfg, "verbose",         None) { self.verbose         = Value::Bool(b); }
        if let Some(b) = crate::value::safe_bool(cfg, "enableRateLimit", None) { self.enableRateLimit = Value::Bool(b); }
        if let Some(b) = crate::value::safe_bool(cfg, "validateServerSsl", None) { self.validateServerSsl = Value::Bool(b); }
        // Pre-populated state (mirrors CCXT TS Exchange constructor):
        // markets/currencies/options arrive ready to use from offline
        // tests, the CLI, or library users seeding state. `setMarkets`
        // also derives markets_by_id and symbols.
        let markets    = crate::get_value(cfg, &Value::Str("markets".into()));
        let currencies = crate::get_value(cfg, &Value::Str("currencies".into()));
        if !matches!(markets,    Value::Null) { self.set_markets_inline(markets); }
        if !matches!(currencies, Value::Null) { self.currencies = currencies; }
        let opts = crate::get_value(cfg, &Value::Str("options".into()));
        if let Value::Dict(extra) = opts {
            let mut merged = match &self.options {
                Value::Dict(m) => (**m).clone(),
                _ => HashMap::new(),
            };
            let extra = Arc::try_unwrap(extra).unwrap_or_else(|a| (*a).clone());
            for (k, v) in extra { merged.insert(k, v); }
            self.options = Value::Map(merged);
        }
        let accounts = crate::get_value(cfg, &Value::Str("accounts".into()));
        if !matches!(accounts, Value::Null) { self.accounts = accounts; }
    }

    /// `markets`-from-config → derives `markets_by_id` + `symbols`.
    /// Accepts either Map<symbol, market> or Array<market>.
    fn set_markets_inline(&mut self, markets: Value) {
        let arr: Vec<Value> = match &markets {
            Value::Dict(m)   => m.values().cloned().collect(),
            Value::Arr(a) => (**a).clone(),
            _ => return,
        };
        let mut by_symbol = HashMap::new();
        // `markets_by_id` maps an exchange market id → the *list* of
        // markets sharing that id (e.g. binance spot + swap both have
        // id `BTCUSDT`); `safeMarket` disambiguates by market type.
        let mut by_id: HashMap<String, Vec<Value>> = HashMap::new();
        let mut symbols   = Vec::new();
        for m in &arr {
            if let Some(s) = crate::value::safe_string(m, "symbol", None) {
                by_symbol.insert(s.clone(), m.clone());
                symbols.push(Value::Str(s.into()));
            }
            if let Some(i) = crate::value::safe_string(m, "id", None) {
                by_id.entry(i).or_default().push(m.clone());
            }
        }
        self.markets       = if by_symbol.is_empty() { markets } else { Value::Map(by_symbol) };
        self.markets_by_id = Value::Map(
            by_id.into_iter().map(|(k, v)| (k, Value::Array(v))).collect()
        );
        self.symbols       = std::sync::Arc::new(symbols);
    }

    // ── http client ─────────────────────────────────────────────────────────

    fn http_client(&mut self) -> &reqwest::Client {
        let validates_ssl = self.validates_server_ssl();
        if self.internals.http_client_validates_ssl != validates_ssl {
            self.internals.http_client = None;
        }
        if self.internals.http_client.is_none() {
            let mut b = reqwest::Client::builder()
                .timeout(std::time::Duration::from_millis(self.timeout_ms()))
                // Transparent gzip: many exchanges return large JSON payloads
                // (binance spot exchangeInfo is ~17 MB raw vs ~0.3 MB gzipped).
                // Other CCXT langs request gzip by default; without this rust
                // downloads the full uncompressed body, dominating load time.
                .gzip(true);
            if self.internals.throttle.rest_send_hook.is_some() {
                // Redirects and transport retries would bypass per-request admission.
                b = b.redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .pool_max_idle_per_host(0);
            }
            if let Some(ua) = self.user_agent_str() { b = b.user_agent(ua); }
            // Apply scheme-specific proxies. Order matters for reqwest's
            // proxy matcher: SOCKS catches everything when set, HTTP/HTTPS
            // only match their own scheme. The legacy `proxy` (and its
            // snake_case alias) plus tests' `httpsProxy` use the catch-all
            // form via Proxy::all(...). The `socks` feature on `reqwest`
            // is what makes `socks5://...` URIs actually route — without
            // it `Proxy::all` would build but the connection silently
            // never goes through SOCKS.
            let mut proxies: Vec<reqwest::Proxy> = Vec::new();
            for field in [&self.socksProxy, &self.socks_proxy] {
                if let Value::Str(s) = field {
                    if !s.is_empty() {
                        if let Ok(p) = reqwest::Proxy::all(s.as_ref()) { proxies.push(p); }
                    }
                }
            }
            for field in [&self.httpsProxy, &self.https_proxy] {
                if let Value::Str(s) = field {
                    if !s.is_empty() {
                        if let Ok(p) = reqwest::Proxy::https(s.as_ref()) { proxies.push(p); }
                    }
                }
            }
            for field in [&self.httpProxy, &self.http_proxy] {
                if let Value::Str(s) = field {
                    if !s.is_empty() {
                        if let Ok(p) = reqwest::Proxy::http(s.as_ref()) { proxies.push(p); }
                    }
                }
            }
            // Legacy single `proxy` setter (catch-all). Only honoured if
            // none of the scheme-specific fields fired.
            if proxies.is_empty() {
                if let Value::Str(s) = &self.proxy {
                    if !s.is_empty() {
                        if let Ok(p) = reqwest::Proxy::all(s.as_ref()) { proxies.push(p); }
                    }
                }
            }
            for p in proxies { b = b.proxy(p); }
            if !validates_ssl {
                // with rustls this also skips the hostname check
                b = b.danger_accept_invalid_certs(true);
            }
            self.internals.http_client = Some(b.build().expect("reqwest client"));
            self.internals.http_client_validates_ssl = validates_ssl;
        }
        self.internals.http_client.as_ref().unwrap()
    }

    fn timeout_ms(&self) -> u64 {
        match &self.timeout {
            Value::Int(n)   => *n as u64,
            Value::Float(f) => *f as u64,
            _ => 10_000,
        }
    }

    /// The User-Agent sent with every request, picked as Exchange.ts `fetch` does:
    /// `userAgent`, else `user_agent`, else `userAgents['chrome']` when both are unset;
    /// a dict value sends its `User-Agent` entry; `false` or `''` sends none.
    fn user_agent_str(&self) -> Option<&str> {
        let chosen = match (&self.userAgent, &self.user_agent) {
            (Value::Null, Value::Null) => self.userAgents.as_map().and_then(|m| m.get("chrome")),
            (Value::Null, ua) | (ua, _) => Some(ua),
        };
        let header = match chosen {
            Some(Value::Dict(m)) => m.get("User-Agent"),
            other => other,
        };
        match header {
            Some(Value::Str(s)) if !s.is_empty() => Some(s.as_ref()),
            _ => None,
        }
    }


    /// Whether request/response logging is on.
    pub fn is_verbose(&self) -> bool {
        matches!(self.verbose, Value::Bool(true))
    }

    pub fn validates_server_ssl(&self) -> bool {
        !matches!(self.validateServerSsl, Value::Bool(false))
    }

    /// enables or disables server ssl certificate validation for REST and WS connections;
    /// the cached http client is rebuilt on the next request when the value changes
    pub fn set_validate_server_ssl(&mut self, validate: Value) {
        // transpiled callers pass a Value (see set_sandbox_mode); anything but an
        // explicit false keeps validation on, matching validates_server_ssl above
        self.validateServerSsl = Value::Bool(!matches!(validate, Value::Bool(false)));
    }

    // Setup accessors, reached on every exchange through its `Deref<Target = Exchange>`.
    // Setters take Rust primitives and return `&mut Self` so they chain.

    /// Every loaded market, typed. Empty until markets are loaded.
    pub fn markets(&self) -> Vec<crate::types::Market> {
        match &self.markets {
            Value::Dict(d) => d.values().cloned().map(crate::types::Market::from_value).collect(),
            _ => Vec::new(),
        }
    }

    /// Markets by exchange id (one id can name several markets), typed and shared.
    pub fn markets_by_id_typed(&self) -> Arc<TypedById<crate::types::Market>> {
        let mut stores = self.internals.typed_by_id.lock().unwrap_or_else(|e| e.into_inner());
        TypedById::refresh(&mut stores.markets, &self.markets_by_id, |v| match v {
            Value::Arr(a) => a.iter().cloned().map(crate::types::Market::from_value).collect(),
            _ => Vec::new(),
        })
    }

    /// Currencies by exchange id, typed and shared.
    pub fn currencies_by_id_typed(&self) -> Arc<TypedById<crate::types::Currency>> {
        let mut stores = self.internals.typed_by_id.lock().unwrap_or_else(|e| e.into_inner());
        TypedById::refresh(&mut stores.currencies, &self.currencies_by_id, |v| match v {
            Value::Dict(_) => vec![crate::types::Currency::from_value(v.clone())],
            _ => Vec::new(),
        })
    }

    /// Currencies by unified code, typed and shared (same store shape as the by-id one).
    pub fn currencies_by_code_typed(&self) -> Arc<TypedById<crate::types::Currency>> {
        let mut stores = self.internals.typed_by_id.lock().unwrap_or_else(|e| e.into_inner());
        TypedById::refresh(&mut stores.currencies_by_code, &self.currencies, |v| match v {
            Value::Dict(_) => vec![crate::types::Currency::from_value(v.clone())],
            _ => Vec::new(),
        })
    }

    /// Every loaded currency, typed. Empty until markets are loaded.
    pub fn currencies(&self) -> Vec<crate::types::Currency> {
        match &self.currencies {
            Value::Dict(d) => d.values().cloned().map(crate::types::Currency::from_value).collect(),
            _ => Vec::new(),
        }
    }

    /// Unified symbols of every loaded market, sorted.
    pub fn symbols(&self) -> Vec<String> {
        let mut out: Vec<String> = self.markets().into_iter().map(|m| m.symbol).collect();
        out.sort();
        out
    }

    /// The ccxt id of this exchange, e.g. binance.
    pub fn id(&self) -> String {
        match &self.id { Value::Str(s) => s.to_string(), _ => String::new() }
    }

    /// Whether sandbox/testnet endpoints are in use.
    pub fn is_sandbox_mode_enabled(&self) -> bool {
        matches!(self.isSandboxModeEnabled, Value::Bool(true))
    }

    /// Log every HTTP request and response to stderr.
    pub fn set_verbose(&mut self, on: bool) -> &mut Self { self.verbose = Value::Bool(on); self }
    /// Client-side rate limiting (on by default).
    pub fn set_enable_rate_limit(&mut self, on: bool) -> &mut Self { self.enableRateLimit = Value::Bool(on); self }
    /// Milliseconds per rate-limit token; read on every throttled call.
    pub fn set_rate_limit_ms(&mut self, ms: i64) -> &mut Self { self.rateLimit = Value::Int(ms); self }
    /// HTTP request timeout in milliseconds.
    pub fn set_timeout_ms(&mut self, ms: i64) -> &mut Self { self.timeout = Value::Int(ms); self }
    pub fn set_api_key(&mut self, v: &str) -> &mut Self { self.apiKey = Value::from(v); self }
    pub fn set_secret(&mut self, v: &str) -> &mut Self { self.secret = Value::from(v); self }
    pub fn set_password(&mut self, v: &str) -> &mut Self { self.password = Value::from(v); self }
    pub fn set_uid(&mut self, v: &str) -> &mut Self { self.uid = Value::from(v); self }
    pub fn set_wallet_address(&mut self, v: &str) -> &mut Self { self.walletAddress = Value::from(v); self }
    pub fn set_private_key(&mut self, v: &str) -> &mut Self { self.privateKey = Value::from(v); self }
    pub fn set_token(&mut self, v: &str) -> &mut Self { self.token = Value::from(v); self }
    /// REST proxies: set at most one (conflicting proxy settings are rejected per request).
    pub fn set_http_proxy(&mut self, url: &str) -> &mut Self { self.httpProxy = Value::from(url); self }
    pub fn set_https_proxy(&mut self, url: &str) -> &mut Self { self.httpsProxy = Value::from(url); self }
    pub fn set_socks_proxy(&mut self, url: &str) -> &mut Self { self.socksProxy = Value::from(url); self }
    /// WebSocket proxy, dialed with an HTTP CONNECT tunnel by the `watch*` transport.
    pub fn set_ws_proxy(&mut self, url: &str) -> &mut Self { self.wsProxy = Value::from(url); self }

    /// Merge entries into `options` the way `Config::options` does; nested objects combine.
    pub fn set_options(&mut self, options: crate::Params) -> &mut Self {
        let merged = crate::Config::new().options(crate::Params::from(self.options.clone()))
            .options(options)
            .into_value();
        self.options = crate::runtime::get_value(&merged, &Value::Str("options".into()));
        self
    }


    // ── encoding / URL helpers ──────────────────────────────────────────────

    pub fn urlencode_kv(&self, params: &Value) -> String {
        let m = match params { Value::Dict(m) => m, _ => return String::new() };
        m.iter().map(|(k, v)| format!(
            "{}={}",
            url_pct(k),
            url_pct(&crate::runtime::stringify_param(v)),
        )).collect::<Vec<_>>().join("&")
    }

    pub fn implode_params(&self, path: Value, params: Value) -> String {
        let path_str: String = match &path { Value::Str(s) => s.to_string(), Value::Null => return String::new(), other => return other.to_string() };
        let m = match &params { Value::Dict(m) => m, _ => return path_str };
        let mut out = path_str;
        for (k, v) in m.iter() {
            let needle = format!("{{{k}}}");
            if out.contains(&needle) {
                out = out.replace(&needle, &crate::runtime::stringify_param(v));
            }
        }
        out
    }

    pub fn json_str(&self, v: &Value) -> String {
        serde_json::to_string(&v.to_json()).unwrap_or_default()
    }

    // ── crypto ──────────────────────────────────────────────────────────────

    pub fn hmac(&self, data: impl Into<Value>, secret: impl Into<Value>, hash: Value, optional_args: &[Value]) -> String {
        // `data`/`secret` may be a string OR the byte-array produced by
        // `encode()` (CCXT's `hmac` takes the encoded request/secret).
        let dbytes = value_to_bytes(&data.into());
        let sbytes = value_to_bytes(&secret.into());
        let h = match &hash { Value::Str(s) => s.clone(), _ => "sha256".to_string().into() };
        let digest = match optional_args.get(0) {
            Some(Value::Str(d)) => d.clone(),
            _ => "hex".to_string().into(),
        };
        self.hmac_typed(&dbytes, &sbytes, &h, &digest).unwrap_or_default()
    }

    pub fn hmac_typed(&self, data: &[u8], secret: &[u8], hash: &str, digest: &str) -> Result<String> {
        let raw = hmac_raw(data, secret, hash)
            .ok_or_else(|| ExchangeError::new("BadRequest", format!("unknown hmac: {}", hash.to_ascii_lowercase())))?;
        Ok(match digest {
            "base64" => B64.encode(&raw),
            _        => hex_encode(&raw),
        })
    }

    /// `hash` with a `'hex'` / `'base64'` digest (the default is hex); the `'binary'` digest is `hash_binary`.
    pub fn hash(&self, data: impl Into<Value>, algo: Value, optional_args: &[Value]) -> String {
        let dbytes = value_to_bytes(&data.into());
        let a = match &algo { Value::Str(s) => s.clone(), _ => "sha256".to_string().into() };
        let digest = match optional_args.get(0) {
            Some(Value::Str(d)) => d.clone(),
            _ => "hex".to_string().into(),
        };
        self.hash_typed(&dbytes, &a, &digest)
    }

    /// `hash(data, algo, 'binary')`: the raw digest bytes.
    pub fn hash_binary(&self, data: impl Into<Value>, algo: Value) -> crate::value::Bytes {
        let a = match &algo { Value::Str(s) => s.as_ref(), _ => "sha256" };
        crate::value::Bytes::of(&hash_raw(&value_to_bytes(&data.into()), a))
    }

    pub fn hash_typed(&self, data: &[u8], algo: &str, digest: &str) -> String {
        let raw = hash_raw(data, algo);
        match digest {
            "base64" => B64.encode(&raw),
            _        => hex_encode(&raw),
        }
    }

    pub fn binary_to_base64(&self, data: impl Into<Value>, _optional_args: &[Value]) -> String {
        let bytes = value_to_bytes(&data.into());
        B64.encode(&bytes)
    }
    pub fn base64_to_binary(&self, s: Value, _optional_args: &[Value]) -> crate::value::Bytes {
        let str_val = match &s { Value::Str(s) => s.clone(), _ => return crate::value::Bytes::default() };
        crate::value::Bytes::of(&B64.decode(&*str_val).unwrap_or_default())
    }
    pub fn binary_to_base16(&self, data: impl Into<Value>, _optional_args: &[Value]) -> String {
        let bytes = value_to_bytes(&data.into());
        hex_encode(&bytes)
    }
    pub fn base16_to_binary(&self, s: Value, _optional_args: &[Value]) -> crate::value::Bytes {
        let str_val = match &s { Value::Str(s) => s.clone(), _ => return crate::value::Bytes::default() };
        crate::value::Bytes::of(&hex_decode(&*str_val).unwrap_or_default())
    }

    // ── time ────────────────────────────────────────────────────────────────

    pub fn milliseconds(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64).unwrap_or(0)
    }
    pub fn seconds(&self) -> i64 {
        self.milliseconds() / 1000
    }
    pub fn microseconds(&self) -> i64 {
        self.milliseconds() * 1000
    }

    /// `ts` takes any `Into<Value>`: a typed `i64` / `Option<i64>` / `f64` local passes as is and converts to the very
    /// `Int` / `Null` / `Float` its box held, so the answer is the one the boxed call gave.
    pub fn iso8601(&self, ts: impl Into<Value>) -> Value {
        let n = match ts.into() {
            Value::Int(n)   => n,
            Value::Float(f) => f as i64,
            Value::Str(ref s) => match s.parse::<i64>() { Ok(v) => v, Err(_) => return Value::Null },
            _ => return Value::Null,
        };
        if n < 0 {
            return Value::Null;
        }
        crate::datetime_compat::format_rfc3339_millis(n)
            .map(|text| Value::Str(text.into()))
            .unwrap_or(Value::Null)
    }

    pub fn parse8601(&self, s: Value) -> Option<i64> {
        let Value::Str(text) = s else { return None };
        crate::datetime_compat::parse_iso8601_millis(&text)
    }

    // safe_string/safe_number/safe_integer/safe_bool live on the transpiled
    // side (`exchange_generated.rs`) when the `transpiled-base` feature is
    // enabled. The free-functions in `crate::value` are the typed
    // equivalents — used internally by hand-written code below.


}

// ── small helper used by url-encoding above ─────────────────────────────────
