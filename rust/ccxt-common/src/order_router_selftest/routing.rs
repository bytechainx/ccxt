fn stream_url_and_close_codes(r: &Router) -> Result<(), String> {
    let mut config = HashMap::new();
    config.insert("apiKey".to_string(), Value::Str("k".to_string().into()));
    config.insert("baseUrl".to_string(), Value::Str("https://example.test/api".to_string().into()));
    let streamer = Router::new(&Value::Map(config)).map_err(|e| e.to_string())?;
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(0.001));
    params.insert("strategy".to_string(), Value::Str("split_capped".to_string().into()));
    params.insert("maxVenues".to_string(), Value::Int(3));
    params.insert(
        "exchanges".to_string(),
        Value::List(vec![Value::Str("binance".into()), Value::Str("kraken".into())]),
    );
    params.insert("certified".to_string(), Value::Bool(true));
    let url = streamer
        .stream_url("usdt", "btc", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    let expected = "wss://example.test/api/stream/route?from=USDT&to=BTC&amountIn=0.001&strategy=split_capped&maxVenues=3&exchanges=binance%2Ckraken&certified=true";
    if url != expected {
        return Err(format!("expected\n  {expected}\ngot\n  {url}"));
    }
    // includeQuotes is NOT defaulted: the endpoint's own default is false
    if url.contains("includeQuotes") {
        return Err("includeQuotes is left to the endpoint default".to_string());
    }
    // a plain-http base becomes ws://, not wss://
    let mut plain_config = HashMap::new();
    plain_config.insert("apiKey".to_string(), Value::Str("k".to_string().into()));
    plain_config.insert("baseUrl".to_string(), Value::Str("http://localhost:8080".to_string().into()));
    let insecure = Router::new(&Value::Map(plain_config)).map_err(|e| e.to_string())?;
    let mut one = HashMap::new();
    one.insert("amountIn".to_string(), Value::Float(1.0));
    let plain = insecure
        .stream_url("USDT", "BTC", &Value::Map(one.clone()))
        .map_err(|e| e.to_string())?;
    if !plain.starts_with("ws://localhost:8080/stream/route?") {
        return Err(format!("http becomes ws, got {plain}"));
    }
    // a socket outlives the holdings it was opened with, so the service refuses both
    let mut with_balances = one.clone();
    with_balances.insert("balances".to_string(), Value::Str("binance.USDT:1000".to_string().into()));
    if streamer.stream_url("USDT", "BTC", &Value::Map(with_balances)).is_ok() {
        return Err("balances are refused on the stream".to_string());
    }
    let mut with_mode = one.clone();
    with_mode.insert("balanceMode".to_string(), Value::Str("require".to_string().into()));
    if streamer.stream_url("USDT", "BTC", &Value::Map(with_mode)).is_ok() {
        return Err("balanceMode is refused with them".to_string());
    }
    // the same exclusivity fetch_route enforces — one parser server-side, one rule here
    if streamer.stream_url("USDT", "BTC", &Value::Map(HashMap::new())).is_ok() {
        return Err("neither amount is refused".to_string());
    }
    if streamer.stream_url("", "BTC", &Value::Map(one)).is_ok() {
        return Err("an empty fromAsset is refused".to_string());
    }
    // close codes carry the same meaning the REST statuses do
    let mut refusal_frame = HashMap::new();
    refusal_frame.insert(
        "error".to_string(),
        Value::Str("exact_out_multi_hop_unsupported".to_string().into()),
    );
    match r.stream_close_error(1008, &Value::Map(refusal_frame)) {
        Some(e) => {
            if e.kind != "BadRequest" || !e.to_string().contains("exact_out_multi_hop_unsupported") {
                return Err(format!("1008 is the same refusal a 400 is, got {e}"));
            }
        }
        None => return Err("1008 must refuse".to_string()),
    }
    let mut cold_frame = HashMap::new();
    cold_frame.insert("error".to_string(), Value::Str("cache is cold".to_string().into()));
    cold_frame.insert("bookCount".to_string(), Value::Int(12));
    cold_frame.insert("freshCount".to_string(), Value::Int(0));
    cold_frame.insert("minFreshBooksForReady".to_string(), Value::Int(1));
    match r.stream_close_error(1013, &Value::Map(cold_frame)) {
        Some(e) => {
            if e.kind != "ExchangeNotAvailable" || !e.to_string().contains("0 of 12 books fresh") {
                return Err(format!("1013 is a cold cache, got {e}"));
            }
        }
        None => return Err("1013 must refuse".to_string()),
    }
    if r.stream_close_error(1000, &Value::Map(HashMap::new())).is_some() {
        return Err("a clean close is not an error".to_string());
    }
    match r.stream_close_error(1011, &Value::Map(HashMap::new())) {
        Some(e) if e.kind == "ExchangeNotAvailable" => {}
        other => return Err(format!("an unexpected close raises, got {other:?}")),
    }
    // and a failed upgrade keeps the REST vocabulary
    if r.stream_handshake_error("Unexpected server response: 401").kind != "AuthenticationError" {
        return Err("401 at the handshake is an auth error".to_string());
    }
    if r.stream_handshake_error("Unexpected server response: 429").kind != "RateLimitExceeded" {
        return Err("429 at the handshake is a rate limit".to_string());
    }
    Ok(())
}

fn balances_echo_is_verified(r: &Router) -> Result<(), String> {
    // /route declares its query without a JSON schema, so a server that predates the balances
    // feature answers byte-identically to one that never received any. It is the EMPTY wallet
    // that used to slip through, because the old check skipped itself whenever the balances
    // string was "".
    let asked = |balances: &str| -> Value {
        let mut params = HashMap::new();
        params.insert("balances".to_string(), Value::Str(balances.to_string().into()));
        Value::Map(params)
    };
    let empty_route = Value::Map(HashMap::new());
    if r.assert_balances_applied(&empty_route, &asked("binance.USDT:1000")).is_ok() {
        return Err("a non-empty wallet the server ignored must be refused".to_string());
    }
    if r.assert_balances_applied(&empty_route, &asked("")).is_ok() {
        return Err("an EMPTY wallet the server ignored must be refused".to_string());
    }
    // an echo is proof enough
    let mut echoed = HashMap::new();
    echoed.insert("balancesApplied".to_string(), Value::Str("binance.USDT:1000".to_string().into()));
    if r.assert_balances_applied(&Value::Map(echoed), &asked("binance.USDT:1000")).is_err() {
        return Err("an echoed wallet is accepted".to_string());
    }
    // and balanceEntryCount 0 is how a CURRENT server confirms an empty one: presence, not value
    let mut counted = HashMap::new();
    counted.insert("balanceEntryCount".to_string(), Value::Int(0));
    if r.assert_balances_applied(&Value::Map(counted), &asked("")).is_err() {
        return Err("balanceEntryCount 0 confirms an empty wallet".to_string());
    }
    // the caller can opt out with their eyes open
    let mut opted = HashMap::new();
    opted.insert("balances".to_string(), Value::Str("binance.USDT:1000".to_string().into()));
    opted.insert("requireBalancesApplied".to_string(), Value::Bool(false));
    if r.assert_balances_applied(&empty_route, &Value::Map(opted)).is_err() {
        return Err("the opt-out is honoured".to_string());
    }
    Ok(())
}

fn fee_is_not_subtracted_twice(r: &Router) -> Result<(), String> {
    // THE REGRESSION THIS EXISTS FOR. execute reports realisedOut NET of a fee charged in
    // the asset the step produced, because that is what the wallet receives. The router had
    // already done the same: hop 0 sells 500 DOGE at 0.089 for 44.5 gross, reports amountOut
    // 44.47482324238088 after a 0.025176757619121304 USDT fee, and hop 1's amountIn is that
    // net figure to the last digit. Measuring the expectation GROSS against a NET realised
    // amount reported a shortfall on a perfect fill and shrank hop 1 by the fee all over
    // again, stranding it in the bridge asset.
    let fixture = fixture()?;
    let routes = r.dict_at(&fixture, "routes");
    let route = r.dict_at(&routes, "multiHop");
    let hops = r.list_at(&route, "hops");
    let hop_zero = &hops[0];
    let hop_one = &hops[1];
    let hop_zero_out = r.number_at(hop_zero, "amountOut", 0.0);
    let hop_zero_fee = r.number_at(hop_zero, "feeCost", 0.0);
    // the premise, asserted rather than assumed: the router's own numbers really are net
    if (hop_zero_out - (500.0 * 0.089 - hop_zero_fee)).abs() > TOLERANCE {
        return Err(format!("the hop amountOut is net of its fee, got {hop_zero_out}"));
    }
    if (r.number_at(hop_one, "amountIn", 0.0) - hop_zero_out).abs() > TOLERANCE {
        return Err("hop 1 was sized from the NET proceeds of hop 0".to_string());
    }
    let plan = r
        .build_execution_plan(&route, &Value::Map(HashMap::new()))
        .map_err(|e| e.to_string())?;
    let steps = r.list_at(&plan, "steps");
    let leg_fee = r.number_at(&r.list_at(hop_zero, "legs")[0], "feeCost", 0.0);
    if (r.number_at(&steps[0], "expectedFeeCost", -1.0) - leg_fee).abs() > TOLERANCE {
        return Err("the step carries the predicted fee".to_string());
    }
    let verdict = r
        .reconcile_execution_step(&plan, 0, hop_zero_out)
        .map_err(|e| e.to_string())?;
    if (r.number_at(&verdict, "expectedOut", 0.0) - hop_zero_out).abs() > TOLERANCE {
        return Err("expected equals what the router said the hop produces".to_string());
    }
    if r.number_at(&verdict, "shortfall", -1.0).abs() > TOLERANCE {
        return Err("a perfect fill is not a shortfall".to_string());
    }
    if (r.number_at(&verdict, "scale", 0.0) - 1.0).abs() > TOLERANCE {
        return Err("and does not resize anything".to_string());
    }
    for entry in r.list_at(&verdict, "resizedSteps") {
        let before = r.number_at(&entry, "previousAmount", 0.0);
        let after = r.number_at(&entry, "amount", 0.0);
        if (before - after).abs() > TOLERANCE {
            return Err("hop 1 keeps the size the router gave it".to_string());
        }
    }
    // notionalQuote is what the order is worth to the VENUE and stays gross
    if (r.number_at(&steps[0], "notionalQuote", 0.0) - 44.5).abs() > TOLERANCE {
        return Err("the order notional stays gross".to_string());
    }
    // a BUY produces base, and the predicted fee is quote-denominated
    if (r.step_expected_out(&steps[1]) - r.number_at(hop_one, "amountOut", 0.0)).abs() > TOLERANCE {
        return Err("a buy is unaffected".to_string());
    }
    // a hand-built plan carries no expectedFeeCost, and behaves exactly as before
    let mut hand = HashMap::new();
    hand.insert("side".to_string(), Value::Str("sell".to_string().into()));
    hand.insert("amount".to_string(), Value::Float(10.0));
    hand.insert("expectedPrice".to_string(), Value::Float(2.0));
    if (r.step_expected_out(&Value::Map(hand)) - 20.0).abs() > TOLERANCE {
        return Err("a hand-built plan is unchanged".to_string());
    }
    Ok(())
}

fn route_body_carries_the_holdings_and_the_url_never_does(r: &Router) -> Result<(), String> {
    // The service scrubs balances from its own logs, but the URL leaves the
    // process: a reverse proxy, an ALB and a CDN all log the full request line,
    // as do browser history and client-side tracing. This is the assertion that
    // keeps the wallet out of them.
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(10.0));
    params.insert("balances".to_string(), Value::Str("binance.USDT:1000,binance.BTC:1".to_string().into()));
    params.insert("certified".to_string(), Value::Bool(true));
    params.insert("maxVenues".to_string(), Value::Int(2));
    let body = r
        .build_route_body("usdt", "btc", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    if r.string_at(&body, "from", "") != "USDT" || r.string_at(&body, "to", "") != "BTC" {
        return Err("the body carries from and to, uppercased".to_string());
    }
    if r.string_at(&body, "balances", "") != "binance.USDT:1000,binance.BTC:1" {
        return Err("the body carries the holdings verbatim, unescaped".to_string());
    }
    // numbers and booleans travel as themselves: the body is JSON, and the
    // service's own schema types amountIn as a number. Asserted on the encoded
    // JSON rather than the in-memory Value, because the wire form is what the
    // service actually parses — a number quoted into a string would read the
    // same in a Value and differently to the router.
    let encoded = body.to_json().to_string();
    for expected in ["\"amountIn\":10.0", "\"certified\":true", "\"maxVenues\":2"] {
        if !encoded.contains(expected) {
            return Err(format!("{expected} in the encoded body, got {encoded}"));
        }
    }
    if encoded.contains("\"amountIn\":\"") {
        return Err(format!("amountIn must not be quoted into a string, got {encoded}"));
    }
    // and the same exclusivity rule the url builder enforces
    let empty = Value::Map(HashMap::new());
    if r.build_route_body("USDT", "BTC", &empty).is_ok() {
        return Err("neither amountIn nor amountOut is refused".to_string());
    }
    Ok(())
}

fn stub_fee(cost: f64, currency: &str) -> Value {
    let mut fee = HashMap::new();
    fee.insert("cost".to_string(), Value::Float(cost));
    fee.insert("currency".to_string(), Value::Str(currency.to_string().into()));
    Value::Map(fee)
}

fn fixture_format_number(r: &Router, f: &Value) -> Result<(), String> {
    // format_number builds the balances query string. A balance spelled
    // differently per language is a DIFFERENT QUESTION asked of the router, so
    // the tie cases here are load-bearing: Rust's `{:.12}` rounds half to EVEN
    // and answered ...312 where the TypeScript reference answers ...313.
    for test_case in cases(f, "formatNumberCases")? {
        let id = text(&test_case, "id");
        let value = at(&test_case, "value")
            .and_then(as_number)
            .ok_or_else(|| format!("formatNumberCase {id}: no value"))?;
        let expected = text(&test_case, "expected");
        let actual = r.format_number(value).map_err(|e| e.to_string())?;
        if actual != expected {
            return Err(format!("formatNumberCase {id}: expected {expected}, got {actual}"));
        }
    }
    Ok(())
}

/// The route shape the fee-netting cases plan from — the same one the
/// TypeScript suite's oneLegRoute builds, with the direction taken from `side`
/// so a sell case is coherent too.
fn fee_netting_route(side: &str, base_code: &str, quote: &str, amount: f64, price: f64) -> Value {
    let buying = side == "buy";
    let amount_in = if buying { amount * price } else { amount };
    let amount_out = if buying { amount } else { amount * price };
    let mut leg = HashMap::new();
    leg.insert("exchangeId".to_string(), Value::Str("stub".into()));
    leg.insert("amount".to_string(), Value::Float(amount));
    leg.insert("averagePrice".to_string(), Value::Float(price));
    leg.insert("takerFeeRate".to_string(), Value::Float(0.0));
    leg.insert("feeCost".to_string(), Value::Float(0.0));
    leg.insert("effectivePrice".to_string(), Value::Float(price));
    let mut hop = HashMap::new();
    hop.insert("pair".to_string(), Value::Str(format!("{base_code}/{quote}").into()));
    hop.insert("side".to_string(), Value::Str(side.to_string().into()));
    hop.insert("base".to_string(), Value::Str(base_code.to_string().into()));
    hop.insert("quote".to_string(), Value::Str(quote.to_string().into()));
    hop.insert("amountIn".to_string(), Value::Float(amount_in));
    hop.insert("amountOut".to_string(), Value::Float(amount_out));
    hop.insert("legs".to_string(), Value::List(vec![Value::Map(leg)]));
    hop.insert("fullyFillable".to_string(), Value::Bool(true));
    let mut route = HashMap::new();
    route.insert("requestId".to_string(), next_test_request_id());
    route.insert("from".to_string(), Value::Str((if buying { quote.to_string() } else { base_code.to_string() }).into()));
    route.insert("to".to_string(), Value::Str((if buying { base_code.to_string() } else { quote.to_string() }).into()));
    route.insert("strategy".to_string(), Value::Str("best_single".into()));
    route.insert("exactSide".to_string(), Value::Str("in".into()));
    route.insert("amountIn".to_string(), Value::Float(amount_in));
    route.insert("amountOut".to_string(), Value::Float(amount_out));
    route.insert("fullyFillable".to_string(), Value::Bool(true));
    route.insert("fillRatio".to_string(), Value::Float(1.0));
    route.insert("hops".to_string(), Value::List(vec![Value::Map(hop)]));
    Value::Map(route)
}

fn fixture_fee_netting(r: &Router, f: &Value) -> Result<(), String> {
    // Fee netting is the one place_step behaviour that CHANGES the size of the
    // next order, and until this section existed it was asserted in TypeScript
    // and nowhere else — a port that silently stopped netting would have shipped
    // green in its own language.
    for test_case in cases(f, "feeNettingCases")? {
        let id = text(&test_case, "id");
        let route = fee_netting_route(
            &text(&test_case, "side"),
            &text(&test_case, "base"),
            &text(&test_case, "quote"),
            r.number_at(&test_case, "amount", 0.0),
            r.number_at(&test_case, "price", 0.0),
        );
        let plan_options = at(&test_case, "planOptions").cloned().unwrap_or(Value::Null);
        let plan = r.build_execution_plan(&route, &plan_options).map_err(|e| e.to_string())?;
        let mut venue = StubVenue::new("stub");
        let fee = at(&test_case, "fee").cloned().unwrap_or(Value::Null);
        let currency = r.string_at(&fee, "currency", "");
        if !currency.is_empty() {
            venue.fee_to_charge = Some((r.number_at(&fee, "cost", 0.0), currency));
        }
        for entry in r.list_at(&test_case, "tradeFees") {
            venue.trade_fees_to_charge.push((
                r.number_at(&entry, "cost", 0.0),
                r.string_at(&entry, "currency", ""),
            ));
        }
        let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues.insert("stub".to_string(), venue);
        let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
            .map_err(|e| e.to_string())?;
        let steps = r.list_at(&report, "steps");
        if steps.len() != 1 {
            return Err(format!("feeNettingCase {id}: expected one step, got {}", steps.len()));
        }
        let step = &steps[0];
        let expected = at(&test_case, "expected").cloned().unwrap_or(Value::Null);
        for field in ["filledAmount", "grossOutAmount", "outAmount", "feeCost"] {
            let actual = r.number_at(step, field, 0.0);
            let want = r.number_at(&expected, field, 0.0);
            if !numbers_match(actual, want) {
                return Err(format!("feeNettingCase {id}: {field} expected {want}, got {actual}"));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// onStep and the retry policy — the four checks the TypeScript reference added,
// ported honestly. In THIS port the hook is a field on the router rather than an
// options key, because `Value` cannot carry a closure; see `OnStepHook`.
// ---------------------------------------------------------------------------

/// The two-hop route needs both markets declared, or the second hop is refused
/// for want of one.
fn two_hop_execute_options() -> Value {
    let mut options = execute_options(true, "sequential");
    let market = |symbol: &str, base_code: &str, quote: &str| {
        let mut m = HashMap::new();
        m.insert("symbol".to_string(), Value::Str(symbol.to_string().into()));
        m.insert("base".to_string(), Value::Str(base_code.to_string().into()));
        m.insert("quote".to_string(), Value::Str(quote.to_string().into()));
        Value::Map(m)
    };
    let mut by_symbol = HashMap::new();
    by_symbol.insert("BTC/USDT".to_string(), market("BTC/USDT", "BTC", "USDT"));
    by_symbol.insert("BTC/ETH".to_string(), market("BTC/ETH", "BTC", "ETH"));
    let mut markets = HashMap::new();
    markets.insert("stub".to_string(), Value::Map(by_symbol));
    Router::set_key(&mut options, "markets", Value::Map(markets));
    let mut usd_rates = HashMap::new();
    usd_rates.insert("USDT".to_string(), Value::Float(1.0));
    usd_rates.insert("ETH".to_string(), Value::Float(10.0));
    Router::set_key(&mut options, "usdRates", Value::Map(usd_rates));
    options
}

fn on_step_sees_every_step_and_can_stop_the_route() -> Result<(), String> {
    // The one thing a caller cannot do from outside execute(): look at what just happened
    // and decide not to continue. Before this hook the method was opaque from call to return.
    let mut r = router()?;
    let plan = r.build_execution_plan(&two_hop_route(), &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    let steps_total = r.list_at(&plan, "steps").len();
    let seen: StdArc<std::sync::Mutex<Vec<Value>>> = StdArc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = StdArc::clone(&seen);
    r.set_on_step(std::sync::Arc::new(move |event: &Value| {
        recorded.lock().unwrap().push(event.clone());
        match event.as_map().and_then(|m| m.get("stepIndex")) {
            Some(Value::Float(index)) if *index == 0.0 => "halt".to_string(),
            _ => String::new(),
        }
    }));
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let venues = stub_venues(venue);
    let report = block_on(r.execute(&plan, &venues, &two_hop_execute_options())).map_err(|e| e.to_string())?;
    let events = seen.lock().unwrap().clone();
    if events.len() != 1 {
        return Err(format!("the hook is not called for steps that never ran, got {} calls", events.len()));
    }
    if r.number_at(&events[0], "stepIndex", -1.0) != 0.0 {
        return Err("the event names the step".to_string());
    }
    if r.string_at(&events[0], "status", "") != "filled" {
        return Err(format!("the event carries the outcome, got {}", r.string_at(&events[0], "status", "")));
    }
    if r.number_at(&events[0], "stepsRemaining", -1.0) != (steps_total - 1) as f64 {
        return Err("the event says how much of the route is left".to_string());
    }
    if events[0].as_map().and_then(|m| m.get("reconciliation")).is_none() {
        return Err("the verdict it is judging is in the event".to_string());
    }
    if !r.bool_at(&report, "halted", false) {
        return Err("the hook stopped the route".to_string());
    }
    if r.string_at(&report, "haltReason", "") != "halted_by_on_step" {
        return Err(format!("the halt names the hook, got {}", r.string_at(&report, "haltReason", "")));
    }
    if r.number_at(&report, "haltStepIndex", -1.0) != 0.0 {
        return Err("and the step it halted at".to_string());
    }
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[1], "status", "") != "skipped" {
        return Err("the rest of the route is skipped".to_string());
    }
    if r.number_at(&report, "ordersPlaced", -1.0) != 1.0 || counter.load(Ordering::SeqCst) != 1 {
        return Err("the step after the halt was never placed".to_string());
    }
    Ok(())
}

fn an_on_step_that_panics_is_recorded_and_does_not_take_the_run_down() -> Result<(), String> {
    // The report is the ONLY account of orders that are already live. A panic raised by
    // observability code must never destroy it — trigger.dev logs and ignores hook errors
    // for the same reason, and Go's port contains the equivalent panic with defer/recover.
    //
    // NOTE on the adaptation: the reference test is "a hook that THROWS". Rust has no
    // exceptions, so the nearest thing a caller's closure can do to take the run down is
    // panic, and the containment is `catch_unwind` rather than try/catch. The property under
    // test is identical; only the mechanism differs. It does NOT hold under a panic=abort
    // profile, where no construct in any language can save the process.
    let mut r = router()?;
    let plan = one_leg_plan(&r)?;
    r.set_on_step(std::sync::Arc::new(|_event: &Value| -> String {
        panic!("hook is broken");
    }));
    let venues = stub_venues(StubVenue::new("stub"));
    // The panic is contained, but the default panic hook still prints the unwind to stderr;
    // silenced so a passing suite does not read like a crashing one.
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let executed = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")));
    std::panic::set_hook(previous);
    let report = executed.map_err(|e| e.to_string())?;
    if r.bool_at(&report, "halted", true) {
        return Err("the route finished".to_string());
    }
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "filled" {
        return Err("and the order it placed is still reported".to_string());
    }
    let errors = r.list_at(&report, "errors");
    let mut found = false;
    for entry in &errors {
        if r.string_at(entry, "code", "").starts_with("on_step_hook_failed") {
            found = true;
        }
    }
    if !found {
        return Err(format!("the broken hook is reported rather than swallowed, got {errors:?}"));
    }
    Ok(())
}

fn on_step_can_only_narrow_and_cannot_resume_a_halted_route() -> Result<(), String> {
    // The halt is a money decision made in one pure place precisely so it cannot be omitted.
    // A hook that could wave it through would be a way to omit it.
    let mut r = router()?;
    let plan = r.build_execution_plan(&two_hop_route(), &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    r.set_on_step(std::sync::Arc::new(|_event: &Value| "continue".to_string()));
    let mut starved = StubVenue::new("stub");
    starved.fill_ratio = 0.1;
    let counter = StdArc::clone(&starved.orders_placed);
    let venues = stub_venues(starved);
    let report = block_on(r.execute(&plan, &venues, &two_hop_execute_options())).map_err(|e| e.to_string())?;
    if !r.bool_at(&report, "halted", false) {
        return Err("the reconciliation halt stands".to_string());
    }
    if r.string_at(&report, "haltReason", "") != "shortfall_exceeds_tolerance" {
        return Err(format!(
            "the reconciliation reason survives, it is not replaced by the hook; got {}",
            r.string_at(&report, "haltReason", "")
        ));
    }
    if r.number_at(&report, "ordersPlaced", -1.0) != 1.0 || counter.load(Ordering::SeqCst) != 1 {
        return Err("the hook did not wave the route onward".to_string());
    }
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[1], "status", "") != "skipped" {
        return Err("the second hop never ran".to_string());
    }
    Ok(())
}

fn retry_replaces_under_a_new_id_and_never_retries_an_unknown_outcome() -> Result<(), String> {
    // A rejected order was not placed, so re-placing it cannot double-fill. Re-sending the
    // original client order id would have the venue reject the retry as a duplicate of the
    // very order it just refused, so each attempt carries its own.
    let r = router()?;
    let plan = one_leg_plan(&r)?;
    let relents = StubVenue::new("stub");
    relents.fail_create_times.store(1, Ordering::SeqCst);
    let seen = StdArc::clone(&relents.params_seen);
    let venues = stub_venues(relents);
    let mut options = options_with(
        &execute_options(true, "sequential"),
        "retryFailedSteps",
        Value::Float(2.0),
    );
    options = options_with(&options, "retryDelayMs", Value::Float(0.0));
    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "filled" {
        return Err(format!("the retry succeeded, got {}", r.string_at(&results[0], "status", "")));
    }
    if r.number_at(&results[0], "attempt", -1.0) != 1.0 {
        return Err(format!("the report says which attempt won, got {}", r.number_at(&results[0], "attempt", -1.0)));
    }
    let params = seen.lock().unwrap().clone();
    if params.len() != 2 {
        return Err(format!("one rejection and one retry, got {} calls", params.len()));
    }
    // No client order id is injected on EITHER attempt. An id derived from the plan identity
    // used to be forced onto every order, but venues disagree on its length and charset —
    // gate refuses one over 28 characters, okx and mexc cap at 32, lighter parses it as an
    // integer — so the router now sets none and the venue's own generation applies to the
    // retry exactly as it did to the first try.
    for (index, params_seen) in params.iter().enumerate() {
        let injected = r.string_at(params_seen, "clientOrderId", "");
        if !injected.is_empty() {
            return Err(format!("no client order id is injected, found {injected} on placement {index}"));
        }
    }

    // The outcome the policy must NEVER touch.
    let plan2 = r
        .build_execution_plan(&one_leg_route("buy", "BTC", "USDT", 0.2, 100.0), &Value::Map(HashMap::new()))
        .map_err(|e| e.to_string())?;
    let mut unknown = StubVenue::new("stub");
    unknown.fail_with = Some("RequestTimeout");
    let attempts = StdArc::clone(&unknown.orders_placed);
    let venues = stub_venues(unknown);
    let second_options = options_with(&options, "retryFailedSteps", Value::Float(5.0));
    let second_report = block_on(r.execute(&plan2, &venues, &second_options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&second_report, "steps");
    if r.string_at(&results[0], "status", "") != "outcome_unknown" {
        return Err("a timed-out placement stays outcome_unknown".to_string());
    }
    if attempts.load(Ordering::SeqCst) != 1 {
        return Err(format!(
            "an order whose outcome is unknown may already be live; it is never re-placed, saw {} calls",
            attempts.load(Ordering::SeqCst)
        ));
    }
    Ok(())
}
