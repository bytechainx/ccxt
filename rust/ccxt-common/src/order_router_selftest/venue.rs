// ---------------------------------------------------------------------------
// execute, against stub venues
//
// The money path. It cannot be exercised against a real exchange from a test,
// and should not be — CLAUDE.md §5.5 caps a live trade at 25 USD and this suite
// places none. What IS testable, and is what the other five ports test too, is
// the behaviour around the placement: that dry_run touches nothing, that a
// forgotten `live` flag places nothing, that a refusal before dispatch records
// no open order, and that an unknown outcome halts rather than reconciling on a
// number nobody observed.
// ---------------------------------------------------------------------------

use crate::order_router::RouterVenue;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc as StdArc;

struct StubVenue {
    id: String,
    supports_ioc: bool,
    /// Counts createOrder calls, so "placed nothing" is asserted rather than
    /// assumed.
    orders_placed: StdArc<AtomicUsize>,
    /// When set, createOrder fails with this error kind instead of filling.
    fail_with: Option<&'static str>,
    /// When true the order comes back with no `filled` at all — the case that
    /// used to be read as a zero fill.
    omit_filled: bool,
    /// When true createOrder returns a RESTING order, so limit_protected enters
    /// its poll loop and the fetch_order failure below is reached.
    created_open: bool,
    /// When set, the re-read still has no `filled` but DOES carry these
    /// (cost, average) — the venue is certain what it charged and silent about
    /// what it bought.
    reread_cost: Option<(f64, f64)>,
    /// The `free` map fetch_balance reports. `None` means "richly funded", so a
    /// prefunding check passes without every other test having to declare
    /// balances it does not care about.
    free_balances: Option<Vec<(String, f64)>>,
    /// When true, cancel_order errors — the venue refuses to take the resting
    /// order back off the book.
    cancel_fails: bool,
    /// Counts cancel_order calls, so "the resting order was cancelled" is
    /// asserted rather than assumed.
    cancels: StdArc<AtomicUsize>,
    /// When set, fetch_order hands this back instead of erroring — the order as
    /// it looks on the re-read after a cancel.
    reread_order: Option<(String, f64, f64, f64)>,
    /// (cost, currency) attached to the created order as its `fee`, as real
    /// venues report it.
    fee_to_charge: Option<(f64, String)>,
    /// (cost, currency) entries attached as per-trade fees, as venues that
    /// report a fill as a list of trades do.
    trade_fees_to_charge: Vec<(f64, String)>,
    /// Every params dictionary create_order was called with, in call order.
    params_seen: StdArc<std::sync::Mutex<Vec<Value>>>,
    /// Refuse this many create_order calls, then behave: a venue that rejects
    /// and then relents, which is the only shape a retry can be tested against.
    /// An atomic because `create_order` takes `&self`.
    fail_create_times: StdArc<AtomicUsize>,
    /// The fraction of the requested amount the venue actually fills. 1.0 is a
    /// full fill; a smaller number is the shortfall a reconciliation halts on.
    fill_ratio: f64,
}

impl StubVenue {
    fn new(id: &str) -> Self {
        StubVenue {
            id: id.to_string(),
            supports_ioc: true,
            orders_placed: StdArc::new(AtomicUsize::new(0)),
            fail_with: None,
            omit_filled: false,
            created_open: false,
            reread_cost: None,
            free_balances: None,
            cancel_fails: false,
            cancels: StdArc::new(AtomicUsize::new(0)),
            reread_order: None,
            fee_to_charge: None,
            trade_fees_to_charge: Vec::new(),
            params_seen: StdArc::new(std::sync::Mutex::new(Vec::new())),
            fail_create_times: StdArc::new(AtomicUsize::new(0)),
            fill_ratio: 1.0,
        }
    }
}

impl RouterVenue for StubVenue {
    fn id(&self) -> String {
        self.id.clone()
    }
    fn amount_to_precision(&self, _symbol: &str, amount: f64) -> String {
        format!("{amount}")
    }
    fn price_to_precision(&self, _symbol: &str, price: f64) -> String {
        format!("{price}")
    }
    fn supports_ioc(&self) -> bool {
        self.supports_ioc
    }
    async fn create_order(
        &self,
        _symbol: &str,
        _order_type: &str,
        _side: &str,
        amount: f64,
        price: f64,
        params: &Value,
    ) -> Result<Value, crate::error::ExchangeError> {
        self.orders_placed.fetch_add(1, Ordering::SeqCst);
        self.params_seen.lock().unwrap().push(params.clone());
        if let Some(kind) = self.fail_with {
            return Err(crate::error::ExchangeError::new(kind, "stub refuses"));
        }
        if self.fail_create_times.load(Ordering::SeqCst) > 0 {
            self.fail_create_times.fetch_sub(1, Ordering::SeqCst);
            return Err(crate::error::ExchangeError::new("ExchangeError", "stub refuses, for now"));
        }
        let mut order = HashMap::new();
        order.insert("id".to_string(), Value::Str("stub-1".to_string().into()));
        if let Value::Dict(given) = params {
            // a real venue echoes the client order id it was given
            if let Some(client_order_id) = given.get("clientOrderId") {
                order.insert("clientOrderId".to_string(), client_order_id.clone());
            }
        }
        if self.created_open {
            // A venue that reports the order it just accepted as still OPEN — the
            // shape a dropped timeInForce leaves behind. It still answers with a
            // fill, exactly as the other five ports' stubs do, so that "the order
            // is resting" and "the fill is unknown" stay separate cases.
            order.insert("status".to_string(), Value::Str("open".to_string().into()));
        } else {
            order.insert("status".to_string(), Value::Str("closed".to_string().into()));
        }
        if !self.omit_filled {
            let filled = amount * self.fill_ratio;
            order.insert("filled".to_string(), Value::Float(filled));
            order.insert("average".to_string(), Value::Float(price));
            order.insert("cost".to_string(), Value::Float(filled * price));
        }
        if let Some((cost, currency)) = &self.fee_to_charge {
            order.insert("fee".to_string(), stub_fee(*cost, currency));
        }
        if !self.trade_fees_to_charge.is_empty() {
            let mut trades = Vec::new();
            for (cost, currency) in &self.trade_fees_to_charge {
                let mut trade = HashMap::new();
                trade.insert("fee".to_string(), stub_fee(*cost, currency));
                trades.push(Value::Map(trade));
            }
            order.insert("trades".to_string(), Value::List(trades));
        }
        Ok(Value::Map(order))
    }
    async fn fetch_order(&self, _id: &str, _symbol: &str) -> Result<Value, crate::error::ExchangeError> {
        if let Some((status, filled, average, cost)) = &self.reread_order {
            let mut order = HashMap::new();
            order.insert("id".to_string(), Value::Str("stub-1".to_string().into()));
            order.insert("status".to_string(), Value::Str(status.clone().into()));
            order.insert("filled".to_string(), Value::Float(*filled));
            order.insert("average".to_string(), Value::Float(*average));
            order.insert("cost".to_string(), Value::Float(*cost));
            return Ok(Value::Map(order));
        }
        if self.omit_filled {
            // Still incomplete on the re-read: the fill stays genuinely unknown.
            let mut order = HashMap::new();
            order.insert("id".to_string(), Value::Str("stub-1".to_string().into()));
            order.insert("status".to_string(), Value::Str("closed".to_string().into()));
            if let Some((cost, average)) = self.reread_cost {
                order.insert("cost".to_string(), Value::Float(cost));
                order.insert("average".to_string(), Value::Float(average));
            }
            return Ok(Value::Map(order));
        }
        Err(crate::error::ExchangeError::new("ExchangeError", "stub cannot read the order back"))
    }
    async fn cancel_order(&self, _id: &str, _symbol: &str) -> Result<Value, crate::error::ExchangeError> {
        self.cancels.fetch_add(1, Ordering::SeqCst);
        if self.cancel_fails {
            return Err(crate::error::ExchangeError::new("ExchangeError", "stub refuses to cancel"));
        }
        Ok(Value::Map(HashMap::new()))
    }
    async fn fetch_balance(&self) -> Result<Value, crate::error::ExchangeError> {
        let mut free = HashMap::new();
        match &self.free_balances {
            Some(entries) => {
                for (asset, amount) in entries {
                    free.insert(asset.clone(), Value::Float(*amount));
                }
            }
            None => {
                free.insert("USDT".to_string(), Value::Float(1_000_000.0));
                free.insert("BTC".to_string(), Value::Float(1_000_000.0));
                free.insert("ETH".to_string(), Value::Float(1_000_000.0));
            }
        }
        let mut balance = HashMap::new();
        balance.insert("free".to_string(), Value::Map(free));
        Ok(Value::Map(balance))
    }
}

fn one_leg_plan(r: &Router) -> Result<Value, String> {
    let route = one_leg_route("buy", "BTC", "USDT", 0.2, 100.0);
    r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime")
        .block_on(future)
}

fn execute_options(live: bool, strategy: &str) -> Value {
    let mut usd_rates = HashMap::new();
    usd_rates.insert("USDT".to_string(), Value::Float(1.0));
    let mut market = HashMap::new();
    market.insert("symbol".to_string(), Value::Str("BTC/USDT".to_string().into()));
    market.insert("base".to_string(), Value::Str("BTC".to_string().into()));
    market.insert("quote".to_string(), Value::Str("USDT".to_string().into()));
    let mut by_symbol = HashMap::new();
    by_symbol.insert("BTC/USDT".to_string(), Value::Map(market));
    let mut markets = HashMap::new();
    markets.insert("stub".to_string(), Value::Map(by_symbol));
    let mut options = HashMap::new();
    options.insert("strategy".to_string(), Value::Str(strategy.to_string().into()));
    //  ONE knob: `dryRun` says whether, `strategy` says how. The helper keeps its
    //  live-shaped argument so every call site still reads the way it did — live=false
    //  means rehearse — and expresses it with the field the implementation now reads.
    options.insert("dryRun".to_string(), Value::Bool(!live));
    options.insert("usdRates".to_string(), Value::Map(usd_rates));
    options.insert("markets".to_string(), Value::Map(markets));
    Value::Map(options)
}

fn balances_shapes(r: &Router) -> Result<(), String> {
    //  A wallet map is the obvious thing to write, and it used to be rendered with Rust's own
    //  debug formatter and shipped for the server to reject.
    let mut inner = HashMap::new();
    inner.insert("USDT".to_string(), Value::Float(100.0));
    inner.insert("BTC".to_string(), Value::Float(0.5));
    let mut nested = HashMap::new();
    nested.insert("mexc".to_string(), Value::Map(inner));
    let rendered = r.render_balances(&Value::Map(nested)).map_err(|e| e.to_string())?;
    if rendered != "mexc.BTC:0.5,mexc.USDT:100" {
        return Err(format!("the nested wallet renders sorted, got {rendered}"));
    }
    let mut flat = HashMap::new();
    flat.insert("USDT".to_string(), Value::Float(100.0));
    let flat_text = r.render_balances(&Value::Map(flat)).map_err(|e| e.to_string())?;
    if flat_text != "USDT:100" {
        return Err(format!("a flat wallet renders without a venue, got {flat_text}"));
    }
    let passthrough = r
        .render_balances(&Value::Str("mexc.USDT:100".to_string().into()))
        .map_err(|e| e.to_string())?;
    if passthrough != "mexc.USDT:100" {
        return Err("a rendered string passes through untouched".to_string());
    }
    //  a value that is neither is refused HERE, not at the far end
    if r.render_balances(&Value::Float(12345.0)).is_ok() {
        return Err("a number is not a wallet".to_string());
    }
    Ok(())
}

fn plan_shaping_refused(r: &Router) -> Result<(), String> {
    //  slippageBps shapes a plan; passing it WITH a plan cannot do anything, and silently
    //  ignoring it means trading at a different limit than the caller asked for.
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("stub");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let mut options = match execute_options(true, "sequential").as_map() {
        Some(map) => map.clone(),
        None => HashMap::new(),
    };
    options.insert("slippageBps".to_string(), Value::Float(1000.0));
    match block_on(r.execute(&plan, &venues, &Value::Map(options))) {
        Err(e) if e.message.contains("slippageBps") => Ok(()),
        Err(e) => Err(format!("wrong refusal: {e}")),
        Ok(_) => Err("shaping an already-built plan is refused".to_string()),
    }
}

fn live_option_is_refused(r: &Router) -> Result<(), String> {
    // `live` used to gate execution and is gone. A call still carrying it was
    // written against the old contract, and the dangerous reading is the silent
    // one: `live: false` meant "place nothing" and now means nothing at all, so
    // the orders would go out while the caller believed they had opted out.
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    for flag in [false, true] {
        let mut options = execute_options(true, "sequential").as_map().cloned().unwrap_or_default();
        options.shift_remove("dryRun");
        options.insert("live".to_string(), Value::Bool(flag));
        match block_on(r.execute(&plan, &venues, &Value::map(options))) {
            Ok(_) => return Err(format!("options.live = {flag} must be refused, not ignored")),
            Err(error) => {
                if !error.to_string().contains("options.live is gone") {
                    return Err(format!("the refusal must name the replacement, got {error}"));
                }
            }
        }
    }
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("refused before a single order reached the venue".to_string());
    }
    Ok(())
}

fn stream_url_applies_the_venue_filter(_r: &Router) -> Result<(), String> {
    // A router built with venues can only execute on those. A stream that quoted
    // the rest would hand back routes its own executor must refuse.
    let mut config = HashMap::new();
    config.insert("baseUrl".to_string(), Value::Str("https://example.test/api".to_string().into()));
    let mut held = Router::new(&Value::Map(config)).map_err(|e| e.to_string())?;
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), StubVenue::new("stub"));
    venues.insert("other".to_string(), StubVenue::new("other"));
    held.set_venues(venues);
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(1.0));
    let url = held
        .stream_url("USDT", "BTC", &Value::Map(params.clone()))
        .map_err(|e| e.to_string())?;
    if !url.contains("exchanges=other%2Cstub") {
        return Err(format!("the held venues are the default filter, got {url}"));
    }
    let mut explicit = params.clone();
    explicit.insert("exchanges".to_string(), Value::List(vec![Value::Str("kraken".into())]));
    let chosen = held
        .stream_url("USDT", "BTC", &Value::Map(explicit))
        .map_err(|e| e.to_string())?;
    if !chosen.contains("kraken") || chosen.contains("stub") {
        return Err(format!("an explicit exchanges parameter wins, got {chosen}"));
    }
    // and a router holding nothing adds nothing
    held.clear_venues();
    let plain = held
        .stream_url("USDT", "BTC", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    if plain.contains("exchanges=") {
        return Err(format!("a router holding nothing adds nothing, got {plain}"));
    }
    Ok(())
}

fn join_balances_separator(r: &Router) -> Result<(), String> {
    // asserted EXACTLY, not by substring: `USDT:100` is also a substring of the
    // malformed `.USDT:100` a port produced by hard-coding the separator, so a
    // contains-check passes on the broken spelling and ships it to a server that
    // rejects that syntax.
    let mut unqualified = HashMap::new();
    unqualified.insert("asset".to_string(), Value::Str("USDT".to_string().into()));
    unqualified.insert("amount".to_string(), Value::Float(100.0));
    let bare = r
        .join_balances(&[Value::Map(unqualified)])
        .map_err(|e| e.to_string())?;
    if bare != "USDT:100" {
        return Err(format!("an unqualified holding carries no leading dot, got {bare}"));
    }
    let mut qualified = HashMap::new();
    qualified.insert("exchangeId".to_string(), Value::Str("mexc".to_string().into()));
    qualified.insert("asset".to_string(), Value::Str("USDT".to_string().into()));
    qualified.insert("amount".to_string(), Value::Float(100.0));
    let scoped = r
        .join_balances(&[Value::Map(qualified)])
        .map_err(|e| e.to_string())?;
    if scoped != "mexc.USDT:100" {
        return Err(format!("a qualified one does, got {scoped}"));
    }
    Ok(())
}

fn dry_run_places_nothing(r: &Router) -> Result<(), String> {
    // Asserted by counting createOrder calls rather than by reading the report,
    // because the report is exactly what a buggy implementation would still fill
    // in correctly. Placing is the DEFAULT now; this is the opt-out.
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);

    // strategy: sequential, but dryRun is TRUE — how and whether are independent.
    let report = block_on(r.execute(&plan, &venues, &execute_options(false, "sequential")))
        .map_err(|e| e.to_string())?;
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("a non-live execute placed an order".to_string());
    }
    if r.string_at(&report, "strategy", "") != "sequential" {
        return Err("the strategy survives the rehearsal: how is not what".to_string());
    }
    if !r.bool_at(&report, "dryRun", false) {
        return Err("the report must say it was a dry run".to_string());
    }
    if r.number_at(&report, "wouldPlaceOrders", 0.0) != 1.0 {
        return Err("a dry run reports what it would have placed".to_string());
    }
    Ok(())
}

fn an_unknown_strategy_is_refused_even_in_dry_run(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    let outcome = block_on(r.execute(&plan, &venues, &execute_options(false, "sideways")));
    match outcome {
        Err(e) if e.message.contains("unknown execution strategy") => Ok(()),
        Err(e) => Err(format!("wrong refusal: {e}")),
        Ok(_) => Err("an unknown strategy is refused before anything else".to_string()),
    }
}

fn sequential_places_and_fills(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    if counter.load(Ordering::SeqCst) != 1 {
        return Err(format!("expected 1 order, placed {}", counter.load(Ordering::SeqCst)));
    }
    let results = r.list_at(&report, "steps");
    let status = r.string_at(&results[0], "status", "");
    if status != "filled" {
        return Err(format!("expected filled, got {status}"));
    }
    if !r.bool_at(&results[0], "placementAttempted", false) {
        return Err("a dispatched order records placementAttempted".to_string());
    }
    Ok(())
}

fn a_failure_before_dispatch_records_no_open_order(r: &Router) -> Result<(), String> {
    // The distinction placementAttempted exists for. A venue that is not in the
    // map cannot have received anything, so reporting an unconfirmed placement
    // for it would be a false alarm — and a false alarm on this particular
    // signal sends someone hunting for an order that does not exist.
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("other");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("other".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.bool_at(&results[0], "placementAttempted", true) {
        return Err("nothing was dispatched, so placementAttempted must be false".to_string());
    }
    if r.string_at(&results[0], "errorCode", "") != "venue_missing" {
        return Err("the missing venue is named".to_string());
    }
    if !r.list_at(&report, "openOrders").is_empty() {
        return Err("a failure before dispatch records NO open order".to_string());
    }
    if r.string_at(&report, "haltReason", "") != "order_failed" {
        return Err("a definite failure halts as order_failed".to_string());
    }
    Ok(())
}

fn a_timeout_is_outcome_unknown_not_a_plain_failure(r: &Router) -> Result<(), String> {
    // A request that timed out may still have been received and acted on. The
    // report must say so: concluding that nothing was placed is the one
    // conclusion that can strand a real position on a real venue.
    let plan = one_leg_plan(r)?;
    let mut venue = StubVenue::new("stub");
    venue.fail_with = Some("RequestTimeout");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "outcome_unknown" {
        return Err(format!("expected outcome_unknown, got {}", r.string_at(&results[0], "status", "")));
    }
    if r.string_at(&report, "haltReason", "") != "outcome_unknown" {
        return Err("the halt reason must not claim nothing_filled".to_string());
    }
    let open = r.list_at(&report, "openOrders");
    if open.len() != 1 || r.string_at(&open[0], "reason", "") != "placement_unconfirmed" {
        return Err("an unconfirmed placement is recorded".to_string());
    }
    Ok(())
}

fn a_definite_rejection_stays_a_plain_failure(r: &Router) -> Result<(), String> {
    // The counterpart. An ExchangeError is the venue ANSWERING — a definite
    // "no" — and treating it as unknown would send someone hunting for an order
    // that was never accepted.
    let plan = one_leg_plan(r)?;
    let mut venue = StubVenue::new("stub");
    venue.fail_with = Some("ExchangeError");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "failed" {
        return Err("a definite rejection is a plain failure".to_string());
    }
    if !r.list_at(&report, "openOrders").is_empty() {
        return Err("a definite rejection leaves no open order".to_string());
    }
    Ok(())
}

fn limit_protected_refuses_a_zero_poll_interval(r: &Router) -> Result<(), String> {
    // The poll loop advances its clock by pollIntervalMs, so 0 never reaches
    // the timeout: it spins on fetch_order forever with a real order resting on
    // a real venue, and the timeout that exists to cancel that order never
    // arrives. Refused BEFORE create_order — refusing afterwards would leave
    // the very order the loop could not clean up.
    for interval in [0.0_f64, -1.0_f64] {
        let plan = one_leg_plan(r)?;
        let mut venue = StubVenue::new("stub");
        venue.created_open = true;
        let placed = StdArc::clone(&venue.orders_placed);
        let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues.insert("stub".to_string(), venue);
        let mut options = execute_options(true, "limit_protected");
        Router::set_key(&mut options, "orderTimeoutMs", Value::Float(4.0));
        Router::set_key(&mut options, "pollIntervalMs", Value::Float(interval));
        if block_on(r.execute(&plan, &venues, &options)).is_ok() {
            return Err(format!("pollIntervalMs {interval} must be refused"));
        }
        if placed.load(Ordering::SeqCst) != 0 {
            return Err("nothing may reach the venue".to_string());
        }
    }
    Ok(())
}

fn a_rate_limit_rejection_is_a_plain_failure(r: &Router) -> Result<(), String> {
    // The classifier used to walk the error hierarchy, where DDoSProtection,
    // RateLimitExceeded and InvalidNonce all sit UNDER NetworkError — so every
    // throttled request was reported as a possibly-live order, halting a route
    // the other five ports complete and sending an operator hunting for an
    // order that was never accepted. The other five match four names exactly;
    // this pins Rust to the same list.
    for kind in ["RateLimitExceeded", "DDoSProtection", "InvalidNonce"] {
        let plan = one_leg_plan(r)?;
        let mut venue = StubVenue::new("stub");
        venue.fail_with = Some(kind);
        let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues.insert("stub".to_string(), venue);
        let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
            .map_err(|e| e.to_string())?;
        let results = r.list_at(&report, "steps");
        let status = r.string_at(&results[0], "status", "");
        if status != "failed" {
            return Err(format!("{kind} is the venue answering; expected failed, got {status}"));
        }
        if !r.list_at(&report, "openOrders").is_empty() {
            return Err(format!("{kind} left an open order behind"));
        }
    }
    // The four that genuinely are ambiguous still are.
    for kind in ["RequestTimeout", "ExchangeNotAvailable", "NetworkError", "OnMaintenance"] {
        let plan = one_leg_plan(r)?;
        let mut venue = StubVenue::new("stub");
        venue.fail_with = Some(kind);
        let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues.insert("stub".to_string(), venue);
        let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
            .map_err(|e| e.to_string())?;
        let results = r.list_at(&report, "steps");
        let status = r.string_at(&results[0], "status", "");
        if status != "outcome_unknown" {
            return Err(format!("{kind} may still have reached the venue; got {status}"));
        }
    }
    Ok(())
}

fn a_fill_that_stays_unknown_halts_instead_of_guessing(r: &Router) -> Result<(), String> {
    // "The venue said zero" and "the venue said nothing" are different facts.
    // A venue that omits `filled` used to yield 0, which reconciliation read as
    // nothing_filled and halted on — while a real position sat on a real venue.
    let plan = one_leg_plan(r)?;
    let mut venue = StubVenue::new("stub");
    venue.omit_filled = true;
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "outcome_unknown" {
        return Err(format!("expected outcome_unknown, got {}", r.string_at(&results[0], "status", "")));
    }
    let open = r.list_at(&report, "openOrders");
    if open.len() != 1 || r.string_at(&open[0], "reason", "") != "fill_unconfirmed" {
        return Err("the unconfirmed fill is recorded".to_string());
    }
    Ok(())
}
