fn execute_refuses_to_go_live_above_the_cap(r: &Router) -> Result<(), String> {
    // 100 USD against a 25 USD guardrail the caller asked for, re-checked at
    // execute rather than only at plan time. The refusal happens BEFORE any
    // order goes out, which is the property worth asserting — a cap checked
    // after the fact is an incident report, not a guardrail.
    let route = one_leg_route("buy", "BTC", "USDT", 1.0, 100.0);
    let plan = r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let mut options = execute_options(true, "sequential");
    Router::set_key(&mut options, "maxNotionalUsd", Value::Float(25.0));
    let outcome = block_on(r.execute(&plan, &venues, &options));
    match outcome {
        Err(e) if e.message.contains("blocking safety violations") => {
            if counter.load(Ordering::SeqCst) != 0 {
                return Err("the cap must be refused BEFORE any order goes out".to_string());
            }
            Ok(())
        }
        Err(e) => Err(format!("wrong refusal: {e}")),
        Ok(_) => Err("a 100 USD notional is over a 25 USD cap the caller set".to_string()),
    }
}

fn execute_places_the_same_trade_with_no_cap(r: &Router) -> Result<(), String> {
    // The counterpart, and the point of the guardrail being opt-in: the very
    // same 100 USD trade goes through when nobody asked for a cap. It is also
    // the case the old hard ceiling made unreachable.
    let route = one_leg_route("buy", "BTC", "USDT", 1.0, 100.0);
    let plan = r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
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
        return Err(format!("100 USD is a normal trade when nobody asked for a cap, got {status}"));
    }
    // And with no cap set, usdRates is not required either: there is no cap to
    // evaluate, so demanding the inputs for one would be asking for something
    // nobody wanted.
    let bare_venue = StubVenue::new("stub");
    let bare_counter = StdArc::clone(&bare_venue.orders_placed);
    let mut bare_venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    bare_venues.insert("stub".to_string(), bare_venue);
    let mut bare_options = execute_options(true, "sequential");
    Router::set_key(&mut bare_options, "usdRates", Value::Map(HashMap::new()));
    // the same plan again on purpose: this check is about the cap, not about
    // idempotency, so the re-execution guard is explicitly waived
    Router::set_key(&mut bare_options, "allowReexecution", Value::Bool(true));
    let bare_report = block_on(r.execute(&plan, &bare_venues, &bare_options))
        .map_err(|e| e.to_string())?;
    if bare_counter.load(Ordering::SeqCst) != 1 {
        return Err("no usdRates are needed when no cap was asked for".to_string());
    }
    let bare_results = r.list_at(&bare_report, "steps");
    if r.string_at(&bare_results[0], "status", "") != "filled" {
        return Err("the order fills without usdRates when no cap is set".to_string());
    }
    Ok(())
}

fn a_resting_order_is_cancelled(r: &Router) -> Result<(), String> {
    // A venue that silently drops timeInForce turns an immediate-or-cancel order
    // into a plain resting limit order. Recording it and continuing means the
    // next hop is sized on a fill that is still growing behind it, and the
    // leftover order stays live on a real venue after the route has returned and
    // nobody is watching it.
    for strategy in ["sequential", "parallel_within_hop", "best_effort"] {
        let mut options = execute_options(true, strategy);
        if strategy == "best_effort" {
            Router::set_key(&mut options, "acknowledgeDispersion", Value::Bool(true));
            Router::set_key(&mut options, "maxOrders", Value::Float(4.0));
        }
        // 1. the cancel works: the order is gone, the re-read is what gets reported
        let plan = one_leg_plan(r)?;
        let mut venue = StubVenue::new("stub");
        venue.created_open = true;
        venue.reread_order = Some(("canceled".to_string(), 0.1, 100.0, 10.0));
        let cancels = StdArc::clone(&venue.cancels);
        let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues.insert("stub".to_string(), venue);
        let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
        if cancels.load(Ordering::SeqCst) != 1 {
            return Err(format!("{strategy}: the resting order is cancelled, not merely noted"));
        }
        if !r.list_at(&report, "openOrders").is_empty() {
            return Err(format!("{strategy}: nothing is left resting after the cancel"));
        }
        let results = r.list_at(&report, "steps");
        // the re-read is authoritative — the cancel and a fill crossed
        if !numbers_match(r.number_at(&results[0], "filledAmount", 0.0), 0.1) {
            return Err(format!("{strategy}: the fill observed AFTER the cancel is the one reported"));
        }
        if text(&results[0], "status") != "partial" {
            return Err(format!("{strategy}: a real partial fill, not an unknown"));
        }
        // 2. the cancel fails: the order can still fill in full after this
        //    returns, so nothing downstream may be sized on what was observed
        let plan2 = one_leg_plan(r)?;
        let mut stubborn = StubVenue::new("stub");
        stubborn.created_open = true;
        stubborn.cancel_fails = true;
        let mut venues2: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues2.insert("stub".to_string(), stubborn);
        let failed = block_on(r.execute(&plan2, &venues2, &options)).map_err(|e| e.to_string())?;
        let failed_steps = r.list_at(&failed, "steps");
        if text(&failed_steps[0], "status") != "outcome_unknown" {
            return Err(format!("{strategy}: an uncancellable resting order is never a settled step"));
        }
        let open = r.list_at(&failed, "openOrders");
        if open.len() != 1 || text(&open[0], "reason") != "cancel_failed" {
            return Err(format!("{strategy}: the operator is told what is still live"));
        }
        // 3. the cancel is accepted and the venue still calls it open: same rule
        let plan3 = one_leg_plan(r)?;
        let mut ghost = StubVenue::new("stub");
        ghost.created_open = true;
        ghost.reread_order = Some(("open".to_string(), 0.0, 0.0, 0.0));
        let mut venues3: BTreeMap<String, StubVenue> = BTreeMap::new();
        venues3.insert("stub".to_string(), ghost);
        let ghosted = block_on(r.execute(&plan3, &venues3, &options)).map_err(|e| e.to_string())?;
        let ghost_steps = r.list_at(&ghosted, "steps");
        if text(&ghost_steps[0], "status") != "outcome_unknown" {
            return Err(format!("{strategy}: a cancel the venue ignored leaves the outcome unknown"));
        }
        let ghost_open = r.list_at(&ghosted, "openOrders");
        if ghost_open.len() != 1 || text(&ghost_open[0], "reason") != "still_open" {
            return Err(format!("{strategy}: and it is reported as still open"));
        }
    }
    Ok(())
}

fn a_known_order_id_survives_a_throw_after_create(r: &Router) -> Result<(), String> {
    // createOrder RETURNED — the venue accepted something and named it — and the
    // first poll then died. This branch was missing from the Rust port entirely:
    // the step was reported as a plain failure and the id appeared nowhere in
    // the report, so an operator had a live order on a real venue and no way to
    // learn it existed. Two things must hold: the id reaches openOrders, and the
    // step is outcome_unknown rather than "failed", because "failed" reads as
    // "nothing happened" while openOrders says the opposite.
    let plan = one_leg_plan(r)?;
    let mut venue = StubVenue::new("stub");
    venue.created_open = true;
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let mut options = execute_options(true, "limit_protected");
    Router::set_key(&mut options, "orderTimeoutMs", Value::Float(4.0));
    Router::set_key(&mut options, "pollIntervalMs", Value::Float(1.0));
    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    let status = r.string_at(&results[0], "status", "");
    if status != "outcome_unknown" {
        return Err(format!("a known id means an order exists, so the step is outcome_unknown, got {status}"));
    }
    if r.string_at(&results[0], "orderId", "") != "stub-1" {
        return Err("the id is captured the instant create_order returns, not after the read".to_string());
    }
    let open_orders = r.list_at(&report, "openOrders");
    if open_orders.len() != 1 {
        return Err(format!("a live order the caller cannot see is the worst outcome there is, got {open_orders:?}"));
    }
    if r.string_at(&open_orders[0], "orderId", "") != "stub-1"
        || r.string_at(&open_orders[0], "exchangeId", "") != "stub"
        || r.string_at(&open_orders[0], "reason", "") != "outcome_unknown" {
        return Err(format!("the open order must name the venue, the id and why, got {open_orders:?}"));
    }
    if r.string_at(&report, "haltReason", "") != "outcome_unknown" {
        return Err("the halt must name the ambiguity rather than claim an outright failure".to_string());
    }
    Ok(())
}

fn atomic_ish_demands_the_whole_route_prefunded(r: &Router) -> Result<(), String> {
    // atomic_ish skips the downstream resize every other strategy performs — it
    // is allowed to, BECAUSE the route is pre-funded end to end, so no hop is
    // sized off the previous hop's proceeds. This port accepted the strategy,
    // took the skip, and never ran the check that earns it: an underfunded route
    // executed anyway and sized hop 1 against BTC that was never bought.
    let plan = one_leg_plan(r)?;
    let funded = StubVenue::new("stub");
    let funded_counter = StdArc::clone(&funded.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), funded);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "atomic_ish")))
        .map_err(|e| e.to_string())?;
    if funded_counter.load(Ordering::SeqCst) != 1 {
        return Err("a pre-funded route runs end to end".to_string());
    }
    if r.number_at(&report, "ordersPlaced", 0.0) != 1.0 {
        return Err(format!("a pre-funded route places its order, got {report:?}"));
    }

    // The one-leg plan buys 0.2 BTC at 100 USDT, so it needs 20 USDT free.
    let mut broke = StubVenue::new("stub");
    broke.free_balances = Some(vec![("USDT".to_string(), 1.0), ("BTC".to_string(), 0.0)]);
    let broke_counter = StdArc::clone(&broke.orders_placed);
    let mut poor_venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    poor_venues.insert("stub".to_string(), broke);
    // the same plan again on purpose: this check is about pre-funding, not about
    // idempotency, so the re-execution guard is explicitly waived
    let poor_options =
        options_with(&execute_options(true, "atomic_ish"), "allowReexecution", Value::Bool(true));
    match block_on(r.execute(&plan, &poor_venues, &poor_options)) {
        Err(e) if e.message.contains("pre-funded") => {}
        other => return Err(format!("an underfunded route must be refused, got {other:?}")),
    }
    // And refused BEFORE anything reaches a venue: a refusal that has already
    // traded is not a refusal.
    if broke_counter.load(Ordering::SeqCst) != 0 {
        return Err("the refusal must come before the first createOrder".to_string());
    }
    Ok(())
}

fn a_reported_spend_survives_an_unknown_fill(r: &Router) -> Result<(), String> {
    // The `if !filled_known` early return must come AFTER the assets and amounts
    // are filled in, not before. inAmount is what build_unwind_plan SUBTRACTS: a
    // buy whose venue reported a `cost` but no `filled` spent that quote for
    // certain, and dropping it leaves the unwind plan believing the money is
    // still on the venue and planning to route home funds that are already gone.
    // TypeScript was the outlier here; this pins the ordering in Rust too, since
    // the drift went unnoticed precisely because only one port had it covered.
    let plan = one_leg_plan(r)?;
    let mut venue = StubVenue::new("stub");
    venue.omit_filled = true;
    venue.reread_cost = Some((10.5, 105.0));
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    let step = &results[0];
    if r.string_at(step, "status", "") != "outcome_unknown" {
        return Err(format!("the fill is still unknown, got {step:?}"));
    }
    if r.bool_at(step, "filledKnown", true) {
        return Err("filledKnown must be false".to_string());
    }
    // The facts the venue gave are kept.
    if r.string_at(step, "inAsset", "") != "USDT" {
        return Err(format!("the asset actually spent must be named, got {step:?}"));
    }
    if (r.number_at(step, "inAmount", 0.0) - 10.5).abs() > 1e-9 {
        return Err(format!("the amount the venue reported spending must survive, got {step:?}"));
    }
    if !r.bool_at(step, "costKnown", false) {
        return Err("costKnown must be true: the venue really did report it".to_string());
    }
    // The fill itself is never invented.
    if r.number_at(step, "outAmount", -1.0) != 0.0 {
        return Err(format!("an unknown fill must not become a number, got {step:?}"));
    }
    // And the halt, not the missing fields, is what protects the next hop.
    if !r.bool_at(&report, "halted", false) || r.string_at(&report, "haltReason", "") != "outcome_unknown" {
        return Err(format!("the route must halt on the ambiguity, got {report:?}"));
    }
    Ok(())
}

fn a_market_order_and_a_cap_are_refused_together(r: &Router) -> Result<(), String> {
    // assert_under_cap values the order at the plan's LIMIT price; the market
    // call then sends no price at all and the venue fills wherever the book is,
    // which is the one thing the cap exists to bound. Passing the check and then
    // discarding the price it was computed from is a cap that silently
    // disappears — by this file's own rule, not a cap. So the two are refused
    // together, and refused BEFORE anything reaches a venue.
    let plan = one_leg_plan(r)?;
    let mut capped = StubVenue::new("stub");
    capped.supports_ioc = false;
    let capped_counter = StdArc::clone(&capped.orders_placed);
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), capped);
    let mut options = execute_options(true, "sequential");
    Router::set_key(&mut options, "allowMarketOrders", Value::Bool(true));
    Router::set_key(&mut options, "maxNotionalUsd", Value::Float(1000.0));
    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "failed"
        || r.string_at(&results[0], "errorCode", "") != "NotSupported" {
        return Err(format!("a market order under a cap must be refused, got {:?}", results[0]));
    }
    if capped_counter.load(Ordering::SeqCst) != 0 {
        return Err("refused BEFORE dispatch: a cap checked against a price that is then discarded is worse than no cap".to_string());
    }

    // The refusal is about the CAP, not about market orders as such: with no cap
    // set, the identical call goes through.
    let mut uncapped = StubVenue::new("stub");
    uncapped.supports_ioc = false;
    let uncapped_counter = StdArc::clone(&uncapped.orders_placed);
    let mut open_venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    open_venues.insert("stub".to_string(), uncapped);
    // the same plan again on purpose: this check is about the market-order rule, not
    // about idempotency, so the re-execution guard is explicitly waived
    let mut open_options =
        options_with(&execute_options(true, "sequential"), "allowReexecution", Value::Bool(true));
    Router::set_key(&mut open_options, "allowMarketOrders", Value::Bool(true));
    let open_report = block_on(r.execute(&plan, &open_venues, &open_options)).map_err(|e| e.to_string())?;
    if uncapped_counter.load(Ordering::SeqCst) != 1 {
        return Err(format!("with no cap the market order goes out, got {open_report:?}"));
    }
    Ok(())
}

fn plan_age_is_reported_and_refused_only_when_asked(r: &Router) -> Result<(), String> {
    // A plan is a snapshot of a book. `calculatedAt` was carried on every plan
    // and read by nothing, so execute() would happily trade an hour-old plan at
    // hour-old prices — and the notional cap, computed from those same prices,
    // was just as stale.
    let mut route = one_leg_route("buy", "BTC", "USDT", 0.2, 100.0);
    Router::set_key(&mut route, "calculatedAt", Value::Float(1_000_000.0));
    let plan = r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    let mut pinned = router()?;
    pinned.set_now_ms(1_060_000.0); // the plan is exactly 60s old
    // this check deliberately runs the same plan several times to isolate the age
    // rule, which is exactly what allowReexecution is for
    let execute_options = |live: bool, strategy: &str| {
        options_with(&execute_options(live, strategy), "allowReexecution", Value::Bool(true))
    };
    let venues = |v: StubVenue| {
        let mut m: BTreeMap<String, StubVenue> = BTreeMap::new();
        m.insert("stub".to_string(), v);
        m
    };

    // Always reported, even with nothing enforced, and nothing is refused by
    // default: this class does not decide how stale a plan the caller may trade.
    let report = block_on(pinned.execute(&plan, &venues(StubVenue::new("stub")), &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    if pinned.number_at(&report, "planAgeMs", 0.0) != 60_000.0 {
        return Err(format!("the age belongs on the report whether or not it is checked, got {:?}", report));
    }
    let results = pinned.list_at(&report, "steps");
    if pinned.string_at(&results[0], "status", "") != "filled" {
        return Err("nothing is refused by default".to_string());
    }

    // Enforced exactly, at whatever value is asked for.
    let strict = StubVenue::new("stub");
    let strict_counter = StdArc::clone(&strict.orders_placed);
    let mut strict_options = execute_options(true, "sequential");
    Router::set_key(&mut strict_options, "maxPlanAgeMs", Value::Float(30_000.0));
    match block_on(pinned.execute(&plan, &venues(strict), &strict_options)) {
        Err(e) if e.message.contains("older than maxPlanAgeMs") => {}
        other => return Err(format!("a stale plan must be refused under a limit, got {other:?}")),
    }
    if strict_counter.load(Ordering::SeqCst) != 0 {
        return Err("refused before anything reached the venue".to_string());
    }
    let mut wide_options = execute_options(true, "sequential");
    Router::set_key(&mut wide_options, "maxPlanAgeMs", Value::Float(120_000.0));
    let passed = block_on(pinned.execute(&plan, &venues(StubVenue::new("stub")), &wide_options))
        .map_err(|e| e.to_string())?;
    let passed_results = pinned.list_at(&passed, "steps");
    if pinned.string_at(&passed_results[0], "status", "") != "filled" {
        return Err("a limit the plan is inside of lets it through".to_string());
    }

    // An age that cannot be determined BLOCKS under an active limit: a freshness
    // check that silently passes when the timestamp is missing is not one.
    let undated = one_leg_plan(r)?;
    let undated_report = block_on(pinned.execute(&undated, &venues(StubVenue::new("stub")), &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    if pinned.number_at(&undated_report, "planAgeMs", 0.0) != -1.0 {
        return Err("unknown is -1, never 0: 0 would read as fresh".to_string());
    }
    let mut undated_options = execute_options(true, "sequential");
    Router::set_key(&mut undated_options, "maxPlanAgeMs", Value::Float(30_000.0));
    match block_on(pinned.execute(&undated, &venues(StubVenue::new("stub")), &undated_options)) {
        Err(e) if e.message.contains("carries no calculatedAt") => Ok(()),
        other => Err(format!("an undatable plan must be refused under a limit, got {other:?}")),
    }
}

fn best_effort_demands_its_acknowledgements(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let venue = StubVenue::new("stub");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    // No acknowledgeDispersion.
    match block_on(r.execute(&plan, &venues, &execute_options(true, "best_effort"))) {
        Err(e) if e.message.contains("acknowledgeDispersion") => {}
        other => return Err(format!("expected an acknowledgeDispersion refusal, got {other:?}")),
    }
    // With the acknowledgement but no maxOrders.
    let mut options = execute_options(true, "best_effort");
    Router::set_key(&mut options, "acknowledgeDispersion", Value::Bool(true));
    match block_on(r.execute(&plan, &venues, &options)) {
        Err(e) if e.message.contains("maxOrders") => Ok(()),
        other => Err(format!("expected a maxOrders refusal, got {other:?}")),
    }
}

// ---------------------------------------------------------------------------
// idempotency (audit finding 35): execute used to build fresh state on every
// call and consult nothing, so running the same plan twice placed every order
// twice — including the ones that had already filled.
// ---------------------------------------------------------------------------

/// Sets one extra key on an execute options dictionary.
fn options_with(base: &Value, key: &str, value: Value) -> Value {
    let mut map = base.as_map().cloned().unwrap_or_default();
    map.insert(key.to_string(), value);
    Value::Map(map)
}

fn stub_venues(venue: StubVenue) -> BTreeMap<String, StubVenue> {
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    venues
}

fn live_requires_an_identity(r: &Router) -> Result<(), String> {
    // a plan with no identity of its own — the shape a hand-assembled plan has
    let route = options_with(
        &one_leg_route("buy", "BTC", "USDT", 0.2, 100.0),
        "requestId",
        Value::Str(Cow::Borrowed("")),
    );
    let plan = r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    let venue = StubVenue::new("stub");
    let counter = StdArc::clone(&venue.orders_placed);
    let venues = stub_venues(venue);
    match block_on(r.execute(&plan, &venues, &execute_options(true, "sequential"))) {
        Ok(_) => return Err("a live plan with no identity must be refused".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("expected BadRequest, got {e}")),
    }
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("refused before a single order reached the venue".to_string());
    }
    // A rehearsal needs no identity: it places nothing.
    let dry = block_on(r.execute(&plan, &venues, &execute_options(false, "sequential")))
        .map_err(|e| e.to_string())?;
    if !r.bool_at(&dry, "dryRun", false) {
        return Err("a dry run needs no identity".to_string());
    }
    // ...and a HAND-ASSEMBLED plan is a supported input: execute takes any
    // dictionary of the plan shape, and such a plan never went through a routing
    // request, so requestId is the one identity it cannot have. idempotencyKey is
    // how it supplies one.
    let keyed_options = options_with(
        &execute_options(true, "sequential"),
        "idempotencyKey",
        Value::Str("hand-built-1".to_string().into()),
    );
    let supplied = StubVenue::new("stub");
    let seen = StdArc::clone(&supplied.params_seen);
    let venues = stub_venues(supplied);
    let report = block_on(r.execute(&plan, &venues, &keyed_options)).map_err(|e| e.to_string())?;
    if r.string_at(&report, "planId", "") != "hand-built-1" {
        return Err("the supplied key is the identity".to_string());
    }
    let params = seen.lock().unwrap().clone();
    if params.is_empty() || !r.string_at(&params[0], "clientOrderId", "").is_empty() {
        return Err("no client order id is injected".to_string());
    }
    // And the guard keys off it, exactly as it does off a requestId.
    let again = stub_venues(StubVenue::new("stub"));
    match block_on(r.execute(&plan, &again, &keyed_options)) {
        Ok(_) => return Err("the same key must be refused a second time".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("expected BadRequest, got {e}")),
    }
    // An explicit key OVERRIDES a plan's requestId: passing one is a deliberate
    // statement about what this execution is, and the caller is closer to that
    // than the plan is.
    let routed = one_leg_plan(r)?;
    let override_options = options_with(
        &execute_options(true, "sequential"),
        "idempotencyKey",
        Value::Str("override-1".to_string().into()),
    );
    let overridden = StubVenue::new("stub");
    let seen = StdArc::clone(&overridden.params_seen);
    let venues = stub_venues(overridden);
    let report = block_on(r.execute(&routed, &venues, &override_options)).map_err(|e| e.to_string())?;
    if r.string_at(&report, "planId", "") != "override-1" {
        return Err("the option overrides the plan's requestId".to_string());
    }
    let params = seen.lock().unwrap().clone();
    if !r.string_at(&params[0], "clientOrderId", "").is_empty() {
        return Err("and no client order id is injected".to_string());
    }
    Ok(())
}

fn client_order_id_is_never_injected(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let plan_id = r.string_at(&plan, "requestId", "");
    // By default nothing is injected: each exchange's create_order sends whatever
    // identifier it generates on its own.
    let bare = StubVenue::new("stub");
    let seen = StdArc::clone(&bare.params_seen);
    let venues = stub_venues(bare);
    let report = block_on(r.execute(&plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    if r.string_at(&report, "planId", "") != plan_id {
        return Err("the report names the plan identity".to_string());
    }
    let params = seen.lock().unwrap().clone();
    if params.is_empty() || !r.string_at(&params[0], "clientOrderId", "").is_empty() {
        return Err("no client order id is forced onto the order".to_string());
    }
    let results = r.list_at(&report, "steps");
    if !r.string_at(&results[0], "clientOrderId", "").is_empty() {
        return Err("the report carries what the venue reported, which is nothing".to_string());
    }
    // A caller-supplied clientOrderId is forwarded as-is, alongside the caller's
    // other params.
    let mut caller_params = HashMap::new();
    caller_params.insert("clientOrderId".to_string(), Value::Str("caller-supplied".to_string().into()));
    caller_params.insert("reduceOnly".to_string(), Value::Bool(true));
    let options = options_with(
        &execute_options(true, "sequential"),
        "orderParams",
        Value::Map(caller_params),
    );
    let second = router()?;
    let venue = StubVenue::new("stub");
    let seen = StdArc::clone(&venue.params_seen);
    let venues = stub_venues(venue);
    let report = block_on(second.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let params = seen.lock().unwrap().clone();
    if r.string_at(&params[0], "clientOrderId", "") != "caller-supplied" {
        return Err("the caller's id travels untouched".to_string());
    }
    if !r.bool_at(&params[0], "reduceOnly", false) {
        return Err("the caller's other params still travel".to_string());
    }
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "clientOrderId", "") != "caller-supplied" {
        return Err("and the report says what the venue recorded".to_string());
    }
    Ok(())
}

fn reexecution_is_refused(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let options = execute_options(true, "sequential");
    let venues = stub_venues(StubVenue::new("stub"));
    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "filled" {
        return Err("the first run places the order".to_string());
    }
    let again = StubVenue::new("stub");
    let counter = StdArc::clone(&again.orders_placed);
    let venues = stub_venues(again);
    match block_on(r.execute(&plan, &venues, &options)) {
        Ok(_) => return Err("the second run must be refused".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("expected BadRequest, got {e}")),
    }
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("not one order may be re-placed".to_string());
    }
    // ...and the legitimate retry path is explicit.
    let allowed = StubVenue::new("stub");
    let placed = StdArc::clone(&allowed.orders_placed);
    let venues = stub_venues(allowed);
    let retry_options = options_with(&options, "allowReexecution", Value::Bool(true));
    let retry = block_on(r.execute(&plan, &venues, &retry_options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&retry, "steps");
    if r.string_at(&results[0], "status", "") != "filled" || placed.load(Ordering::SeqCst) != 1 {
        return Err("an explicit opt-in runs it again".to_string());
    }
    Ok(())
}

fn a_dry_run_does_not_consume_a_plan(r: &Router) -> Result<(), String> {
    let plan = one_leg_plan(r)?;
    let rehearsal = stub_venues(StubVenue::new("stub"));
    block_on(r.execute(&plan, &rehearsal, &execute_options(false, "sequential")))
        .map_err(|e| e.to_string())?;
    let real = stub_venues(StubVenue::new("stub"));
    let report = block_on(r.execute(&plan, &real, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "filled" {
        return Err("the rehearsal must not burn the plan".to_string());
    }
    // A run that FAILED still placed orders — or may have — so the retry is refused
    // just the same. The ledger records the attempt, not the outcome.
    let failed_plan = one_leg_plan(r)?;
    let mut broken = StubVenue::new("stub");
    broken.fail_with = Some("ExchangeError");
    let venues = stub_venues(broken);
    let failed = block_on(r.execute(&failed_plan, &venues, &execute_options(true, "sequential")))
        .map_err(|e| e.to_string())?;
    if !r.bool_at(&failed, "halted", false) {
        return Err("the failing run halted".to_string());
    }
    let retry = StubVenue::new("stub");
    let counter = StdArc::clone(&retry.orders_placed);
    let venues = stub_venues(retry);
    match block_on(r.execute(&failed_plan, &venues, &execute_options(true, "sequential"))) {
        Ok(_) => return Err("a failed run still consumed the plan".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("expected BadRequest, got {e}")),
    }
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("and the retry placed nothing".to_string());
    }
    Ok(())
}

fn the_ledger_is_bounded(r: &Router) -> Result<(), String> {
    let capacity = MAX_EXECUTED_PLAN_IDS;
    for i in 0..capacity {
        r.record_executed_plan(&format!("plan-{i}"));
    }
    if r.executed_plan_count() != capacity {
        return Err("the ledger fills to exactly the cap".to_string());
    }
    if !r.has_executed_plan("plan-0") {
        return Err("nothing is evicted before it is full".to_string());
    }
    // The cap holds no matter how far past it the process runs.
    for i in capacity..(capacity + 100) {
        r.record_executed_plan(&format!("plan-{i}"));
    }
    if r.executed_plan_count() != capacity {
        return Err("the ledger never grows past the cap".to_string());
    }
    // FIFO: the OLDEST 100 are the ones that went.
    for i in 0..100 {
        if r.has_executed_plan(&format!("plan-{i}")) {
            return Err(format!("the oldest entries are evicted first, plan-{i} survived"));
        }
    }
    if !r.has_executed_plan("plan-100") || !r.has_executed_plan(&format!("plan-{}", capacity + 99)) {
        return Err("nothing newer than the evicted window went with them".to_string());
    }
    if r.executed_plan_at(0) != "plan-100" {
        return Err("the queue is still in insertion order".to_string());
    }
    // Re-recording an id already held must not shuffle the eviction order, or a plan
    // re-executed in a loop could keep itself alive forever while newer ids fall out.
    r.record_executed_plan("plan-100");
    if r.executed_plan_count() != capacity || r.executed_plan_at(0) != "plan-100" {
        return Err("a duplicate record adds nothing and does not move the entry".to_string());
    }
    // AND THE TRADEOFF, STATED AS A TEST: an evicted plan is no longer refused. This is
    // the documented weakening at the cap, not an accident — if this check ever has to
    // change, the comment on MAX_EXECUTED_PLAN_IDS has to change with it.
    let plan = one_leg_plan(r)?;
    let options = execute_options(true, "sequential");
    let venues = stub_venues(StubVenue::new("stub"));
    block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let refused = StubVenue::new("stub");
    let counter = StdArc::clone(&refused.orders_placed);
    let venues = stub_venues(refused);
    match block_on(r.execute(&plan, &venues, &options)) {
        Ok(_) => return Err("while remembered, the duplicate is refused".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("expected BadRequest, got {e}")),
    }
    if counter.load(Ordering::SeqCst) != 0 {
        return Err("and it placed nothing".to_string());
    }
    for i in 0..capacity {
        r.record_executed_plan(&format!("flush-{i}"));
    }
    if r.has_executed_plan(&r.string_at(&plan, "requestId", "")) {
        return Err("the plan has aged out of the ledger".to_string());
    }
    let reexecuted = StubVenue::new("stub");
    let placed = StdArc::clone(&reexecuted.orders_placed);
    let venues = stub_venues(reexecuted);
    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if r.string_at(&results[0], "status", "") != "filled" || placed.load(Ordering::SeqCst) == 0 {
        return Err("an aged-out plan re-executes without the opt-in, and really places".to_string());
    }
    Ok(())
}
