/// Every route the invariant checks build gets its own requestId: execute
/// derives the re-execution guard key from it, and refuses a live plan that
/// carries neither a requestId nor an idempotencyKey. A counter, not a random
/// value — the ids stay reproducible.
static TEST_REQUEST_ID_COUNTER: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn next_test_request_id() -> Value {
    let next = TEST_REQUEST_ID_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
    Value::Str(format!("test-req-{next}").into())
}

fn one_leg_route(side: &str, base_code: &str, quote: &str, amount: f64, price: f64) -> Value {
    let mut leg = HashMap::new();
    leg.insert("exchangeId".to_string(), Value::Str("stub".into()));
    leg.insert("amount".to_string(), Value::Float(amount));
    leg.insert("averagePrice".to_string(), Value::Float(price));
    leg.insert("effectivePrice".to_string(), Value::Float(price));
    let mut hop = HashMap::new();
    hop.insert("pair".to_string(), Value::Str(format!("{base_code}/{quote}").into()));
    hop.insert("side".to_string(), Value::Str(side.to_string().into()));
    hop.insert("base".to_string(), Value::Str(base_code.to_string().into()));
    hop.insert("quote".to_string(), Value::Str(quote.to_string().into()));
    hop.insert("legs".to_string(), Value::List(vec![Value::Map(leg)]));
    let mut route = HashMap::new();
    route.insert("requestId".to_string(), next_test_request_id());
    route.insert("from".to_string(), Value::Str(quote.to_string().into()));
    route.insert("to".to_string(), Value::Str(base_code.to_string().into()));
    route.insert("strategy".to_string(), Value::Str("best_single".into()));
    route.insert("exactSide".to_string(), Value::Str("in".into()));
    route.insert("fullyFillable".to_string(), Value::Bool(true));
    route.insert("fillRatio".to_string(), Value::Float(1.0));
    route.insert("hops".to_string(), Value::List(vec![Value::Map(hop)]));
    Value::Map(route)
}

/// USDT -> BTC -> ETH across two hops on the same stub venue, so a report's
/// filledIn/filledOut can be checked against the assets they are supposed to be
/// denominated in.
fn two_hop_route() -> Value {
    let hop = |base_code: &str, quote: &str, side: &str, amount: f64, price: f64| {
        let mut leg = HashMap::new();
        leg.insert("exchangeId".to_string(), Value::Str("stub".into()));
        leg.insert("amount".to_string(), Value::Float(amount));
        leg.insert("averagePrice".to_string(), Value::Float(price));
        leg.insert("effectivePrice".to_string(), Value::Float(price));
        let mut hop = HashMap::new();
        hop.insert("pair".to_string(), Value::Str(format!("{base_code}/{quote}").into()));
        hop.insert("side".to_string(), Value::Str(side.to_string().into()));
        hop.insert("base".to_string(), Value::Str(base_code.to_string().into()));
        hop.insert("quote".to_string(), Value::Str(quote.to_string().into()));
        hop.insert("legs".to_string(), Value::List(vec![Value::Map(leg)]));
        Value::Map(hop)
    };
    let mut route = HashMap::new();
    route.insert("requestId".to_string(), next_test_request_id());
    route.insert("from".to_string(), Value::Str("USDT".into()));
    route.insert("to".to_string(), Value::Str("ETH".into()));
    route.insert("strategy".to_string(), Value::Str("best_single".into()));
    route.insert("exactSide".to_string(), Value::Str("in".into()));
    route.insert("fullyFillable".to_string(), Value::Bool(true));
    route.insert("fillRatio".to_string(), Value::Float(1.0));
    // hop 0 spends 20 USDT for 0.2 BTC; hop 1 sells that 0.2 BTC for 2 ETH
    route.insert("hops".to_string(), Value::List(vec![
        hop("BTC", "USDT", "buy", 0.2, 100.0),
        hop("BTC", "ETH", "sell", 0.2, 10.0),
    ]));
    Value::Map(route)
}

fn a_report_is_summarised_in_the_assets_it_names(r: &Router) -> Result<(), String> {
    // filledIn is denominated in the route's FROM asset and filledOut in its TO
    // asset, which holds only if each is summed over ONE hop. This port summed
    // inAmount and outAmount across every step, adding USDT to BTC to ETH and
    // reporting the total as one number — meaningless on a multi-hop route, and
    // meaningless in a way that reads like a figure.
    let route = two_hop_route();
    let plan = r.build_execution_plan(&route, &Value::Map(HashMap::new())).map_err(|e| e.to_string())?;
    let venue = StubVenue::new("stub");
    let mut venues: BTreeMap<String, StubVenue> = BTreeMap::new();
    venues.insert("stub".to_string(), venue);
    let mut options = execute_options(true, "sequential");
    // Both markets, so neither hop is refused for want of one.
    let mut btc_usdt = HashMap::new();
    btc_usdt.insert("symbol".to_string(), Value::Str("BTC/USDT".into()));
    btc_usdt.insert("base".to_string(), Value::Str("BTC".into()));
    btc_usdt.insert("quote".to_string(), Value::Str("USDT".into()));
    let mut btc_eth = HashMap::new();
    btc_eth.insert("symbol".to_string(), Value::Str("BTC/ETH".into()));
    btc_eth.insert("base".to_string(), Value::Str("BTC".into()));
    btc_eth.insert("quote".to_string(), Value::Str("ETH".into()));
    let mut by_symbol = HashMap::new();
    by_symbol.insert("BTC/USDT".to_string(), Value::Map(btc_usdt));
    by_symbol.insert("BTC/ETH".to_string(), Value::Map(btc_eth));
    let mut markets = HashMap::new();
    markets.insert("stub".to_string(), Value::Map(by_symbol));
    Router::set_key(&mut options, "markets", Value::Map(markets));
    let mut usd_rates = HashMap::new();
    usd_rates.insert("USDT".to_string(), Value::Float(1.0));
    usd_rates.insert("ETH".to_string(), Value::Float(10.0));
    Router::set_key(&mut options, "usdRates", Value::Map(usd_rates));

    let report = block_on(r.execute(&plan, &venues, &options)).map_err(|e| e.to_string())?;
    let results = r.list_at(&report, "steps");
    if results.len() != 2 {
        return Err(format!("the two-hop route must place two orders, got {results:?}"));
    }
    // hop 0 spends USDT and acquires BTC; hop 1 spends that BTC and produces ETH.
    // filledIn must therefore be hop 0's inAmount alone (USDT) and filledOut hop
    // 1's outAmount alone (ETH). The bug summed both columns over both steps, so
    // filledIn was USDT + BTC and filledOut was BTC + ETH — two currencies added
    // together and reported as one figure.
    let first_in = r.number_at(&results[0], "inAmount", 0.0);
    let second_in = r.number_at(&results[1], "inAmount", 0.0);
    let first_out = r.number_at(&results[0], "outAmount", 0.0);
    let second_out = r.number_at(&results[1], "outAmount", 0.0);
    let filled_in = r.number_at(&report, "filledIn", -1.0);
    let filled_out = r.number_at(&report, "filledOut", -1.0);
    if (filled_in - first_in).abs() > 1e-9 {
        return Err(format!("filledIn is the FIRST hop's spend alone ({first_in} USDT), got {filled_in}"));
    }
    if (filled_out - second_out).abs() > 1e-9 {
        return Err(format!("filledOut is the LAST hop's proceeds alone ({second_out} ETH), got {filled_out}"));
    }
    // Belt and braces: the two hops must actually differ, or the check above
    // would pass on a route where summing happens to give the same answer.
    if second_in <= 0.0 || first_out <= 0.0 {
        return Err("the fixture route must have a real middle asset for this to mean anything".to_string());
    }
    if r.number_at(&report, "ordersPlaced", 0.0) != 2.0 {
        return Err(format!("both placements are counted, got {}", r.number_at(&report, "ordersPlaced", 0.0)));
    }
    // And the companion flags this port dropped entirely: a caller must be able
    // to tell the venue's own figure from this class's fallback.
    for result in &results {
        for flag in ["filledKnown", "averageKnown", "costKnown"] {
            if !r.bool_at(result, flag, false) {
                return Err(format!("{flag} must be reported, and true when the stub answered fully: {result:?}"));
            }
        }
    }
    Ok(())
}

/// A market that actually declares limits, unlike `permissive_stub_markets`.
/// A hand-built plan has to clear these the same way a routed one does.
fn bounded_stub_markets() -> Value {
    let mut limits = HashMap::new();
    limits.insert("amount".to_string(), config_with(&[("min", Value::Float(0.0001)), ("max", Value::Float(0.0))]));
    limits.insert("price".to_string(), config_with(&[("min", Value::Float(1.0)), ("max", Value::Float(1000000.0))]));
    limits.insert("cost".to_string(), config_with(&[("min", Value::Float(10.0)), ("max", Value::Float(0.0))]));
    let mut market = HashMap::new();
    market.insert("symbol".to_string(), Value::Str("BTC/USDT".into()));
    market.insert("base".to_string(), Value::Str("BTC".into()));
    market.insert("quote".to_string(), Value::Str("USDT".into()));
    market.insert("precision".to_string(), config_with(&[("amount", Value::Float(0.0)), ("price", Value::Float(0.0))]));
    market.insert("limits".to_string(), Value::Map(limits));
    let mut venue = HashMap::new();
    venue.insert("BTC/USDT".to_string(), Value::Map(market));
    let mut markets = HashMap::new();
    markets.insert("stub".to_string(), Value::Map(venue));
    Value::Map(markets)
}

fn a_hand_built_plan_with_only_the_required_fields_is_executable(r: &Router) -> Result<(), String> {
    // The manual documents limitPrice and notionalQuote as OPTIONAL, and its own
    // worked example omits both. Read as 0 they broke the "execute your own
    // plans" path three ways at once: a blocking cost_below_minimum (0 < any
    // minimum cost), a blocking price_out_of_range (0 < minPrice), and — before
    // any strategy branch, so on every strategy — a rounded_to_zero when
    // place_step snapped a price of 0. The documented example could not place a
    // single order.
    let step = config_with(&[
        ("exchangeId", Value::Str("stub".into())),
        ("symbol", Value::Str("BTC/USDT".into())),
        ("side", Value::Str("buy".into())),
        ("amount", Value::Float(1.0)),
        ("base", Value::Str("BTC".into())),
        ("quote", Value::Str("USDT".into())),
        ("hopIndex", Value::Float(0.0)),
        ("expectedPrice", Value::Float(100.0)),
    ]);
    let plan = config_with(&[
        ("requestId", Value::Str("hand-built-0001".into())),
        ("calculatedAt", Value::Float(1700000000000.0)),
        ("steps", Value::List(vec![step])),
    ]);
    let violations = r.check_execution_plan_safety(&plan, &bounded_stub_markets(), &uncapped_options(&[("USDT", 1.0)]));
    let blocking: Vec<String> = violations
        .iter()
        .filter(|v| r.bool_at(v, "blocking", false))
        .map(|v| text(v, "code"))
        .collect();
    if !blocking.is_empty() {
        return Err(format!("the manual's own minimal plan must not be refused: {}", blocking.join(", ")));
    }
    Ok(())
}

fn derived_limit_price_and_notional_follow_amount_and_expected_price(r: &Router) -> Result<(), String> {
    let step = config_with(&[("amount", Value::Float(2.0)), ("expectedPrice", Value::Float(100.0))]);
    if !numbers_match(r.step_limit_price(&step), 100.0) {
        return Err("no limitPrice falls back to expectedPrice".to_string());
    }
    if !numbers_match(r.step_notional_quote(&step), 200.0) {
        return Err("no notionalQuote is amount * expectedPrice".to_string());
    }
    // An explicit value always wins, including one tighter than the expected price.
    let explicit = config_with(&[
        ("amount", Value::Float(2.0)),
        ("expectedPrice", Value::Float(100.0)),
        ("limitPrice", Value::Float(99.0)),
        ("notionalQuote", Value::Float(1.0)),
    ]);
    if !numbers_match(r.step_limit_price(&explicit), 99.0) {
        return Err("an explicit limitPrice wins".to_string());
    }
    if !numbers_match(r.step_notional_quote(&explicit), 1.0) {
        return Err("an explicit notionalQuote wins".to_string());
    }
    Ok(())
}

fn limit_price_side(r: &Router) -> Result<(), String> {
    // The limit sits on the side that costs you, and only there.
    let options = config_with(&[("slippageBps", Value::Float(100.0))]);
    let buy = r
        .build_execution_plan(&one_leg_route("buy", "BTC", "USDT", 1.0, 100.0), &options)
        .map_err(|e| e.to_string())?;
    let buy_steps = r.list_at(&buy, "steps");
    let buy_limit = r.number_at(&buy_steps[0], "limitPrice", 0.0);
    if !numbers_match(buy_limit, 101.0) {
        return Err(format!("a buy limit sits ABOVE the expected price, got {buy_limit}"));
    }
    let sell = r
        .build_execution_plan(&one_leg_route("sell", "BTC", "USDT", 1.0, 100.0), &options)
        .map_err(|e| e.to_string())?;
    let sell_steps = r.list_at(&sell, "steps");
    let sell_limit = r.number_at(&sell_steps[0], "limitPrice", 0.0);
    if !numbers_match(sell_limit, 99.0) {
        return Err(format!("a sell limit sits BELOW the expected price, got {sell_limit}"));
    }
    Ok(())
}

fn unwind_buy_is_fundable(r: &Router, f: &Value) -> Result<(), String> {
    // The residual IS the budget. Sizing the buy at the expected price and then
    // pricing it slippage above that orders more quote than the venue is
    // holding: 44.5 USDT at 0.089 is 500 DOGE, but 500 DOGE at the 0.0892225
    // limit costs 44.61125 — the venue rejects it for insufficient funds, or
    // partially fills and leaves the rest of the stranded money stranded on a
    // halted route.
    let report = named(f, "reports", "haltedCrossVenue")?;
    let unwind = r.build_unwind_plan(&report);
    let steps = r.list_at(&unwind, "steps");
    if steps.len() != 2 {
        return Err(format!("the cross-venue report strands two positions, got {}", steps.len()));
    }
    let buy = &steps[1];
    if text(buy, "side") != "buy" {
        return Err("the mexc leg is the buy".to_string());
    }
    let residual = 44.5f64;
    let spend = r.number_at(buy, "amount", 0.0) * r.number_at(buy, "limitPrice", 0.0);
    if spend > residual + 1e-9 {
        return Err(format!("the buy spends {spend} of a {residual} residual"));
    }
    // And it does not leave the residual pointlessly unspent either.
    if spend < residual - 1e-9 {
        return Err(format!("the buy spends {spend}, short of the {residual} residual"));
    }
    // The notional the safety cap sees must be that same real spend.
    if !numbers_match(r.number_at(buy, "notionalQuote", 0.0), spend) {
        return Err("notionalQuote is priced at the limit the order is placed at".to_string());
    }
    // The sell side is sized on the residual itself — there is no budget to run out of.
    let sell = &steps[0];
    if text(sell, "side") != "sell" {
        return Err("the binance leg is the sell".to_string());
    }
    if !numbers_match(r.number_at(sell, "amount", 0.0), 0.2) {
        return Err("the whole 0.2 SOL residual is sold".to_string());
    }
    if !numbers_match(
        r.number_at(sell, "notionalQuote", 0.0),
        0.2 * r.number_at(sell, "limitPrice", 0.0),
    ) {
        return Err("the sell notional is priced at its limit too".to_string());
    }
    Ok(())
}

fn empty_plan_is_not_safe(r: &Router) -> Result<(), String> {
    // "Nothing to check" and "checked, all good" are different answers and used
    // to look identical.
    let mut plan = HashMap::new();
    plan.insert("steps".to_string(), Value::List(vec![]));
    let violations = r.check_execution_plan_safety(
        &Value::Map(plan),
        &Value::Map(HashMap::new()),
        &Value::Map(HashMap::new()),
    );
    if violations.len() != 1 {
        return Err(format!("an empty plan yields one finding, got {}", violations.len()));
    }
    if text(&violations[0], "code") != "empty_plan" {
        return Err("an empty plan is flagged empty_plan".to_string());
    }
    Ok(())
}

/// The market set the cap tests check against: it constrains nothing, so the
/// only findings a plan can produce against it are the notional ones.
fn permissive_stub_markets() -> Value {
    let mut market = HashMap::new();
    market.insert("symbol".to_string(), Value::Str("BTC/USDT".into()));
    market.insert("base".to_string(), Value::Str("BTC".into()));
    market.insert("quote".to_string(), Value::Str("USDT".into()));
    let mut venue = HashMap::new();
    venue.insert("BTC/USDT".to_string(), Value::Map(market));
    let mut markets = HashMap::new();
    markets.insert("stub".to_string(), Value::Map(venue));
    Value::Map(markets)
}

/// `{ 'usdRates': { <code>: <rate>, ... } }`, plus whatever else the check
/// options carry.
fn rates(entries: &[(&str, f64)]) -> Value {
    let mut usd_rates = HashMap::new();
    for (code, rate) in entries {
        usd_rates.insert((*code).to_string(), Value::Float(*rate));
    }
    Value::Map(usd_rates)
}

fn capped_options(cap: f64, usd_rates: &[(&str, f64)]) -> Value {
    config_with(&[
        ("usdRates", rates(usd_rates)),
        ("maxNotionalUsd", Value::Float(cap)),
    ])
}

fn uncapped_options(usd_rates: &[(&str, f64)]) -> Value {
    config_with(&[("usdRates", rates(usd_rates))])
}

/// The codes of a plan's findings, in order, so an expectation reads as one
/// line rather than as five index lookups.
fn codes(violations: &[Value]) -> Vec<String> {
    violations.iter().map(|v| text(v, "code")).collect()
}

fn planned(r: &Router, amount: f64, price: f64, slippage_bps: f64) -> Result<Value, String> {
    let options = config_with(&[("slippageBps", Value::Float(slippage_bps))]);
    r.build_execution_plan(&one_leg_route("buy", "BTC", "USDT", amount, price), &options)
        .map_err(|e| e.to_string())
}

fn a_cap_that_is_set_binds_exactly(r: &Router) -> Result<(), String> {
    // A cap the caller ASKED FOR is honoured at whatever size they chose, and
    // the slippage is inside the measurement rather than outside it.
    let markets = permissive_stub_markets();
    let capped = capped_options(25.0, &[("USDT", 1.0)]);
    let under = planned(r, 0.24, 100.0, 0.0)?;
    if !codes(&r.check_execution_plan_safety(&under, &markets, &capped)).is_empty() {
        return Err("24 USD passes a 25 USD cap".to_string());
    }
    let at_the_cap = planned(r, 0.25, 100.0, 0.0)?;
    if !codes(&r.check_execution_plan_safety(&at_the_cap, &markets, &capped)).is_empty() {
        return Err("exactly at the cap passes".to_string());
    }
    let over = planned(r, 0.2501, 100.0, 0.0)?;
    if codes(&r.check_execution_plan_safety(&over, &markets, &capped)) != ["notional_exceeds_cap"] {
        return Err("25.01 USD trips a 25 USD cap".to_string());
    }
    let slipped = planned(r, 0.249, 100.0, 100.0)?;
    if codes(&r.check_execution_plan_safety(&slipped, &markets, &capped)) != ["notional_exceeds_cap"]
    {
        return Err("24.90 USD at 1% slippage is 25.15 USD of risk".to_string());
    }
    // A LARGE cap is honoured just as exactly. This is the case the old hard
    // ceiling made unreachable: 2,000 USD of BTC under a 5,000 USD guardrail is
    // a normal trade.
    let large = planned(r, 20.0, 100.0, 0.0)?;
    let generous = capped_options(5000.0, &[("USDT", 1.0)]);
    if !codes(&r.check_execution_plan_safety(&large, &markets, &generous)).is_empty() {
        return Err("2,000 USD under a 5,000 USD cap".to_string());
    }
    let tighter = capped_options(1000.0, &[("USDT", 1.0)]);
    if codes(&r.check_execution_plan_safety(&large, &markets, &tighter)) != ["notional_exceeds_cap"]
    {
        return Err("and the same 2,000 USD trips a 1,000 USD cap".to_string());
    }
    Ok(())
}

fn with_no_cap_no_notional_check_runs(r: &Router) -> Result<(), String> {
    // The default. This class does not decide how much of your money you may
    // trade — the guardrail is opt-in, so a plan of any size passes untouched,
    // and a caller who never asked for a cap is not made to supply usdRates for
    // it.
    let markets = permissive_stub_markets();
    let large = planned(r, 1000.0, 100.0, 0.0)?;
    let found = codes(&r.check_execution_plan_safety(&large, &markets, &uncapped_options(&[("USDT", 1.0)])));
    if !found.is_empty() {
        return Err(format!("100,000 USD passes when no cap is set, got {found:?}"));
    }
    let bare = codes(&r.check_execution_plan_safety(&large, &markets, &Value::Map(HashMap::new())));
    if !bare.is_empty() {
        return Err(format!("and needs no usdRates at all, got {bare:?}"));
    }
    Ok(())
}

fn usdt_is_not_a_dollar(r: &Router) -> Result<(), String> {
    // A stablecoin peg is an empirical fact, not a definition. With a cap in
    // force and no rate supplied, a USDT-quoted step cannot be valued and must
    // BLOCK — 0.1 USDT of notional is trivially under the cap, and it is still
    // refused, because the point is that the cap the caller ASKED FOR could not
    // be evaluated.
    let markets = permissive_stub_markets();
    let plan = planned(r, 0.001, 100.0, 25.0)?;
    let violations =
        r.check_execution_plan_safety(&plan, &markets, &capped_options(25.0, &[("USD", 1.0)]));
    let blocked = violations
        .iter()
        .any(|v| text(v, "code") == "notional_unvaluable" && r.bool_at(v, "blocking", false));
    if !blocked {
        return Err("an unvaluable step BLOCKS rather than being skipped".to_string());
    }
    // Unrelated rates do not help.
    let unrelated =
        r.check_execution_plan_safety(&plan, &markets, &capped_options(25.0, &[("ETH", 3000.0)]));
    if codes(&unrelated) != ["notional_unvaluable"] {
        return Err("a rate for another currency does not value this step".to_string());
    }
    // Either side of the market resolves it, and a depegged rate is respected.
    for resolving in [("USDT", 0.4), ("BTC", 100.0)] {
        let resolved =
            r.check_execution_plan_safety(&plan, &markets, &capped_options(25.0, &[resolving]));
        if !codes(&resolved).is_empty() {
            return Err(format!("a rate for {} values the step", resolving.0));
        }
    }
    // And with NO cap set there is nothing to enforce, so the same unvaluable
    // step passes.
    let uncapped = r.check_execution_plan_safety(&plan, &markets, &uncapped_options(&[]));
    if !codes(&uncapped).is_empty() {
        return Err("an unvaluable step passes when no cap is set".to_string());
    }
    Ok(())
}

fn a_per_call_cap_overrides_the_client_one() -> Result<(), String> {
    // The cap is a guardrail the CALLER sets, so the per-call value wins — there
    // is no ceiling re-imposed behind their back. Both directions are asserted
    // because the old implementation clamped one way only, and a guardrail that
    // silently refuses to loosen is as surprising as one that silently refuses
    // to tighten.
    let client = capped_client(100.0)?;
    let markets = permissive_stub_markets();
    // 0.005 BTC at 100000 USDT is 500 USD.
    let plan = planned(&client, 0.005, 100000.0, 0.0)?;
    let against_the_client_cap =
        client.check_execution_plan_safety(&plan, &markets, &uncapped_options(&[("USDT", 1.0)]));
    if codes(&against_the_client_cap) != ["notional_exceeds_cap"] {
        return Err("500 USD trips the client cap of 100".to_string());
    }
    if !numbers_match(client.number_at(&against_the_client_cap[0], "limit", 0.0), 100.0) {
        return Err("the client cap is the limit reported".to_string());
    }
    // Raised for this call.
    let raised =
        client.check_execution_plan_safety(&plan, &markets, &capped_options(1000.0, &[("USDT", 1.0)]));
    if !codes(&raised).is_empty() {
        return Err("a per-call cap of 1000 lets it through".to_string());
    }
    // Lowered for this call.
    let tightened =
        client.check_execution_plan_safety(&plan, &markets, &capped_options(10.0, &[("USDT", 1.0)]));
    if !numbers_match(client.number_at(&tightened[0], "limit", 0.0), 10.0) {
        return Err("a per-call cap of 10 is the limit reported".to_string());
    }
    Ok(())
}

fn refuses_incoherent_routes(r: &Router) -> Result<(), String> {
    // build_execution_plan used to copy from, to, pair and side straight out of
    // the server's JSON, so a compromised — or simply buggy — router response
    // could steer real orders into any real market and every check would pass
    // it. The client now checks the answer against its OWN record of the
    // question.
    let mut route = one_leg_route("buy", "BTC", "USDT", 0.1, 100.0);
    Router::set_key(&mut route, "clientRequestedFrom", Value::Str("USDT".into()));
    Router::set_key(&mut route, "clientRequestedTo", Value::Str("ETH".into()));
    match r.build_execution_plan(&route, &Value::Null) {
        Ok(_) => return Err("a route that produces the wrong asset is refused".to_string()),
        Err(e) => {
            if !e.message.contains("produces BTC, not the requested ETH") {
                return Err(format!("wrong refusal for a produces mismatch: {e}"));
            }
        }
    }
    let mut route = one_leg_route("buy", "BTC", "USDT", 0.1, 100.0);
    Router::set_key(&mut route, "clientRequestedFrom", Value::Str("EUR".into()));
    Router::set_key(&mut route, "clientRequestedTo", Value::Str("BTC".into()));
    match r.build_execution_plan(&route, &Value::Null) {
        Ok(_) => return Err("a route that spends an unoffered asset is refused".to_string()),
        Err(e) => {
            if !e.message.contains("spends USDT, not the requested EUR") {
                return Err(format!("wrong refusal for a spends mismatch: {e}"));
            }
        }
    }
    // A well-formed route still plans.
    let mut route = one_leg_route("buy", "BTC", "USDT", 0.1, 100.0);
    Router::set_key(&mut route, "clientRequestedFrom", Value::Str("USDT".into()));
    Router::set_key(&mut route, "clientRequestedTo", Value::Str("BTC".into()));
    let plan = r.build_execution_plan(&route, &Value::Null).map_err(|e| e.to_string())?;
    if r.list_at(&plan, "steps").len() != 1 {
        return Err("a coherent route still plans".to_string());
    }
    Ok(())
}

fn format_number_never_uses_exponents(r: &Router) -> Result<(), String> {
    for probe in [0.0000001f64, 1234.5, 0.1, 1e17] {
        let rendered = r.format_number(probe).map_err(|e| e.to_string())?;
        if rendered.contains('e') || rendered.contains('E') {
            return Err(format!("format_number emitted an exponent for {probe}: {rendered}"));
        }
    }
    if r.format_number(0.0).map_err(|e| e.to_string())? != "0" {
        return Err("zero renders as 0".to_string());
    }
    // A magnitude no real amount reaches, where the six languages stop agreeing.
    if r.format_number(1e18).is_ok() {
        return Err("a number too large to render identically is refused".to_string());
    }
    Ok(())
}


fn route_url_is_deterministic(r: &Router) -> Result<(), String> {
    // The URL has to be byte-identical in six languages: the query keys go out
    // in a fixed order, numbers go through format_number rather than the
    // language's own float printer, and the escaping is encodeURIComponent's
    // rather than form-urlencoded's. This is the same assertion the TypeScript
    // suite makes, against the same expected string.
    let mut config = HashMap::new();
    config.insert("apiKey".to_string(), Value::Str("k".to_string().into()));
    config.insert("baseUrl".to_string(), Value::Str("https://example.test/api/".to_string().into()));
    let client = Router::new(&Value::Map(config)).map_err(|e| e.to_string())?;
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(0.001));
    params.insert("strategy".to_string(), Value::Str("split_capped".to_string().into()));
    params.insert("maxVenues".to_string(), Value::Int(3));
    params.insert(
        "exchanges".to_string(),
        Value::List(vec![Value::Str("binance".into()), Value::Str("kraken".into())]),
    );
    params.insert("certified".to_string(), Value::Bool(true));
    let url = client
        .build_route_url("usdt", "btc", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    let expected = "https://example.test/api/route?from=USDT&to=BTC&amountIn=0.001&strategy=split_capped&maxVenues=3&exchanges=binance%2Ckraken&certified=true";
    if url != expected {
        return Err(format!("expected\n  {expected}\ngot\n  {url}"));
    }
    // Exactly one of amountIn / amountOut — neither and both are both refused,
    // client-side, because a typo must not become a confidently wrong route.
    let empty = Value::Map(HashMap::new());
    if r.build_route_url("USDT", "BTC", &empty).is_ok() {
        return Err("neither amountIn nor amountOut is refused".to_string());
    }
    let mut both = HashMap::new();
    both.insert("amountIn".to_string(), Value::Float(1.0));
    both.insert("amountOut".to_string(), Value::Float(1.0));
    if r.build_route_url("USDT", "BTC", &Value::Map(both)).is_ok() {
        return Err("both amountIn and amountOut is refused".to_string());
    }
    let mut one = HashMap::new();
    one.insert("amountIn".to_string(), Value::Float(1.0));
    if r.build_route_url("", "BTC", &Value::Map(one)).is_ok() {
        return Err("an empty fromAsset is refused".to_string());
    }
    Ok(())
}

fn encode_uri_component_matches_javascript(r: &Router) -> Result<(), String> {
    // encodeURIComponent leaves !'()* alone and escapes a space as %20;
    // form-urlencoded escapes the former and renders a space as +. A balances
    // string or bridge list containing any of them would otherwise produce a
    // different URL here than in the other five ports.
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(1.0));
    params.insert("bridges".to_string(), Value::Str("a!b'c(d)e*f g".to_string().into()));
    let url = r
        .build_route_url("USDT", "BTC", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    if !url.contains("bridges=a!b'c(d)e*f%20g") {
        return Err(format!("encodeURIComponent semantics, got {url}"));
    }
    // And a colon IS escaped. NOTE: fetch_route never sends `balances` through
    // this builder any more — holdings are POSTed, see route_body_carries_the
    // _holdings_and_the_url_never_does below — but the encoder is shared, and a
    // value carrying a colon can still reach the query string by another key.
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(1.0));
    params.insert("balanceMode".to_string(), Value::Str("cap:strict".to_string().into()));
    let url = r
        .build_route_url("USDT", "BTC", &Value::Map(params))
        .map_err(|e| e.to_string())?;
    if !url.contains("balanceMode=cap%3Astrict") {
        return Err(format!("a colon is escaped, got {url}"));
    }
    Ok(())
}
