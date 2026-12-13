// ---------------------------------------------------------------------------
// PURE: build_execution_plan
// ---------------------------------------------------------------------------

impl<V: RouterVenue> OrderRouter<V> {
    /// Refuses a route whose hops do not connect, or that does not run from the
    /// asset the caller offered to the asset the caller wanted.
    ///
    /// `build_execution_plan` used to copy `from`, `to`, `pair` and `side`
    /// straight out of the server's JSON, and the safety checks only tested
    /// internal consistency against whatever market that named — so a
    /// compromised, or simply buggy, router response could steer real orders
    /// into any real market and every check would pass it, under the 25 USD cap.
    pub fn assert_route_chain_is_coherent(&self, route: &Value, hops: &[Value]) -> RouterResult<()> {
        if hops.is_empty() {
            return Ok(());
        }
        let mut carried = String::new();
        for (index, hop) in hops.iter().enumerate() {
            let side = self.string_at(hop, "side", "").to_lowercase();
            let base_code = self.string_at(hop, "base", "").to_uppercase();
            let quote = self.string_at(hop, "quote", "").to_uppercase();
            if base_code.is_empty() || quote.is_empty() || (side != "buy" && side != "sell") {
                return Err(exchange_error(&format!(
                    "OrderRouter: hop {index} does not name a market and a side"
                )));
            }
            // A buy spends the quote to acquire the base; a sell is the reverse.
            let spends = if side == "buy" { quote.clone() } else { base_code.clone() };
            let produces = if side == "buy" { base_code } else { quote };
            if index > 0 && spends != carried {
                // Hop N+1 must spend exactly what hop N produced, or the plan
                // strands the proceeds of one order and funds the next from a
                // wallet nobody checked.
                return Err(exchange_error(&format!(
                    "OrderRouter: hop {index} spends {spends} but the previous hop produced {carried}"
                )));
            }
            if index == 0 {
                let requested_from = self.string_at(route, "clientRequestedFrom", "");
                if !requested_from.is_empty() && spends != requested_from {
                    return Err(exchange_error(&format!(
                        "OrderRouter: the route spends {spends}, not the requested {requested_from}"
                    )));
                }
            }
            carried = produces;
        }
        let requested_to = self.string_at(route, "clientRequestedTo", "");
        if !requested_to.is_empty() && carried != requested_to {
            return Err(exchange_error(&format!(
                "OrderRouter: the route produces {carried}, not the requested {requested_to}"
            )));
        }
        Ok(())
    }

    /// Turns a RouteResult into an ordered list of concrete orders. PURE — no
    /// I/O, and the same input produces the same output in all six languages.
    ///
    /// `options` keys: `slippageBps` (default 25) and `reconcileToleranceRatio`
    /// (default 0.02).
    pub fn build_execution_plan(&self, route: &Value, options: &Value) -> RouterResult<Value> {
        let slippage_bps = self.number_at(options, "slippageBps", DEFAULT_SLIPPAGE_BPS);
        let tolerance = self.number_at(options, "reconcileToleranceRatio", DEFAULT_RECONCILE_TOLERANCE);
        let hops = self.list_at(route, "hops");
        self.assert_route_chain_is_coherent(route, &hops)?;
        let mut steps: Vec<Value> = Vec::new();
        let mut step_index = 0i64;
        for (hop_index, hop) in hops.iter().enumerate() {
            let symbol = self.string_at(hop, "pair", "");
            let side = self.string_at(hop, "side", "");
            let base_code = self.string_at(hop, "base", "");
            let quote = self.string_at(hop, "quote", "");
            let legs = self.list_at(hop, "legs");
            for (leg_index, leg) in legs.iter().enumerate() {
                // Leg amounts are always in BASE units, on both sides of the
                // market — see the router's RoutingQuote.filledAmount contract.
                let amount = self.number_at(leg, "amount", 0.0);
                let expected_price = self.number_at(leg, "averagePrice", 0.0);
                let effective_price = self.number_at(leg, "effectivePrice", expected_price);
                // The limit sits on the side that costs you: above for a buy,
                // below for a sell.
                let limit_price = if side == "buy" {
                    expected_price * (1.0 + slippage_bps / 10000.0)
                } else {
                    expected_price * (1.0 - slippage_bps / 10000.0)
                };
                let mut step = HashMap::new();
                step.insert("stepIndex".into(), Value::Float(step_index as f64));
                step.insert("hopIndex".into(), Value::Float(hop_index as f64));
                step.insert("legIndex".into(), Value::Float(leg_index as f64));
                step.insert("exchangeId".into(), Value::Str(self.string_at(leg, "exchangeId", "").into()));
                step.insert("symbol".into(), Value::Str(symbol.clone().into()));
                step.insert("side".into(), Value::Str(side.clone().into()));
                step.insert("base".into(), Value::Str(base_code.clone().into()));
                step.insert("quote".into(), Value::Str(quote.clone().into()));
                step.insert("amount".into(), Value::Float(amount));
                step.insert("expectedPrice".into(), Value::Float(expected_price));
                step.insert("effectivePrice".into(), Value::Float(effective_price));
                step.insert("limitPrice".into(), Value::Float(limit_price));
                step.insert("notionalQuote".into(), Value::Float(amount * expected_price));
                // The taker fee the ROUTER predicted for this leg, always denominated in
                // the quote currency (the service's own RouteLeg.feeCost contract). Carried
                // so step_expected_out can measure the expectation the same way execute
                // measures the realised amount — see the note there. 0 on a hand-built plan,
                // which is exactly the old behaviour.
                step.insert(
                    "expectedFeeCost".into(),
                    Value::Float(self.number_at(leg, "feeCost", 0.0)),
                );
                // This leg was cut short by the WALLET, not by the book: more was on offer,
                // the balances just could not pay for it. Size-capped and depth-capped look
                // identical in the numbers and need different follow-up.
                step.insert(
                    "balanceLimited".into(),
                    Value::Bool(self.bool_at(leg, "balanceLimited", false)),
                );
                steps.push(Value::Map(step));
                step_index += 1;
            }
        }
        let mut plan = HashMap::new();
        plan.insert("requestId".into(), Value::Str(self.string_at(route, "requestId", "").into()));
        plan.insert("calculatedAt".into(), Value::Float(self.number_at(route, "calculatedAt", 0.0)));
        plan.insert("from".into(), Value::Str(self.string_at(route, "from", "").into()));
        plan.insert("to".into(), Value::Str(self.string_at(route, "to", "").into()));
        plan.insert("routingStrategy".into(), Value::Str(self.string_at(route, "strategy", "").into()));
        plan.insert("exactSide".into(), Value::Str(self.string_at(route, "exactSide", "").into()));
        plan.insert("amountIn".into(), Value::Float(self.number_at(route, "amountIn", 0.0)));
        plan.insert("amountOut".into(), Value::Float(self.number_at(route, "amountOut", 0.0)));
        plan.insert("fullyFillable".into(), Value::Bool(self.bool_at(route, "fullyFillable", false)));
        plan.insert("fillRatio".into(), Value::Float(self.number_at(route, "fillRatio", 0.0)));
        plan.insert("unroutableReason".into(), Value::Str(self.string_at(route, "unroutableReason", "").into()));
        // WHICH hop could not be solved. -1 when the route is routable or the server did not
        // say; 0 is a real answer and must not read as "unknown".
        plan.insert(
            "unroutableHopIndex".into(),
            Value::Float(self.number_at(route, "unroutableHopIndex", -1.0)),
        );
        // What the CALLER asked for, stamped by fetch_route — not the server's echo.
        plan.insert(
            "requireFullFill".into(),
            Value::Bool(self.bool_at(route, "clientRequestedRequireFullFill", false)),
        );
        plan.insert("hopCount".into(), Value::Float(hops.len() as f64));
        plan.insert("stepCount".into(), Value::Float(steps.len() as f64));
        plan.insert("slippageBps".into(), Value::Float(slippage_bps));
        plan.insert("reconcileToleranceRatio".into(), Value::Float(tolerance));
        plan.insert("steps".into(), Value::List(steps));
        Ok(Value::Map(plan))
    }
}

// ---------------------------------------------------------------------------
// the venue abstraction
// ---------------------------------------------------------------------------

/// What `execute` needs from an exchange, and nothing more.
///
/// The other five ports hand `execute` their language's exchange objects in one
/// map. Here the router is generic over one venue type `V`, so `venues` is a
/// `BTreeMap<String, V>`; a caller trading several kinds of exchange implements
/// this trait on their own type that covers them. The async methods return
/// `Send` futures, so `execute` can run on a multi-threaded runtime.
///
/// It also buys something the other ports get for free from dynamic typing: a
/// test can implement this in twenty lines, so the execute-path invariants are
/// testable without a live exchange.
pub trait RouterVenue: Send + Sync {
    /// The venue's ccxt id, e.g. `binance`. Matched against a step's
    /// `exchangeId`.
    fn id(&self) -> String;

    /// Snaps an amount to the market's precision, as text — the same contract
    /// as ccxt's `amountToPrecision`.
    fn amount_to_precision(&self, symbol: &str, amount: f64) -> String;

    /// Snaps a price to the market's precision, as text.
    fn price_to_precision(&self, symbol: &str, price: f64) -> String;

    /// Whether this venue accepts an immediate-or-cancel time-in-force on a
    /// limit order. A venue that does not gets a market order only when the
    /// caller has explicitly opted in — see `execute`.
    fn supports_ioc(&self) -> bool;

    /// Places an order. `params` carries the time-in-force and any caller
    /// extras.
    fn create_order(
        &self,
        symbol: &str,
        order_type: &str,
        side: &str,
        amount: f64,
        price: f64,
        params: &Value,
    ) -> impl Future<Output = RouterResult<Value>> + Send;

    /// Reads an order back. Used to re-read a venue that answered without a
    /// `filled`, rather than assuming one.
    fn fetch_order(&self, id: &str, symbol: &str) -> impl Future<Output = RouterResult<Value>> + Send;

    /// Cancels an order. Used by the protected-limit path when the poll expires.
    fn cancel_order(&self, id: &str, symbol: &str) -> impl Future<Output = RouterResult<Value>> + Send;

    /// Reads the account's holdings, in ccxt's balance shape — `free` and
    /// `total` maps of currency code to amount. Only `fetch_route_with_balances`
    /// calls this; a venue used solely with `execute` can return an empty map.
    fn fetch_balance(&self) -> impl Future<Output = RouterResult<Value>> + Send {
        async { Ok(Value::Map(HashMap::new())) }
    }
}

/// The venue type of a router that holds no venues (the default type parameter).
/// It has no values, so none of these methods can ever be called.
impl RouterVenue for std::convert::Infallible {
    fn id(&self) -> String {
        match *self {}
    }
    fn amount_to_precision(&self, _symbol: &str, _amount: f64) -> String {
        match *self {}
    }
    fn price_to_precision(&self, _symbol: &str, _price: f64) -> String {
        match *self {}
    }
    fn supports_ioc(&self) -> bool {
        match *self {}
    }
    async fn create_order(
        &self,
        _symbol: &str,
        _order_type: &str,
        _side: &str,
        _amount: f64,
        _price: f64,
        _params: &Value,
    ) -> RouterResult<Value> {
        match *self {}
    }
    async fn fetch_order(&self, _id: &str, _symbol: &str) -> RouterResult<Value> {
        match *self {}
    }
    async fn cancel_order(&self, _id: &str, _symbol: &str) -> RouterResult<Value> {
        match *self {}
    }
}

// ---------------------------------------------------------------------------
// PURE: check_execution_plan_safety
// ---------------------------------------------------------------------------

impl<V: RouterVenue> OrderRouter<V> {
    /// Builds one safety violation record.
    fn violation(
        &self,
        step_index: f64,
        exchange_id: &str,
        symbol: &str,
        code: &str,
        blocking: bool,
        actual: f64,
        limit: f64,
    ) -> Value {
        let mut entry = HashMap::new();
        entry.insert("stepIndex".into(), Value::Float(step_index));
        entry.insert("exchangeId".into(), Value::Str(exchange_id.to_string().into()));
        entry.insert("symbol".into(), Value::Str(symbol.to_string().into()));
        entry.insert("code".into(), Value::Str(code.to_string().into()));
        entry.insert("blocking".into(), Value::Bool(blocking));
        entry.insert("actual".into(), Value::Float(actual));
        entry.insert("limit".into(), Value::Float(limit));
        entry.insert("message".into(), Value::Str(violation_message(code).to_string().into()));
        Value::Map(entry)
    }

    /// Resolves the USD price of a currency, treating USD itself as 1 and
    /// assuming nothing about anything else.
    fn usd_rate_for(&self, code: &str, usd_rates: &Value) -> f64 {
        if code.is_empty() {
            return 0.0;
        }
        if code == "USD" {
            return 1.0;
        }
        // USDT and USDC are NOT assumed to be one dollar. A stablecoin peg is an
        // empirical fact, not a definition, and the caller supplying rates is
        // the one who knows today's.
        let rate = self.number_at(usd_rates, code, 0.0);
        if rate > 0.0 {
            return rate;
        }
        0.0
    }

    /// The USD value of a step's notional, quote side first and base side as
    /// the fallback — `amount * usd(base)` values the same trade.
    fn notional_usd(&self, step: &Value, notional_quote: f64, usd_rates: &Value) -> f64 {
        let quote = self.string_at(step, "quote", "");
        let quote_rate = self.usd_rate_for(&quote, usd_rates);
        if quote_rate > 0.0 {
            return notional_quote * quote_rate;
        }
        let base_code = self.string_at(step, "base", "");
        let base_rate = self.usd_rate_for(&base_code, usd_rates);
        if base_rate > 0.0 {
            return self.number_at(step, "amount", 0.0) * base_rate;
        }
        0.0
    }

    /// Reports whether a value fails to sit on a market's precision grid.
    fn precision_violated(&self, value: f64, precision: f64, mode: &str) -> bool {
        if precision <= 0.0 {
            // Unknown or unconstrained precision is not a finding.
            return false;
        }
        let rounded = if mode == "decimal_places" {
            let factor = 10f64.powf(precision);
            (value * factor).round() / factor
        } else {
            // The rounding mode is irrelevant here: a value exactly halfway
            // between two ticks is off-grid whichever neighbour it snaps to, so
            // the six languages' differing round() semantics cannot change this
            // predicate's answer.
            (value / precision).round() * precision
        };
        let allowed = value.abs() * TOLERANCE + 1e-15;
        (rounded - value).abs() > allowed
    }

    /// Checks a plan against per-venue market rules and the hard per-trade USD
    /// notional cap. PURE — no I/O. A step that cannot be valued in USD BLOCKS;
    /// it is never skipped, because a cap that silently disappears when a rate
    /// is missing is not a cap.
    ///
    /// `markets` is `markets[exchangeId][symbol]`.
    pub fn check_execution_plan_safety(
        &self,
        plan: &Value,
        markets: &Value,
        options: &Value,
    ) -> Vec<Value> {
        let mut violations: Vec<Value> = Vec::new();
        // Honoured exactly as given, per call or per client. No clamping: a
        // caller trading thousands and a caller trading cents are both using
        // this correctly.
        let max_notional_usd = self.number_at(options, "maxNotionalUsd", self.max_notional_usd);
        let cap_in_force = max_notional_usd > 0.0;
        let usd_rates = self.dict_at(options, "usdRates");
        let precision_mode = self.string_at(options, "precisionMode", "tick_size");
        let steps = self.list_at(plan, "steps");
        if steps.is_empty() {
            // An empty plan passing an empty violation list would read as "safe".
            violations.push(self.violation(-1.0, "", "", "empty_plan", true, 0.0, 0.0));
            return violations;
        }
        let unroutable_reason = self.string_at(plan, "unroutableReason", "");
        if !unroutable_reason.is_empty() {
            violations.push(self.violation(-1.0, "", "", "route_unroutable", true, 0.0, 0.0));
        }
        if !self.bool_at(plan, "fullyFillable", false) {
            violations.push(self.violation(
                // BLOCKING when the caller asked for requireFullFill. That parameter is
                // the one route flag that fails OPEN: a partial route in the same breath as
                // the flag means the flag did not survive the trip.
                -1.0,
                "",
                "",
                "partial_fill",
                self.bool_at(plan, "requireFullFill", false),
                self.number_at(plan, "fillRatio", 0.0),
                1.0,
            ));
        }
        for (i, step) in steps.iter().enumerate() {
            let step_index = self.number_at(step, "stepIndex", i as f64);
            let exchange_id = self.string_at(step, "exchangeId", "");
            let symbol = self.string_at(step, "symbol", "");
            let amount = self.number_at(step, "amount", 0.0);
            let expected_price = self.number_at(step, "expectedPrice", 0.0);
            let limit_price = self.step_limit_price(step);
            let notional_quote = self.step_notional_quote(step);
            let side = self.string_at(step, "side", "");
            if amount <= 0.0 || expected_price <= 0.0 || (side != "buy" && side != "sell") {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "invalid_step", true, amount, 0.0,
                ));
                continue;
            }
            let venue_markets = self.dict_at(markets, &exchange_id);
            let market = self.dict_at(&venue_markets, &symbol);
            if market.as_map().map(|m| m.is_empty()).unwrap_or(true) {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "unknown_symbol", true, 0.0, 0.0,
                ));
                continue;
            }
            // The same symbol string on a different venue is not necessarily the
            // same pair, and the USD valuation below trusts the step's quote
            // currency — so disagreement is fatal, not cosmetic.
            let market_base = self.string_at(&market, "base", "");
            let market_quote = self.string_at(&market, "quote", "");
            let step_base = self.string_at(step, "base", "");
            let step_quote = self.string_at(step, "quote", "");
            let base_disagrees =
                !market_base.is_empty() && !step_base.is_empty() && market_base != step_base;
            let quote_disagrees =
                !market_quote.is_empty() && !step_quote.is_empty() && market_quote != step_quote;
            if base_disagrees || quote_disagrees {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "market_mismatch", true, 0.0, 0.0,
                ));
                continue;
            }
            let limits = self.dict_at(&market, "limits");
            let amount_limits = self.dict_at(&limits, "amount");
            let price_limits = self.dict_at(&limits, "price");
            let cost_limits = self.dict_at(&limits, "cost");
            let min_amount = self.number_at(&amount_limits, "min", 0.0);
            let max_amount = self.number_at(&amount_limits, "max", 0.0);
            let min_price = self.number_at(&price_limits, "min", 0.0);
            let max_price = self.number_at(&price_limits, "max", 0.0);
            let min_cost = self.number_at(&cost_limits, "min", 0.0);
            if min_amount > 0.0 && amount < min_amount {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "amount_below_minimum", true, amount, min_amount,
                ));
            }
            if max_amount > 0.0 && amount > max_amount {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "amount_above_maximum", true, amount, max_amount,
                ));
            }
            if min_cost > 0.0 && notional_quote < min_cost {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "cost_below_minimum", true, notional_quote, min_cost,
                ));
            }
            if (min_price > 0.0 && limit_price < min_price)
                || (max_price > 0.0 && limit_price > max_price)
            {
                let bound = if limit_price < min_price { min_price } else { max_price };
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "price_out_of_range", true, limit_price, bound,
                ));
            }
            let precision = self.dict_at(&market, "precision");
            let amount_precision = self.number_at(&precision, "amount", 0.0);
            let price_precision = self.number_at(&precision, "price", 0.0);
            // Precision findings are advisory: execute() snaps through the
            // venue's own amountToPrecision/priceToPrecision before sending.
            if self.precision_violated(amount, amount_precision, &precision_mode) {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "amount_precision", false, amount, amount_precision,
                ));
            }
            if self.precision_violated(limit_price, price_precision, &precision_mode) {
                violations.push(self.violation(
                    step_index, &exchange_id, &symbol, "price_precision", false, limit_price, price_precision,
                ));
            }
            // The notional cap. The worst case is the higher of the expected and
            // the limit price, which is the buy side; a sell's limit sits below,
            // so its expected price is the one that governs.
            let mut worst_price = expected_price;
            if limit_price > worst_price {
                worst_price = limit_price;
            }
            if cap_in_force {
                // Only when a cap is actually set. With no cap there is nothing
                // to enforce, so a missing USD rate is not an error and the
                // caller is not made to supply usdRates for a check they did not
                // ask for.
                let worst_notional = amount * worst_price;
                let usd_value = self.notional_usd(step, worst_notional, &usd_rates);
                if usd_value <= 0.0 {
                    // BLOCKING, and deliberately so. Skipping the cap for a step
                    // whose USD value is unknown defeats the cap the caller DID
                    // ask for.
                    violations.push(self.violation(
                        step_index, &exchange_id, &symbol, "notional_unvaluable", true,
                        worst_notional, max_notional_usd,
                    ));
                } else if usd_value > max_notional_usd * (1.0 + TOLERANCE) {
                    violations.push(self.violation(
                        step_index, &exchange_id, &symbol, "notional_exceeds_cap", true, usd_value,
                        max_notional_usd,
                    ));
                }
            }
        }
        violations
    }
}

// ---------------------------------------------------------------------------
// PURE: reconcile_execution_step
// ---------------------------------------------------------------------------

impl<V: RouterVenue> OrderRouter<V> {
    /// How much of its output asset a step is expected to produce, gross of
    /// fees: base units for a buy, quote units for a sell.
    pub fn step_expected_out(&self, step: &Value) -> f64 {
        let amount = self.number_at(step, "amount", 0.0);
        if self.string_at(step, "side", "") == "buy" {
            // A buy produces BASE, and the router's predicted fee is quote-denominated,
            // so it does not reduce what this step hands to the next one. A venue that
            // charges its buy fee in the base asset really does deliver less, and the
            // resize that follows from it is correct.
            return amount;
        }
        // A SELL produces QUOTE, which is the currency the predicted fee is already in.
        //
        // This subtraction is what stops the fee being counted TWICE. execute reports
        // realisedOut net of a fee charged in the asset the step produced, because that
        // is what the wallet actually receives. The router, in turn, already sized the
        // next hop from its own NET figure: in the shared fixture, hop 0 sells 500 DOGE
        // at 0.089 for 44.5 gross, reports amountOut 44.47482324238088 after a
        // 0.025176757619121304 USDT fee, and hop 1's amountIn is that net number to the
        // last digit. Measuring the expectation gross against a realised amount that is
        // net therefore reported a shortfall on a PERFECT fill and shrank the next hop by
        // the fee a second time, stranding it in the bridge asset.
        //
        // Gross stays gross where gross is right: notionalQuote is what the order is
        // worth to the venue and is untouched, as is the notional cap built on it.
        let gross = amount * self.number_at(step, "expectedPrice", 0.0);
        let expected_fee = self.number_at(step, "expectedFeeCost", 0.0);
        if expected_fee <= 0.0 || expected_fee >= gross {
            // a fee at or above the whole proceeds is not a fee this class will
            // subtract: it would report an expectation of zero or less and turn every
            // fill into a halt
            return gross;
        }
        gross - expected_fee
    }

    /// Reports whether a field holds a usable number, as opposed to holding
    /// zero or nothing at all.
    ///
    /// "The venue said zero" and "the venue said nothing" are different facts
    /// and used to produce the same number. Reuses `number_of` rather than
    /// re-deriving the coercion: "the value is usable" and "the value is
    /// present" must never disagree, and two copies of that rule is how they
    /// would.
    pub fn has_number_at(&self, container: &Value, key: &str) -> bool {
        let probe = Self::number_of(field(container, key), f64::NAN);
        Self::is_finite_number(probe)
    }

    /// Compares what a step actually produced against what the route predicted,
    /// resizes every downstream hop, and returns the proceed-or-halt verdict.
    /// PURE — no I/O.
    ///
    /// The halt decision lives here rather than in the execution loop because it
    /// is a money decision, and six separate loops is six chances to omit it.
    pub fn reconcile_execution_step(
        &self,
        plan: &Value,
        step_index: i64,
        realised_out: f64,
    ) -> RouterResult<Value> {
        let steps = self.list_at(plan, "steps");
        if step_index < 0 || step_index as usize >= steps.len() {
            return Err(bad_request("reconcileExecutionStep: stepIndex is out of range"));
        }
        let step = &steps[step_index as usize];
        let hop_index = self.number_at(step, "hopIndex", 0.0);
        let tolerance =
            self.number_at(plan, "reconcileToleranceRatio", DEFAULT_RECONCILE_TOLERANCE);
        let expected_out = self.step_expected_out(step);
        let mut resized: Vec<Value> = Vec::new();
        if expected_out <= 0.0 {
            let mut verdict = HashMap::new();
            verdict.insert("stepIndex".into(), Value::Float(step_index as f64));
            verdict.insert("hopIndex".into(), Value::Float(hop_index));
            verdict.insert("expectedOut".into(), Value::Float(0.0));
            verdict.insert("realisedOut".into(), Value::Float(realised_out));
            verdict.insert("shortfall".into(), Value::Float(0.0));
            verdict.insert("shortfallRatio".into(), Value::Float(0.0));
            verdict.insert("scale".into(), Value::Float(0.0));
            verdict.insert("verdict".into(), Value::Str("halt".into()));
            verdict.insert("reason".into(), Value::Str("zero_expected_output".into()));
            verdict.insert("resizedSteps".into(), Value::List(resized));
            return Ok(Value::Map(verdict));
        }
        let mut shortfall = expected_out - realised_out;
        if shortfall < 0.0 {
            shortfall = 0.0;
        }
        let shortfall_ratio = shortfall / expected_out;
        // The downstream hops lost `shortfall` out of this hop's whole output,
        // not out of this leg's, so the scale is measured against the hop.
        let mut hop_expected_out = 0.0f64;
        // Shortfall already reported by this hop's OTHER legs. Each leg used to
        // compute a scale from the hop total and multiply the downstream amounts
        // by it, so a second leg scaled an already-scaled number: 80% and 60%
        // fills produced 0.9 x 0.8 = 0.72 of the next hop instead of the true
        // 0.70, sizing it for more than the wallet actually received and
        // inviting a spurious insufficient-funds halt on exactly the bridged
        // routes this class exists for. Reproduced at 144 against a true 140
        // before this changed.
        let mut prior_shortfall = 0.0f64;
        for other in steps.iter() {
            if self.number_at(other, "hopIndex", 0.0) == hop_index {
                hop_expected_out += self.step_expected_out(other);
                if self.number_at(other, "stepIndex", -1.0) != step_index as f64
                    && self.has_number_at(other, "realisedOut")
                {
                    let mut leg_shortfall =
                        self.step_expected_out(other) - self.number_at(other, "realisedOut", 0.0);
                    if leg_shortfall < 0.0 {
                        leg_shortfall = 0.0;
                    }
                    prior_shortfall += leg_shortfall;
                }
            }
        }
        // scale_before is what the downstream amounts have ALREADY been
        // multiplied by, so the factor applied here is the increment that takes
        // them from that to the hop's true cumulative scale. With one leg per
        // hop prior_shortfall is 0, scale_before is 1, and this is
        // arithmetically identical to what it replaced.
        let mut scale_before = 1.0f64;
        let mut scale_after = 1.0f64;
        if hop_expected_out > 0.0 {
            scale_before = (hop_expected_out - prior_shortfall) / hop_expected_out;
            scale_after = (hop_expected_out - prior_shortfall - shortfall) / hop_expected_out;
        }
        if scale_before <= 0.0 {
            // The hop already produced nothing; there is nothing left to scale
            // down.
            scale_before = 1.0;
            scale_after = 0.0;
        }
        let mut scale = scale_after / scale_before;
        if scale > 1.0 {
            // Never scale UP. An overfill is good news, but growing a downstream
            // order past the size that passed the safety check would place an
            // order nobody ever approved.
            scale = 1.0;
        }
        if scale < 0.0 {
            scale = 0.0;
        }
        for (i, other) in steps.iter().enumerate() {
            if self.number_at(other, "hopIndex", 0.0) <= hop_index {
                continue;
            }
            let previous_amount = self.number_at(other, "amount", 0.0);
            let amount = previous_amount * scale;
            let mut entry = HashMap::new();
            entry.insert(
                "stepIndex".into(),
                Value::Float(self.number_at(other, "stepIndex", i as f64)),
            );
            entry.insert("previousAmount".into(), Value::Float(previous_amount));
            entry.insert("amount".into(), Value::Float(amount));
            entry.insert(
                "notionalQuote".into(),
                Value::Float(amount * self.number_at(other, "expectedPrice", 0.0)),
            );
            resized.push(Value::Map(entry));
        }
        let mut verdict_text = "proceed";
        let mut reason = "within_tolerance";
        if realised_out <= 0.0 {
            verdict_text = "halt";
            reason = "nothing_filled";
        } else if shortfall_ratio > tolerance * (1.0 + TOLERANCE) {
            verdict_text = "halt";
            reason = "shortfall_exceeds_tolerance";
        }
        let mut verdict = HashMap::new();
        verdict.insert("stepIndex".into(), Value::Float(step_index as f64));
        verdict.insert("hopIndex".into(), Value::Float(hop_index));
        verdict.insert("expectedOut".into(), Value::Float(expected_out));
        verdict.insert("realisedOut".into(), Value::Float(realised_out));
        verdict.insert("shortfall".into(), Value::Float(shortfall));
        verdict.insert("shortfallRatio".into(), Value::Float(shortfall_ratio));
        verdict.insert("scale".into(), Value::Float(scale));
        verdict.insert("verdict".into(), Value::Str(verdict_text.into()));
        verdict.insert("reason".into(), Value::Str(reason.into()));
        verdict.insert("resizedSteps".into(), Value::List(resized));
        Ok(Value::Map(verdict))
    }

    /// Writes a reconciliation's downstream resize back into the working steps.
    ///
    /// Records what this leg actually produced BEFORE resizing anything.
    /// `reconcile_execution_step` is pure and cannot remember across calls, so
    /// the hop's cumulative shortfall has to live on the steps themselves —
    /// this is what stops the next leg of the same hop compounding its scale
    /// onto an already-scaled amount.
    pub fn apply_resize(&self, steps: &mut [Value], reconciliation: &Value) {
        let reconciled_step = self.number_at(reconciliation, "stepIndex", -1.0);
        let realised_out = self.number_at(reconciliation, "realisedOut", 0.0);
        for step in steps.iter_mut() {
            if self.number_at(step, "stepIndex", -1.0) == reconciled_step {
                Self::put(step, "realisedOut", Value::Float(realised_out));
                break;
            }
        }
        let resized = self.list_at(reconciliation, "resizedSteps");
        for entry in &resized {
            let target = self.number_at(entry, "stepIndex", -1.0);
            let amount = self.number_at(entry, "amount", 0.0);
            let notional = self.number_at(entry, "notionalQuote", 0.0);
            for step in steps.iter_mut() {
                if self.number_at(step, "stepIndex", -1.0) == target {
                    Self::put(step, "amount", Value::Float(amount));
                    Self::put(step, "notionalQuote", Value::Float(notional));
                    break;
                }
            }
        }
    }

    /// Sets a key on a `Value::Dict` in place, through `Arc::make_mut` so the
    /// copy-on-write only deep-copies when the map is actually shared.
    ///
    /// Public because callers building a route by hand need it too — stamping
    /// `clientRequestedFrom`/`clientRequestedTo` onto a route obtained by some
    /// route other than `fetch_route`, for one. The other five ports get this
    /// for free from assignment into a dictionary.
    pub fn set_key(container: &mut Value, key: &str, value: Value) {
        Self::put(container, key, value)
    }

    fn put(container: &mut Value, key: &str, value: Value) {
        if let Value::Dict(map) = container {
            Arc::make_mut(map).insert(key.to_string(), value);
        }
    }
}
