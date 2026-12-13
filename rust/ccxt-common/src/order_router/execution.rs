// ---------------------------------------------------------------------------
// IMPURE: execute
// ---------------------------------------------------------------------------

/// The strategies `execute` accepts. Anything else is refused before a venue is
/// touched, rather than silently falling through to a default.
//  HOW the orders go out, and nothing else. Whether they go out at all is `dryRun`.
const KNOWN_STRATEGIES: [&str; 5] = [
    "sequential", "parallel_within_hop", "limit_protected", "best_effort", "atomic_ish",
];

impl<V: RouterVenue> OrderRouter<V> {
    /// The stable identity of an execution, used for the re-execution guard.
    ///
    /// A caller-supplied `idempotencyKey` WINS over the plan's own `requestId`:
    /// passing one is a deliberate statement about what this execution is, and it
    /// is the only identity a hand-assembled plan can have — `execute` takes any
    /// dictionary of the plan shape, not only the output of `build_execution_plan`,
    /// and a plan a user built themselves never went through a routing request and
    /// so never had a `requestId`. Nothing is invented when both are absent: a
    /// generated identity would be either random, which defeats the guard that
    /// depends on it, or a fingerprint of the plan's contents, which makes two
    /// plans that happen to agree indistinguishable.
    pub fn plan_identity(&self, plan: &Value, options: &Value) -> String {
        let idempotency_key = self.string_at(options, "idempotencyKey", "");
        if !idempotency_key.is_empty() {
            return idempotency_key;
        }
        self.string_at(plan, "requestId", "")
    }

    /// Counts the distinct hops a step list spans, which is the only authority
    /// on whether a plan is multi-hop.
    fn hop_count_of(&self, steps: &[Value]) -> usize {
        // A vector rather than a set, so the count is the same in six languages
        // and does not depend on hash iteration order.
        let mut seen: Vec<f64> = Vec::new();
        for step in steps {
            let hop_index = self.number_at(step, "hopIndex", 0.0);
            if !seen.iter().any(|s| *s == hop_index) {
                seen.push(hop_index);
            }
        }
        seen.len()
    }

    /// A deep-enough copy of the plan's steps that resizing them cannot reach
    /// back into the caller's plan.
    fn clone_steps(&self, plan: &Value) -> Vec<Value> {
        let mut copied = Vec::new();
        let steps = self.list_at(plan, "steps");
        for (i, step) in steps.iter().enumerate() {
            // NORMALISE, do not shallow-copy. This used to clone the incoming map field
            // for field, which is fine for a plan build_execution_plan produced and wrong
            // for every other plan the Manual says execute accepts: a hand-assembled one,
            // one that travelled through JSON, or the rebuilt tail of a halted route.
            //
            // A step carrying no stepIndex then stayed absent, apply_resize reads it as
            // -1.0, and reconcile_execution_step only ever names targets >= 0 — so the
            // downstream resize matched nothing and silently applied NOTHING. Later hops
            // went to the venue at their original unshrunk size, sized for money the
            // bridge asset never received, and realisedOut was never written back, so a
            // multi-leg hop compounded its scale instead of accumulating the shortfall.
            //
            // The other five ports have always rebuilt the step here; this is Rust
            // catching up to them, field for field.
            let mut fresh = HashMap::new();
            fresh.insert("stepIndex".into(), Value::Float(self.number_at(step, "stepIndex", i as f64)));
            fresh.insert("hopIndex".into(), Value::Float(self.number_at(step, "hopIndex", 0.0)));
            fresh.insert("legIndex".into(), Value::Float(self.number_at(step, "legIndex", 0.0)));
            fresh.insert("exchangeId".into(), Value::Str(self.string_at(step, "exchangeId", "").into()));
            fresh.insert("symbol".into(), Value::Str(self.string_at(step, "symbol", "").into()));
            fresh.insert("side".into(), Value::Str(self.string_at(step, "side", "").into()));
            fresh.insert("base".into(), Value::Str(self.string_at(step, "base", "").into()));
            fresh.insert("quote".into(), Value::Str(self.string_at(step, "quote", "").into()));
            fresh.insert("amount".into(), Value::Float(self.number_at(step, "amount", 0.0)));
            fresh.insert("expectedPrice".into(), Value::Float(self.number_at(step, "expectedPrice", 0.0)));
            fresh.insert("effectivePrice".into(), Value::Float(self.number_at(step, "effectivePrice", 0.0)));
            fresh.insert("limitPrice".into(), Value::Float(self.step_limit_price(step)));
            fresh.insert("notionalQuote".into(), Value::Float(self.step_notional_quote(step)));
            // carried through the clone because execute reconciles against THESE steps,
            // not the plan's: without it the fee netting would be measured against a
            // gross expectation on every live run
            fresh.insert("expectedFeeCost".into(), Value::Float(self.number_at(step, "expectedFeeCost", 0.0)));
            copied.push(Value::Map(fresh));
        }
        copied
    }

    /// The report skeleton, with one planned result per step.
    fn empty_report(
        &self,
        plan: &Value,
        strategy: &str,
        dry_run: bool,
        steps: &[Value],
    ) -> Value {
        let mut results = Vec::new();
        for step in steps {
            let mut result = HashMap::new();
            result.insert("stepIndex".into(), Value::Float(self.number_at(step, "stepIndex", -1.0)));
            result.insert("hopIndex".into(), Value::Float(self.number_at(step, "hopIndex", 0.0)));
            result.insert("legIndex".into(), Value::Float(self.number_at(step, "legIndex", 0.0)));
            result.insert("exchangeId".into(), Value::Str(self.string_at(step, "exchangeId", "").into()));
            result.insert("symbol".into(), Value::Str(self.string_at(step, "symbol", "").into()));
            result.insert("side".into(), Value::Str(self.string_at(step, "side", "").into()));
            result.insert("status".into(), Value::Str("planned".into()));
            result.insert("requestedAmount".into(), Value::Float(self.number_at(step, "amount", 0.0)));
            result.insert("filledAmount".into(), Value::Float(0.0));
            result.insert("averagePrice".into(), Value::Float(0.0));
            result.insert("cost".into(), Value::Float(0.0));
            result.insert("inAsset".into(), Value::Str(Cow::Borrowed("")));
            result.insert("inAmount".into(), Value::Float(0.0));
            result.insert("outAsset".into(), Value::Str(Cow::Borrowed("")));
            result.insert("outAmount".into(), Value::Float(0.0));
            result.insert("orderId".into(), Value::Str(Cow::Borrowed("")));
            result.insert("clientOrderId".into(), Value::Str(Cow::Borrowed("")));
            result.insert("errorCode".into(), Value::Str(Cow::Borrowed("")));
            // which retry produced this result; 0 unless retryFailedSteps re-placed it
            result.insert("attempt".into(), Value::Float(0.0));
            // False until an order is actually dispatched — a failure before
            // dispatch cannot have left anything resting on a venue.
            result.insert("placementAttempted".into(), Value::Bool(false));
            results.push(Value::Map(result));
        }
        let mut report = HashMap::new();
        // A placeholder: execute resolves the real identity from the plan AND the
        // options and overwrites it before anything reads this field.
        report.insert("planId".into(), Value::Str(Cow::Borrowed("")));
        report.insert("strategy".into(), Value::Str(strategy.to_string().into()));
        report.insert("dryRun".into(), Value::Bool(dry_run));
        report.insert("live".into(), Value::Bool(!dry_run));
        report.insert("from".into(), Value::Str(self.string_at(plan, "from", "").into()));
        report.insert("to".into(), Value::Str(self.string_at(plan, "to", "").into()));
        report.insert("slippageBps".into(), Value::Float(self.number_at(plan, "slippageBps", DEFAULT_SLIPPAGE_BPS)));
        report.insert(
            "reconcileToleranceRatio".into(),
            Value::Float(self.number_at(plan, "reconcileToleranceRatio", DEFAULT_RECONCILE_TOLERANCE)),
        );
        report.insert("stepCount".into(), Value::Float(steps.len() as f64));
        report.insert("wouldPlaceOrders".into(), Value::Float(0.0));
        report.insert("ordersPlaced".into(), Value::Float(0.0));
        report.insert("halted".into(), Value::Bool(false));
        report.insert("haltReason".into(), Value::Str(Cow::Borrowed("")));
        report.insert("haltStepIndex".into(), Value::Float(-1.0));
        report.insert("filledIn".into(), Value::Float(0.0));
        report.insert("filledOut".into(), Value::Float(0.0));
        report.insert("steps".into(), Value::List(results));
        report.insert("openOrders".into(), Value::List(Vec::new()));
        report.insert("errors".into(), Value::List(Vec::new()));
        report.insert("reconciliations".into(), Value::List(Vec::new()));
        Value::Map(report)
    }

    /// Appends one entry to a list-valued field of a container.
    fn append_to(container: &mut Value, key: &str, entry: Value) {
        let mut items = match container.as_map().and_then(|m| m.get(key)) {
            Some(Value::Arr(existing)) => existing.as_ref().clone(),
            _ => Vec::new(),
        };
        items.push(entry);
        Self::put(container, key, Value::List(items));
    }

    /// Records an error against the report.
    fn record_error(&self, report: &mut Value, step_index: f64, exchange_id: &str, symbol: &str, code: &str) {
        let mut entry = HashMap::new();
        entry.insert("stepIndex".into(), Value::Float(step_index));
        entry.insert("exchangeId".into(), Value::Str(exchange_id.to_string().into()));
        entry.insert("symbol".into(), Value::Str(symbol.to_string().into()));
        entry.insert("code".into(), Value::Str(code.to_string().into()));
        Self::append_to(report, "errors", Value::Map(entry));
    }

    /// Records an order that may still be resting on a venue.
    fn record_open_order(&self, report: &mut Value, exchange_id: &str, symbol: &str, order_id: &str, reason: &str) {
        let mut entry = HashMap::new();
        entry.insert("exchangeId".into(), Value::Str(exchange_id.to_string().into()));
        entry.insert("symbol".into(), Value::Str(symbol.to_string().into()));
        entry.insert("orderId".into(), Value::Str(order_id.to_string().into()));
        entry.insert("reason".into(), Value::Str(reason.to_string().into()));
        Self::append_to(report, "openOrders", Value::Map(entry));
    }

    /// Records a placement whose outcome is genuinely unknown — the request may
    /// or may not have reached the venue, so an order may or may not exist.
    fn record_unconfirmed_placement(&self, report: &mut Value, exchange_id: &str, symbol: &str, reason: &str) {
        // No order id, because there is none to record: that is the whole
        // problem. It goes on openOrders regardless, because the one thing a
        // caller must not conclude is that nothing was placed.
        self.record_open_order(report, exchange_id, symbol, "", reason);
    }

    /// Reports whether a thrown error leaves a placement's outcome genuinely
    /// unknown.
    fn is_outcome_unknown_error(&self, error: &ExchangeError) -> bool {
        // Seven names, matched exactly — the same list the other five ports use.
        //
        // NOT `error.is("NetworkError")`: that walks the hierarchy, and in
        // ccxt's tree DDoSProtection, RateLimitExceeded and InvalidNonce are
        // all children of NetworkError. Those are the venue ANSWERING — a
        // rate-limit rejection is a definite "no order was placed" — so the
        // walk reported every throttled request as a possibly-live order,
        // halting a route the other five ports complete and sending an
        // operator hunting for an order that never existed.
        //
        // OperationFailed, BadResponse and NullResponse are the other
        // direction of the same mistake: the call came back with NO usable
        // answer, so an order may well be live. binance maps -1006 — "An
        // unexpected response was received from the message bus. Execution
        // status unknown." — to OperationFailed on one endpoint and
        // BadResponse on another, and both were read as a definite rejection
        // and RETRIED under retryFailedSteps.
        matches!(
            error.kind.as_str(),
            "RequestTimeout"
                | "ExchangeNotAvailable"
                | "NetworkError"
                | "OnMaintenance"
                | "OperationFailed"
                | "BadResponse"
                | "NullResponse"
        )
    }

    /// Marks every step from an index onwards as skipped after a halt.
    fn mark_remaining_skipped(&self, report: &mut Value, start: usize) {
        let mut results = self.list_at(report, "steps");
        for result in results.iter_mut().skip(start) {
            if self.string_at(result, "status", "") == "planned" {
                Self::put(result, "status", Value::Str("skipped".into()));
            }
        }
        Self::put(report, "steps", Value::List(results));
    }

    /// Totals the report's fills once the loops are done.
    fn summarise_report(&self, report: &mut Value, steps: &[Value]) {
        let results = self.list_at(report, "steps");
        // filledIn is denominated in the route's FROM asset and filledOut in its
        // TO asset, which is only true if each is summed over one hop: the first
        // and the last. Summing inAmount and outAmount across every step, as
        // this port did, adds USDT to BTC to ETH and reports the total as one
        // number — meaningless on any route longer than a single hop, and
        // meaningless in a way that reads like a figure.
        let mut last_hop = 0.0;
        for step in steps {
            let hop_index = self.number_at(step, "hopIndex", 0.0);
            if hop_index > last_hop {
                last_hop = hop_index;
            }
        }
        let mut filled_in = 0.0;
        let mut filled_out = 0.0;
        for result in &results {
            let hop_index = self.number_at(result, "hopIndex", 0.0);
            if hop_index == 0.0 {
                filled_in += self.number_at(result, "inAmount", 0.0);
            }
            if hop_index == last_hop {
                filled_out += self.number_at(result, "outAmount", 0.0);
            }
        }
        // ordersPlaced is NOT recomputed here. It is incremented as each order is
        // placed, so it counts an outcome_unknown step too — a status-derived
        // recount silently dropped exactly those, which are the placements an
        // operator most needs to know about.
        Self::put(report, "filledIn", Value::Float(filled_in));
        Self::put(report, "filledOut", Value::Float(filled_out));
        Self::put(report, "stepCount", Value::Float(steps.len() as f64));
    }
}

impl<V: RouterVenue> OrderRouter<V> {
    /// Sums the fees an order charged in one asset, ignoring any other currency.
    fn order_fee_in_asset(&self, order: &Value, asset: &str) -> f64 {
        if asset.is_empty() {
            return 0.0;
        }
        let mut total = 0.0;
        // ccxt reports the same cut in up to three places, so this is a strict
        // THREE-TIER PRECEDENCE and never a sum across tiers: the `fees` list wins
        // outright; if it named no entry in this asset, the single `fee` is read;
        // only if that named nothing either are the per-trade fees totalled.
        // `saw_in_list` is what makes each tier exclusive of the ones below it —
        // safeOrder fills `fee` and `fees` from the same charge, and the per-trade
        // fees are usually that same charge again, so adding tiers together would
        // double- or triple-count. Within ONE tier every matching entry IS summed.
        let fees = self.list_at(order, "fees");
        let mut saw_in_list = false;
        for entry in &fees {
            if self.string_at(entry, "currency", "").to_uppercase() == asset.to_uppercase() {
                total += self.number_at(entry, "cost", 0.0);
                saw_in_list = true;
            }
        }
        if !saw_in_list {
            let single = self.dict_at(order, "fee");
            if self.string_at(&single, "currency", "").to_uppercase() == asset.to_uppercase() {
                total += self.number_at(&single, "cost", 0.0);
                saw_in_list = true;
            }
        }
        if !saw_in_list {
            // Last resort: a venue that reports its cut only per trade. The Go
            // port has no `fees` list on its typed Order at all, so this
            // fallback is what lets all six ports read the same fee off the same
            // order — and reading NOTHING here is the dangerous direction, not
            // the safe one: an unread fee leaves out_amount GROSS, which sizes
            // the next hop on money the venue already took.
            let trades = self.list_at(order, "trades");
            for trade in &trades {
                let trade_fee = self.dict_at(trade, "fee");
                if self.string_at(&trade_fee, "currency", "").to_uppercase() == asset.to_uppercase() {
                    total += self.number_at(&trade_fee, "cost", 0.0);
                }
            }
        }
        if !Self::is_finite_number(total) || total < 0.0 {
            return 0.0;
        }
        total
    }

    /// One re-read of an order the venue answered incompletely, falling back to
    /// what we already had rather than losing the placement record.
    async fn refetch_order(
        &self,
        venue: &V,
        order_id: &str,
        symbol: &str,
        fallback: Value,
    ) -> Value {
        match venue.fetch_order(order_id, symbol).await {
            Ok(reread) => reread,
            // The caller marks the fill unknown; a failure here must not lose
            // the placement record.
            Err(_) => fallback,
        }
    }

    /// Re-checks the notional cap immediately before a placement, and does
    /// nothing at all when the caller never asked for one.
    fn assert_under_cap(
        &self,
        step: &Value,
        amount: f64,
        price: f64,
        usd_rates: &Value,
        options: &Value,
    ) -> RouterResult<()> {
        let cap = self.number_at(options, "maxNotionalUsd", self.max_notional_usd);
        if cap <= 0.0 {
            // No cap set, so there is nothing to enforce here.
            return Ok(());
        }
        // A PROBE, not the step: `amount` here is the venue-SNAPPED size actually being
        // sent, and the step still carries the unsnapped plan amount. notional_usd's
        // base-side fallback values the order off `amount`, so passing the step valued the
        // wrong quantity — the other five ports have always built this probe.
        let mut probe = HashMap::new();
        probe.insert("base".to_string(), Value::Str(self.string_at(step, "base", "").into()));
        probe.insert("quote".to_string(), Value::Str(self.string_at(step, "quote", "").into()));
        probe.insert("amount".to_string(), Value::Float(amount));
        let usd_value = self.notional_usd(&Value::Map(probe), amount * price, usd_rates);
        if usd_value <= 0.0 {
            return Err(exchange_error(
                "OrderRouter: refusing to place an order that cannot be valued in USD",
            ));
        }
        if usd_value > cap * (1.0 + TOLERANCE) {
            return Err(exchange_error(
                "OrderRouter: refusing to place an order above the per-trade USD notional cap",
            ));
        }
        Ok(())
    }

    /// Places one order for one step and never returns an error, so that a
    /// sibling leg's failure cannot abandon an in-flight order.
    async fn place_step(
        &self,
        step: &Value,
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
        usd_rates: &Value,
        strategy: &str,
        report: &mut Value,
    ) -> Value {
        let step_index = self.number_at(step, "stepIndex", -1.0);
        let exchange_id = self.string_at(step, "exchangeId", "");
        let symbol = self.string_at(step, "symbol", "");
        let side = self.string_at(step, "side", "");
        let mut result = HashMap::new();
        result.insert("stepIndex".into(), Value::Float(step_index));
        // Carried from the step, not derived. Without them every result read as
        // hopIndex 0, which is what let summarise_report sum a two-hop route's
        // spends together — and it is also how a caller tells which hop a result
        // belongs to at all.
        result.insert("hopIndex".into(), Value::Float(self.number_at(step, "hopIndex", 0.0)));
        result.insert("legIndex".into(), Value::Float(self.number_at(step, "legIndex", 0.0)));
        result.insert("exchangeId".into(), Value::Str(exchange_id.clone().into()));
        result.insert("symbol".into(), Value::Str(symbol.clone().into()));
        result.insert("side".into(), Value::Str(side.clone().into()));
        result.insert("status".into(), Value::Str("failed".into()));
        result.insert("requestedAmount".into(), Value::Float(self.number_at(step, "amount", 0.0)));
        result.insert("filledAmount".into(), Value::Float(0.0));
        result.insert("averagePrice".into(), Value::Float(0.0));
        result.insert("cost".into(), Value::Float(0.0));
        result.insert("inAsset".into(), Value::Str(Cow::Borrowed("")));
        result.insert("inAmount".into(), Value::Float(0.0));
        result.insert("outAsset".into(), Value::Str(Cow::Borrowed("")));
        result.insert("outAmount".into(), Value::Float(0.0));
        result.insert("orderId".into(), Value::Str(Cow::Borrowed("")));
        result.insert("clientOrderId".into(), Value::Str(Cow::Borrowed("")));
        result.insert("errorCode".into(), Value::Str(Cow::Borrowed("")));
        result.insert("placementAttempted".into(), Value::Bool(false));
        let mut result = Value::Map(result);

        let venue = match venues.get(&exchange_id) {
            Some(found) => found,
            None => {
                Self::put(&mut result, "errorCode", Value::Str("venue_missing".into()));
                self.record_error(report, step_index, &exchange_id, &symbol, "venue_missing");
                return result;
            }
        };
        let amount = self.parse_number(&venue.amount_to_precision(&symbol, self.number_at(step, "amount", 0.0)), 0.0);
        let price = self.parse_number(&venue.price_to_precision(&symbol, self.step_limit_price(step)), 0.0);
        if !(amount > 0.0) || !(price > 0.0) {
            Self::put(&mut result, "errorCode", Value::Str("rounded_to_zero".into()));
            self.record_error(report, step_index, &exchange_id, &symbol, "rounded_to_zero");
            return result;
        }
        // CLAUDE.md: compute the notional before EVERY createOrder. The
        // plan-level check already ran, but the plan can have been resized by a
        // reconciliation since, and the snapped price is not the one that was
        // checked.
        if let Err(e) = self.assert_under_cap(step, amount, price, usd_rates, options) {
            // the exception's own class name, exactly as the other five ports record it.
            // A hardcoded "over_cap" was wrong twice over: it did not match the five, and
            // it labelled the "cannot be valued in USD" refusal — which is not a cap
            // breach at all — as though the notional had exceeded the cap.
            Self::put(&mut result, "errorCode", Value::Str(e.kind.clone().into()));
            self.record_error(report, step_index, &exchange_id, &symbol, &e.kind);
            return result;
        }
        let order_params = self.dict_at(options, "orderParams");
        // No clientOrderId is set here. Whatever the caller put in options.orderParams
        // travels as-is, and each exchange's create_order keeps sending whatever
        // identifier it generates on its own; the id the venue reports back is
        // recorded on the result once the order returns. (An id derived from the
        // plan identity used to be forced onto every step, but venues disagree on
        // its length and charset, so it was rejected exactly where it mattered.)
        // The attempt is still recorded: retryFailedSteps re-places a step the venue
        // definitively rejected, and the report should say which try produced the result.
        let attempt = self.number_at(step, "attempt", 0.0);
        Self::put(&mut result, "attempt", Value::Float(attempt));

        // Dispatch. `placementAttempted` is set immediately before the call and
        // not a line earlier: everything above this point is a refusal that
        // cannot have reached a venue.
        let order = if strategy == "limit_protected" {
            self.place_protected_limit(
                venue, step, &symbol, &side, amount, price, &order_params, options,
                report, &mut result,
            )
            .await
        } else {
            self.place_immediate_order(
                venue, &symbol, &side, amount, price, &order_params, options, &mut result,
            )
            .await
        };
        let order = match order {
            Ok(placed) => {
                Self::put(&mut result, "clientOrderId", Value::Str(self.string_at(&placed, "clientOrderId", "").into()));
                placed
            }
            Err(e) => {
                Self::put(&mut result, "errorCode", Value::Str(e.kind.clone().into()));
                self.record_error(report, step_index, &exchange_id, &symbol, &e.kind);
                // createOrder may already have succeeded: every path between it and the final
                // read — a poll that times out, a network drop, a cap re-check — leaves a real
                // order on a real venue. Reporting the id is the difference between an operator
                // who can go cancel it and one who never learns it exists. (This branch was
                // missing from the Rust port: a limit_protected order whose poll threw was
                // reported as a plain failure with no id anywhere in the report.)
                let known_id = self.string_at(&result, "orderId", "");
                if !known_id.is_empty() {
                    // "failed" would read as "nothing happened" while openOrders says the
                    // opposite, and one report must not carry both readings. Having an id means
                    // create_order RETURNED — the venue accepted something — so whatever threw
                    // afterwards left a real order behind whose fill is simply unknown to us.
                    Self::put(&mut result, "status", Value::Str("outcome_unknown".into()));
                    self.record_open_order(report, &exchange_id, &symbol, &known_id, "outcome_unknown");
                    return result;
                }
                if self.bool_at(&result, "placementAttempted", false) && self.is_outcome_unknown_error(&e) {
                    // The request may or may not have reached the venue. Halting
                    // on an unknown quantity is recoverable; concluding that
                    // nothing was placed is not.
                    Self::put(&mut result, "status", Value::Str("outcome_unknown".into()));
                    self.record_unconfirmed_placement(report, &exchange_id, &symbol, "placement_unconfirmed");
                }
                return result;
            }
        };
        self.settle_order_into_result(&order, step, &mut result, venue, &symbol, &exchange_id, amount, price, report, strategy).await;
        result
    }
}
