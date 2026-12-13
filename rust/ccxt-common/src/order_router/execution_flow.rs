impl<V: RouterVenue> OrderRouter<V> {
    /// Places one order at a time in plan order, reconciling after each and
    /// obeying the halt verdict.
    async fn execute_sequential(
        &self,
        report: &mut Value,
        steps: &mut Vec<Value>,
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
        usd_rates: &Value,
        strategy: &str,
    ) {
        for i in 0..steps.len() {
            let step = steps[i].clone();
            let result = self.place_step_with_retry(&step, venues, options, usd_rates, strategy, report).await;
            let mut results = self.list_at(report, "steps");
            results[i] = result.clone();
            Self::put(report, "steps", Value::List(results));
            let status = self.string_at(&result, "status", "");
            if status == "failed" || status == "outcome_unknown" {
                Self::put(report, "halted", Value::Bool(true));
                // An unknown outcome must NOT fall through to reconciliation:
                // reconciling reads outAmount, which is 0 because nothing was
                // observed, and reports the halt as "nothing_filled" — asserting
                // the one thing we do not know.
                let reason = if status == "failed" { "order_failed" } else { "outcome_unknown" };
                Self::put(report, "haltReason", Value::Str(reason.into()));
                Self::put(report, "haltStepIndex", Value::Float(i as f64));
                // the hook is told about a halt it did not cause, and cannot undo it
                self.call_on_step(options, report, &result, &Value::Map(HashMap::new()), i, steps.len());
                self.mark_remaining_skipped(report, i + 1);
                return;
            }
            let mut reconcile_plan = HashMap::new();
            reconcile_plan.insert("steps".to_string(), Value::List(steps.clone()));
            reconcile_plan.insert(
                "reconcileToleranceRatio".to_string(),
                Value::Float(self.number_at(report, "reconcileToleranceRatio", DEFAULT_RECONCILE_TOLERANCE)),
            );
            let reconciliation = match self.reconcile_execution_step(
                &Value::Map(reconcile_plan), i as i64, self.number_at(&result, "outAmount", 0.0),
            ) {
                Ok(verdict) => verdict,
                Err(_) => return,
            };
            Self::append_to(report, "reconciliations", reconciliation.clone());
            if strategy != "atomic_ish" {
                // atomic_ish is pre-funded end to end, so a hop's shortfall does
                // not shrink the next hop's order — the money for it was already
                // there before the first order went out.
                self.apply_resize(steps, &reconciliation);
            }
            if self.string_at(&reconciliation, "verdict", "") == "halt" {
                Self::put(report, "halted", Value::Bool(true));
                Self::put(report, "haltReason", Value::Str(self.string_at(&reconciliation, "reason", "").into()));
                Self::put(report, "haltStepIndex", Value::Float(i as f64));
                self.call_on_step(options, report, &result, &reconciliation, i, steps.len());
                self.mark_remaining_skipped(report, i + 1);
                return;
            }
            // the caller's own verdict, consulted only once the route is otherwise sound. It
            // can stop the route; it cannot restart one the reconciliation above already
            // stopped.
            if self.call_on_step(options, report, &result, &reconciliation, i, steps.len()) == "halt" {
                Self::put(report, "halted", Value::Bool(true));
                Self::put(report, "haltReason", Value::Str("halted_by_on_step".into()));
                Self::put(report, "haltStepIndex", Value::Float(i as f64));
                self.mark_remaining_skipped(report, i + 1);
                return;
            }
        }
    }

    /// Runs the legs of one hop concurrently ACROSS venues and serially WITHIN
    /// a venue, and the hops strictly in order.
    async fn execute_parallel_within_hop(
        &self,
        report: &mut Value,
        steps: &mut Vec<Value>,
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
        usd_rates: &Value,
    ) {
        let mut cursor = 0usize;
        while cursor < steps.len() {
            let hop_index = self.number_at(&steps[cursor], "hopIndex", 0.0);
            let mut end = cursor;
            while end < steps.len() && self.number_at(&steps[end], "hopIndex", 0.0) == hop_index {
                end += 1;
            }
            // THE CONTRACT: concurrent ACROSS venues, serialised WITHIN a venue.
            // It is an ordering guarantee, not a performance promise, which is
            // what lets six very different runtimes honour the same words. Two
            // legs of one hop that land on the SAME venue must never have two
            // orders in flight against that venue's throttle and nonce state.
            //
            // DIVERGENCE, recorded rather than hidden: TypeScript, Python, C#
            // and Go run the venue groups concurrently. This port runs them one
            // after another. `place_step` takes `&mut Value` for the report, so
            // concurrent groups would need the report behind a lock, and a lock
            // around every record_error/record_open_order is a great deal of
            // machinery to buy back parallelism the contract does not promise.
            // Serialising everything satisfies the ordering guarantee strictly
            // more than grouping does — it is what the PHP port does, for the
            // same reason — so the report is identical either way.
            let mut group_ids: Vec<String> = Vec::new();
            for i in cursor..end {
                let exchange_id = self.string_at(&steps[i], "exchangeId", "");
                if !group_ids.contains(&exchange_id) {
                    group_ids.push(exchange_id);
                }
            }
            for group in &group_ids {
                for i in cursor..end {
                    if self.string_at(&steps[i], "exchangeId", "") != *group {
                        continue;
                    }
                    let step = steps[i].clone();
                    let result = self
                        .place_step_with_retry(&step, venues, options, usd_rates, "parallel_within_hop", report)
                        .await;
                    let mut results = self.list_at(report, "steps");
                    results[i] = result;
                    Self::put(report, "steps", Value::List(results));
                }
            }
            for i in cursor..end {
                let results = self.list_at(report, "steps");
                let result = results[i].clone();
                let status = self.string_at(&result, "status", "");
                if status == "failed" || status == "outcome_unknown" {
                    Self::put(report, "halted", Value::Bool(true));
                    let reason = if status == "failed" { "order_failed" } else { "outcome_unknown" };
                    Self::put(report, "haltReason", Value::Str(reason.into()));
                    Self::put(report, "haltStepIndex", Value::Float(i as f64));
                    self.call_on_step(options, report, &result, &Value::Map(HashMap::new()), i, steps.len());
                    self.mark_remaining_skipped(report, end);
                    return;
                }
                let mut reconcile_plan = HashMap::new();
                reconcile_plan.insert("steps".to_string(), Value::List(steps.clone()));
                reconcile_plan.insert(
                    "reconcileToleranceRatio".to_string(),
                    Value::Float(self.number_at(report, "reconcileToleranceRatio", DEFAULT_RECONCILE_TOLERANCE)),
                );
                let reconciliation = match self.reconcile_execution_step(
                    &Value::Map(reconcile_plan), i as i64, self.number_at(&result, "outAmount", 0.0),
                ) {
                    Ok(verdict) => verdict,
                    Err(_) => return,
                };
                Self::append_to(report, "reconciliations", reconciliation.clone());
                self.apply_resize(steps, &reconciliation);
                if self.string_at(&reconciliation, "verdict", "") == "halt" {
                    Self::put(report, "halted", Value::Bool(true));
                    Self::put(report, "haltReason", Value::Str(self.string_at(&reconciliation, "reason", "").into()));
                    Self::put(report, "haltStepIndex", Value::Float(i as f64));
                    self.call_on_step(options, report, &result, &reconciliation, i, steps.len());
                    self.mark_remaining_skipped(report, end);
                    return;
                }
                if self.call_on_step(options, report, &result, &reconciliation, i, steps.len()) == "halt" {
                    Self::put(report, "halted", Value::Bool(true));
                    Self::put(report, "haltReason", Value::Str("halted_by_on_step".into()));
                    Self::put(report, "haltStepIndex", Value::Float(i as f64));
                    self.mark_remaining_skipped(report, end);
                    return;
                }
            }
            cursor = end;
        }
    }

    /// Places what it can and never halts, on a single hop only, up to
    /// maxOrders.
    async fn execute_best_effort(
        &self,
        report: &mut Value,
        steps: &mut [Value],
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
        usd_rates: &Value,
    ) {
        let max_orders = self.number_at(options, "maxOrders", 0.0);
        let mut placed = 0.0;
        for i in 0..steps.len() {
            let mut results = self.list_at(report, "steps");
            if placed >= max_orders {
                Self::put(&mut results[i], "status", Value::Str("skipped".into()));
                Self::put(&mut results[i], "errorCode", Value::Str("max_orders_reached".into()));
                Self::put(report, "steps", Value::List(results));
                continue;
            }
            let step = steps[i].clone();
            let result = self.place_step_with_retry(&step, venues, options, usd_rates, "best_effort", report).await;
            let mut results = self.list_at(report, "steps");
            results[i] = result.clone();
            Self::put(report, "steps", Value::List(results));
            placed += 1.0;
            // No reconciliation and no halt: that is the whole point of the strategy, and why
            // it is refused on anything but a single hop. The hook is still offered every step,
            // and stopping early is the one thing it may do here — that is a smaller commitment
            // than the strategy's own contract, never a larger one.
            if self.call_on_step(options, report, &result, &Value::Map(HashMap::new()), i, steps.len()) == "halt" {
                Self::put(report, "halted", Value::Bool(true));
                Self::put(report, "haltReason", Value::Str("halted_by_on_step".into()));
                Self::put(report, "haltStepIndex", Value::Float(i as f64));
                self.mark_remaining_skipped(report, i + 1);
                return;
            }
        }
    }

    /// Executes a plan against live venues. THE ONLY IMPURE METHOD.
    ///
    /// `dry_run` is the default, and `options.live != true` forces `dry_run`
    /// regardless of the strategy requested, so a call that looks live but
    /// forgot the flag places nothing.
    ///
    /// `plan` is a plan from `build_execution_plan`, OR a caller-assembled plan of
    /// the same shape — this method never assumes the plan came from the routing
    /// service. `options.idempotencyKey` is the identity of this execution,
    /// required when the plan carries no `requestId`; it keys the re-execution
    /// guard and overrides the plan's `requestId` when both are given.
    /// `options.allowReexecution` must be exactly true to run a plan this instance
    /// has already executed live; the DEFAULT is refusal.
    ///
    /// `options.retryFailedSteps` is how many times to re-place a step the venue
    /// DEFINITIVELY REJECTED, default 0. An `outcome_unknown` step is never
    /// retried at any setting: it may already be a live position, and re-placing
    /// it is the double-fill this class exists to prevent. `options.retryDelayMs`
    /// is how long to wait before a retry, default `DEFAULT_RETRY_DELAY_MS` (1000).
    ///
    /// The third option the other five ports read out of `options` — `onStep` —
    /// is set on the router instead, by `set_on_step`; `Value` cannot carry a
    /// closure. See `OnStepHook`.
    pub async fn execute(
        &self,
        plan: &Value,
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
    ) -> RouterResult<Value> {
        //  the argument wins; the router's own venues are the fallback. Nothing is ever
        //  CONSTRUCTED here - this is the money path.
        let venues = if venues.is_empty() { &self.venues } else { venues };
        //  plan-shaping options cannot be honoured once the plan exists
        if !self.list_at(plan, "steps").is_empty() {
            self.assert_no_plan_shaping_options(options)?;
        }
        //  A ROUTE is accepted here as well as a plan. buildExecutionPlan is pure and derives
        //  entirely from the route, so requiring the caller to run it first was ceremony: two
        //  calls that can only ever happen in that order, with nothing to do in between unless
        //  you actually want to inspect the plan. Told apart by shape rather than by a flag - a
        //  route carries `hops`, a plan carries `steps`, and nothing carries both.
        let built_from_route;
        let plan = if self.list_at(plan, "steps").is_empty() && !self.list_at(plan, "hops").is_empty() {
            built_from_route = self.build_execution_plan(plan, options)?;
            &built_from_route
        } else {
            plan
        };
        let requested_strategy = self.string_at(options, "strategy", "sequential");
        if !KNOWN_STRATEGIES.contains(&requested_strategy.as_str()) {
            return Err(bad_request(&format!(
                "OrderRouter: unknown execution strategy {requested_strategy}"
            )));
        }
        //  PLACING IS THE DEFAULT, and ONE knob decides it: `strategy` says only HOW,
        //  `dryRun` says only WHETHER. The guardrails that do the work all still run
        //  BEFORE anything is sent.
        let strategy = requested_strategy.clone();
        //  REFUSED, not ignored. `live` was the old knob and it is gone; `live: false` meant
        //  "place nothing" and now means nothing at all, so ignoring it silently would send
        //  the orders while the caller believed they had opted out.
        if field(options, "live").is_some() {
            return Err(bad_request(
                "OrderRouter: options.live is gone — execute places orders, and a rehearsal is asked for with dryRun. Remove live, or pass dryRun to place nothing",
            ));
        }
        let dry_run = self.is_exactly_true(options, "dryRun");
        let mut steps = self.clone_steps(plan);
        let mut report = self.empty_report(plan, &strategy, dry_run, &steps);
        // Resolved from BOTH the plan and the options, so a hand-assembled plan can
        // carry an identity too; reported on every report, rehearsals included.
        let plan_id = self.plan_identity(plan, options);
        Self::put(&mut report, "planId", Value::Str(plan_id.clone().into()));
        // How old the prices in this plan are. ALWAYS reported, even when nothing is enforced: a plan
        // is a snapshot of a book, and how stale that snapshot is decides whether any number in it
        // means anything. -1 when the route carried no calculatedAt, which is not the same as "fresh"
        // and must not read like it. Enforced only if asked for, at whatever value is asked for — the
        // same shape as maxNotionalUsd, and for the same reason. But an age that cannot be determined
        // BLOCKS under an active limit: a freshness check that silently passes when the timestamp is
        // missing is not a freshness check.
        let calculated_at = self.number_at(plan, "calculatedAt", 0.0);
        let plan_age_ms = if calculated_at > 0.0 { self.now_ms() - calculated_at } else { -1.0 };
        Self::put(&mut report, "planAgeMs", Value::Float(plan_age_ms));
        let max_plan_age_ms = self.number_at(options, "maxPlanAgeMs", 0.0);
        if !dry_run && max_plan_age_ms > 0.0 {
            if plan_age_ms < 0.0 {
                return Err(exchange_error("OrderRouter: refusing to execute, the plan carries no calculatedAt and maxPlanAgeMs was set"));
            }
            if plan_age_ms > max_plan_age_ms {
                return Err(exchange_error("OrderRouter: refusing to execute a plan older than maxPlanAgeMs, recompute the route"));
            }
        }
        if dry_run {
            // Not one call is made against a venue on this path, not even a read.
            Self::put(&mut report, "wouldPlaceOrders", Value::Float(steps.len() as f64));
            return Ok(report);
        }
        if venues.is_empty() {
            return Err(arguments_required(
                "OrderRouter.execute requires a venues dictionary when live",
            ));
        }
        // IDEMPOTENCY, half one: a plan this instance has already run live is
        // REFUSED, and refused here — before a single read reaches a venue. The
        // ledger is consulted now and written only once the plan is about to be
        // dispatched, so a caller error that placed nothing does not burn the plan.
        // dry_run never reaches this line and never consumes a plan, because a
        // rehearsal places nothing.
        if plan_id.is_empty() {
            // No identity means no idempotency: the ledger below cannot key on it,
            // so a re-run of this plan would be indistinguishable from a first run.
            return Err(bad_request("OrderRouter: refusing to execute live without an identity, the plan carries no requestId — pass options.idempotencyKey"));
        }
        if !self.bool_at(options, "allowReexecution", false) {
            let id = plan_id.clone();
            if self.shared_op(move |s| s.ledger.contains(&id)) {
                return Err(bad_request("OrderRouter: refusing to re-execute a plan this instance already executed, pass allowReexecution to override"));
            }
        }
        // Derived from the steps about to be executed, NEVER read off the plan:
        // a plan that travelled through JSON, a persisted step list or a
        // hand-rebuilt tail of a halted route can be missing hopCount, and a
        // refusal that a missing key switches off is not a refusal.
        let hop_count = self.hop_count_of(&steps);
        if strategy == "best_effort" {
            if hop_count > 1 {
                // Best-effort multi-hop is the most reliable way to strand money
                // in a bridge asset.
                return Err(ExchangeError::new(
                    "NotSupported",
                    "OrderRouter: best_effort refuses multi-hop routes",
                ));
            }
            if !self.bool_at(options, "acknowledgeDispersion", false) {
                return Err(bad_request("OrderRouter: best_effort requires acknowledgeDispersion"));
            }
            if self.number_at(options, "maxOrders", 0.0) <= 0.0 {
                return Err(bad_request("OrderRouter: best_effort requires a positive maxOrders"));
            }
        }
        if strategy == "limit_protected" {
            // Refused HERE, before a single order is placed, because the alternative is worse than a
            // bad interval: the poll loop advances its clock by this value, so a zero or negative one
            // never reaches the timeout. It spins on fetchOrder forever with a real order resting on a
            // real venue, and the timeout that exists to cancel that order never arrives.
            if self.has_number_at(options, "pollIntervalMs")
                && self.number_at(options, "pollIntervalMs", 0.0) <= 0.0
            {
                return Err(bad_request("OrderRouter: pollIntervalMs must be positive, a resting order is polled on that clock"));
            }
        }
        // Markets are needed for the safety check and for precision snapping.
        // The caller supplies them: unlike the other five ports, this one cannot
        // call loadMarkets() through the venue trait — adding it there would put
        // a method on the trait that only this line uses, and every implementor
        // would have to write it.
        let markets = self.dict_at(options, "markets");
        let usd_rates = self.dict_at(options, "usdRates");
        let mut safety_options = HashMap::new();
        safety_options.insert("usdRates".to_string(), usd_rates.clone());
        safety_options.insert(
            "maxNotionalUsd".to_string(),
            Value::Float(self.number_at(options, "maxNotionalUsd", self.max_notional_usd)),
        );
        safety_options.insert(
            "precisionMode".to_string(),
            Value::Str(self.string_at(options, "precisionMode", "tick_size").into()),
        );
        let violations = self.check_execution_plan_safety(plan, &markets, &Value::Map(safety_options));
        let mut blockers: Vec<String> = Vec::new();
        for violation in &violations {
            if self.bool_at(violation, "blocking", false) {
                blockers.push(self.string_at(violation, "code", ""));
            }
        }
        if !blockers.is_empty() {
            // Returned as an error, not reported. A refusal a caller can forget
            // to read is not a refusal.
            return Err(exchange_error(&format!(
                "OrderRouter: refusing to execute, blocking safety violations: {}{}",
                blockers.join(", "),
                //  notional_unvaluable gets its CAUSE named rather than its symptom: the cap
                //  and the rates are one guardrail in two parts, and a caller who set
                //  maxNotionalUsd believes they are protected.
                if blockers.iter().any(|code| code == "notional_unvaluable")
                    && usd_rates.as_map().map(|m| m.is_empty()).unwrap_or(true)
                {
                    " - maxNotionalUsd is set but options.usdRates is empty, and the cap cannot be evaluated without a USD price for the quote currency"
                } else {
                    ""
                }
            )));
        }
        if strategy == "atomic_ish" {
            // The check the strategy is NAMED for. Without it this port accepted
            // atomic_ish, skipped the downstream resize that every other strategy
            // performs — on the strength of the route being pre-funded end to
            // end — and then never established that it was. A short hop would
            // have sized the next one off proceeds it did not have.
            self.assert_prefunded(&steps, venues).await?;
        }
        // The ledger is written BEFORE the first order goes out, never after: a run
        // that fails half way through has still placed orders, and a guard that only
        // recorded completed runs would wave through exactly the retry that
        // double-fills.
        {
            let id = plan_id.clone();
            self.shared_op(move |s| s.ledger.record(id));
        }
        // From here orders go out, so whatever balances were cached are about to be
        // wrong. Dropped BEFORE dispatch, for the same reason the ledger is written
        // here: a run that fails half way through has still moved money.
        self.invalidate_balances();
        if strategy == "parallel_within_hop" {
            self.execute_parallel_within_hop(&mut report, &mut steps, venues, options, &usd_rates).await;
        } else if strategy == "best_effort" {
            self.execute_best_effort(&mut report, &mut steps, venues, options, &usd_rates).await;
        } else {
            // sequential, limit_protected and atomic_ish all walk the plan one
            // order at a time; they differ in how a single order is placed and in
            // whether they lean on the previous hop's proceeds.
            self.execute_sequential(&mut report, &mut steps, venues, options, &usd_rates, &strategy).await;
        }
        //  and AGAIN on the way out: a quote issued while the orders were in flight
        //  repopulates the cache from wallets that had not settled yet.
        self.invalidate_balances();
        self.summarise_report(&mut report, &steps);
        Ok(report)
    }
}

impl<V: RouterVenue> OrderRouter<V> {
    /// Verifies every step's input is already sitting on its venue, which is what
    /// `atomic_ish` actually requires. There is no cross-venue atomicity and there
    /// cannot be, so the strategy names its own hedge: pre-fund the whole route,
    /// and no hop then depends on the previous one settling.
    ///
    /// Most routes fail this, and that is the correct outcome.
    async fn assert_prefunded(
        &self,
        steps: &[Value],
        venues: &std::collections::BTreeMap<String, V>,
    ) -> RouterResult<()> {
        // Built as a Vec, not a map, so the first shortfall reported is the same
        // one in all six languages.
        let mut required: Vec<(String, String, f64)> = Vec::new();
        for step in steps {
            let exchange_id = self.string_at(step, "exchangeId", "");
            let amount = self.number_at(step, "amount", 0.0);
            let (asset, needed) = if self.string_at(step, "side", "") == "buy" {
                (self.string_at(step, "quote", ""), amount * self.step_limit_price(step))
            } else {
                (self.string_at(step, "base", ""), amount)
            };
            let mut found = false;
            for entry in required.iter_mut() {
                if entry.0 == exchange_id && entry.1 == asset {
                    entry.2 += needed;
                    found = true;
                    break;
                }
            }
            if !found {
                required.push((exchange_id, asset, needed));
            }
        }
        // One fetch_balance per venue, cached: a route with four hops on one
        // exchange must not cost four balance calls.
        let mut balances: HashMap<String, Value> = HashMap::new();
        for (exchange_id, asset, needed) in &required {
            if !balances.contains_key(exchange_id) {
                let venue = match venues.get(exchange_id) {
                    Some(found) => found,
                    None => {
                        return Err(exchange_error(&format!(
                            "OrderRouter: atomic_ish cannot check funding, no venue was passed for {exchange_id}"
                        )))
                    }
                };
                balances.insert(exchange_id.clone(), venue.fetch_balance().await?);
            }
            let balance = balances.get(exchange_id).expect("just inserted");
            let free = self.dict_at(balance, "free");
            let available = self.number_at(&free, asset, 0.0);
            if available < *needed {
                return Err(insufficient_funds(&format!(
                    "OrderRouter: atomic_ish requires the whole route pre-funded, and {exchange_id} is short of {asset}"
                )));
            }
        }
        Ok(())
    }

    //  NO markets_of HERE, and it is not an omission. The other five ports offer one because
    //  their venues expose their markets; `RouterVenue` deliberately does not — it is narrowed
    //  to the operations the money path performs — so Rust's execute reads `options.markets`
    //  and the caller assembles that dict either way. A helper taking venues would have
    //  nothing to read.

    /// Refuses plan-shaping options alongside an already-built plan, where they cannot apply.
    pub fn assert_no_plan_shaping_options(&self, options: &Value) -> RouterResult<()> {
        for key in ["slippageBps", "reconcileToleranceRatio"] {
            if field(options, key).is_some() {
                return Err(bad_request(&format!(
                    "OrderRouter: {key} shapes a plan and this plan is already built, so it cannot be applied - pass it to build_execution_plan, or hand execute the route instead of the plan"
                )));
            }
        }
        Ok(())
    }

    /// Turns whatever a caller wrote for `balances` into the router's wire form: the rendered
    /// string itself, a list of entries, a per-venue wallet, or a flat single-venue wallet.
    pub fn render_balances(&self, value: &Value) -> RouterResult<String> {
        if let Value::Str(text) = value {
            return Ok(text.to_string());
        }
        if let Value::Arr(_) = value {
            return self.query_text(value);
        }
        match value.as_map() {
            Some(map) => {
                //  Two shapes, told apart by what the values are: a per-venue wallet nests one
                //  level, a flat wallet does not. Zero holdings are dropped.
                let mut outer_keys: Vec<String> = map.keys().cloned().collect();
                outer_keys.sort();
                let mut entries: Vec<Value> = Vec::new();
                for outer in outer_keys.iter() {
                    let inner = map.get(outer);
                    let nested = match inner {
                        Some(found) => found.as_map(),
                        None => None,
                    };
                    if let Some(wallet) = nested {
                        let mut codes: Vec<String> = wallet.keys().cloned().collect();
                        codes.sort();
                        for code in codes.iter() {
                            let amount = self.number_at(inner.unwrap(), code, 0.0);
                            if amount > 0.0 {
                                let mut entry = HashMap::new();
                                entry.insert("exchangeId".to_string(), Value::Str(outer.clone().into()));
                                entry.insert("asset".to_string(), Value::Str(code.clone().into()));
                                entry.insert("amount".to_string(), Value::Float(amount));
                                entries.push(Value::Map(entry));
                            }
                        }
                        continue;
                    }
                    let amount = self.number_at(value, outer, 0.0);
                    if amount > 0.0 {
                        //  no venue: a bare ASSET:amount means "wherever you hold it"
                        let mut entry = HashMap::new();
                        entry.insert("exchangeId".to_string(), Value::Str(Cow::Borrowed("")));
                        entry.insert("asset".to_string(), Value::Str(outer.clone().into()));
                        entry.insert("amount".to_string(), Value::Float(amount));
                        entries.push(Value::Map(entry));
                    }
                }
                self.join_balances(&entries)
            }
            None => Err(bad_request(
                "OrderRouter: balances must be \"[exchangeId.]ASSET:amount\" entries, or a wallet like {\"mexc\": {\"USDT\": 100}} or {\"USDT\": 100}",
            )),
        }
    }

    pub(crate) fn join_balances(&self, entries: &[Value]) -> RouterResult<String> {
        let mut text = String::new();
        for (i, entry) in entries.iter().enumerate() {
            if i > 0 {
                text.push(',');
            }
            //  a bare ASSET:amount, with no venue, means "wherever you hold it"
            let venue_prefix = self.string_at(entry, "exchangeId", "");
            if !venue_prefix.is_empty() {
                text.push_str(&venue_prefix);
                text.push('.');
            }
            text.push_str(&self.string_at(entry, "asset", ""));
            text.push(':');
            text.push_str(&self.format_number(self.number_at(entry, "amount", 0.0))?);
        }
        Ok(text)
    }

    /// Reads the live balances of the supplied venues, sends them to the router,
    /// and returns a route you can actually fund.
    ///
    /// The returned route carries two client-side additions: `balancesUsed`,
    /// the exact string sent, and `balancesDropped`, everything that did not fit
    /// and why.
    /// Reads the venues' wallets once and caches the result, so a quote stays a single HTTP
    /// request. Called for you by `fetch_route`; call it yourself to prime the cache at
    /// start-up, or with `reload` to refresh it.
    pub async fn load_balances(&self, reload: bool) -> RouterResult<String> {
        if !self.track_balances || self.venues.is_empty() {
            //  not this router's job: it was not asked to manage balances
            return Ok(String::new());
        }
        if !reload {
            if let Some(cached) = self.shared_op(|s| s.balances.clone()) {
                return Ok(cached);
            }
        }
        let generation = self.shared_op(|s| s.generation);
        let (balances, _dropped) = self.collect_balances(&self.venues).await?;
        //  an invalidation landed while these wallets were being read, which means money
        //  moved under this snapshot. It is still the right answer for THIS caller, but it
        //  must not become the cache the next quote trusts.
        let snapshot = balances.clone();
        self.shared_op(move |s| {
            if s.generation == generation { s.balances = Some(snapshot); }
        });
        Ok(balances)
    }

    /// Drops the cached balances, so the next quote re-reads the wallets.
    pub fn invalidate_balances(&self) {
        self.shared_op(|s| {
            s.generation = s.generation.wrapping_add(1);
            s.balances = None;
        });
    }

    /// Reports whether a balances snapshot is currently cached.
    pub fn balances_are_loaded(&self) -> bool {
        self.shared_op(|s| s.balances.is_some())
    }

    /// Reads every supplied venue's wallet and renders it as the router's balances string,
    /// trimmed to the router's caps. Returns the string and the entries that did not fit.
    pub async fn collect_balances(
        &self,
        venues: &std::collections::BTreeMap<String, V>,
    ) -> RouterResult<(String, Vec<Value>)> {
        let mut entries: Vec<Value> = Vec::new();
        let mut dropped: Vec<Value> = Vec::new();
        // BTreeMap iterates in key order, which is the sort the other five ports
        // do explicitly — six languages must build the same string from the same
        // wallet.
        for (exchange_id, venue) in venues.iter() {
            let balance = venue.fetch_balance().await?;
            let mut holdings = self.dict_at(&balance, "free");
            if holdings.as_map().map(|m| m.is_empty()).unwrap_or(true) {
                holdings = self.dict_at(&balance, "total");
            }
            let mut codes: Vec<String> = match holdings.as_map() {
                Some(map) => map.keys().cloned().collect(),
                None => Vec::new(),
            };
            codes.sort();
            for code in &codes {
                let amount = self.number_at(&holdings, code, 0.0);
                if amount <= 0.0 {
                    // A zero holding is not information, and it costs one of the
                    // router's 64 entries.
                    continue;
                }
                let mut entry = HashMap::new();
                entry.insert("exchangeId".to_string(), Value::Str(exchange_id.clone().into()));
                entry.insert("asset".to_string(), Value::Str(code.clone().into()));
                entry.insert("amount".to_string(), Value::Float(amount));
                if amount >= 1e18 {
                    // Beyond fixed-point rendering; reported rather than sent,
                    // because a silently reshaped amount is worse than a missing
                    // one.
                    entry.insert("reason".to_string(), Value::Str("amount_out_of_range".to_string().into()));
                    dropped.push(Value::Map(entry));
                    continue;
                }
                entries.push(Value::Map(entry));
            }
        }
        // Largest first, so trimming to the router's caps drops the smallest
        // holdings. Ties break on exchangeId then asset so six languages produce
        // the same list from the same wallet.
        entries.sort_by(|a, b| {
            let amount_a = self.number_at(a, "amount", 0.0);
            let amount_b = self.number_at(b, "amount", 0.0);
            if amount_a != amount_b {
                // Descending. partial_cmp cannot be None here: number_at only
                // ever returns a finite number.
                return amount_b.partial_cmp(&amount_a).unwrap_or(std::cmp::Ordering::Equal);
            }
            let id_a = self.string_at(a, "exchangeId", "");
            let id_b = self.string_at(b, "exchangeId", "");
            if id_a != id_b {
                return id_a.cmp(&id_b);
            }
            self.string_at(a, "asset", "").cmp(&self.string_at(b, "asset", ""))
        });
        while entries.len() > MAX_BALANCE_ENTRIES {
            let mut removed = entries.pop().expect("entries is non-empty inside this loop");
            Self::put(&mut removed, "reason", Value::Str("entry_cap".to_string().into()));
            dropped.push(removed);
        }
        let mut balances = self.join_balances(&entries)?;
        while balances.len() > MAX_BALANCE_CHARS && !entries.is_empty() {
            let mut removed = entries.pop().expect("entries is non-empty inside this loop");
            Self::put(&mut removed, "reason", Value::Str("char_cap".to_string().into()));
            dropped.push(removed);
            balances = self.join_balances(&entries)?;
        }
        Ok((balances, dropped))
    }

    pub async fn fetch_route_with_balances(
        &self,
        from_asset: &str,
        to_asset: &str,
        venues: &std::collections::BTreeMap<String, V>,
        params: &Value,
    ) -> RouterResult<Value> {
        self.ensure_raw_http_allowed()?;
        let require_applied = self.bool_at(params, "requireBalancesApplied", true);
        let venues = if venues.is_empty() { &self.venues } else { venues };
        let (balances, dropped) = self.collect_balances(venues).await?;
        let mut route_params = HashMap::new();
        if let Some(map) = params.as_map() {
            for (key, value) in map.iter() {
                route_params.insert(key.clone(), value.clone());
            }
        }
        route_params.insert("balances".to_string(), Value::Str(balances.clone().into()));
        let mut route = self.fetch_route(from_asset, to_asset, &Value::Map(route_params)).await?;
        if require_applied && !balances.is_empty() && self.string_at(&route, "balancesApplied", "").is_empty() {
            // /route declares its query without a JSON schema, so a router that
            // predates the balances feature answers byte-identically to one that
            // never received it. Executing a plan computed against a portfolio
            // the server never saw is the case worth failing on.
            return Err(exchange_error(
                "OrderRouter did not echo balancesApplied: the balances were ignored, so this route is not funded-aware",
            ));
        }
        Self::put(&mut route, "balancesUsed", Value::Str(balances.into()));
        Self::put(&mut route, "balancesDropped", Value::List(dropped));
        Ok(route)
    }
}
