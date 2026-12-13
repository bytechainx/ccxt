impl<V: RouterVenue> OrderRouter<V> {
    /// Places an immediate-or-cancel limit order, or — only with explicit
    /// opt-in — a market order on a venue that cannot do IOC.
    async fn place_immediate_order(
        &self,
        venue: &V,
        symbol: &str,
        side: &str,
        amount: f64,
        price: f64,
        order_params: &Value,
        options: &Value,
        result: &mut Value,
    ) -> RouterResult<Value> {
        if venue.supports_ioc() {
            let mut params = order_params.clone();
            Self::put(&mut params, "timeInForce", Value::Str("IOC".into()));
            // Set immediately before the call that can leave a real order on a
            // real venue, and never reset. Anything that fails before this point
            // — a missing venue, a size that rounds to zero, the notional cap, a
            // venue that cannot do IOC — dispatched nothing, and recording an
            // unconfirmed placement for it would be a false alarm.
            Self::put(result, "placementAttempted", Value::Bool(true));
            let order = venue.create_order(symbol, "limit", side, amount, price, &params).await?;
            Self::put(result, "orderId", Value::Str(self.string_at(&order, "id", "").into()));
            return Ok(order);
        }
        if !self.bool_at(options, "allowMarketOrders", false) {
            // A market order is an unbounded price, and switching to one on a
            // caller's behalf is exactly the decision they did not delegate.
            return Err(ExchangeError::new(
                "NotSupported",
                "OrderRouter: venue cannot do IOC and allowMarketOrders was not set",
            ));
        }
        // A market order and a notional cap cannot both be honoured. assertUnderCap valued this order
        // at the plan's LIMIT price, and the call below sends no price at all: the venue fills wherever
        // the book is, which is the one thing the cap exists to bound. Passing the check and then
        // removing the price it was computed from is a cap that silently disappears, which by this
        // file's own rule is not a cap. So the two options are refused together.
        if self.number_at(options, "maxNotionalUsd", self.max_notional_usd) > 0.0 {
            return Err(ExchangeError::new("NotSupported", "OrderRouter: allowMarketOrders cannot be honoured under a maxNotionalUsd cap, because a market order has no price to check"));
        }
        Self::put(result, "placementAttempted", Value::Bool(true));
        // Price 0 stands for "no price", which is what a market order carries.
        let order = venue.create_order(symbol, "market", side, amount, 0.0, order_params).await?;
        Self::put(result, "orderId", Value::Str(self.string_at(&order, "id", "").into()));
        Ok(order)
    }

    /// Rests a limit order, then cancels it on timeout and ALWAYS re-reads it,
    /// because a cancel and a fill can cross.
    #[allow(clippy::too_many_arguments)]
    async fn place_protected_limit(
        &self,
        venue: &V,
        step: &Value,
        symbol: &str,
        side: &str,
        amount: f64,
        price: f64,
        order_params: &Value,
        options: &Value,
        report: &mut Value,
        result: &mut Value,
    ) -> RouterResult<Value> {
        let timeout_ms = self.number_at(options, "orderTimeoutMs", 20000.0);
        let poll_interval_ms = self.number_at(options, "pollIntervalMs", 1000.0);
        Self::put(result, "placementAttempted", Value::Bool(true));
        let mut order = venue.create_order(symbol, "limit", side, amount, price, order_params).await?;
        let order_id = self.string_at(&order, "id", "");
        // Before the first poll, the first sleep and the first thing that can go
        // wrong: from here on the caller can always name what is resting.
        Self::put(result, "orderId", Value::Str(order_id.clone().into()));
        let mut waited = 0.0;
        while waited < timeout_ms {
            let status = self.string_at(&order, "status", "");
            if status == "closed" || status == "canceled" {
                return Ok(order);
            }
            tokio::time::sleep(std::time::Duration::from_millis(poll_interval_ms.max(0.0) as u64)).await;
            waited += poll_interval_ms;
            order = venue.fetch_order(&order_id, symbol).await?;
        }
        let final_status = self.string_at(&order, "status", "");
        if final_status == "closed" || final_status == "canceled" {
            // The venue ended it on the last poll — an expiry, a self-trade
            // prevention, a post-only rejection of the remainder. Cancelling an
            // order the venue already closed throws, and the partial fill this
            // order carries is real: dropping it would hide a live position from
            // the report AND from the unwind plan built out of it.
            return Ok(order);
        }
        if venue.cancel_order(&order_id, symbol).await.is_err() {
            // The order may still be live. Reporting a fill we did not observe
            // would be a lie, and continuing to the next hop on top of an
            // unknown position is worse.
            self.record_open_order(report, &self.string_at(step, "exchangeId", ""), symbol, &order_id, "cancel_failed");
            return Err(exchange_error(
                "OrderRouter: cancelOrder failed and an order is left OPEN, refusing to proceed",
            ));
        }
        // ALWAYS re-read after a cancel: the cancel and the fill can cross, and
        // the observed order is the only authority on what actually happened.
        venue.fetch_order(&order_id, symbol).await
    }

    /// Reads a placed order into the step result: the fill, the direction, the
    /// fee netting and the status.
    #[allow(clippy::too_many_arguments)]
    async fn settle_order_into_result(
        &self,
        order: &Value,
        step: &Value,
        result: &mut Value,
        venue: &V,
        symbol: &str,
        exchange_id: &str,
        amount: f64,
        price: f64,
        report: &mut Value,
        strategy: &str,
    ) {
        let mut order = order.clone();
        // "The venue said zero" and "the venue said nothing" are different facts
        // and used to produce the same number. A venue that omits `filled`
        // yielded 0, reconciliation read that as nothing_filled and halted the
        // route — while a real position sat on a real venue. So presence is
        // tested, not the value.
        let order_id = self.string_at(result, "orderId", "");
        if !self.has_number_at(&order, "filled") && !order_id.is_empty() {
            // One re-read, exactly as place_protected_limit already does after
            // its poll. The immediate path never did, so it could only ever
            // fabricate.
            order = self.refetch_order(venue, &order_id, symbol, order.clone()).await;
        }
        // An order the venue explicitly calls open is RESTING, and on this path
        // it must not be: place_immediate_order asked for immediate-or-cancel, so
        // a venue that silently dropped the timeInForce param has left a plain
        // limit order sitting on the book. Recording it and walking on was not
        // enough — the next hop then trades on top of a position that keeps
        // growing behind it, is sized from a fill that is already out of date, and
        // the leftover order is still live after the route has ended and nobody is
        // watching it. So it is cancelled and re-read here, exactly as
        // place_protected_limit does on its timeout path.
        let mut resting_cancel_failed = false;
        if strategy != "limit_protected" && self.string_at(&order, "status", "") == "open" && !order_id.is_empty() {
            if venue.cancel_order(&order_id, symbol).await.is_err() {
                // The order may still be live and its fill can still move, so
                // whatever this step reports below is a snapshot that is already
                // stale. The status is downgraded after the amounts are filled in,
                // not here: a cost the venue DID report is a fact, and
                // build_unwind_plan subtracts it.
                resting_cancel_failed = true;
            } else {
                // ALWAYS re-read after a cancel: the cancel and the fill can
                // cross, and the observed order is the only authority on what
                // actually happened.
                order = self.refetch_order(venue, &order_id, symbol, order.clone()).await;
            }
        }
        let filled_known = self.has_number_at(&order, "filled");
        let filled = self.number_at(&order, "filled", 0.0);
        let average_known = self.has_number_at(&order, "average") || self.has_number_at(&order, "price");
        let mut average = self.number_at(&order, "average", 0.0);
        if average <= 0.0 {
            average = self.number_at(&order, "price", 0.0);
        }
        if average <= 0.0 {
            average = price;
        }
        let cost_known = self.has_number_at(&order, "cost");
        let mut cost = self.number_at(&order, "cost", 0.0);
        if cost <= 0.0 {
            cost = filled * average;
        }
        let side = self.string_at(step, "side", "");
        Self::put(result, "filledAmount", Value::Float(filled));
        Self::put(result, "averagePrice", Value::Float(average));
        Self::put(result, "cost", Value::Float(cost));
        // Companion flags, per the file's own "was it known" rule. A false here
        // means the number beside it is this class's best guess, not the venue's
        // answer. This port omitted all three, so a caller reading a Rust report
        // could not tell a venue's figure from a fallback.
        Self::put(result, "filledKnown", Value::Bool(filled_known));
        Self::put(result, "averageKnown", Value::Bool(average_known));
        Self::put(result, "costKnown", Value::Bool(cost_known));
        if side == "buy" {
            Self::put(result, "inAsset", Value::Str(self.string_at(step, "quote", "").into()));
            Self::put(result, "inAmount", Value::Float(cost));
            Self::put(result, "outAsset", Value::Str(self.string_at(step, "base", "").into()));
            Self::put(result, "outAmount", Value::Float(filled));
        } else {
            Self::put(result, "inAsset", Value::Str(self.string_at(step, "base", "").into()));
            Self::put(result, "inAmount", Value::Float(filled));
            Self::put(result, "outAsset", Value::Str(self.string_at(step, "quote", "").into()));
            Self::put(result, "outAmount", Value::Float(cost));
        }
        // Net the taker fee out of what is actually CARRIED FORWARD, when the
        // venue charged it in the asset this step produced. filled and cost are
        // gross of fees — the manual says so — so a venue taking its cut in the
        // acquired asset credits less than `filled`, and sizing the next hop (or
        // an unwind) on the gross figure orders more than the wallet holds. Fees
        // in any OTHER currency are left alone: they do not reduce what this hop
        // hands to the next one.
        let out_asset = self.string_at(result, "outAsset", "");
        let fee_cost = self.order_fee_in_asset(&order, &out_asset);
        Self::put(result, "feeCost", Value::Float(fee_cost));
        Self::put(result, "feeCurrency", Value::Str(out_asset.into()));
        if fee_cost > 0.0 {
            let gross = self.number_at(result, "outAmount", 0.0);
            let mut net = gross - fee_cost;
            if net < 0.0 {
                net = 0.0;
            }
            Self::put(result, "grossOutAmount", Value::Float(gross));
            Self::put(result, "outAmount", Value::Float(net));
        }
        if !filled_known {
            // Refuse to reconcile on a fabricated fill: halting on an unknown
            // quantity is recoverable, sizing the next hop from an invented
            // number is not.
            Self::put(result, "status", Value::Str("outcome_unknown".into()));
            self.record_open_order(report, exchange_id, symbol, &self.string_at(result, "orderId", ""), "fill_unconfirmed");
            // An order WAS placed, and this is exactly the path where knowing
            // that matters most. Counted here, as in the other five ports.
            Self::put(report, "ordersPlaced", Value::Float(self.number_at(report, "ordersPlaced", 0.0) + 1.0));
            return;
        }
        // No halt on an unknown PRICE. This port had an extra `price_unconfirmed`
        // branch that no other has: a fill whose average or cost the venue did
        // not report falls back to the order's `price`, then to the limit price,
        // and is flagged above rather than stopping the route. The reference
        // halts on an unknown FILL — an invented quantity is what makes the next
        // hop unsafe — and reports an estimated price as an estimate.
        if filled <= 0.0 {
            Self::put(result, "status", Value::Str("unfilled".into()));
        } else if filled >= amount * (1.0 - TOLERANCE) {
            Self::put(result, "status", Value::Str("filled".into()));
        } else {
            Self::put(result, "status", Value::Str("partial".into()));
        }
        if resting_cancel_failed {
            // A resting order this class could not cancel is the worst outcome
            // there is: it can still fill, in full, after the route has returned.
            // Sizing the next hop on the fill recorded above would trade against a
            // position that is still moving, so the step is marked unknown and
            // execute_sequential stops here.
            Self::put(result, "status", Value::Str("outcome_unknown".into()));
            self.record_open_order(report, exchange_id, symbol, &self.string_at(result, "orderId", ""), "cancel_failed");
        } else if self.string_at(&order, "status", "") == "open" {
            // Cancelled — or on the limit_protected path, cancelled by
            // place_protected_limit — and the venue STILL calls it open. The order
            // is live whatever this class asked for, so the same rule applies:
            // report it, and refuse to size anything downstream from a fill that
            // can still grow.
            Self::put(result, "status", Value::Str("outcome_unknown".into()));
            self.record_open_order(report, exchange_id, symbol, &self.string_at(result, "orderId", ""), "still_open");
        }
        Self::put(report, "ordersPlaced", Value::Float(self.number_at(report, "ordersPlaced", 0.0) + 1.0));
    }
}


impl<V: RouterVenue> OrderRouter<V> {
    /// Places one step, re-placing it up to `options["retryFailedSteps"]` times
    /// when — and ONLY when — the venue definitively rejected it.
    async fn place_step_with_retry(
        &self,
        step: &Value,
        venues: &std::collections::BTreeMap<String, V>,
        options: &Value,
        usd_rates: &Value,
        strategy: &str,
        report: &mut Value,
    ) -> Value {
        let max_retries = self.number_at(options, "retryFailedSteps", 0.0);
        let retry_delay_ms = self.number_at(options, "retryDelayMs", DEFAULT_RETRY_DELAY_MS);
        let mut attempt = 0.0f64;
        loop {
            let mut attempted = step.clone();
            Self::put(&mut attempted, "attempt", Value::Float(attempt));
            let result = self.place_step(&attempted, venues, options, usd_rates, strategy, report).await;
            let status = self.string_at(&result, "status", "");
            // "failed" is the ONLY retryable outcome, and the distinction is the whole safety
            // argument. A failed step was refused by the venue: nothing was placed, so placing
            // it again cannot double-fill. An "outcome_unknown" step may ALREADY be a live
            // position that simply could not be read back, and re-placing that is precisely the
            // double-fill this class exists to prevent. It is never retried, at any setting.
            if status != "failed" || attempt >= max_retries {
                return result;
            }
            attempt += 1.0;
            if retry_delay_ms > 0.0 {
                tokio::time::sleep(std::time::Duration::from_millis(retry_delay_ms.max(0.0) as u64)).await;
            }
        }
    }

    /// Hands the caller's `onStep` hook one finished step and returns its
    /// verdict, treating any failure of the hook as "no opinion".
    ///
    /// `options` is taken, and deliberately unused, so that this method reads
    /// the same as the other five ports at every call site. In THIS port the
    /// hook itself lives on the router (see `OnStepHook`), because `Value`
    /// cannot carry a closure.
    fn call_on_step(
        &self,
        options: &Value,
        report: &mut Value,
        result: &Value,
        reconciliation: &Value,
        step_index: usize,
        steps_total: usize,
    ) -> String {
        let _ = options;
        let hook = match &self.on_step {
            Some(found) => Arc::clone(found),
            None => return String::new(),
        };
        let mut event = HashMap::new();
        event.insert("planId".to_string(), Value::Str(self.string_at(report, "planId", "").into()));
        event.insert("stepIndex".to_string(), Value::Float(step_index as f64));
        event.insert("hopIndex".to_string(), Value::Float(self.number_at(result, "hopIndex", 0.0)));
        event.insert("legIndex".to_string(), Value::Float(self.number_at(result, "legIndex", 0.0)));
        event.insert("exchangeId".to_string(), Value::Str(self.string_at(result, "exchangeId", "").into()));
        event.insert("symbol".to_string(), Value::Str(self.string_at(result, "symbol", "").into()));
        event.insert("side".to_string(), Value::Str(self.string_at(result, "side", "").into()));
        event.insert("status".to_string(), Value::Str(self.string_at(result, "status", "").into()));
        event.insert("requestedAmount".to_string(), Value::Float(self.number_at(result, "requestedAmount", 0.0)));
        event.insert("filledAmount".to_string(), Value::Float(self.number_at(result, "filledAmount", 0.0)));
        event.insert("outAsset".to_string(), Value::Str(self.string_at(result, "outAsset", "").into()));
        event.insert("outAmount".to_string(), Value::Float(self.number_at(result, "outAmount", 0.0)));
        event.insert("orderId".to_string(), Value::Str(self.string_at(result, "orderId", "").into()));
        event.insert("clientOrderId".to_string(), Value::Str(self.string_at(result, "clientOrderId", "").into()));
        event.insert("errorCode".to_string(), Value::Str(self.string_at(result, "errorCode", "").into()));
        event.insert("attempt".to_string(), Value::Float(self.number_at(result, "attempt", 0.0)));
        event.insert("reconciliation".to_string(), reconciliation.clone());
        event.insert("ordersPlaced".to_string(), Value::Float(self.number_at(report, "ordersPlaced", 0.0)));
        event.insert("halted".to_string(), Value::Bool(self.bool_at(report, "halted", false)));
        event.insert("haltReason".to_string(), Value::Str(self.string_at(report, "haltReason", "").into()));
        event.insert("stepsTotal".to_string(), Value::Float(steps_total as f64));
        event.insert("stepsRemaining".to_string(), Value::Float((steps_total - (step_index + 1)) as f64));
        let event = Value::Map(event);
        // A hook that PANICS must NOT take the run with it — the Rust form of the try/catch
        // the other ports use, and of Go's defer/recover. Everything placed so far is recorded
        // in this report, and losing it to a panic raised by observability code would destroy
        // the only account of orders that are already live. `catch_unwind` is the right tool
        // here and only here: the hook is caller code we make no assumptions about, it is
        // handed an owned event and shares no mutable state with the router (hence
        // `AssertUnwindSafe`), and the run continues afterwards as if it had no opinion.
        // It does NOT contain an abort — a panic=abort profile takes the process down, which
        // no language-level construct in any of the six ports can prevent.
        let verdict = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(&event)));
        match verdict {
            Ok(spoken) => {
                if spoken == "halt" {
                    return "halt".to_string();
                }
                String::new()
            }
            Err(_) => {
                // Rust panics carry no error TYPE to name, unlike the class name the other
                // five ports report, so the code is a fixed "panic".
                self.record_error(
                    report,
                    step_index as f64,
                    &self.string_at(result, "exchangeId", ""),
                    &self.string_at(result, "symbol", ""),
                    "on_step_hook_failed:panic",
                );
                String::new()
            }
        }
    }
}
