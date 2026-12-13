// ---------------------------------------------------------------------------
// PURE: build_unwind_plan
// ---------------------------------------------------------------------------

impl<V: RouterVenue> OrderRouter<V> {
    /// Accumulates a signed amount into the (exchangeId, asset) position list,
    /// appending in first-seen order.
    ///
    /// `produced` is true when this step PRODUCED the asset, which is the only
    /// kind of step an unwind can reverse.
    fn add_position(
        &self,
        positions: &mut Vec<Value>,
        exchange_id: &str,
        asset: &str,
        amount: f64,
        source: &Value,
        produced: bool,
    ) {
        for position in positions.iter_mut() {
            let same_venue = self.string_at(position, "exchangeId", "") == exchange_id;
            let same_asset = self.string_at(position, "asset", "") == asset;
            if same_venue && same_asset {
                let running = self.number_at(position, "amount", 0.0) + amount;
                Self::put(position, "amount", Value::Float(running));
                let existing = self.dict_at(position, "source");
                let empty = existing.as_map().map(|m| m.is_empty()).unwrap_or(true);
                if produced && empty {
                    Self::put(position, "source", source.clone());
                }
                return;
            }
        }
        // The source must be the step that PRODUCED the asset, never one that
        // consumed it: reversing a step that spent your USDT would sell the
        // wrong side of the wrong market. Walking the results backwards, the
        // first producing step seen is the last one that ran, which is exactly
        // the order an unwind undoes first.
        let initial_source =
            if produced { source.clone() } else { Value::Map(HashMap::new()) };
        let mut entry = HashMap::new();
        entry.insert("exchangeId".into(), Value::Str(exchange_id.to_string().into()));
        entry.insert("asset".into(), Value::Str(asset.to_string().into()));
        entry.insert("amount".into(), Value::Float(amount));
        entry.insert("source".into(), initial_source);
        positions.push(Value::Map(entry));
    }

    /// Given a halted execution report, computes the reverse orders that sell
    /// each stranded residual back toward the original from-asset, on the venue
    /// that actually holds it. PURE — no I/O.
    ///
    /// NEVER automatic: the result carries `requiresConfirmation` and nothing in
    /// this class executes it.
    pub fn build_unwind_plan(&self, report: &Value) -> Value {
        let from_asset = self.string_at(report, "from", "");
        let to_asset = self.string_at(report, "to", "");
        let slippage_bps = self.number_at(report, "slippageBps", DEFAULT_SLIPPAGE_BPS);
        let results = self.list_at(report, "steps");
        // Net position per (exchangeId, asset). Held in a VECTOR rather than a
        // map because the output order must be identical in six languages and
        // map iteration order is not.
        let mut positions: Vec<Value> = Vec::new();
        for result in results.iter().rev() {
            let exchange_id = self.string_at(result, "exchangeId", "");
            let out_asset = self.string_at(result, "outAsset", "");
            let out_amount = self.number_at(result, "outAmount", 0.0);
            if !out_asset.is_empty() && out_amount > 0.0 {
                self.add_position(&mut positions, &exchange_id, &out_asset, out_amount, result, true);
            }
            let in_asset = self.string_at(result, "inAsset", "");
            let in_amount = self.number_at(result, "inAmount", 0.0);
            if !in_asset.is_empty() && in_amount > 0.0 {
                // What a later hop consumed on this venue is not a residual.
                // Netting is per venue: assets sitting on a venue the route
                // never spent them on stay stranded, because this class never
                // moves funds between venues.
                self.add_position(&mut positions, &exchange_id, &in_asset, -in_amount, result, false);
            }
        }
        let mut steps: Vec<Value> = Vec::new();
        let mut unresolved: Vec<Value> = Vec::new();
        let mut residual_count = 0i64;
        for position in &positions {
            let asset = self.string_at(position, "asset", "");
            let amount = self.number_at(position, "amount", 0.0);
            let exchange_id = self.string_at(position, "exchangeId", "");
            if amount <= 0.0 {
                continue;
            }
            if asset == from_asset {
                // Already home.
                continue;
            }
            residual_count += 1;
            let source = self.dict_at(position, "source");
            let symbol = self.string_at(&source, "symbol", "");
            let source_side = self.string_at(&source, "side", "");
            let mut price = self.number_at(&source, "averagePrice", 0.0);
            if price <= 0.0 {
                price = self.number_at(&source, "expectedPrice", 0.0);
            }
            if symbol.is_empty() || (source_side != "buy" && source_side != "sell") {
                unresolved.push(Self::unresolved_entry(&exchange_id, &asset, amount, "no_source_market"));
                continue;
            }
            if price <= 0.0 {
                unresolved.push(Self::unresolved_entry(&exchange_id, &asset, amount, "no_price"));
                continue;
            }
            // Reverse the order that created the residual: a buy left you
            // holding base, so sell it back; a sell left you holding quote, so
            // buy the base back with it.
            //
            // The counter asset is whatever the reversed order gives back, which
            // is exactly what the original order spent.
            let counter_asset = self.string_at(&source, "inAsset", "");
            let side;
            let unwind_amount;
            let market_base;
            let market_quote;
            if source_side == "buy" {
                side = "sell";
                market_base = self.string_at(&source, "outAsset", "");
                market_quote = self.string_at(&source, "inAsset", "");
            } else {
                side = "buy";
                market_base = self.string_at(&source, "inAsset", "");
                market_quote = self.string_at(&source, "outAsset", "");
            }
            // The limit price comes FIRST, because the buy below is sized on it.
            let limit_price = if side == "buy" {
                price * (1.0 + slippage_bps / 10000.0)
            } else {
                price * (1.0 - slippage_bps / 10000.0)
            };
            if side == "buy" {
                // Size the buy on the price it is actually PLACED at, not on the
                // expected price. A residual of 44.5 USDT sized at 0.089 is 500
                // DOGE, but the order goes out at 0.0892225 and would need 44.61
                // USDT to fill - 0.11 more than the venue holds. The venue rejects
                // it for insufficient funds, or fills it partially and leaves the
                // rest of the stranded money stranded. Dividing by limit_price
                // spends at most the residual.
                unwind_amount = amount / limit_price;
            } else {
                unwind_amount = amount;
            }
            let mut step = HashMap::new();
            step.insert("stepIndex".into(), Value::Float(steps.len() as f64));
            step.insert("exchangeId".into(), Value::Str(exchange_id.clone().into()));
            step.insert("symbol".into(), Value::Str(symbol.into()));
            step.insert("side".into(), Value::Str(side.to_string().into()));
            // base and quote are carried so that an unwind plan can be fed
            // straight back into check_execution_plan_safety: unwinding is
            // trading, and it is subject to the same 25 USD cap.
            step.insert("base".into(), Value::Str(market_base.into()));
            step.insert("quote".into(), Value::Str(market_quote.into()));
            step.insert("asset".into(), Value::Str(asset.clone().into()));
            step.insert("counterAsset".into(), Value::Str(counter_asset.clone().into()));
            step.insert("amount".into(), Value::Float(unwind_amount));
            step.insert("expectedPrice".into(), Value::Float(price));
            step.insert("limitPrice".into(), Value::Float(limit_price));
            // Notional at the price the order is actually placed at: this plan is
            // fed back into check_execution_plan_safety, and a cap that was
            // checked against the expected price under-counts what the buy above
            // really spends.
            step.insert(
                "notionalQuote".into(),
                Value::Float(unwind_amount * limit_price),
            );
            step.insert("reachesFrom".into(), Value::Bool(counter_asset == from_asset));
            step.insert("isDestination".into(), Value::Bool(asset == to_asset));
            steps.push(Value::Map(step));
        }
        let mut plan = HashMap::new();
        plan.insert("from".into(), Value::Str(from_asset.into()));
        plan.insert("to".into(), Value::Str(to_asset.into()));
        plan.insert("halted".into(), Value::Bool(self.bool_at(report, "halted", false)));
        plan.insert("haltReason".into(), Value::Str(self.string_at(report, "haltReason", "").into()));
        plan.insert("residualCount".into(), Value::Float(residual_count as f64));
        plan.insert("requiresConfirmation".into(), Value::Bool(true));
        plan.insert("automatic".into(), Value::Bool(false));
        plan.insert("steps".into(), Value::List(steps));
        plan.insert("unresolved".into(), Value::List(unresolved));
        Value::Map(plan)
    }

    fn unresolved_entry(exchange_id: &str, asset: &str, amount: f64, reason: &str) -> Value {
        let mut entry = HashMap::new();
        entry.insert("exchangeId".into(), Value::Str(exchange_id.to_string().into()));
        entry.insert("asset".into(), Value::Str(asset.to_string().into()));
        entry.insert("amount".into(), Value::Float(amount));
        entry.insert("reason".into(), Value::Str(reason.to_string().into()));
        Value::Map(entry)
    }
}
