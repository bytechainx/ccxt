// ---------------------------------------------------------------------------
// entry point
// ---------------------------------------------------------------------------

/// Runs the OrderRouter suite. Returns the number of checks that passed.
pub fn run() -> Result<usize, String> {
    let f = fixture()?;
    let r = router()?;
    let mut passed = 0usize;
    let checks: Vec<(&str, Box<dyn Fn() -> Result<(), String>>)> = vec![
        ("fixture: buildExecutionPlan", Box::new(|| fixture_build_execution_plan(&router()?, &fixture()?))),
        ("fixture: buildExecutionPlan is deterministic and does not mutate its input", Box::new(|| fixture_plan_is_deterministic(&router()?, &fixture()?))),
        ("fixture: checkExecutionPlanSafety", Box::new(|| fixture_check_execution_plan_safety(&router()?, &fixture()?))),
        ("fixture: reconcileExecutionStep", Box::new(|| fixture_reconcile_execution_step(&router()?, &fixture()?))),
        ("fixture: a sequence of reconciliations on one hop", Box::new(|| fixture_reconcile_sequence(&router()?, &fixture()?))),
        ("fixture: buildUnwindPlan", Box::new(|| fixture_build_unwind_plan(&router()?, &fixture()?))),
        ("a buy-side unwind order never spends more quote than the residual actually holds", Box::new(|| unwind_buy_is_fundable(&router()?, &fixture()?))),
        ("fixture: numberAt reads one number grammar in all six languages", Box::new(|| fixture_number_at(&router()?, &fixture()?))),
        ("fixture: formatNumber spells one number one way in all six languages", Box::new(|| fixture_format_number(&router()?, &fixture()?))),
        ("fixture: a fee in the acquired asset resizes what the next hop is sized on", Box::new(|| fixture_fee_netting(&router()?, &fixture()?))),
        ("constructor: the service is public, and maxNotionalUsd is an opt-in guardrail at any size", Box::new(constructor_guards)),
        ("userAgent is sent as User-Agent only when configured", Box::new(user_agent_is_sent_only_when_configured)),
        ("a hand-built plan carrying only the required fields is executable", Box::new(|| a_hand_built_plan_with_only_the_required_fields_is_executable(&router()?))),
        ("the derived limit price and notional follow amount and expectedPrice", Box::new(|| derived_limit_price_and_notional_follow_amount_and_expected_price(&router()?))),
        ("the limit price sits on the side that costs you, and only there", Box::new(|| limit_price_side(&router()?))),
        ("an empty plan is not a safe plan", Box::new(|| empty_plan_is_not_safe(&router()?))),
        ("a cap that IS set binds exactly, at whatever size, and includes the slippage", Box::new(|| a_cap_that_is_set_binds_exactly(&router()?))),
        ("with no cap set, no notional check runs at all", Box::new(|| with_no_cap_no_notional_check_runs(&router()?))),
        ("a per-call cap overrides the client-level one, in both directions", Box::new(a_per_call_cap_overrides_the_client_one)),
        ("USDT is not assumed to be one dollar, and an unvaluable step blocks only under a cap", Box::new(|| usdt_is_not_a_dollar(&router()?))),
        ("a route that does not match the question asked is refused", Box::new(|| refuses_incoherent_routes(&router()?))),
        ("formatNumber never emits exponent notation", Box::new(|| format_number_never_uses_exponents(&router()?))),
        ("fetchRoute builds a deterministic query", Box::new(|| route_url_is_deterministic(&router()?))),
        ("the query escaping is encodeURIComponent's, not form-urlencoded's", Box::new(|| encode_uri_component_matches_javascript(&router()?))),
        ("a route carrying balances is POSTed, and the holdings never appear in the url", Box::new(|| route_body_carries_the_holdings_and_the_url_never_does(&router()?))),
        ("a fee the router already subtracted is not subtracted a second time", Box::new(|| fee_is_not_subtracted_twice(&router()?))),
        ("a router that ignored the balances is caught, including when the wallet is empty", Box::new(|| balances_echo_is_verified(&router()?))),
        ("streamUrl upgrades the scheme, and close codes keep the REST vocabulary", Box::new(|| stream_url_and_close_codes(&router()?))),
        ("balances accept the shape a caller actually writes", Box::new(|| balances_shapes(&router()?))),
        ("plan-shaping options with a built plan are refused, not ignored", Box::new(|| plan_shaping_refused(&router()?))),
        ("execute: a rehearsal is asked for by dryRun and places nothing", Box::new(|| dry_run_places_nothing(&router()?))),
        ("options.live is refused, not ignored: the old knob cannot silently place orders", Box::new(|| live_option_is_refused(&router()?))),
        ("watchRoute applies the same venue filter fetchRoute does", Box::new(|| stream_url_applies_the_venue_filter(&router()?))),
        ("joinBalances spells an unqualified holding without a leading dot", Box::new(|| join_balances_separator(&router()?))),
        ("execute: an unknown strategy is refused even in dry run", Box::new(|| an_unknown_strategy_is_refused_even_in_dry_run(&router()?))),
        ("execute: sequential places IOC limit orders in plan order", Box::new(|| sequential_places_and_fills(&router()?))),
        ("execute: a failure BEFORE dispatch records no open order", Box::new(|| a_failure_before_dispatch_records_no_open_order(&router()?))),
        ("execute: a createOrder that times out is outcome-unknown, not a plain failure", Box::new(|| a_timeout_is_outcome_unknown_not_a_plain_failure(&router()?))),
        ("execute: a definite rejection stays a plain failure and reports no open order", Box::new(|| a_definite_rejection_stays_a_plain_failure(&router()?))),
        ("execute: a throttled request is a plain failure, not a possibly-live order", Box::new(|| a_rate_limit_rejection_is_a_plain_failure(&router()?))),
        ("execute: limit_protected refuses a non-positive pollIntervalMs before placing anything", Box::new(|| limit_protected_refuses_a_zero_poll_interval(&router()?))),
        ("execute: a fill that stays unknown after the re-read halts instead of guessing", Box::new(|| a_fill_that_stays_unknown_halts_instead_of_guessing(&router()?))),
        ("execute: refuses to go live above a cap the caller set", Box::new(|| execute_refuses_to_go_live_above_the_cap(&router()?))),
        ("execute: the same trade goes through when nobody asked for a cap", Box::new(|| execute_places_the_same_trade_with_no_cap(&router()?))),
        ("execute: a resting order is cancelled, and a cancel that fails halts the route", Box::new(|| a_resting_order_is_cancelled(&router()?))),
        ("execute: a throw after createOrder still reports the id and an open order", Box::new(|| a_known_order_id_survives_a_throw_after_create(&router()?))),
        ("execute: a spend the venue DID report survives an unknown fill", Box::new(|| a_reported_spend_survives_an_unknown_fill(&router()?))),
        ("execute: a report is summarised in the assets it names, not across currencies", Box::new(|| a_report_is_summarised_in_the_assets_it_names(&router()?))),
        ("execute: a plan carries its age, and a stale one is refused only when asked", Box::new(|| plan_age_is_reported_and_refused_only_when_asked(&router()?))),
        ("execute: a market order and a notional cap are refused together", Box::new(|| a_market_order_and_a_cap_are_refused_together(&router()?))),
        ("execute: atomic_ish demands the whole route pre-funded", Box::new(|| atomic_ish_demands_the_whole_route_prefunded(&router()?))),
        ("execute: best_effort demands both of its acknowledgements", Box::new(|| best_effort_demands_its_acknowledgements(&router()?))),
        ("execute: a live plan with no identity is refused, and an idempotencyKey supplies one", Box::new(|| live_requires_an_identity(&router()?))),
        ("execute: no clientOrderId is injected, and a caller-supplied one travels untouched", Box::new(|| client_order_id_is_never_injected(&router()?))),
        ("execute: the same plan is refused on a second live execution unless the caller opts in", Box::new(|| reexecution_is_refused(&router()?))),
        ("execute: a dry run never consumes a plan, and a halted live run always does", Box::new(|| a_dry_run_does_not_consume_a_plan(&router()?))),
        ("execute: onStep sees every step and can stop the route", Box::new(on_step_sees_every_step_and_can_stop_the_route)),
        ("execute: an onStep that panics is recorded, and does not take the run down with it", Box::new(an_on_step_that_panics_is_recorded_and_does_not_take_the_run_down)),
        ("execute: onStep can only narrow — it cannot resume a route the reconciliation already halted", Box::new(on_step_can_only_narrow_and_cannot_resume_a_halted_route)),
        ("execute: retryFailedSteps re-places a rejected step under a NEW client order id, and never retries an unknown outcome", Box::new(retry_replaces_under_a_new_id_and_never_retries_an_unknown_outcome)),
        ("execute: the re-execution ledger is bounded, evicts oldest-first, and re-allows an evicted plan", Box::new(|| the_ledger_is_bounded(&router()?))),
    ];
    let _ = (&f, &r);
    for (name, check) in checks {
        match check() {
            Ok(()) => {
                println!("ok   {name}");
                passed += 1;
            }
            Err(message) => return Err(format!("{name} — {message}")),
        }
    }
    Ok(passed)
}


#[cfg(test)]
mod tests {
    /// The whole cross-language contract, runnable without the generated
    /// exchange surface. `cargo test -p ccxt-base`.
    #[test]
    fn order_router_matches_the_shared_fixture() {
        match super::run() {
            Ok(passed) => assert!(passed > 0, "the suite ran no checks"),
            Err(message) => panic!("{message}"),
        }
    }
}
