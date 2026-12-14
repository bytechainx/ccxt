// [INPUT]: 依赖 ExchangeBase、BaseCore 与统一交易所数据类型
// [OUTPUT]: 提供派生交易所的解析、签名和错误处理接口及父级回退
// [POS]: 通过 include! 纳入 Exchange 的派生派发接口
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

/// The Go-style "interface" that every derived exchange implements. When
/// Exchange.ts calls `this.parseTicker(...)` (and similar), the transpiler
/// rewrites it to `self.derived().parse_ticker(...)`; that goes through
/// this trait's vtable to the derived exchange's override.
///
/// Default impls delegate to `derived_parent()` and return `Value::Null`
/// without one, so an unbound Exchange still compiles and runs.
pub trait DerivedExchange {
    /// The parent core of a subclass; each default below delegates to it, or returns Null without one.
    fn derived_parent(&self) -> Option<&impl crate::exchange_generated::ExchangeBase> {
        None::<&BaseCore>
    }
    /// The same parent for the `&mut self` slots (sign, handle_errors).
    fn derived_parent_mut(&mut self) -> Option<&mut impl crate::exchange_generated::ExchangeBase> {
        None::<&mut BaseCore>
    }
    // ── parsers (the dominant override surface) ──────────────────────────
    fn parse_ticker(
        &self,
        ticker: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_ticker(p, ticker, market)
        })
    }
    fn parse_trade(&self, trade: impl Into<Value>, market: Option<&crate::types::Market>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_trade(p, trade, market)
        })
    }
    fn parse_order(&self, order: impl Into<Value>, market: Option<&crate::types::Market>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_order(p, order, market)
        })
    }
    fn parse_market(&self, market: impl Into<Value>) -> Value {
        self.derived_parent()
            .map_or(Value::Null, |p| DerivedExchange::parse_market(p, market))
    }
    fn parse_ohlcv(&self, ohlcv: Value, market: Option<&crate::types::Market>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_ohlcv(p, ohlcv, market)
        })
    }
    fn parse_order_book(
        &self,
        ob: impl Into<Value>,
        symbol: Value,
        optional_args: &[Value],
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_order_book(p, ob, symbol, optional_args)
        })
    }
    fn parse_balance(&self, response: impl Into<Value>) -> Value {
        self.derived_parent()
            .map_or(Value::Null, |p| DerivedExchange::parse_balance(p, response))
    }
    fn parse_position(
        &self,
        position: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_position(p, position, market)
        })
    }
    fn parse_funding_rate(
        &self,
        rate: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_funding_rate(p, rate, market)
        })
    }
    fn parse_deposit(&self, tx: Value, currency: Option<&crate::types::Currency>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_deposit(p, tx, currency)
        })
    }
    fn parse_deposit_address(
        &self,
        addr: impl Into<Value>,
        currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_deposit_address(p, addr, currency)
        })
    }
    fn parse_last_price(
        &self,
        entry: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_last_price(p, entry, market)
        })
    }
    fn parse_withdrawal(&self, tx: Value, currency: Option<&crate::types::Currency>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_withdrawal(p, tx, currency)
        })
    }
    fn parse_ledger_entry(
        &self,
        entry: impl Into<Value>,
        currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_ledger_entry(p, entry, currency)
        })
    }
    fn parse_transfer(
        &self,
        transfer: impl Into<Value>,
        currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_transfer(p, transfer, currency)
        })
    }
    fn parse_currency(&self, currency: impl Into<Value>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_currency(p, currency)
        })
    }
    fn parse_bid_ask(
        &self,
        bidask: Value,
        price_key: Value,
        amount_key: Value,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_bid_ask(p, bidask, price_key, amount_key, market)
        })
    }
    fn parse_open_interest(
        &self,
        interest: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_open_interest(p, interest, market)
        })
    }
    fn parse_liquidation(
        &self,
        liquidation: Value,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_liquidation(p, liquidation, market)
        })
    }
    fn parse_funding_rate_history(
        &self,
        entry: Value,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_funding_rate_history(p, entry, market)
        })
    }
    fn parse_margin_modification(
        &self,
        data: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_margin_modification(p, data, market)
        })
    }
    fn parse_account(&self, account: impl Into<Value>) -> Value {
        self.derived_parent()
            .map_or(Value::Null, |p| DerivedExchange::parse_account(p, account))
    }
    fn parse_my_trade(
        &self,
        trade: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_my_trade(p, trade, market)
        })
    }
    fn parse_transaction(
        &self,
        transaction: impl Into<Value>,
        currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_transaction(p, transaction, currency)
        })
    }
    fn parse_borrow_interest(
        &self,
        info: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_borrow_interest(p, info, market)
        })
    }
    fn parse_adl_rank(
        &self,
        info: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_adl_rank(p, info, market)
        })
    }
    fn parse_income(&self, info: impl Into<Value>, market: Option<&crate::types::Market>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_income(p, info, market)
        })
    }
    fn parse_greeks(
        &self,
        greeks: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_greeks(p, greeks, market)
        })
    }
    fn parse_margin_mode(
        &self,
        margin_mode: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_margin_mode(p, margin_mode, market)
        })
    }
    fn parse_conversion(
        &self,
        conversion: impl Into<Value>,
        from_currency: Option<&crate::types::Currency>,
        to_currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_conversion(p, conversion, from_currency, to_currency)
        })
    }
    fn parse_borrow_rate(&self, info: Value, currency: Option<&crate::types::Currency>) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_borrow_rate(p, info, currency)
        })
    }
    fn parse_leverage(
        &self,
        leverage: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_leverage(p, leverage, market)
        })
    }
    fn parse_market_leverage_tiers(
        &self,
        info: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_market_leverage_tiers(p, info, market)
        })
    }
    fn parse_deposit_withdraw_fee(
        &self,
        fee: impl Into<Value>,
        currency: Option<&crate::types::Currency>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_deposit_withdraw_fee(p, fee, currency)
        })
    }
    fn create_expired_option_market(&self, symbol: Value) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::create_expired_option_market(p, symbol)
        })
    }
    /// Typed like `ExchangeBase::market`, whose dispatch hands the call here unchanged; the default is the parent's, else the base lookup.
    fn market(&self, symbol: &str) -> Result<crate::types::Market>
    where
        Self: crate::exchange_generated::ExchangeBase,
    {
        match self.derived_parent() {
            Some(p) => DerivedExchange::market(p, symbol),
            None => crate::exchange_generated::ExchangeBase::market_non_virtual(self, symbol),
        }
    }
    // ── prediction-tier parsers (overridden by prediction venues) ────────
    fn parse_prediction_trade(
        &self,
        trade: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_prediction_trade(p, trade, market)
        })
    }
    fn parse_prediction_order(
        &self,
        order: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_prediction_order(p, order, market)
        })
    }
    fn parse_prediction_position(
        &self,
        position: impl Into<Value>,
        market: Option<&crate::types::Market>,
    ) -> Value {
        self.derived_parent().map_or(Value::Null, |p| {
            DerivedExchange::parse_prediction_position(p, position, market)
        })
    }
    // ── signers / error handlers ─────────────────────────────────────────
    /// `nonce()` — the request timestamp. The base default is `seconds()`, but
    /// 47 venues override it (binance: `milliseconds() - timeDifference`), and
    /// without a slot here the override is invisible to any caller that reaches
    /// the base through a trait method — notably a pro Core, which finds
    /// `ExchangeBase::nonce` at deref step 0 and never looks at the REST
    /// parent's inherent one. Binance spot then signs its ws-api subscribe with
    /// a seconds timestamp and the venue answers -1130.
    fn nonce(&self) -> Value {
        self.derived_parent()
            .map_or(Value::Null, |p| DerivedExchange::nonce(p))
    }
    fn sign(&mut self, path: &str, optional_args: &[Value]) -> Value {
        self.derived_parent_mut().map_or(Value::Null, |p| {
            DerivedExchange::sign(p, path, optional_args)
        })
    }
    fn handle_errors(
        &mut self,
        code: Value,
        reason: Value,
        url: Value,
        method: Value,
        headers: Value,
        body: Value,
        response: Value,
        request_headers: Value,
        request_body: Value,
    ) -> Value {
        self.derived_parent_mut().map_or(Value::Null, |p| {
            DerivedExchange::handle_errors(
                p,
                code,
                reason,
                url,
                method,
                headers,
                body,
                response,
                request_headers,
                request_body,
            )
        })
    }
}
