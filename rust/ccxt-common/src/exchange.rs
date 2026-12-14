// Native Rust – Exchange base class.
//
// Methods BELOW the `METHODS BELOW THIS LINE ARE TRANSPILED FROM TYPESCRIPT`
// marker in `ts/src/base/Exchange.ts` are transpiled into
// `exchange_generated.rs` (opt-in behind the `transpiled-base` feature
// while the transpiler-port is in progress).
//
// Methods ABOVE the marker are hand-written here — they are the
// language-specific pieces that can't be transpiled:
//   • HTTP client (reqwest)
//   • Cryptographic primitives (HMAC-SHA256/512, SHA256/512, MD5)
//   • Base64/hex encoding, URL-encoding, JSON
//   • String utilities mirroring CCXT's `js/src/base/functions.ts`
//
// **Field layout.** The transpiler treats every field on Exchange as
// `Value` (Python/PHP-style dynamic typing). To stay compatible without
// fighting Rust's type system, every public field on `Exchange` is
// `crate::Value` — transpiled code can read/write them directly.
// Rust-typed runtime state (the HTTP client, the verbose flag, etc.)
// lives on the private `Internals` sub-struct.

#![allow(non_snake_case)]

use crate::raw_payload::emit_raw_response;
pub use crate::raw_payload::{RawPayload, RawResponseHook, RawResponseKind};
use crate::{ExchangeError, Result, Value};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use hmac::{Hmac, Mac};
use indexmap::IndexMap as HashMap;
use md5::Md5;
use sha1::Sha1;
use sha2::{Digest as Sha2Digest, Sha256, Sha384, Sha512};
use std::sync::Arc;

pub mod raw_http;
pub use raw_http::{RawHttpClient, RawHttpClientConfig, RawHttpRequest, RawHttpResponse};

/// Callback type used by derived exchanges to provide their `describe()` data.
pub type DescribeCallback = Arc<dyn Fn() -> Value + Send + Sync>;

// HTTP/JSON timing counters — accumulated by `fetch_typed`, read+reset
// by the CLI / benchmarks via `take_http_timings()`.
#[derive(Default)]
struct HttpTimings {
    http_nanos: u64,
    json_nanos: u64,
    http_calls: u64,
}

// One owner thread holds the three counters; a caller hands it an add and never
// waits, so there is no lock on the HTTP path. A read is ordered behind every
// add this thread already posted.
static TIMINGS: std::sync::LazyLock<crate::value::OwnerThread<HttpTimings>> =
    std::sync::LazyLock::new(|| {
        crate::value::OwnerThread::spawn("ccxt-http-timings", HttpTimings::default())
    });

fn timings_add(http_calls: u64, http_nanos: u64, json_nanos: u64) {
    TIMINGS.post(move |t| {
        t.http_calls += http_calls;
        t.http_nanos += http_nanos;
        t.json_nanos += json_nanos;
    });
}

tokio::task_local! {
    // URLs whose WS drive loop is active on the current task's call stack. A
    // spawned coroutine that does a nested `self.watch(sameUrl)` (bitvavo's
    // getBook, htx's snapshot req) must NOT start a second drive loop — that
    // would block the outer loop on a hash the outer loop is responsible for
    // resolving. Instead it just sends its subscribe frame and returns; the
    // outer loop processes the reply. Task-local so it survives task migration;
    // immutable, so a nested drive extends it with its own scope, not a lock.
    static WS_DRIVEN_URLS: Vec<String>;
}

/// Snapshot + reset the global HTTP/JSON timings. Returns
/// `(http_nanos, json_nanos, http_calls)` and zeroes them.
pub fn take_http_timings() -> (u64, u64, u64) {
    TIMINGS.run(|t| {
        (
            std::mem::take(&mut t.http_nanos),
            std::mem::take(&mut t.json_nanos),
            std::mem::take(&mut t.http_calls),
        )
    })
}

// ── Internals (Rust-typed runtime state, not exposed to transpiled code) ─────

// ── Rate limiter: one owner task, channel hand-off ──────────────────────────
// The leaky bucket is stateful and must serialize requests, so a single task
// owns it and every caller hands it a request and awaits the reply. No lock is
// held across the sleep and the bucket refill is never observed half-applied.
/// Synchronous admission for one REST request immediately before HTTP dispatch.
/// An error prevents dispatch. The caller owns the permit and accounting policy.
pub type RestSendHook = Arc<dyn Fn(&reqwest::Request) -> Result<()> + Send + Sync>;

pub struct ThrottleHandle {
    tx: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<ThrottleJob>>,
    rest_send_hook: Option<RestSendHook>,
    raw_response_hook: Option<RawResponseHook>,
    raw_ws_hook: Option<crate::pro::ws_client::RawWsHook>,
}

struct ThrottleJob {
    refill_rate: f64,
    capacity: f64,
    delay_ms: f64,
    cost: f64,
    reply: tokio::sync::oneshot::Sender<()>,
}

impl Default for ThrottleHandle {
    fn default() -> Self {
        ThrottleHandle {
            tx: std::sync::OnceLock::new(),
            rest_send_hook: None,
            raw_response_hook: None,
            raw_ws_hook: None,
        }
    }
}

impl ThrottleHandle {
    fn sender(&self) -> &tokio::sync::mpsc::UnboundedSender<ThrottleJob> {
        self.tx.get_or_init(|| {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ThrottleJob>();
            tokio::spawn(async move {
                let mut tokens: f64 = 0.0;
                let mut last_ms: i64 = 0;
                while let Some(job) = rx.recv().await {
                    let n = now_ms();
                    if last_ms == 0 {
                        last_ms = n;
                    }
                    tokens =
                        (tokens + job.refill_rate * (n - last_ms).max(0) as f64).min(job.capacity);
                    last_ms = n;
                    if tokens < 0.0 {
                        let wait = ((-tokens) / job.refill_rate).max(job.delay_ms);
                        tokio::time::sleep(std::time::Duration::from_millis(wait.ceil() as u64))
                            .await;
                        let n2 = now_ms();
                        tokens = (tokens + job.refill_rate * (n2 - last_ms).max(0) as f64)
                            .min(job.capacity);
                        last_ms = n2;
                    }
                    tokens -= job.cost;
                    let _ = job.reply.send(());
                }
            });
            tx
        })
    }

    /// Queues one request on the bucket's owner and returns once it has been
    /// served (which is what serializes concurrent callers on one instance).
    pub(crate) async fn wait(&self, refill_rate: f64, capacity: f64, delay_ms: f64, cost: f64) {
        let (reply, done) = tokio::sync::oneshot::channel::<()>();
        let job = ThrottleJob {
            refill_rate,
            capacity,
            delay_ms,
            cost,
            reply,
        };
        if self.sender().send(job).is_err() {
            return;
        }
        let _ = done.await;
    }

    pub(crate) fn set_raw_response_hook(&mut self, hook: Option<RawResponseHook>) {
        crate::pro::ws_client::RawWsHook::set(&mut self.raw_ws_hook, hook.clone());
        self.raw_response_hook = hook;
    }

    pub(crate) fn raw_response_hook(&self) -> Option<&RawResponseHook> {
        self.raw_response_hook.as_ref()
    }

    pub(crate) fn raw_ws_hook(&self) -> Option<&crate::pro::ws_client::RawWsHook> {
        self.raw_ws_hook.as_ref()
    }
}

/// 关闭与开启 raw hook 两条 REST 路径共用的响应体解码：剥离可选 UTF-8 BOM 并做有损 UTF-8 转换。
pub(crate) fn decode_rest_body(bytes: &[u8]) -> String {
    let stripped = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
    String::from_utf8_lossy(stripped).into_owned()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub struct Internals {
    pub http_client: Option<reqwest::Client>,
    /// `validateServerSsl` the cached `http_client` was built with, so a later flip rebuilds it.
    pub http_client_validates_ssl: bool,
    pub describe_cb: Option<DescribeCallback>,
    pub last_rest_ts: i64,
    pub headers: HashMap<String, String>,
    /// Leaky-bucket rate-limiter state, `(tokens, last_refill_ms)`, owned by one
    /// task so the `&self` async `throttle()` can serialize requests on one
    /// exchange instance without a lock. See `ThrottleHandle`.
    pub throttle: ThrottleHandle,
    /// Cached dispatch table built from `self.api`. Maps the snake-case
    /// implicit API name (e.g. `public_get_exchange_info`) to
    /// `(path, api_scope, http_verb, endpoint_config)`.
    pub implicit_api: HashMap<String, (String, Vec<String>, String, Value)>,
    /// Method names currently being dispatched to a derived override. Lets the
    /// async `dispatch_to_derived` default (in `ExchangeBase`) block recursion
    /// on a single method while allowing sibling dispatches. This is the only
    /// dispatch state left — virtual dispatch itself is now static (review #1),
    /// so there are no raw self-pointers to keep.
    pub dispatch_stack: Vec<String>,
    /// Last snake_case name that reached `call_dynamic_base`'s `_` arm and
    /// matched neither a dispatch arm nor an implicit-API endpoint. That arm
    /// must keep returning `Value::Null` (a static-request test may probe an
    /// optional name), but a dynamic re-entry from `fetchPaginatedCall*` /
    /// `fetchWebEndpoint` treats a miss as fatal — see
    /// `crate::exchange::call_dynamic_required`.
    pub dynamic_dispatch_miss: Option<String>,
    /// Typed views of `markets_by_id` / `currencies_by_id` / `currencies`, rebuilt only when the source map changes.
    pub typed_by_id: std::sync::Mutex<TypedByIdStores>,
}

/// A typed by-id store decoded once from one source dict: `rows[i]` holds the records of the
/// source's i-th id, so a lookup is one index probe and the keys are never copied.
pub struct TypedById<T> {
    source: Option<crate::value::Dict>,
    rows: Vec<Vec<T>>,
}

impl<T> Default for TypedById<T> {
    fn default() -> Self {
        TypedById {
            source: None,
            rows: Vec::new(),
        }
    }
}

#[derive(Default)]
pub struct TypedByIdStores {
    pub markets: Arc<TypedById<crate::types::Market>>,
    pub currencies: Arc<TypedById<crate::types::Currency>>,
    pub currencies_by_code: Arc<TypedById<crate::types::Currency>>,
}

impl<T> TypedById<T> {
    /// The records stored under exchange id `id` (several markets can share one id).
    pub fn records_by_id(&self, id: &str) -> Option<&[T]> {
        let index = self.source.as_ref()?.get_index_of(id)?;
        self.rows.get(index).map(Vec::as_slice)
    }
    fn is_from(&self, src: &Value) -> bool {
        match (&self.source, src) {
            (Some(a), Value::Dict(b)) => Arc::ptr_eq(a, b),
            (None, Value::Dict(_)) => false,
            (None, _) => true,
            _ => false,
        }
    }
    /// The shared store for `src`, decoded only when `src` is not the dict decoded last time.
    fn refresh(store: &mut Arc<Self>, src: &Value, decode: impl Fn(&Value) -> Vec<T>) -> Arc<Self> {
        if !store.is_from(src) {
            let source = match src {
                Value::Dict(d) => Some(Arc::clone(d)),
                _ => None,
            };
            let rows = source
                .as_deref()
                .map_or_else(Vec::new, |m| m.values().map(&decode).collect());
            *store = Arc::new(TypedById { source, rows });
        }
        Arc::clone(store)
    }
}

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

// `Internals` no longer holds raw pointers, so `Send`/`Sync` are auto-derived
// (its fields — `reqwest::Client`, `Arc<dyn Fn + Send + Sync>`,
// `ThrottleHandle`, maps, `Vec<String>` — are all thread-safe). No manual
// `unsafe impl` and no `PhantomPinned` are needed now that dispatch is static
// (review #1: thread safety is compiler-proven, not asserted).

// A cloned Exchange gets a fresh `Internals` — the http client and dispatch
// state are per-instance and must not be shared.
// Test-only callers (`clone_self`) only read `Value` fields off the copy.
impl Clone for Internals {
    fn clone(&self) -> Self {
        Internals::default()
    }
}

impl Default for Internals {
    fn default() -> Self {
        Self {
            http_client: None,
            http_client_validates_ssl: true,
            describe_cb: None,
            last_rest_ts: 0,
            headers: HashMap::new(),
            throttle: ThrottleHandle::default(),
            implicit_api: HashMap::new(),
            dispatch_stack: Vec::new(),
            dynamic_dispatch_miss: None,
            typed_by_id: std::sync::Mutex::new(TypedByIdStores::default()),
        }
    }
}

// ── Exchange struct ─────────────────────────────────────────────────────────
//
// Every transpiler-visible field is `Value`. Both camelCase and snake_case
// names appear because the TS source uses both interchangeably.
// Plain-map state below is single-owner (no lock, no tag), so the Rust transpiler emits native reads.

#[derive(Clone)]
pub struct Exchange {
    // identity
    pub id: Value,
    pub name: Value,
    pub countries: Value,
    pub version: Value,
    pub alias: Value,
    pub certified: Value,
    pub pro: Value,
    pub hostname: Value,

    // credentials
    pub apiKey: Value,
    pub secret: Value,
    pub password: Value,
    pub uid: Value,
    pub walletAddress: Value,
    pub privateKey: Value,
    pub twofa: Value,
    pub token: Value,
    pub login: Value,
    pub accountId: Value,
    pub requiredCredentials: Value,

    // rate limiting / connection
    pub timeout: Value,
    pub rateLimit: Value,
    pub enableRateLimit: Value,
    pub rateLimiterAlgorithm: Value,
    pub rollingWindowSize: Value,
    pub tokenBucket: Value,
    /// The raw constructor config, kept so `initialize_properties` can merge it
    /// over `describe()` the way Go's `InitParent` does
    /// (`deepExtend(describe, userConfig)`) instead of relying on per-field
    /// precedence guards in each Core's generated `init()`.
    pub userConfig: Value,
    pub verbose: Value,
    pub isSandboxModeEnabled: Value,
    /// `false` disables tls certificate and hostname verification for REST and WS.
    pub validateServerSsl: Value,

    // proxy
    pub proxy: Value,
    pub proxyUrl: Value,
    pub proxy_url: Value,
    pub proxyUrlCallback: Value,
    pub proxy_url_callback: Value,
    pub httpProxy: Value,
    pub http_proxy: Value,
    pub httpProxyCallback: Value,
    pub http_proxy_callback: Value,
    pub httpsProxy: Value,
    pub https_proxy: Value,
    pub httpsProxyCallback: Value,
    pub https_proxy_callback: Value,
    pub socksProxy: Value,
    pub socks_proxy: Value,
    pub socksProxyCallback: Value,
    pub socks_proxy_callback: Value,
    pub wsProxy: Value,
    pub ws_proxy: Value,
    pub wssProxy: Value,
    pub wss_proxy: Value,
    pub wsSocksProxy: Value,
    pub ws_socks_proxy: Value,

    // market data caches
    /// Plain dict-or-null container -- see `PLAIN_DICT_FIELDS`.
    pub markets: Value,
    pub markets_by_id: Value,
    pub currencies: Value,
    pub currencies_by_id: Value,
    pub commonCurrencies: Value,
    pub baseCurrencies: Value,
    pub quoteCurrencies: Value,
    pub symbols: crate::value::List,
    pub ids: Value,
    pub codes: Value,
    pub timeframes: Value,
    pub precision: Value,
    pub limits: Value,
    pub fees: Value,
    pub features: Value,
    pub has: Value,
    pub exceptions: Value,
    pub urls: Value,
    pub api: Value,
    /// Plain dict-or-null container -- see `PLAIN_DICT_FIELDS`.
    pub options: Value,
    pub headers: Value,
    pub accounts: Value,
    pub accountsById: Value,

    // runtime state
    pub orderbooks: crate::pro::order_book::BookMap,
    pub orders: Option<crate::pro::cache::Cache>,
    pub trades: crate::pro::cache::CacheMap,
    pub myTrades: Option<crate::pro::cache::Cache>,
    pub positions: Option<crate::pro::cache::Cache>,
    pub positionsByType: crate::pro::cache::CacheMap,
    // WS state — mirrors `ts/src/base/Exchange.ts` `newUpdates: boolean = true`.
    // Per-exchange WS code reads `self.newUpdates` to decide whether to call
    // `cache.getLimit(...)` (return only what's new since the last call) or
    // emit the whole rolling buffer.
    pub newUpdates: Value,
    pub tickers: Value,
    pub bidsasks: Value,
    pub ohlcvs: crate::pro::cache::CacheShelf,
    pub clients: Value,
    /// Plain dict-or-null container -- see `PLAIN_DICT_FIELDS`.
    pub balance: Value,
    pub liquidations: Option<crate::pro::cache::Cache>,
    pub myLiquidations: Option<crate::pro::cache::Cache>,
    pub fundingRates: Value,
    pub triggerOrders: Value,
    pub transactions: Value,
    pub reloadingMarkets: Value,
    pub marketsLoading: Value,

    // last-* tracking
    pub last_request_url: Value,
    pub last_request_headers: Value,
    pub last_request_body: Value,
    pub last_http_response: Value,
    pub last_response_headers: Value,
    /// Canned HTTP response for static *response* tests — when set,
    /// `fetch_typed` returns it after building and signing the request, so
    /// the last-request fields still describe what would have been sent.
    /// Mirrors Go's `MockResponse`. Reused for all requests in a fixture;
    /// the test dispatcher replaces or clears it before the next REST dispatch.
    pub mock_response: Value,
    /// Response-test mock keyed by url fragment, for methods that call several
    /// endpoints: one shared body cannot cover two endpoints of different
    /// declared shapes. Consulted before `mock_response`.
    pub mock_response_by_url: Value,
    pub last_json_response: Value,
    pub lastRestRequestTimestamp: Value,
    /// Rolling cache of recent fetch results, capped at
    /// `fetchHistoryCacheSize`. Mirrors `Exchange.ts` `fetchHistoryCache`
    /// / `fetchHistoryCacheSize` (hand-written, above the transpile marker).
    pub fetchHistoryCache: Value,
    pub fetchHistoryCacheSize: Value,

    // misc
    pub paddingMode: Value,
    pub precisionMode: Value,
    pub substituteCommonCurrencyCodes: Value,
    pub reduceFees: Value,
    pub minFundingAddressLength: Value,
    pub networkAliases: Value,
    pub MAX_VALUE: Value,
    pub returnResponseHeaders: Value,
    pub httpExceptions: Value,
    pub status: Value,

    // user-agent / fetch behavior
    pub userAgent: Value,
    pub user_agent: Value,
    pub userAgents: Value,

    // describe() output (legacy)
    pub describe_data: Value,
    pub derived_describe: Option<DescribeCallback>,

    // private runtime state (typed)
    pub internals: Internals,
}

/// Base fields holding a plain, single-owner dict container.
///
/// Each one is a dict or `Null` for the whole life of the exchange and the
/// runtime never tags it (`__cacheKind` / `__book_id` / `__ws_subs_url` /
/// `__live_id`), so reading and writing them is the stdlib map op and nothing
/// else. The Rust transpiler emits those ops natively for the generated
/// tiers; the test below holds the invariant they are proven from.
pub const PLAIN_DICT_FIELDS: [&str; 3] = ["options", "markets", "balance"];

/// The container invariant above, checked against the real constructor and
/// against the runtime's own write-through helper.
#[cfg(test)]
mod plain_dict_container_proof {
    use super::*;

    fn slot<'a>(ex: &'a mut Exchange, name: &str) -> &'a mut Value {
        match name {
            "options" => &mut ex.options,
            "markets" => &mut ex.markets,
            "balance" => &mut ex.balance,
            other => panic!("not a plain-dict field: {other}"),
        }
    }

    #[test]
    fn fields_hold_a_dict_or_null() {
        let mut ex = Exchange::new(None);
        for name in PLAIN_DICT_FIELDS {
            let v = slot(&mut ex, name).clone();
            assert!(
                v.as_map().is_some() || v.is_null(),
                "{name} is neither a dict nor null"
            );
        }
    }

    #[test]
    fn literal_key_entry_matches_get_value_mut() {
        // `if let Value::Dict(bind) = get_value_mut(&mut f, &Value::Str("k"..))`
        // against the emitted `entry("k").or_insert(Null)` and the same head test.
        let seeds: [Option<Value>; 3] =
            [None, Some(Value::Int(7)), Some(Value::Map(HashMap::new()))];
        for start in [Value::Null, Value::Map(HashMap::new())] {
            for seed in &seeds {
                let mut base = start.clone();
                if let (Some(v), Value::Dict(m)) = (seed.clone(), &mut base) {
                    std::sync::Arc::make_mut(m).insert("k".to_string(), v);
                }

                let mut helper = base.clone();
                let from_helper =
                    crate::runtime::get_value_mut(&mut helper, &Value::Str("k".into())).clone();
                // What the emitted `if let Value::Dict(bind)` lets the body see.
                let seen_helper = if from_helper.as_map().is_some() {
                    from_helper
                } else {
                    Value::Null
                };

                let mut native = base;
                let mut seen_native = Value::Null;
                if let Value::Dict(m) = &mut native {
                    let entry = std::sync::Arc::make_mut(m)
                        .entry("k".to_string())
                        .or_insert(Value::Null);
                    if let Value::Dict(inner) = entry {
                        seen_native = Value::Dict(inner.clone());
                    }
                }

                assert_eq!(
                    seen_helper, seen_native,
                    "head binding diverged (seed {seed:?})"
                );
                assert_eq!(helper, native, "slot state diverged (seed {seed:?})");
            }
        }
    }
}

impl Default for Exchange {
    fn default() -> Self {
        Self::new(None)
    }
}

// ── base-class describe() defaults (Exchange.ts) ────────────────────────────
// Mirrors the constant sub-objects returned by the base `describe()` so a
// plain `Exchange` carries the same shape as CCXT (verified by the
// transpiled `test.afterConstructor` base test).

fn vmap(pairs: &[(&str, Value)]) -> Value {
    let mut m = HashMap::new();
    for (k, v) in pairs {
        m.insert((*k).to_string(), v.clone());
    }
    Value::Map(m)
}

fn min_max() -> Value {
    vmap(&[("min", Value::Null), ("max", Value::Null)])
}

fn base_limits() -> Value {
    vmap(&[
        ("leverage", min_max()),
        ("amount", min_max()),
        ("price", min_max()),
        ("cost", min_max()),
    ])
}

fn base_fees() -> Value {
    vmap(&[
        (
            "trading",
            vmap(&[
                ("tierBased", Value::Null),
                ("percentage", Value::Null),
                ("taker", Value::Null),
                ("maker", Value::Null),
            ]),
        ),
        (
            "funding",
            vmap(&[
                ("tierBased", Value::Null),
                ("percentage", Value::Null),
                ("withdraw", Value::Map(HashMap::new())),
                ("deposit", Value::Map(HashMap::new())),
            ]),
        ),
    ])
}

fn base_urls() -> Value {
    vmap(&[
        ("logo", Value::Null),
        ("api", Value::Null),
        ("test", Value::Null),
        ("www", Value::Null),
        ("doc", Value::Null),
        ("api_management", Value::Null),
        ("fees", Value::Null),
        ("referral", Value::Null),
    ])
}

fn base_status() -> Value {
    vmap(&[
        ("status", Value::Str("ok".into())),
        ("updated", Value::Null),
        ("eta", Value::Null),
        ("url", Value::Null),
        ("info", Value::Null),
    ])
}

/// `deepExtend(a, b)` — recursive merge; `b` wins on scalar conflicts,
/// nested maps merge key-by-key.
fn deep_merge(a: &Value, b: &Value) -> Value {
    match (a, b) {
        (Value::Dict(am), Value::Dict(bm)) => {
            let mut out = (**am).clone();
            for (k, bv) in bm.iter() {
                let merged = match out.get(k) {
                    Some(av) => deep_merge(av, bv),
                    None => bv.clone(),
                };
                out.insert(k.clone(), merged);
            }
            Value::Map(out)
        }
        _ => b.clone(),
    }
}

fn base_http_exceptions() -> Value {
    let mut m = HashMap::new();
    for (code, class) in [
        ("422", "ExchangeError"),
        ("418", "DDoSProtection"),
        ("429", "RateLimitExceeded"),
        ("404", "ExchangeNotAvailable"),
        ("409", "ExchangeNotAvailable"),
        ("410", "ExchangeNotAvailable"),
        ("451", "ExchangeNotAvailable"),
        ("500", "ExchangeNotAvailable"),
        ("501", "ExchangeNotAvailable"),
        ("502", "ExchangeNotAvailable"),
        ("520", "ExchangeNotAvailable"),
        ("521", "ExchangeNotAvailable"),
        ("522", "ExchangeNotAvailable"),
        ("525", "ExchangeNotAvailable"),
        ("526", "ExchangeNotAvailable"),
        ("400", "ExchangeNotAvailable"),
        ("403", "ExchangeNotAvailable"),
        ("405", "ExchangeNotAvailable"),
        ("503", "ExchangeNotAvailable"),
        ("530", "ExchangeNotAvailable"),
        ("408", "RequestTimeout"),
        ("504", "RequestTimeout"),
        ("401", "AuthenticationError"),
        ("407", "AuthenticationError"),
        ("511", "AuthenticationError"),
    ] {
        m.insert(code.to_string(), Value::Str(class.to_string().into()));
    }
    Value::Map(m)
}

// Keep the runtime traits and inherent methods in the same scope as the exchange state.
include!("exchange/state.rs");
include!("exchange/runtime.rs");
include!("exchange/dynamic.rs");
include!("exchange/crypto.rs");
include!("exchange/tests.rs");
