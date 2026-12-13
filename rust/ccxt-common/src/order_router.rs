// Native Rust — hand-written client for the CCXT order-router service.
//
// This is the SIXTH port of a class that is hand-written, not transpiled: the
// TypeScript reference lives in `ts/src/base/OrderRouter.ts`, and Python, PHP,
// C# and Go carry line-for-line siblings. They are held together by one shared
// fixture, `ts/src/test/base/fixtures/orderRouter.json`, which every port runs.
// A change to any of them that this port does not match fails that fixture, in
// this language, which is the entire point of writing it out again rather than
// generating it.
//
// Two things about Rust make the port read differently from its siblings while
// meaning the same thing, and both are load-bearing:
//
//   * The other five pass dictionaries of `any`. Here that is `Value`, which is
//     the same shape (`Value::Dict(Arc<IndexMap<String, Value>>)`) — so the
//     accessors below are genuine equivalents of `numberAt`/`stringAt`/… and
//     not a re-design.
//   * The other five throw. Here the fallible methods return
//     `Result<_, ExchangeError>`. `ExchangeError::kind` carries the same class
//     names the other ports throw, so `is("NetworkError")` answers the same
//     question `isOutcomeUnknownError` asks there.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use crate::error::ExchangeError;
use crate::value::{HashMap, Value};

/// Result of a fallible router operation. The error's `kind` matches the
/// exception class the other five ports raise for the same condition.
pub type RouterResult<T> = std::result::Result<T, ExchangeError>;

fn arguments_required(message: &str) -> ExchangeError {
    ExchangeError::new("ArgumentsRequired", message)
}

fn bad_request(message: &str) -> ExchangeError {
    ExchangeError::new("BadRequest", message)
}

fn exchange_error(message: &str) -> ExchangeError {
    ExchangeError::new("ExchangeError", message)
}

fn insufficient_funds(message: &str) -> ExchangeError {
    ExchangeError::new("InsufficientFunds", message)
}

/// NO_CAP is the default: this class does not decide how much of your money you
/// may trade. `maxNotionalUsd` is an OPT-IN guardrail — set it and it is honoured
/// exactly, at whatever value you choose; leave it unset and no notional check
/// runs at all.
///
/// It used to be a hard 25 USD ceiling that could be lowered but never raised.
/// That number came from CLAUDE.md §5.5, which governs THIS REPOSITORY'S live
/// tests against real exchanges — not the people using the library. A client that
/// refuses a 30 USD order because its own test suite is cautious is broken as a
/// product.
pub const NO_CAP: f64 = 0.0;
/// Default distance from the expected price at which the limit is placed.
pub const DEFAULT_SLIPPAGE_BPS: f64 = 25.0;
/// Default shortfall ratio at which `reconcile_execution_step` halts.
pub const DEFAULT_RECONCILE_TOLERANCE: f64 = 0.02;
/// How long `retryFailedSteps` waits before re-placing a step the venue rejected.
/// A second is the shortest delay that lets a transient cause clear (a rate limit
/// window, a momentary balance lag) without turning a retry budget into a burst
/// against a venue that just said no.
pub const DEFAULT_RETRY_DELAY_MS: f64 = 1000.0;
/// The float-equality epsilon this class compares with. Not a business
/// tolerance — that is DEFAULT_RECONCILE_TOLERANCE. This one exists so that
/// "the fill matches the request" and "the value sits on the precision grid"
/// survive the last bits of floating-point arithmetic, and it must be the same
/// number in all six ports or a violation fires in one language and not another.
pub const TOLERANCE: f64 = 1e-9;
const DEFAULT_BASE_URL: &str = "https://docs.ccxt.com/router/api";

/// Human-readable text for each safety violation code. Carried in the violation
/// record itself so a caller logging one does not have to keep its own copy of
/// this table — and so all six ports emit the same sentence for the same code.
fn violation_message(code: &str) -> &'static str {
    match code {
        "empty_plan" => "the plan contains no steps",
        "route_unroutable" => "the route carries an unroutableReason and must not be executed",
        "partial_fill" => "the route does not fill completely at the requested size",
        "unknown_symbol" => "the symbol is not listed on that venue",
        "market_mismatch" => "the venue market trades a different pair than the route hop says it does",
        "invalid_step" => "the step has a non-positive amount or price, or a side that is neither buy nor sell",
        "amount_below_minimum" => "the amount is below the market minimum",
        "amount_above_maximum" => "the amount is above the market maximum",
        "cost_below_minimum" => "the notional is below the market minimum cost",
        "price_out_of_range" => "the limit price falls outside the market price limits",
        "notional_unvaluable" => "the step cannot be valued in USD, so the notional cap cannot be enforced",
        "notional_exceeds_cap" => "the notional exceeds the per-trade USD cap",
        "amount_precision" => "the amount does not sit on the market amount precision",
        "price_precision" => "the limit price does not sit on the market price precision",
        // The TypeScript reads this table with stringAt(.., code, code): an
        // unknown code falls back to the code itself rather than to empty.
        other => {
            // `other` is a &str borrowed from the caller, but this function
            // returns 'static. Every code the class emits is in the table above,
            // so the fallback only fires for a code that does not exist yet.
            let _ = other;
            "unknown_violation"
        }
    }
}
const DEFAULT_TIMEOUT_MS: f64 = 30000.0;
/// The router accepts at most this many balance entries; the rest are dropped
/// smallest-first and reported.
const MAX_BALANCE_ENTRIES: usize = 64;
/// And at most this many characters in the rendered value.
const MAX_BALANCE_CHARS: usize = 4096;

/// How many executed plan ids the in-process idempotency ledger keeps. 1024 is chosen to
/// be far more executions than any one process performs in the window where a duplicate is
/// plausible (a retry loop, an operator re-running a plan, a redelivered message), while
/// bounding the ledger to a few tens of kilobytes so a router held open for the life of a
/// daemon cannot grow without limit.
///
/// THE TRADEOFF IS REAL AND IS NOT HIDDEN: eviction WEAKENS the guarantee. Once a plan id
/// has been pushed out by 1024 newer executions, re-executing that plan is no longer
/// refused in-process — it will be placed again, orders and all. The guard is therefore
/// "recent duplicates are refused", not "duplicates are impossible". A process that needs
/// the strong promise across restarts or beyond this window needs the durable ledger the
/// Known gaps entry calls for; until then, callers whose plans must never re-execute should
/// key idempotency at the venue themselves (a clientOrderId passed in options.orderParams, on
/// venues that honour one) rather than rely on this instance's memory.
pub const MAX_EXECUTED_PLAN_IDS: usize = 1024;

/// The bounded re-execution ledger: a FIFO queue of plan ids plus a set that answers
/// membership in O(1). Both are private to this type so they can never fall out of step.
#[derive(Debug)]
pub struct ExecutedPlanLedger {
    order: std::collections::VecDeque<String>,
    seen: std::collections::HashSet<String>,
}

impl ExecutedPlanLedger {
    pub fn new() -> Self {
        ExecutedPlanLedger {
            order: std::collections::VecDeque::new(),
            seen: std::collections::HashSet::new(),
        }
    }

    /// A hash lookup, not a scan: the ledger is capped but still up to
    /// MAX_EXECUTED_PLAN_IDS long, and this runs on every live execution.
    pub fn contains(&self, plan_id: &str) -> bool {
        self.seen.contains(plan_id)
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// The id at `index` in insertion order, oldest first.
    pub fn at(&self, index: usize) -> Option<&String> {
        self.order.get(index)
    }

    /// Records one plan id, evicting the oldest entry when the cap is reached.
    pub fn record(&mut self, plan_id: String) {
        if self.seen.contains(&plan_id) {
            // Already recorded; re-recording it would move it in the FIFO order and let
            // a repeatedly re-executed plan keep other ids alive or evict them out of turn.
            return;
        }
        self.seen.insert(plan_id.clone());
        self.order.push_back(plan_id);
        while self.order.len() > MAX_EXECUTED_PLAN_IDS {
            // FIFO: the OLDEST execution is the one whose duplicate is least likely still
            // in flight. Evicting it drops the refusal for that plan — see the comment on
            // MAX_EXECUTED_PLAN_IDS; this is a bounded memory promise, not a stronger
            // idempotency one.
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
    }
}

impl Default for ExecutedPlanLedger {
    fn default() -> Self {
        Self::new()
    }
}

/// Everything one router mutates through `&self`. One owner thread holds all of
/// it (see `OwnerThread`), so the ledger, the cached balances and the generation
/// that invalidates them are read and written together and never half-applied.
#[derive(Default)]
struct RouterShared {
    ledger: ExecutedPlanLedger,
    balances: Option<String>,
    generation: u64,
}


/// The shape of the `onStep` hook: it is handed one event describing a finished
/// step and returns `"halt"` to stop the route. SYNCHRONOUS by design — it sits
/// between orders on the money path, so do no network I/O in it.
///
/// WHY THIS IS A FIELD AND NOT AN OPTIONS KEY, unlike the other five ports.
/// In TypeScript, Python, PHP, C# and Go the hook travels inside `options`,
/// because in those languages a dictionary value can be a function. Rust's
/// `options` is a `Value`, and `Value` is a closed, JSON-shaped enum that
/// derives `Debug`, `Clone` and `PartialEq` and answers `to_json` — none of
/// which a closure can. Adding a `Value::Fn` variant would mean answering
/// "what does it mean for two closures to be equal, and how does one
/// serialise" for every existing Value site in the crate, which is a redesign
/// of the value model to carry an observability callback. So the callback comes
/// in through the ONE side channel that can hold it — a field on the router,
/// set by `set_on_step` — and `call_on_step` still takes `options` so the six
/// implementations read line for line.
pub type OnStepHook = Arc<dyn Fn(&Value) -> String + Send + Sync>;

/// A client for the CCXT order-router service, trading through venues of type `V`.
/// The default `Infallible` is for a router that only quotes and holds no venues.
pub struct OrderRouter<V: RouterVenue = std::convert::Infallible> {
    api_key: String,
    /// Sent as the `User-Agent` header when non-empty, so the router service can
    /// attribute traffic to the integration that made it.
    user_agent: String,
    base_url: String,
    allow_raw_http: bool,
    timeout_ms: f64,
    max_notional_usd: f64,
    /// The only clock this class reads. `None` means the real wall clock; a
    /// test pins time by setting it. A field rather than an overridable method
    /// because `OrderRouter` is a concrete struct, not a trait.
    now_ms_override: Option<f64>,
    /// The idempotency ledger and the balances cache, both owned by one thread:
    /// `execute`/`fetch_route` take `&self`, so they hand over a job and wait.
    shared: crate::value::OwnerThread<RouterShared>,
    /// The caller's `onStep` hook, or `None`. See `OnStepHook` for why this is a
    /// field in this port and an options key in the other five. `execute` takes
    /// `&self`, so this is only ever read, never written, during a run.
    on_step: Option<OnStepHook>,

    //  The venues this router trades through, held once instead of passed to every call.
    //  Rust diverges from the other five ports HERE, and for the same reason it diverges
    //  on the onStep hook: `Value` is a closed enum and cannot carry a venue object,
    //  so they cannot arrive through the constructor config. The BEHAVIOUR is identical —
    //  fetch_route filters and funds on them, execute falls back to them — only the
    //  installation is a setter.
    venues: std::collections::BTreeMap<String, V>,

    //  Whether this router manages balances at all. TWO decisions used to ride on `venues`:
    //  where you can trade, and what you hold. The first is a filter - free, and it cannot go
    //  stale. The second costs an authenticated call per venue and made one bad key enough to
    //  kill a quote. So the filter is always on and the wallet reads are a mode you ask for.
    track_balances: bool,
}

// ---------------------------------------------------------------------------
// container accessors
//
// Every port has these; they exist so the six implementations read line for
// line, and so a missing key is never a language-specific crash.
// ---------------------------------------------------------------------------

/// Plain container read: the field if the container is a dict and the field is
/// present and not null, `None` otherwise. Deliberately NOT `get_value_k`, which
/// also routes shared-order-book meta keys and live-client lookups — this class
/// reads inert JSON structures, and picking up those side effects would make the
/// accessors mean something the other five ports' accessors do not.
fn field<'a>(container: &'a Value, key: &str) -> Option<&'a Value> {
    match container.as_map().and_then(|map| map.get(key)) {
        Some(Value::Null) | None => None,
        found => found,
    }
}

impl<V: RouterVenue> OrderRouter<V> {
    /// The price a step is sent at, derived from `expectedPrice` when the
    /// caller gave no `limitPrice`. 0 only when the step has neither field.
    ///
    /// `build_execution_plan` always sets `limitPrice`, but a HAND-BUILT plan
    /// need not: the manual documents it as optional, and the "execute your own
    /// plans" path is the whole point of `execute` taking a plan rather than a
    /// route. Reading it as 0 made every such plan fail three different ways —
    /// a blocking `price_out_of_range` from `check_execution_plan_safety`, a
    /// `rounded_to_zero` before any strategy branch in `place_step`, and a
    /// buy-side balance requirement of `amount * 0` — so the documented example
    /// could not place one order. `expectedPrice` is the honest fallback: it is
    /// what the caller says the step is worth, and it is already guaranteed
    /// positive by the `invalid_step` guard. A caller wanting a tighter or
    /// looser bound sets `limitPrice` explicitly.
    pub fn step_limit_price(&self, step: &Value) -> f64 {
        let limit_price = self.number_at(step, "limitPrice", 0.0);
        if limit_price > 0.0 {
            return limit_price;
        }
        self.number_at(step, "expectedPrice", 0.0)
    }

    /// The step's quote-side value, derived from `amount` and `expectedPrice`
    /// when absent.
    ///
    /// Same reasoning as `step_limit_price`, and the same formula
    /// `build_execution_plan` uses. Read as 0, a hand-built plan tripped the
    /// BLOCKING `cost_below_minimum` on every market declaring a minimum cost.
    pub fn step_notional_quote(&self, step: &Value) -> f64 {
        let notional_quote = self.number_at(step, "notionalQuote", 0.0);
        if notional_quote > 0.0 {
            return notional_quote;
        }
        self.number_at(step, "amount", 0.0) * self.number_at(step, "expectedPrice", 0.0)
    }

    /// Reads a numeric field, with a default for missing, null and unparseable
    /// values.
    pub fn number_at(&self, container: &Value, key: &str, default_value: f64) -> f64 {
        Self::number_of(field(container, key), default_value)
    }

    fn number_of(value: Option<&Value>, default_value: f64) -> f64 {
        match value {
            None | Some(Value::Null) => default_value,
            // NaN and the infinities are not numbers this class will act on. An
            // infinite tolerance silently disables the halt verdict and an
            // infinite rate silently disables the cap, and "the default" is the
            // only answer six languages can agree on for either.
            Some(Value::Int(n)) => {
                let as_float = *n as f64;
                if Self::is_finite_number(as_float) { as_float } else { default_value }
            }
            Some(Value::Float(n)) => {
                if Self::is_finite_number(*n) { *n } else { default_value }
            }
            Some(Value::Str(text)) => Self::parse_number_text(text, default_value),
            _ => default_value,
        }
    }

    /// Reports whether a double is a real number, i.e. neither NaN nor an
    /// infinity.
    pub fn is_finite_number(value: f64) -> bool {
        // DIVERGENCE, and the only one in this method. The other five ports
        // write `value !== value`, which their comment calls "the one NaN test
        // that needs no library" — in Rust that is clippy::eq_op, denied by
        // default, and CI compiles with it fatal. `is_nan()` is the identical
        // predicate; only the spelling differs.
        if value.is_nan() {
            return false;
        }
        if value > 1.7976931348623157e308 || value < -1.7976931348623157e308 {
            return false;
        }
        true
    }

    /// Reads the leading numeric prefix of a string exactly as JavaScript's
    /// `parseFloat` does, returning the default when there is not one or when
    /// the result is not finite.
    pub fn parse_number(&self, text: &str, default_value: f64) -> f64 {
        Self::parse_number_text(text, default_value)
    }

    fn parse_number_text(text: &str, default_value: f64) -> f64 {
        // Hand-rolled rather than delegated to the language's own parser,
        // because every language's own parser disagrees with the others
        // somewhere: Python reads '1_000' as 1000 and '1,234.5' not at all, PHP
        // and Go read '0x10' as 0 only by accident of their regex, C# trims
        // Unicode whitespace JavaScript does not, and Rust's own `f64::from_str`
        // accepts "inf"/"NaN" and rejects any trailing text at all. The grammar
        // below is JavaScript's StrDecimalLiteral prefix over the ASCII
        // whitespace set, and it is the SAME twenty lines in all six ports.
        //
        // Indexed over BYTES, not chars: every character the grammar accepts is
        // ASCII, and a multi-byte character can only ever end the scan.
        let bytes = text.as_bytes();
        let mut cursor = 0usize;
        while cursor < bytes.len() && Self::is_router_space(bytes[cursor]) {
            cursor += 1;
        }
        let start = cursor;
        if cursor < bytes.len() && (bytes[cursor] == b'+' || bytes[cursor] == b'-') {
            cursor += 1;
        }
        let mut digits = 0usize;
        while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
            cursor += 1;
            digits += 1;
        }
        if cursor < bytes.len() && bytes[cursor] == b'.' {
            cursor += 1;
            while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
                cursor += 1;
                digits += 1;
            }
        }
        if digits == 0 {
            // 'Infinity', 'inf', 'NaN', '' and '٠١' all land here, in all six.
            return default_value;
        }
        let mut end = cursor;
        if cursor < bytes.len() && (bytes[cursor] == b'e' || bytes[cursor] == b'E') {
            let mut exponent = cursor + 1;
            if exponent < bytes.len() && (bytes[exponent] == b'+' || bytes[exponent] == b'-') {
                exponent += 1;
            }
            let mut exponent_digits = 0usize;
            while exponent < bytes.len() && bytes[exponent].is_ascii_digit() {
                exponent += 1;
                exponent_digits += 1;
            }
            if exponent_digits > 0 {
                // A trailing 'e' with no digits is not part of the number: JS
                // reads '1e' as 1, and so does every port here.
                end = exponent;
            }
        }
        let slice = &text[start..end];
        match slice.parse::<f64>() {
            // '1e400' overflows to an infinity, which is not a number the cap or
            // the tolerance may be built out of.
            Ok(parsed) if Self::is_finite_number(parsed) => parsed,
            _ => default_value,
        }
    }

    /// Reports whether a byte is one of the six ASCII spaces the number grammar
    /// skips.
    fn is_router_space(character: u8) -> bool {
        // Deliberately NOT the language's own is_whitespace: Python, PHP, C#,
        // Go and Rust each draw the Unicode line in a different place, and a
        // non-breaking space that parses in one language and not the others is
        // drift.
        character == b' '
            || character == b'\t'
            || character == b'\n'
            || character == b'\r'
            || character == 0x0c
            || character == 0x0b
    }

    /// Reads a string field, with a default for missing and null values.
    pub fn string_at(&self, container: &Value, key: &str, default_value: &str) -> String {
        match field(container, key) {
            Some(Value::Str(text)) => text.to_string(),
            _ => default_value.to_string(),
        }
    }

    /// Reads a boolean field, with a default for missing and null values.
    /// Whether the key holds the boolean `true` and nothing else. A config that
    /// stringifies its booleans must not silently stop trading, so `"true"` is NOT true here.
    pub fn is_exactly_true(&self, container: &Value, key: &str) -> bool {
        matches!(field(container, key), Some(Value::Bool(true)))
    }

    pub fn bool_at(&self, container: &Value, key: &str, default_value: bool) -> bool {
        match field(container, key) {
            Some(Value::Bool(flag)) => *flag,
            _ => default_value,
        }
    }

    /// Reads an array field, returning an empty vector when absent. Never None,
    /// for the same reason `listAt` never returns undefined.
    pub fn list_at(&self, container: &Value, key: &str) -> Vec<Value> {
        match field(container, key) {
            Some(Value::Arr(items)) => items.as_ref().clone(),
            _ => Vec::new(),
        }
    }

    /// Reads a nested dictionary, returning an empty one when absent.
    pub fn dict_at(&self, container: &Value, key: &str) -> Value {
        match field(container, key) {
            Some(Value::Dict(map)) => Value::Dict(Arc::clone(map)),
            _ => Value::Map(HashMap::new()),
        }
    }

    /// Formats a double as decimal text with no exponent, so that six languages
    /// produce the same string.
    pub fn format_number(&self, value: f64) -> RouterResult<String> {
        // JavaScript prints 1e-7 where Python prints 1e-07 and Go prints 1e-07;
        // a fixed 12-decimal rendering with the trailing zeros trimmed is the
        // one spelling all six languages agree on for the magnitudes a balance
        // or an amount can take.
        if !Self::is_finite_number(value) {
            return Ok("0".to_string());
        }
        if value.abs() >= 1e18 {
            // JavaScript's toFixed switches to exponent notation at 1e21 while
            // the other languages never do. Rather than let one language send a
            // different string than the others, refuse — loudly, and at a
            // magnitude no real amount reaches.
            return Err(bad_request(
                "OrderRouter: a number this large cannot be rendered identically in all six languages",
            ));
        }
        let mut text = Self::to_fixed_12(value);
        if text.contains('.') {
            while text.ends_with('0') {
                text.pop();
            }
            if text.ends_with('.') {
                text.pop();
            }
        }
        if text.is_empty() || text == "-" || text == "-0" {
            return Ok("0".to_string());
        }
        Ok(text)
    }

    /// Renders a finite f64 with exactly twelve decimals, from the exact binary
    /// value and under JavaScript's toFixed tie rule.
    ///
    /// The reference is TypeScript, and TypeScript's toFixed is ECMA-262's: the
    /// sign is stripped BEFORE the digits are chosen, so a tie rounds AWAY FROM
    /// ZERO on the magnitude and (-0.0001220703125).toFixed(12) is
    /// -0.000122070313, not -...312. Rust's `{:.12}` rounds half to EVEN and
    /// would answer ...312, so the balances query string this feeds would differ
    /// per language on every value landing exactly on a half tick — 2^-13
    /// included.
    ///
    /// `{:.53}` is EXACT for every double whose expansion reaches the twelfth
    /// decimal: a double is m * 2^-k and its expansion terminates at digit k, so
    /// k <= 53 (|value| >= 2^-53) renders with no rounding at all, and anything
    /// smaller is below 1e-16 — its digits 13 and 14 are both 0, so no carry
    /// from digit 53 can reach the digit this rounds on.
    fn to_fixed_12(value: f64) -> String {
        let negative = value < 0.0;
        // abs() rather than a negation, so a negative zero renders WITHOUT a
        // sign: the digit walk below assumes every byte it reads is a digit.
        let magnitude = value.abs();
        let rendered = format!("{magnitude:.53}");
        let dot = match rendered.find('.') {
            Some(index) => index,
            None => return rendered,
        };
        let mut integer_length = dot;
        let digits: Vec<u8> = rendered
            .bytes()
            .filter(|byte| *byte != b'.')
            .collect();
        let keep = integer_length + 12;
        // round half UP on the magnitude, reading the thirteenth decimal exactly
        let round_up = digits[keep] >= b'5';
        let mut kept: Vec<u8> = digits[..keep].to_vec();
        if round_up {
            let mut carry = 1u8;
            let mut index = kept.len();
            while index > 0 && carry == 1 {
                index -= 1;
                let digit = kept[index] - b'0' + carry;
                carry = u8::from(digit >= 10);
                kept[index] = (digit % 10) + b'0';
            }
            if carry == 1 {
                kept.insert(0, b'1');
                integer_length += 1;
            }
        }
        let text = String::from_utf8_lossy(&kept).to_string();
        let sign = if negative { "-" } else { "" };
        format!("{}{}.{}", sign, &text[..integer_length], &text[integer_length..])
    }
}

// ---------------------------------------------------------------------------
// construction
// ---------------------------------------------------------------------------

impl<V: RouterVenue> OrderRouter<V> {
    /// Creates a client for the CCXT order-router service.
    ///
    /// `config` keys: `apiKey` (optional; the service rate-limits by IP), `baseUrl`, `timeoutMs`,
    /// `maxNotionalUsd` (an OPT-IN per-trade USD cap, honoured exactly at
    /// whatever value is given; 0 — the default — means NO CAP, and a negative
    /// value is refused), `userAgent` (optional `User-Agent` header sent with every
    /// router request so the service can attribute traffic, e.g.
    /// `ccxt-mcp/1.2.3 (ccxt 4.5.6)`; empty — the default — keeps reqwest's default).
    /// `allowRawHttp` 默认为 `true`。设为 `false` 可禁止路由服务的 HTTP 请求和
    /// WebSocket 握手，适用于只允许通过交易所发包门禁访问网络的部署。
    pub fn new(config: &Value) -> RouterResult<Self> {
        let allow_raw_http = match config.as_map().and_then(|map| map.get("allowRawHttp")) {
            None => true,
            Some(Value::Bool(allow)) => *allow,
            Some(_) => return Err(bad_request("OrderRouter 的 allowRawHttp 必须是布尔值")),
        };
        // Constructed through a temporary so the accessors — which are methods,
        // exactly as in the other five ports — are available while reading the
        // config that builds the real one.
        let reader: Self = OrderRouter {
            api_key: String::new(),
            user_agent: String::new(),
            base_url: String::new(),
            allow_raw_http,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            max_notional_usd: NO_CAP,
            now_ms_override: None,
            shared: crate::value::OwnerThread::spawn("ccxt-order-router", RouterShared::default()),
            on_step: None,
            venues: std::collections::BTreeMap::new(),
            track_balances: false,
        };
        // The service dropped API keys in favour of per-IP rate limiting, so an empty key is
        // the normal case and must not error. A key supplied anyway is CARRIED rather than
        // ignored, so the same client works against both servers.
        let api_key = reader.string_at(config, "apiKey", "");
        let user_agent = reader.string_at(config, "userAgent", "");
        let mut base_url = reader.string_at(config, "baseUrl", DEFAULT_BASE_URL);
        while base_url.ends_with('/') {
            base_url.pop();
        }
        let timeout_ms = reader.number_at(config, "timeoutMs", DEFAULT_TIMEOUT_MS);
        let max_notional_usd = reader.number_at(config, "maxNotionalUsd", NO_CAP);
        if max_notional_usd < 0.0 {
            // A negative cap is a typo, not a policy, and silently ignoring it
            // would leave the caller believing a guardrail is in place.
            return Err(bad_request(
                "OrderRouter maxNotionalUsd must not be negative; omit it, or pass 0, for no cap",
            ));
        }
        // 0 means NO CAP. Any positive value is honoured exactly — it is not
        // clamped, because the caller is the one who knows the size of their own
        // trade.
        Ok(OrderRouter {
            api_key,
            user_agent,
            base_url,
            allow_raw_http,
            timeout_ms,
            max_notional_usd,
            now_ms_override: None,
            shared: crate::value::OwnerThread::spawn("ccxt-order-router", RouterShared::default()),
            on_step: None,
            venues: std::collections::BTreeMap::new(),
            track_balances: false,
        })
    }

    /// Installs the `onStep` hook: called after each step completes and
    /// reconciles, never mid-order, with one event describing that step. Return
    /// `"halt"` to stop the route cleanly (`haltReason` becomes
    /// `halted_by_on_step`); any other value continues. It can only STOP a
    /// route, never resume one already halted. Do NO network I/O here — it sits
    /// between orders on the money path. A hook that PANICS is recorded as
    /// `on_step_hook_failed` and the run continues, because losing the report
    /// would destroy the only account of orders that are already live.
    pub fn set_on_step(&mut self, hook: OnStepHook) {
        self.on_step = Some(hook);
    }

    /// Installs the venues this router trades through. See the `venues` field for why this
    /// is a setter in Rust and a constructor key everywhere else.
    pub fn set_venues(&mut self, venues: std::collections::BTreeMap<String, V>) {
        self.venues = venues;
    }

    /// Turns balance tracking on or off. Off (the default), fetch_route never touches a venue
    /// and stays a single HTTP request; on, it routes on what you can actually fund.
    pub fn set_track_balances(&mut self, track: bool) {
        self.track_balances = track;
        self.invalidate_balances();
    }

    /// Removes the stored venues, so fetch_route stops filtering and funding on them.
    pub fn clear_venues(&mut self) {
        self.venues = std::collections::BTreeMap::new();
    }

    /// The venues this router holds, empty when none were installed.
    pub fn venues(&self) -> &std::collections::BTreeMap<String, V> {
        &self.venues
    }

    /// Removes the `onStep` hook.
    pub fn clear_on_step(&mut self) {
        self.on_step = None;
    }

    /// Hands one job to the router's owner thread and returns its result.
    fn shared_op<R, F>(&self, f: F) -> R
    where R: Send + 'static, F: FnOnce(&mut RouterShared) -> R + Send + 'static {
        self.shared.run(f)
    }

    /// Reports whether this instance has executed the given plan id recently enough for
    /// the bounded ledger to still remember it.
    pub fn has_executed_plan(&self, plan_id: &str) -> bool {
        let id = plan_id.to_string();
        self.shared_op(move |s| s.ledger.contains(&id))
    }

    /// Records one plan id in the bounded ledger, evicting the oldest entry when full.
    pub fn record_executed_plan(&self, plan_id: &str) {
        let id = plan_id.to_string();
        self.shared_op(move |s| s.ledger.record(id));
    }

    /// How many plan ids the ledger currently holds, and the id at one position in
    /// insertion order. Both exist so the self-test can assert the bound and the
    /// eviction order without reaching through the mutex itself.
    pub fn executed_plan_count(&self) -> usize {
        self.shared_op(|s| s.ledger.len())
    }

    pub fn executed_plan_at(&self, index: usize) -> String {
        self.shared_op(move |s| match s.ledger.at(index) {
            Some(entry) => entry.clone(),
            None => String::new(),
        })
    }

    /// Pins the clock, for tests. Production never calls this.
    pub fn set_now_ms(&mut self, now_ms: f64) {
        self.now_ms_override = Some(now_ms);
    }

    /// The only clock this class reads.
    fn now_ms(&self) -> f64 {
        match self.now_ms_override {
            Some(pinned) => pinned,
            None => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as f64)
                .unwrap_or(0.0),
        }
    }

    /// The per-trade USD notional cap this client will enforce, or `NO_CAP` when
    /// the caller never asked for one.
    pub fn max_notional_usd(&self) -> f64 {
        self.max_notional_usd
    }

    /// The api key this client carries, empty when it has none. The service is
    /// public and needs no key; one supplied anyway is sent as `x-api-key`, so a
    /// deployment fronting the router with its own authentication still works.
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// The User-Agent this client sends, empty when it keeps the http client's default.
    pub fn user_agent(&self) -> &str {
        &self.user_agent
    }

    /// The router base url, with any trailing slashes removed.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The configured request timeout, in milliseconds.
    pub fn timeout_ms(&self) -> f64 {
        self.timeout_ms
    }
}

// Keep private router methods and state in one scope across planning and execution.
include!("order_router/plan.rs");
include!("order_router/unwind.rs");
include!("order_router/http.rs");
include!("order_router/execution.rs");
include!("order_router/reconciliation.rs");
include!("order_router/execution_flow.rs");
