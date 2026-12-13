// Runtime helpers used by transpiled Rust code.
//
// The ast-transpiler emits code like `add(&a, &b)`, `is_equal(&x, &y)`,
// `get_value(&obj, &key)`, etc. — a Value-only "duck-typed" runtime,
// modelled after how the Python/PHP transpilations work.
//
// These helpers implement those primitives on `crate::Value`. They aim to
// be lenient: any type mismatch returns `Value::Null` or `false` rather
// than panicking, mirroring JS semantics.

#![allow(clippy::float_cmp, clippy::needless_return, dead_code)]

use crate::Value;
use indexmap::IndexMap as HashMap;
use std::sync::Arc;

// ── numeric / arithmetic ─────────────────────────────────────────────────────

/// `as_f64` for the typed `in_array` needles (same numeric reading as `is_equal`).
pub(crate) fn value_as_f64(v: &Value) -> Option<f64> { as_f64(v) }

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int(n)   => Some(*n as f64),
        Value::Float(f) => Some(*f),
        Value::Str(s)   => s.parse().ok(),
        Value::Bool(b)  => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
    }
}

fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Int(n)   => Some(*n),
        Value::Float(f) => Some(*f as i64),
        Value::Str(s)   => s.parse().ok(),
        Value::Bool(b)  => Some(if *b { 1 } else { 0 }),
        _ => None,
    }
}

fn both_ints(a: &Value, b: &Value) -> bool {
    matches!(a, Value::Int(_)) && matches!(b, Value::Int(_))
}

pub fn add(a: &Value, b: &Value) -> Value {
    // String concatenation if either side is a string (JS-style)
    if let (Value::Str(sa), Value::Str(sb)) = (a, b) {
        return Value::Str(format!("{sa}{sb}").into());
    }
    if let Value::Str(_) = a { if let Some(_) = as_f64(b) {} return string_concat(a, b); }
    if let Value::Str(_) = b { return string_concat(a, b); }
    if both_ints(a, b) {
        return Value::Int(as_i64(a).unwrap() + as_i64(b).unwrap());
    }
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => Value::Float(x + y),
        _ => Value::Null,
    }
}

fn string_concat(a: &Value, b: &Value) -> Value {
    let sa = stringify_simple(a);
    let sb = stringify_simple(b);
    Value::Str(format!("{sa}{sb}").into())
}

pub fn stringify_param(v: &Value) -> String { stringify_simple(v) }

fn stringify_simple(v: &Value) -> String {
    match v {
        Value::Str(s)   => s.to_string(),
        Value::Int(n)   => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Bool(b)  => b.to_string(),
        Value::Null     => "null".to_string(),
        // Precise sentinel — { integer, decimals, __precise: true }.
        // Reconstruct the decimal representation so `to_string_val` in
        // transpiled code returns the expected number string (phemex
        // `toEn` shifts decimals by `valueScale`, then reduce/stringify).
        Value::Dict(m) if m.contains_key("__precise") => precise_to_string(m),
        _ => format!("{v}"),
    }
}

fn precise_to_string(m: &indexmap::IndexMap<String, Value>) -> String {
    let decimals: i64 = match m.get("decimals") { Some(Value::Int(n)) => *n, _ => 0 };
    let integer: String = match m.get("integer") {
        Some(Value::Str(s)) => s.to_string(),
        _ => return "0".to_string(),
    };
    let (sign, mut digits) = if let Some(rest) = integer.strip_prefix('-') {
        ("-".to_string(), rest.to_string())
    } else { ("".to_string(), integer) };
    if decimals <= 0 {
        // Pad zeros onto the integer side.
        for _ in 0..(-decimals) { digits.push('0'); }
        return format!("{sign}{digits}");
    }
    let d = decimals as usize;
    if digits.len() <= d {
        // Need leading zeros: "1" with decimals=4 → "0.0001"
        let zeros = "0".repeat(d - digits.len());
        format!("{sign}0.{zeros}{digits}")
    } else {
        let split = digits.len() - d;
        let (int_part, frac_part) = digits.split_at(split);
        format!("{sign}{int_part}.{frac_part}")
    }
}

pub fn subtract(a: &Value, b: &Value) -> Value {
    if both_ints(a, b) { return Value::Int(as_i64(a).unwrap() - as_i64(b).unwrap()); }
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => Value::Float(x - y),
        _ => Value::Null,
    }
}

pub fn multiply(a: &Value, b: &Value) -> Value {
    if both_ints(a, b) { return Value::Int(as_i64(a).unwrap() * as_i64(b).unwrap()); }
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => Value::Float(x * y),
        _ => Value::Null,
    }
}

// Printed by the rust `/` wrapper table; keep at 0 call sites.
pub fn divide(a: &Value, b: &Value) -> Value {
    match (as_f64(a), as_f64(b)) {
        (Some(_), Some(y)) if y == 0.0 => Value::Null,
        (Some(x), Some(y)) => Value::Float(x / y),
        _ => Value::Null,
    }
}

// Printed by the rust `%` / `%=` wrapper table; keep at 0 call sites.
pub fn mod_val(a: &Value, b: &Value) -> Value {
    if both_ints(a, b) {
        let yi = as_i64(b).unwrap();
        if yi == 0 { return Value::Null; }
        return Value::Int(as_i64(a).unwrap() % yi);
    }
    match (as_f64(a), as_f64(b)) {
        (Some(_), Some(y)) if y == 0.0 => Value::Null,
        (Some(x), Some(y)) => Value::Float(x % y),
        _ => Value::Null,
    }
}

// Printed by printPrefixUnaryExpression when native negation declines; keep.
pub fn negate(v: &Value) -> Value {
    match v {
        Value::Int(n)   => Value::Int(-n),
        Value::Float(f) => Value::Float(-f),
        _ => match as_f64(v) {
            Some(x) => Value::Float(-x),
            None    => Value::Null,
        },
    }
}

// ── comparisons ─────────────────────────────────────────────────────────────

pub fn is_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Str(x), Value::Str(y))   => x == y,
        (Value::Int(x), Value::Int(y))   => x == y,
        (Value::Float(x), Value::Float(y)) => x == y,
        _ => match (as_f64(a), as_f64(b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
    }
}

pub fn is_greater_than(a: &Value, b: &Value) -> bool {
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => x > y,
        _ => match (a, b) { (Value::Str(x), Value::Str(y)) => x > y, _ => false },
    }
}

pub fn is_less_than(a: &Value, b: &Value) -> bool {
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => x < y,
        _ => match (a, b) { (Value::Str(x), Value::Str(y)) => x < y, _ => false },
    }
}

pub fn is_greater_than_or_equal(a: &Value, b: &Value) -> bool {
    is_greater_than(a, b) || is_equal(a, b)
}

pub fn is_less_than_or_equal(a: &Value, b: &Value) -> bool {
    is_less_than(a, b) || is_equal(a, b)
}

// ── type checks ─────────────────────────────────────────────────────────────

/// `is_true(x)` — polymorphic truthy check. The transpiler emits
/// `is_true(&X)` where `X` may be a `Value`, a `bool`, or the result of
/// any other predicate (`is_equal`, `in_op`, …). This trait lets all of
/// them work without manual conversion at the call site.
pub trait IsTruthy { fn truthy(&self) -> bool; }
impl IsTruthy for Value     { fn truthy(&self) -> bool { self.is_truthy() } }
impl IsTruthy for bool      { fn truthy(&self) -> bool { *self } }
impl IsTruthy for &Value    { fn truthy(&self) -> bool { (*self).is_truthy() } }
impl IsTruthy for &bool     { fn truthy(&self) -> bool { **self } }

pub fn is_true<T: IsTruthy + ?Sized>(v: &T) -> bool { v.truthy() }

pub fn is_array(v: &Value)    -> bool { matches!(v, Value::Arr(_)) }
pub fn is_object(v: &Value)   -> bool { matches!(v, Value::Dict(_)) }
pub fn is_number(v: &Value)   -> bool { matches!(v, Value::Int(_) | Value::Float(_)) }
pub fn is_bool(v: &Value)     -> bool { matches!(v, Value::Bool(_)) }
pub fn is_function(_v: &Value)-> bool { false }

/// Convert a `catch_unwind` panic payload into the `Value::Str` shape
/// that transpiled `catch (e)` blocks expect. The transpiled code uses
/// this from the catch arm emitted by `rewriteTryCatchAsync` — kept in
/// the ccxt crate (rather than the test crate) so exchange files that
/// catch downstream panics (e.g. pacifica `try { approveBuilderCode }
/// catch { disable_builder_fee }`) can use it without a test-crate dep.
pub fn panic_to_value(payload: Box<dyn std::any::Any + Send>) -> Value {
    let msg = payload.downcast_ref::<String>().cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_else(|| "panic".to_string());
    Value::Str(msg.into())
}

/// Parse a transpiled error payload (`"[Kind] message"`) into a typed
/// `ExchangeError`. Falls back to the generic `ExchangeError` kind when
/// the payload doesn't carry a leading `[Kind]` marker.
pub fn panic_msg_to_error(msg: &str) -> crate::ExchangeError {
    if let Some(start) = msg.find('[') {
        let after = &msg[start + 1..];
        if let Some(end) = after.find(']') {
            let kind = &after[..end];
            let rest = after[end + 1..].trim_start_matches(|c: char| c == ' ' || c == ':');
            return crate::ExchangeError::new(kind, rest);
        }
    }
    crate::ExchangeError::new("ExchangeError", msg)
}

/// Bridge an async exchange call's panic-based error convention onto Rust's
/// `Result`. The transpiled bodies use `panic!("[Kind] message")` (mirroring
/// the TS `throw new <Kind>(message)` pattern); the typed-wrapper layer
/// wraps every delegate call in this helper so its public surface is
/// idiomatic Rust (`Result<T, ExchangeError>`) rather than panicking.
/// Synchronous sibling of [`call_typed`]: runs a closure that may signal an
/// error the transpiled way (`panic!("[Kind] message")`) and converts that into
/// a typed `Result`. Used by the typed wrappers' non-async accessors.
pub fn catch_typed<F, T>(f: F) -> crate::Result<T>
where
    F: FnOnce() -> T,
{
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => Ok(v),
        Err(payload) => {
            let msg = payload.downcast_ref::<String>().cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "panic".to_string());
            Err(panic_msg_to_error(&msg))
        }
    }
}

pub async fn call_typed<F, T>(fut: F) -> crate::Result<T>
where
    F: std::future::Future<Output = T>,
{
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;
    // boxed: a typed body awaiting another typed core (watchOrderBook -> watchOrderBookForSymbols)
    // would otherwise nest both state machines on the stack
    match AssertUnwindSafe(Box::pin(fut)).catch_unwind().await {
        Ok(v) => Ok(v),
        Err(payload) => {
            let msg = payload.downcast_ref::<String>().cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "panic".to_string());
            Err(panic_msg_to_error(&msg))
        }
    }
}

/// Mirrors TS `e instanceof <ClassName>`: panic payloads in the
/// transpiled tests are `Value::Str(format!("[{kind}] {message}"))`
/// (see `ExchangeError`'s `Display` impl), so the class name is whatever
/// sits between the first pair of square brackets. Matches the
/// expected-error-class names that broker-id and static-request tests
/// pass as `Value::Str("InvalidProxySettings")`.
pub fn is_instance(value: &Value, class: &Value) -> bool {
    let (msg, cls) = match (value, class) {
        (Value::Str(s), Value::Str(c)) => (s, c),
        _ => return false,
    };
    // Errors are stringified as `[Kind] message` (see ExchangeError's
    // Display). A direct `[cls]` hit covers the exact class and any
    // non-hierarchy class name.
    if msg.contains(&format!("[{cls}]")) {
        return true;
    }
    // Hierarchy-aware check: `[RateLimitExceeded]` IS-A `OperationFailed`.
    // Extract the actual class from the leading `[Kind]` and walk its
    // ancestor chain (errorHierarchy.ts) — without this, test_safe's
    // `is_instance(e, "OperationFailed")` retry/warn path never fires for
    // a rate-limit / network error and those get logged as failures.
    if let Some(actual) = extract_error_kind(msg) {
        let mut cur = error_parent(actual);
        while let Some(c) = cur {
            if c == cls.as_ref() {
                return true;
            }
            cur = error_parent(c);
        }
    }
    false
}

/// Extracts the class name from the leading `[Kind]` of an error message.
fn extract_error_kind(msg: &str) -> Option<&str> {
    let start = msg.find('[')? + 1;
    let end = msg[start..].find(']')? + start;
    Some(&msg[start..end])
}

/// Parent class in the CCXT error hierarchy (mirrors
/// `ts/src/base/errorHierarchy.ts`). `None` for `BaseError` / unknowns.
fn error_parent(class: &str) -> Option<&'static str> {
    Some(match class {
        // ExchangeError branch
        "ExchangeError" => "BaseError",
        "AuthenticationError" => "ExchangeError",
        "PermissionDenied" => "AuthenticationError",
        "AccountNotEnabled" => "PermissionDenied",
        "AccountSuspended" => "AuthenticationError",
        "ArgumentsRequired" => "ExchangeError",
        "BadRequest" => "ExchangeError",
        "BadSymbol" => "BadRequest",
        "OperationRejected" => "ExchangeError",
        "NoChange" => "OperationRejected",
        "MarginModeAlreadySet" => "NoChange",
        "MarketClosed" => "OperationRejected",
        "ManualInteractionNeeded" => "OperationRejected",
        "RestrictedLocation" => "OperationRejected",
        "InsufficientFunds" => "ExchangeError",
        "InvalidAddress" => "ExchangeError",
        "AddressPending" => "InvalidAddress",
        "InvalidOrder" => "ExchangeError",
        "OrderNotFound" => "InvalidOrder",
        "OrderNotCached" => "InvalidOrder",
        "OrderImmediatelyFillable" => "InvalidOrder",
        "OrderNotFillable" => "InvalidOrder",
        "DuplicateOrderId" => "InvalidOrder",
        "ContractUnavailable" => "InvalidOrder",
        "NotSupported" => "ExchangeError",
        "InvalidProxySettings" => "ExchangeError",
        "ExchangeClosedByUser" => "ExchangeError",
        // OperationFailed branch
        "OperationFailed" => "BaseError",
        "NetworkError" => "OperationFailed",
        "DDoSProtection" => "NetworkError",
        "RateLimitExceeded" => "NetworkError",
        "ExchangeNotAvailable" => "NetworkError",
        "OnMaintenance" => "ExchangeNotAvailable",
        "InvalidNonce" => "NetworkError",
        "ChecksumError" => "InvalidNonce",
        "RequestTimeout" => "NetworkError",
        "BadResponse" => "OperationFailed",
        "NullResponse" => "BadResponse",
        "CancelPending" => "OperationFailed",
        "UnsubscribeError" => "BaseError",
        _ => return None,
    })
}

// ── element access ───────────────────────────────────────────────────────────

pub fn get_value(obj: &Value, key: impl crate::value::ValueKey) -> Value {
    crate::value::get_value(obj, key)
}

/// Forge a `&mut Value` from a `&Value`. Used by the transpiler to
/// emit nested-key writes (`this.options['k1'][k2] = v` in TS) inside
/// `&self` parser methods like `bitstamp.parseCurrency` that accumulate
/// state into `self.options`. The naive `&mut self.options.clone()`
/// mutably borrows a temporary — the write never reaches `self.options`,
/// silently breaking the parser.
///
/// SAFETY: the caller must guarantee no concurrent readers of the same
/// `Value` exist. In CCXT's transpiled parsers the only reader is the
/// owning exchange (called sequentially from a single test or fetch),
/// so this is sound. Wraps the pointer cast in a function so the
/// `invalid_reference_casting` lint can be allowed in one place. Mirrors
/// `coerce_to_mut_unsafe` in `exchange_stubs.rs`.
#[allow(clippy::mut_from_ref, invalid_reference_casting)]
pub unsafe fn coerce_value_to_mut(v: &Value) -> &mut Value {
    let ptr = v as *const Value as *mut Value;
    &mut *ptr
}

/// ral-48e: the container a nested write hops through (`get_value_mut`): a `Value`, or a held `List` local.
pub trait MutHop { fn hop_mut<'a>(&'a mut self, key: &Value) -> &'a mut Value; }
impl MutHop for Value { fn hop_mut<'a>(&'a mut self, key: &Value) -> &'a mut Value { get_value_mut_boxed(self, key) } }
/// A held list hops an `Int` slot exactly as the `Value::Arr` arm (padded with `Null`); any other key reaches no slot,
/// so the write lands in a detached `Null` (the boxed arm handed the list itself back, where a keyed write is a no-op).
impl MutHop for crate::value::List {
    fn hop_mut<'a>(&'a mut self, key: &Value) -> &'a mut Value {
        match key {
            Value::Int(i) => {
                let idx = *i as usize;
                let a = Arc::make_mut(self);
                while a.len() <= idx { a.push(Value::Null); }
                &mut a[idx]
            }
            _ => Box::leak(Box::new(Value::Null)),
        }
    }
}

pub fn get_value_mut<'a, T: MutHop + ?Sized>(obj: &'a mut T, key: &Value) -> &'a mut Value {
    obj.hop_mut(key)
}

fn get_value_mut_boxed<'a>(obj: &'a mut Value, key: &Value) -> &'a mut Value {
    match (obj, key) {
        (Value::Dict(m), Value::Str(k)) => Arc::make_mut(m).entry(k.to_string()).or_insert(Value::Null),
        (Value::Arr(a), Value::Int(i)) => {
            let idx = *i as usize;
            let a = Arc::make_mut(a);
            while a.len() <= idx { a.push(Value::Null); }
            &mut a[idx]
        }
        (other, _) => other,
    }
}

/// ral-48b: the receiver of `add_element_to_object`: a boxed `Value`, a typed map local (`Dict`) or an optional one
/// (`Option<Dict>`). The map arms run the very hooks the boxed `Value::Dict` arm ran (book meta, ws subscriptions, ws
/// subscription fields, cache hashmap buckets) on the local's own handle, so a tagged map keeps its write-through.
pub trait AddTarget { fn add_element(&mut self, key: &Value, val: Value); }
impl AddTarget for Value {
    fn add_element(&mut self, key: &Value, val: Value) {
        match self {
            Value::Dict(m) => add_element_to_map(m, key, val),
            Value::Arr(a) => add_element_to_list(a, key, val),
            _ => {}
        }
    }
}
/// ral-50b: a typed list local (`List`) written at an index: the boxed `Value::Arr` arm (pads with `Null`; a non-integer
/// key writes nothing).
impl AddTarget for crate::value::List { fn add_element(&mut self, key: &Value, val: Value) { add_element_to_list(self, key, val) } }

fn add_element_to_list(a: &mut crate::value::List, key: &Value, val: Value) {
    if let Value::Int(i) = key {
        let idx = *i as usize;
        let a = Arc::make_mut(a);
        while a.len() <= idx { a.push(Value::Null); }
        a[idx] = val;
    }
}
impl AddTarget for crate::value::Dict { fn add_element(&mut self, key: &Value, val: Value) { add_element_to_map(self, key, val) } }
/// `None` is the boxed `Null` receiver: the write is skipped, as the helper skipped it.
impl AddTarget for Option<crate::value::Dict> {
    fn add_element(&mut self, key: &Value, val: Value) { if let Some(m) = self { add_element_to_map(m, key, val) } }
}

fn add_element_to_map(m: &mut crate::value::Dict, key: &Value, val: Value) {
    match key {
        Value::Str(k) => {
            if crate::value::try_book_meta_write(m, k, &val) { return; }
            // Persist to the live client AND update the local snapshot (see
            // set_value) so a read-back of client.subscriptions is coherent.
            crate::value::try_ws_subs_write(m, k, &val);
            crate::value::try_ws_sub_field_write(m, k, &val);
            // A write onto a tagged cache-hashmap bucket (`cache.hashmap[sym][id]
            // = order`) must reach the shared CACHE_STORE, not just this local
            // COW clone — mirrors the JS reference write.
            crate::value::try_cache_hashmap_write(m, k, &val);
            Arc::make_mut(m).insert(k.to_string(), val);
        }
        other => { Arc::make_mut(m).insert(stringify_simple(other), val); }
    }
}

/// `obj[key] = val`. ral-48b: `obj` is any `AddTarget` (a boxed `Value`, a `Dict` or `Option<Dict>` local), `key` any
/// `ValueKey` (a boxed `&Value` or a typed string), `val` anything that boxes into a `Value`.
pub fn add_element_to_object(obj: &mut impl AddTarget, key: impl crate::value::ValueKey, val: impl Into<Value>) {
    let val = val.into();
    key.with_key(|k| obj.add_element(k, val));
}

pub fn remove(obj: &mut Value, key: &Value) {
    match (obj, key) {
        (Value::Dict(m), Value::Str(k)) => {
            crate::value::try_ws_subs_remove(m, k);
            Arc::make_mut(m).shift_remove(k.as_ref());
        }
        (Value::Arr(a), Value::Int(i)) => {
            let idx = *i as usize;
            let a = Arc::make_mut(a);
            if idx < a.len() { a.remove(idx); }
        }
        _ => {}
    }
}

/// `Array.prototype.shift()` — removes and returns the first element.
/// Called as a free function from transpiled WS code (`shift(stored)`).
/// Returns `Value::Null` if the array is empty or the target isn't an
/// array.
pub fn shift(mut arr: Value) -> Value {
    if let Value::Arr(a) = &mut arr {
        let inner = Arc::make_mut(a);
        if !inner.is_empty() { return inner.remove(0); }
    }
    Value::Null
}

pub fn in_op(obj: &Value, key: &Value) -> bool {
    match (obj, key) {
        (Value::Dict(m), Value::Str(k)) => m.contains_key(k.as_ref()),
        (Value::Arr(a), v) => a.iter().any(|x| is_equal(x, v)),
        _ => false,
    }
}

/// Registry markers must stay out of the key/value enumeration used to build
/// subscribe frames and inspect the client handle.
fn is_ws_internal_tag(k: &str) -> bool {
    matches!(k, "__ws_subs_url" | "__ws_sub_ref" | "__ws_client_key" | "__ws_client_epoch")
}

pub fn object_keys(v: &Value) -> Value {
    match v {
        Value::Dict(m) => Value::Array(
            m.keys().filter(|k| !is_ws_internal_tag(k))
                .map(|k| Value::Str(k.clone().into())).collect()),
        _ => Value::Array(vec![]),
    }
}

pub fn object_values(v: &Value) -> Value {
    match v {
        Value::Dict(m) => Value::Array(
            m.iter().filter(|(k, _)| !is_ws_internal_tag(k))
                .map(|(_, val)| val.clone()).collect()),
        _ => Value::Array(vec![]),
    }
}

pub fn get_array_length(v: &Value) -> Value {
    // Cache / order-book markers expose their rolling buffer via
    // `_data` / `_entries` — `cache.length` in TS refers to the
    // backing array, not the marker dict's keys. Look those up first
    // so `get_array_length(&cache)` reports the right number.
    if let Value::Dict(d) = v {
        if let Some(n) = crate::value::book_cache_len_of(d) {
            return Value::Int(n as i64);
        }
        if let Some(n) = crate::value::cache_len_of_marker(d) {
            return Value::Int(n as i64);
        }
        if d.contains_key("__sideKind") {
            return Value::Int(crate::value::side_entries_len(d) as i64);
        }
    }
    Value::Int(v.len() as i64)
}

// ── JSON ────────────────────────────────────────────────────────────────────

pub fn json_parse(v: &Value) -> Value {
    match v {
        Value::Str(s) => match serde_json::from_str::<serde_json::Value>(s) {
            Ok(j)  => Value::from_json(&j),
            Err(_) => Value::Null,
        },
        _ => Value::Null,
    }
}

/// Wraps every JSON object number VALUE in quotes, replicating CCXT's
/// `onJsonResponse` transform `responseBody.replace(/":([+.0-9eE-]+)([,}])/g, '":"$1"$2')`
/// used when `quoteJsonNumbers` is on (the default). This preserves big
/// integer ids and high-precision decimals as strings through parsing,
/// matching how the unified parsers (safeString/safeNumber/Precise)
/// expect to read them. Only object values (a number right after `":`
/// and right before `,` or `}`) are quoted — array elements are left
/// alone, mirroring the upstream regex. Byte-oriented so multi-byte
/// UTF-8 in the surrounding text is preserved.
pub fn quote_json_numbers(s: &str) -> String {
    let b = s.as_bytes();
    let n = b.len();
    let mut out: Vec<u8> = Vec::with_capacity(n + 16);
    let mut i = 0;
    while i < n {
        if b[i] == b'"' && i + 1 < n && b[i + 1] == b':' {
            out.push(b'"');
            out.push(b':');
            let start = i + 2;
            let mut j = start;
            while j < n && matches!(b[j], b'+' | b'.' | b'0'..=b'9' | b'e' | b'E' | b'-') {
                j += 1;
            }
            if j > start && j < n && (b[j] == b',' || b[j] == b'}') {
                out.push(b'"');
                out.extend_from_slice(&b[start..j]);
                out.push(b'"');
                out.push(b[j]);
                i = j + 1;
                continue;
            }
            i += 2;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

/// The operand of `json_stringify`: a `Value`, or a dict / list local (optional or not) lent by reference.
pub trait JsonOperand { fn to_json(self) -> serde_json::Value; }
impl JsonOperand for &Value { fn to_json(self) -> serde_json::Value { Value::to_json(self) } }
impl JsonOperand for &&Value { fn to_json(self) -> serde_json::Value { Value::to_json(self) } }
impl JsonOperand for &Vec<Value> { fn to_json(self) -> serde_json::Value { serde_json::Value::Array(self.iter().map(Value::to_json).collect()) } }
impl JsonOperand for &crate::value::Dict { fn to_json(self) -> serde_json::Value { Value::Dict(Arc::clone(self)).to_json() } }
impl JsonOperand for &crate::value::List { fn to_json(self) -> serde_json::Value { Value::Arr(Arc::clone(self)).to_json() } }
impl JsonOperand for &Option<crate::value::Dict> { fn to_json(self) -> serde_json::Value { Value::from(self).to_json() } }
impl JsonOperand for &Option<crate::value::List> { fn to_json(self) -> serde_json::Value { Value::from(self).to_json() } }

pub fn json_stringify(v: impl JsonOperand) -> Value {
    Value::Str(serde_json::to_string(&v.to_json()).unwrap_or_default().into())
}

// ── math ────────────────────────────────────────────────────────────────────

pub fn math_floor(v: &Value) -> Value {
    match as_f64(v) { Some(x) => Value::Float(x.floor()), None => Value::Null }
}
pub fn math_round(v: &Value) -> Value {
    match as_f64(v) { Some(x) => Value::Float(x.round()), None => Value::Null }
}
pub fn math_ceil(v: &Value) -> Value {
    match as_f64(v) { Some(x) => Value::Float(x.ceil()), None => Value::Null }
}

// ── misc ────────────────────────────────────────────────────────────────────

pub fn println_val(v: &Value) {
    println!("{v}");
}

/// Async equivalent of Promise.all — awaits all futures and collects results.
/// Currently a stub: takes a Value::Array and returns it unchanged.
pub async fn promise_all(v: &Value) -> Value {
    v.clone()
}

// ── variadic / array helpers ─────────────────────────────────────────────────

/// `get_arg(args, index, default)` — used by transpiled methods that accept
/// `params = []` variadic optional arguments.
pub fn get_arg(args: &[Value], idx: usize, default: Value) -> Value {
    // JS default parameters trigger on `undefined`, so `f(a, b)` and
    // `f(a, b, undefined, undefined)` both apply the declared defaults. The port
    // collapses `undefined`/`null` into `Value::Null`, and a caller may pass
    // any optional slot as an explicit `Null` (`request_typed` hands `sign`
    // `Null` headers and body). A plain `unwrap_or` would then hand an
    // override an explicit `Null` and clobber its own default (ndax
    // `parseOrderBook`'s priceKey=6/bidsKey='bids'), producing an empty book. So
    // when the slot is `Null` *and* a non-`Null` default is declared, honour the
    // default — matching JS. A `Null` default is unchanged (explicit `Null`
    // stays `Null`).
    match args.get(idx) {
        None => default,
        Some(Value::Null) if !matches!(default, Value::Null) => default,
        Some(v) => v.clone(),
    }
}

pub fn append_to_array(arr: &mut Value, v: Value) {
    if crate::value::try_book_cache_push(arr, &v) { return; }
    if let Value::Arr(a) = arr {
        Arc::make_mut(a).push(v);
    }
}

/// `obj[key].push(v)` — append to an array *field* of a dict in place. The
/// transpiled `dict['bids'].push(x)` otherwise lowers to
/// `append_to_array(&mut get_value(&dict, &key), x)`, whose `get_value` yields a
/// COW clone, so the push is lost (paradex's order-book inserts). Mutate the
/// field through the dict instead.
pub fn append_to_object_array(obj: &mut Value, key: &Value, v: Value) {
    // Registry-backed fields (a book's "cache") expose a live handle whose
    // append already reflects — route through it.
    let field = crate::get_value(obj, key);
    if crate::value::try_book_cache_push(&field, &v) {
        return;
    }
    // Plain array field: mutate through the dict (get_value would COW-clone).
    if let (Value::Dict(m), Value::Str(k)) = (obj, key) {
        let entry = Arc::make_mut(m).entry(k.to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Arr(a) = entry {
            Arc::make_mut(a).push(v);
        }
    }
}

/// Recursively deep-extend `base` with `over` (CCXT `deepExtend` semantics):
/// nested dicts are merged key-by-key rather than wholesale-replaced, and
/// `over`'s leaves win on conflict. Used by generated init() to merge a pro
/// Core's describe().options over the parent REST Core's — e.g. mexc's
/// options.timeframes is a flat `{1m: Min1}` in the pro block but a nested
/// `{spot, swap}` in REST; a shallow merge dropped one, breaking watchOHLCV's
/// interval lookup. Deep-merge yields the union both forms rely on.
pub fn deep_merge_dict(base: &Value, over: &Value) -> Value {
    match (base, over) {
        (Value::Dict(b), Value::Dict(o)) => {
            let mut out = (**b).clone();
            for (k, v) in o.iter() {
                let merged = match out.get(k) {
                    Some(existing) => deep_merge_dict(existing, v),
                    None => v.clone(),
                };
                out.insert(k.clone(), merged);
            }
            Value::Map(out)
        }
        _ => over.clone(),
    }
}

pub fn concat_arrays(a: &Value, b: &Value) -> Value {
    match (a, b) {
        (Value::Arr(x), Value::Arr(y)) => {
            let mut out = (**x).clone();
            out.extend(y.iter().cloned());
            Value::Array(out)
        }
        _ => Value::Array(vec![]),
    }
}

// ── error constructors – re-exported so transpiled code can call them ───────

pub use crate::exchange_errors::*;
pub use crate::precise::Precise;
pub use crate::value::{KeyRead, Rows};
pub use crate::pro::cache::{CacheShelves, CacheSlot, CacheStore};
pub use crate::pro::order_book::BookSlot;

// Keep the runtime entry points under their existing module path for generated callers.
include!("runtime/builtins.rs");
include!("runtime/tests.rs");
