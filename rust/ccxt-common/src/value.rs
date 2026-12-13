// Native Rust – hand-written Value type.
//
// The ast-transpiler emits `Value::Map(...)`, `Value::Str(...)`, etc.
// This module defines those variants so generated code compiles without
// requiring serde_json macros in every file.
//
// At the HTTP boundary (exchange.rs) we convert between Value and
// serde_json::Value for serialisation / deserialisation.

// Value::Map uses `IndexMap` (re-exported here as `HashMap` so the rest
// of the codebase — including transpiler-emitted `std::collections::
// HashMap::new()` calls swapped to `indexmap::IndexMap::new()` by a
// post-pass — keeps building literals via the same API). Insertion
// order matters for JSON / URL-encoded payloads: exchanges like bingx /
// digifinex / mexc reject (and the static request fixtures assert)
// specific key orders such as `{symbol,type,side,quantity,price}`.
pub use indexmap::IndexMap as HashMap;
use std::borrow::Cow;
use std::sync::Arc;
#[cfg(feature = "engine")]
use crate::exchange_generated::ExchangeBase;

/// A dynamic value type that mirrors the CCXT JavaScript Value semantics.
///
/// `Dict`/`Arr` hold their containers behind an `Arc` so that `clone()` is
/// an O(1) refcount bump instead of a deep copy — the transpiled parsers
/// and the static-test assertions clone Values pervasively (every
/// `safeString`/`safeNumber`, every recursion level), which dominated
/// runtime. Mutation goes through `Arc::make_mut` (copy-on-write): it
/// only deep-copies when the container is actually shared.
///
/// NOTE: the variants are named `Dict`/`Arr`, but construction uses the
/// associated functions `Value::Map(..)` / `Value::Array(..)` /
/// `Value::List(..)` (which wrap the `Arc`) so the ~18k transpiler-emitted
/// `Value::Map({..})` / `Value::List(vec![..])` call sites need no change.
/// Pattern matches use `Value::Dict(..)` / `Value::Arr(..)`.
/// `Str` holds a `Cow<'static, str>`: transpiler-emitted string literals
/// borrow their `&'static str` (`Value::Str("lit".into())`, zero allocation)
/// while runtime-built strings stay owned. `clone()` on a borrowed literal
/// is a pointer copy.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(Cow<'static, str>),
    Dict(Arc<HashMap<String, Value>>),
    Arr(Arc<Vec<Value>>),
}

impl Default for Value {
    fn default() -> Self {
        Value::Null
    }
}

impl Value {
    /// Mirrors TS `Precise.reduce()`: when this Value is a
    /// `Precise::new(...)` Map (carries the `__precise` marker), strip
    /// trailing zeros from `integer` and bump `decimals` down to match.
    /// Used by phemex's `to_en` after it shifts `decimals` by the
    /// market's `valueScale`: subtracts decimals, then reduce balances
    /// the integer side so the final `stringify_param` renders the
    /// scaled integer correctly (`0.1` × 10^8 → `10000000`).
    pub fn reduce(&mut self) {
        let m = match self { Value::Dict(m) if m.contains_key("__precise") => Arc::make_mut(m), _ => return };
        let mut decimals: i64 = match m.get("decimals") {
            Some(Value::Int(n)) => *n,
            _ => return,
        };
        let mut integer: String = match m.get("integer") {
            Some(Value::Str(s)) => s.to_string(),
            _ => return,
        };
        // Negative decimals → pad zeros onto the integer.
        if decimals < 0 {
            // careful: a leading '-' (negative number) stays at the front.
            let (sign, digits) = if let Some(rest) = integer.strip_prefix('-') {
                ("-", rest.to_string())
            } else { ("", integer.clone()) };
            let padded = format!("{digits}{:0<width$}", "", width = (-decimals) as usize);
            integer = format!("{sign}{padded}");
            decimals = 0;
        }
        // Trim trailing zeros while there are decimal places to consume.
        while decimals > 0 && integer.ends_with('0') && integer.len() > 1 {
            integer.pop();
            decimals -= 1;
        }
        m.insert("integer".to_string(),  Value::Str(Cow::Owned(integer)));
        m.insert("decimals".to_string(), Value::Int(decimals));
    }

    /// `append(item)` on an Array — pushes the item. Mirrors TS
    /// `array.push` shape (single arg, no return).
    ///
    /// On a WS-cache Map (carrying a `__cacheKind` marker; see
    /// `crate::pro::cache`) it dispatches to the per-kind logic below.
    pub fn append(&mut self, item: impl Into<Value>) {
        match self {
            Value::Arr(a) => Arc::make_mut(a).push(item.into()),
            Value::Dict(m) if m.contains_key("__cacheKind") => {
                cache_append(self, item.into());
            }
            _ => {}
        }
    }

    /// `clear()` — resets the rolling buffer for a cache marker (or
    /// truncates the inner array of an `Arr` value).
    pub fn clear(&mut self) {
        match self {
            Value::Arr(a) => Arc::make_mut(a).clear(),
            Value::Dict(m) if m.contains_key("__cacheKind") => {
                if let Some(id) = cache_id_of_m(m) {
                    with_cache_cell(id, |c| {
                        if let Some(Value::Arr(data)) = c.get_mut("_data") { Arc::make_mut(data).clear(); }
                        cache_reset_bookkeeping(c);
                    });
                } else {
                    let m = Arc::make_mut(m);
                    if let Some(Value::Arr(data)) = m.get_mut("_data") {
                        Arc::make_mut(data).clear();
                    }
                    cache_reset_bookkeeping(m);
                }
            }
            _ => {}
        }
    }

    /// `getLimit(symbol, limit)` for the cache markers. Returns the
    /// count of new updates since the last call (clamped by `limit`
    /// when supplied) and arms the per-symbol / global reset flag so
    /// the next `append` zeroes the counter.
    pub fn get_limit(&mut self, symbol: Option<&str>, limit: Option<i64>) -> Option<i64> {
        if matches!(self, Value::Dict(d) if d.contains_key("__cacheKind")) {
            cache_get_limit(self, symbol, limit)
        } else {
            limit
        }
    }

    /// Constructor named to match the ast-transpiler's emission shape:
    /// `Value::List(vec![...])`. Aliases `Value::Array`. Note that this
    /// is a function, not a variant — so pattern matches still use
    /// `Value::Array(_)`, not `Value::List(_)`.
    #[allow(non_snake_case)]
    pub fn List(items: Vec<Value>) -> Value {
        Value::Arr(Arc::new(items))
    }

    /// Construction shim — the transpiler emits `Value::Map({..IndexMap..})`
    /// in ~18k places; this wraps the map in the `Arc` the `Dict` variant
    /// now holds. (An associated fn, not a variant — patterns use `Dict`.)
    #[allow(non_snake_case)]
    pub fn Map(m: HashMap<String, Value>) -> Value {
        Value::Dict(Arc::new(m))
    }

    /// Construction shim for `Value::Array(vec)` call sites.
    #[allow(non_snake_case)]
    pub fn Array(a: Vec<Value>) -> Value {
        Value::Arr(Arc::new(a))
    }

    // ── constructors ──────────────────────────────────────────────────────────

    pub fn str(s: impl Into<String>) -> Self {
        Value::Str(Cow::Owned(s.into()))
    }

    pub fn int(n: i64) -> Self {
        Value::Int(n)
    }

    pub fn float(f: f64) -> Self {
        Value::Float(f)
    }

    pub fn bool(b: bool) -> Self {
        Value::Bool(b)
    }

    pub fn map(m: HashMap<String, Value>) -> Self {
        Value::Map(m)
    }

    pub fn array(a: Vec<Value>) -> Self {
        Value::Array(a)
    }

    // ── type checks ───────────────────────────────────────────────────────────

    pub fn is_null(&self)   -> bool { matches!(self, Value::Null) }
    pub fn is_str(&self)    -> bool { matches!(self, Value::Str(_)) }
    pub fn is_int(&self)    -> bool { matches!(self, Value::Int(_)) }
    pub fn is_float(&self)  -> bool { matches!(self, Value::Float(_)) }
    pub fn is_number(&self) -> bool { matches!(self, Value::Int(_) | Value::Float(_)) }
    pub fn is_bool(&self)   -> bool { matches!(self, Value::Bool(_)) }
    pub fn is_map(&self)    -> bool { matches!(self, Value::Dict(_)) }
    pub fn is_array(&self)  -> bool { matches!(self, Value::Arr(_)) }
    pub fn is_truthy(&self) -> bool {
        match self {
            Value::Null       => false,
            Value::Bool(b)    => *b,
            Value::Int(n)     => *n != 0,
            Value::Float(f)   => *f != 0.0,
            Value::Str(s)     => !s.is_empty(),
            Value::Dict(m)    => !m.is_empty(),
            Value::Arr(a)     => !a.is_empty(),
        }
    }

    // ── accessors ─────────────────────────────────────────────────────────────

    pub fn as_str(&self)   -> Option<&str>  { if let Value::Str(s) = self { Some(s.as_ref()) } else { None } }
    pub fn as_i64(&self)   -> Option<i64>   { if let Value::Int(n) = self { Some(*n) } else { None } }
    /// A string slot read from a JSON string or number: TS hands a numeric id on unchanged, so its decimal text is the
    /// string the typed `&str` parameter expects (binance prediction `fetchEvent (12345678)`). Other kinds read as absent.
    pub fn as_text(&self) -> Option<Cow<'_, str>> {
        match self {
            Value::Str(s) => Some(Cow::Borrowed(s.as_ref())),
            Value::Int(n) => Some(Cow::Owned(n.to_string())),
            Value::Float(f) if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e15 => Some(Cow::Owned((*f as i64).to_string())),
            Value::Float(f) if f.is_finite() => Some(Cow::Owned(f.to_string())),
            _ => None,
        }
    }
    pub fn as_f64(&self)   -> Option<f64> {
        match self {
            Value::Float(f) => Some(*f),
            Value::Int(n)   => Some(*n as f64),
            _               => None,
        }
    }
    pub fn as_bool(&self)  -> Option<bool>  { if let Value::Bool(b) = self { Some(*b) } else { None } }
    pub fn as_map(&self)   -> Option<&HashMap<String, Value>> {
        if let Value::Dict(m) = self { Some(&**m) } else { None }
    }
    /// The map a dict-typed local holds, moved out of the box (an empty map for a non-dict).
    pub fn into_dict(self) -> Dict {
        if let Value::Dict(m) = self { m } else { Arc::new(HashMap::new()) }
    }
    /// The list a list-typed local holds, moved out of the box (an empty list for a non-list).
    pub fn into_list(self) -> List {
        if let Value::Arr(a) = self { a } else { Arc::new(Vec::new()) }
    }
    /// The map an optional dict local holds, moved out of the box (`None` for anything but a dict).
    pub fn into_opt_dict(self) -> Option<Dict> {
        if let Value::Dict(m) = self { Some(m) } else { None }
    }
    /// The list an optional list local holds, moved out of the box (`None` for anything but a list).
    pub fn into_opt_list(self) -> Option<List> {
        if let Value::Arr(a) = self { Some(a) } else { None }
    }
    /// The string an optional string local holds, moved out of the box: `Some` for a `Str` (an owned string moves,
    /// a borrowed literal is copied once), `None` for anything else, exactly as `as_str()` reads it.
    pub fn into_opt_string(self) -> Option<String> {
        if let Value::Str(s) = self { Some(s.into_owned()) } else { None }
    }
    pub fn as_array(&self) -> Option<&Vec<Value>> {
        if let Value::Arr(a) = self { Some(&**a) } else { None }
    }
    /// Display text of each array element (empty for a non-array); the `Vec<String>` dispatch bridge.
    pub fn to_str_vec(&self) -> Vec<String> {
        match self {
            Value::Arr(a) => a.iter().map(Value::to_string).collect(),
            _ => Vec::new(),
        }
    }

    /// Rows of [`Value::to_str_vec`]: the `Vec<Vec<String>>` (`symbolsAndTimeframes`) typed-argument bridge.
    pub fn to_str_vec_vec(&self) -> Vec<Vec<String>> {
        match self {
            Value::Arr(a) => a.iter().map(Value::to_str_vec).collect(),
            _ => Vec::new(),
        }
    }

    /// `None` for `Null`, else [`Value::to_str_vec`]: the `Option<Vec<String>>` typed-argument bridge.
    pub fn to_opt_str_vec(&self) -> Option<Vec<String>> {
        if self.is_null() { None } else { Some(self.to_str_vec()) }
    }

    /// Length of array, map, or string; 0 for everything else.
    /// String length counts Unicode chars (matches TS `String#length`
    /// closely enough for ASCII-only API addresses/identifiers).
    pub fn len(&self) -> usize {
        match self {
            Value::Arr(a)   => a.len(),
            // Cache handles (a book's `cache`, ArrayCache markers) are one-key
            // marker dicts whose `.length` means the backing store. The checker
            // lowers `typedBook.cache.length` to a bare `len()`, so unwrap here
            // exactly as `get_array_length` does.
            Value::Dict(m)  => book_cache_len_of(m).or_else(|| cache_len_of_marker(m)).unwrap_or(m.len()),
            Value::Str(s)   => s.chars().count(),
            _               => 0,
        }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    // ── duck-typed method stubs that transpiled code calls on a Value ────
    // These exist so transpiled code that calls methods on Value-typed
    // locals (e.g. `parentRestInstance.describe()`) compiles. They return
    // `Value::Null` and are placeholders for richer dispatch.

    pub fn describe(&self) -> Value { Value::Null }
    /// `client.url` on a ws client handle (`Value::Null` on any other Value).
    pub fn url(&self) -> Value { get_value_k(self, "url") }
    /// `client.reject(error, messageHash)` — stores a rejection the `watch`
    /// drive loop delivers to the awaiting caller. Routes by the client
    /// handle's `url` to the WS registry (no-op on a non-client Value).
    pub fn reject<'k>(&self, err: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        crate::pro::ws_client::value_reject(self, err.into(), hash.into())
    }
    /// `client.resolve(value, messageHash)` — stores the resolved value the
    /// `watch` drive loop returns. Routes by the client handle's `url`.
    pub fn resolve<'k>(&self, value: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        crate::pro::ws_client::value_resolve(self, value.into(), hash.into())
    }
    /// `client.future(messageHash)` — TS's atomic check-and-insert: opens a
    /// single-flight for the hash (or joins the open one) and hands back a
    /// handle. Registering is the whole point — it is what makes a concurrent
    /// caller's `messageHash in client.futures` test true, so only one of them
    /// does the work (venue `authenticate` leader election). Await the handle
    /// with `exchange_stubs::ws_await_flight`; the transpiler emits that
    /// wherever the TS source awaits.
    pub fn future(&self, hash: impl Into<Value>) -> crate::pro::ws_client::Flight {
        self.open_flight(hash.into())
    }
    /// `client.reusable_future(messageHash)` — shared flight per hash, i.e. the
    /// same registry and handle as `future`.
    pub fn reusable_future(&self, hash: impl Into<Value>) -> crate::pro::ws_client::Flight {
        self.open_flight(hash.into())
    }
    /// Shared body of `future` / `reusable_future`: open-or-join the flight on
    /// the client this handle names, and return a handle to it. A non-client
    /// receiver (or a non-string hash) degrades to the old pass-the-hash-back
    /// behaviour so unrelated transpiled code keeps compiling.
    fn open_flight(&self, msg_hash: Value) -> crate::pro::ws_client::Flight {
        let hash = match &msg_hash {
            Value::Str(h) => h.to_string(),
            _ => return crate::pro::ws_client::Flight::default(),
        };
        crate::pro::ws_client::open_flight(self, hash)
    }
    /// Field accessor: `cache.hashmap` — same as the WS Cache marker's
    /// hashmap sub-dict. Some transpiled WS code reads this directly
    /// via the JS field-access syntax rather than going through
    /// `get_value`.
    pub fn hashmap(&self) -> Value {
        if let Value::Dict(d) = self {
            // Cache marker: the live hashmap lives in the shared WS state store
            // (keyed by __cache_id), not on the marker Dict. Return a copy with
            // each symbol bucket tagged with a `__cache_backref` so that a
            // transpiled write-back like `cache.hashmap[symbol][id] = order`
            // (the JS reference write) persists through to the store — see
            // try_cache_hashmap_write.
            if let Some(id) = cache_id_of(self) {
                let hm = with_cache_cell(id, |m| m.get("hashmap").cloned().unwrap_or(Value::Null));
                return tag_cache_hashmap_buckets(hm, id);
            }
            if let Some(v) = d.get("hashmap") { return v.clone(); }
        }
        Value::Null
    }
    /// `client.send(payload)` — queues a frame on the WS connection (routed by
    /// the client handle's `url`). No-op on a non-client Value.
    pub fn send(&self, args: &[Value]) -> Value {
        crate::pro::ws_client::value_send(self, args)
    }
    /// `client.decode_proto_msg(...)` — exchange-specific protobuf
    /// decode helper; stubbed to `Value::Null`.
    pub fn decode_proto_msg(&self, _args: &[Value]) -> Value { Value::Null }
    /// `client.on_pong(...)` — WS heartbeat hook; records the pong time.
    pub fn on_pong(&self, _args: &[Value]) -> Value {
        crate::pro::ws_client::value_on_pong(self)
    }
    /// WS stub — transpiled `fn(...args)` over a Value-typed callable.
    pub fn call(&self, _args: &[Value]) -> Value { Value::Null }
    /// `exchange.isDictionary(value)` — transpiled tests treat `exchange`
    /// as `Value` instead of the typed `Exchange`, so we mirror the
    /// dict-typecheck method here.
    pub fn is_dictionary(&self, value: Value) -> Value {
        Value::Bool(matches!(value, Value::Dict(_)))
    }
    /// Lifts this snapshot's `options` + `currencies` onto a throwaway base
    /// `Exchange` so the *transpiled* conversion methods can run against it.
    /// The afterConstruct test transpiles its call sites with `exchange:
    /// Value`, so these methods have to exist on `Value` — but the logic
    /// must stay in the transpiled base, not be duplicated here.
    #[cfg(feature = "engine")]
    fn snapshot_as_exchange(&self) -> crate::exchange::Exchange {
        let mut ex = crate::exchange::Exchange::new(None);
        ex.options = crate::runtime::get_value(self, &Value::Str("options".into()));
        ex.currencies = crate::runtime::get_value(self, &Value::Str("currencies".into()));
        ex
    }

    /// `exchange.networkCodeToId(code, currency)` on a snapshot `Value` —
    /// delegates to the transpiled `Exchange::network_code_to_id`.
    pub fn network_code_to_id(&self, code: Value, args: &[Value]) -> Value {
        #[cfg(feature = "engine")]
        {
            let currency = args.first().cloned().unwrap_or(Value::Null);
            return crate::exchange::BaseCore::new(self.snapshot_as_exchange()).network_code_to_id(code, &[currency]);
        }
        #[cfg(not(feature = "engine"))]
        {
            let _ = args;
            code
        }
    }

    /// `exchange.networkIdToCode(networkId, currency)` on a snapshot `Value`
    /// — delegates to the transpiled `Exchange::network_id_to_code`.
    pub fn network_id_to_code(&self, args: &[Value]) -> Value {
        #[cfg(feature = "engine")]
        {
            return Value::from(crate::exchange::BaseCore::new(self.snapshot_as_exchange()).network_id_to_code(args));
        }
        #[cfg(not(feature = "engine"))]
        {
            let _ = args;
            Value::Null
        }
    }

    /// `exchange.extend(a, b, ...)` on a snapshot `Value` — CCXT's shallow
    /// object merge. Pure (ignores exchange state), so it delegates to the
    /// transpiled `Exchange::extend`. Used by the (prediction-aware) transpiled
    /// test harness, where `exchange` is a dynamic `Value` handle.
    pub fn extend(&self, a: Value, args: &[Value]) -> Value {
        #[cfg(feature = "engine")]
        {
            return self.snapshot_as_exchange().extend(a, args);
        }
        #[cfg(not(feature = "engine"))]
        {
            let _ = args;
            a
        }
    }

    /// `exchange.setMarkets(markets)` on a snapshot `Value` — used by the
    /// prediction test harness to seed event-derived markets. Delegates the
    /// indexing to the transpiled `Exchange::set_markets`, then writes the
    /// computed `markets`/`markets_by_id`/`symbols` back onto the `Value`
    /// handle so later `get_value(exchange, "markets")` reads see them.
    pub fn set_markets(&mut self, markets: Value) -> Value {
        #[cfg(feature = "engine")]
        {
            // If this snapshot is backed by a live Core (`__live_id`), route to
            // it so the Core's own `set_markets` runs — for a prediction venue
            // that's `PredictionExchange::set_markets` (outcome→symbol aliasing +
            // populateOutcomes), populating the outcome caches on the very
            // instance the method dispatch uses. Without this, the prediction
            // static request tests seed markets onto a throwaway snapshot and the
            // live Core resolves every outcome by (re)fetching events.
            if let Value::Dict(m) = &*self {
                if let Some(Value::Str(id)) = m.get("__live_id") {
                    if let Some(cb) = live_set_markets_get() {
                        return cb(&id.clone(), markets);
                    }
                }
            }
            let mut ex = crate::exchange::BaseCore::new(self.snapshot_as_exchange());
            let result = ex.set_markets(markets, &[]);
            crate::runtime::add_element_to_object(self, &Value::Str("markets".into()), ex.markets.clone());
            crate::runtime::add_element_to_object(self, &Value::Str("markets_by_id".into()), ex.markets_by_id.clone());
            crate::runtime::add_element_to_object(self, &Value::Str("symbols".into()), Value::Arr(ex.symbols.clone()));
            return result;
        }
        #[cfg(not(feature = "engine"))]
        {
            let _ = markets;
            Value::Null
        }
    }
    /// `side.storeArray(delta)` — insert/update/delete by price (or
    /// by id for the indexed variant). Defined here (rather than next
    /// to `store`) so that derived exchange code which calls
    /// `Value::store_array` on a non-side Value still compiles as a
    /// no-op.
    pub fn store_array(&mut self, delta: Value) {
        if side_kind(self).is_some() { side_store_array(self, delta); }
    }
    pub fn append_to_array(&self, _v: Value) {}

    // ── conversion to / from serde_json ───────────────────────────────────────

    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Value::Null        => serde_json::Value::Null,
            Value::Bool(b)     => serde_json::Value::Bool(*b),
            Value::Int(n)      => serde_json::json!(*n),
            Value::Float(f)    => serde_json::json!(*f),
            Value::Str(s)      => serde_json::Value::String(s.to_string()),
            Value::Arr(a)      => serde_json::Value::Array(a.iter().map(Value::to_json).collect()),
            Value::Dict(m)     => {
                // A side marker keeps its entries in the shared side store —
                // serialize as the plain `[[price, amount], …]` array (CCXT's
                // orderbook.bids/asks shape), matching jsonStringify(orderbook)
                // in the other languages rather than exposing the internal side
                // struct. The WS deep-compare unwraps markers itself, so it's
                // unaffected.
                if m.contains_key("__side_id") {
                    let entries = side_entries_view(m);
                    return serde_json::Value::Array(entries.iter().map(Value::to_json).collect());
                }
                // A shared book keeps its scalar meta (nonce/timestamp/…) in the
                // book store and tags itself with internal markers — drop the
                // markers and surface the meta so the serialized book is the
                // clean { bids, asks, timestamp, datetime, nonce, symbol } form.
                let is_book = m.contains_key("__book_id") || m.contains_key("__bookKind");
                let mut obj = serde_json::Map::new();
                for (k, v) in m.iter() {
                    if is_book && matches!(k.as_str(), "__bookKind" | "__book_id" | "_depth") {
                        continue;
                    }
                    obj.insert(k.clone(), v.to_json());
                }
                if let Some(Value::Int(id)) = m.get("__book_id") {
                    for (k, v) in book_meta_snapshot(*id) { obj.insert(k, v.to_json()); }
                }
                // A cache marker keeps its rolling buffer in the shared cache
                // store — surface it under `_data` for serialization.
                if m.contains_key("__cacheKind") {
                    let data = cache_data_snapshot(m);
                    obj.insert("_data".to_string(),
                        serde_json::Value::Array(data.iter().map(Value::to_json).collect()));
                }
                serde_json::Value::Object(obj)
            }
        }
    }

    pub fn from_json(v: &serde_json::Value) -> Self {
        match v {
            serde_json::Value::Null        => Value::Null,
            serde_json::Value::Bool(b)     => Value::Bool(*b),
            serde_json::Value::Number(n)   => {
                if let Some(i) = n.as_i64()  {
                    Value::Int(i)
                } else if n.is_u64() {
                    // Integer in (i64::MAX, u64::MAX] — a large order/trade/
                    // account id. `Value::Int` is i64 and `f64` would round it,
                    // so preserve the exact digits as a string (Go does the
                    // same). CCXT's safe_integer/safe_number read it back as a
                    // number when needed.
                    Value::Str(n.to_string().into())
                } else if let Some(f) = n.as_f64() {
                    Value::Float(f)
                } else {
                    Value::Null
                }
            }
            serde_json::Value::String(s)   => Value::Str(s.clone().into()),
            serde_json::Value::Array(a)    => Value::Array(a.iter().map(Value::from_json).collect()),
            serde_json::Value::Object(m)   => Value::Map(
                m.iter().map(|(k, v)| (k.clone(), Value::from_json(v))).collect()
            ),
        }
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null        => write!(f, "null"),
            Value::Bool(b)     => write!(f, "{b}"),
            Value::Int(n)      => write!(f, "{n}"),
            Value::Float(fl)   => write!(f, "{fl}"),
            Value::Str(s)      => write!(f, "{s}"),
            Value::Arr(a)      => write!(f, "[{} items]", a.len()),
            Value::Dict(m)     => write!(f, "{{{}  keys}}", m.len()),
        }
    }
}

// ── From / Into conversions ───────────────────────────────────────────────────

// Operator overloads so transpiled code's `!x`, `x && y`, `x || y` over
// Value compile. They follow JS-style truthiness on the Value, not value
// equality. Result type is `Value::Bool`.

impl std::ops::Not for Value {
    type Output = Value;
    fn not(self) -> Value { Value::Bool(!self.is_truthy()) }
}

impl std::ops::Not for &Value {
    type Output = Value;
    fn not(self) -> Value { Value::Bool(!self.is_truthy()) }
}

impl std::ops::BitAnd for Value {
    type Output = Value;
    fn bitand(self, rhs: Value) -> Value {
        Value::Bool(self.is_truthy() && rhs.is_truthy())
    }
}

impl std::ops::BitOr for Value {
    type Output = Value;
    fn bitor(self, rhs: Value) -> Value {
        Value::Bool(self.is_truthy() || rhs.is_truthy())
    }
}

impl From<&str>    for Value { fn from(s: &str)   -> Self { Value::Str(Cow::Owned(s.to_owned())) } }
impl From<String>  for Value { fn from(s: String) -> Self { Value::Str(Cow::Owned(s)) } }
impl From<i64>     for Value { fn from(n: i64)    -> Self { Value::Int(n) } }
impl From<f64>     for Value { fn from(f: f64)    -> Self { Value::Float(f) } }
impl From<bool>    for Value { fn from(b: bool)   -> Self { Value::Bool(b) } }
impl From<Option<i64>> for Value { fn from(n: Option<i64>) -> Self { n.map_or(Value::Null, Value::Int) } }
impl From<Option<f64>> for Value { fn from(n: Option<f64>) -> Self { n.map_or(Value::Null, Value::Float) } }
impl From<Option<&str>> for Value { fn from(s: Option<&str>) -> Self { s.map_or(Value::Null, Value::from) } }
impl From<Option<String>> for Value { fn from(s: Option<String>) -> Self { s.map_or(Value::Null, Value::from) } }
impl From<&Option<String>> for Value { fn from(s: &Option<String>) -> Self { s.as_deref().map_or(Value::Null, Value::from) } }
impl From<Option<Vec<String>>> for Value {
    fn from(l: Option<Vec<String>>) -> Self { l.map_or(Value::Null, |l| Value::from(l.into_iter().map(Value::from).collect::<Vec<Value>>())) }
}
impl From<Option<Vec<Vec<String>>>> for Value {
    fn from(l: Option<Vec<Vec<String>>>) -> Self { l.map_or(Value::Null, |l| Value::from(l.into_iter().map(|r| Value::from(Some(r))).collect::<Vec<Value>>())) }
}
/// `From<ExchangeError>` makes `error.clone()` flow into `&[Value]`
/// slices without an explicit conversion — surfaces the typed error
/// as a `[Kind] message`-shaped string Value, matching how
/// `runtime::panic_msg_to_error` round-trips it back into a typed
/// `ExchangeError` for the caller.
impl From<crate::ExchangeError> for Value {
    fn from(e: crate::ExchangeError) -> Self {
        Value::Str(format!("[{}] {}", e.kind, e.message).into())
    }
}
impl From<HashMap<String, Value>> for Value {
    fn from(m: HashMap<String, Value>) -> Self { Value::Map(m) }
}
impl From<HashMap<String, HashMap<String, Value>>> for Value {
    fn from(m: HashMap<String, HashMap<String, Value>>) -> Self {
        let mut out = HashMap::with_capacity(m.len());
        for (k, v) in m {
            out.insert(k, Value::Map(v));
        }
        Value::Map(out)
    }
}
impl From<Vec<Value>> for Value {
    fn from(a: Vec<Value>) -> Self { Value::Array(a) }
}
impl From<serde_json::Value> for Value {
    fn from(v: serde_json::Value) -> Self { Value::from_json(&v) }
}

// ── Helper free-functions (generated code calls these) ────────────────────────

/// Optional live-snapshot accessor. Installed by `ccxt_tests::live_dispatch`
/// so reads of the heavy fields (`markets`, `markets_by_id`, `symbols`, …)
/// on the test-runner's snapshot don't deep-clone the entire ~4k-entry
/// markets Map on every helper invocation. When `get_value` sees a Map
/// carrying `__live_id`, it consults this callback to resolve the key
/// directly from the cached real `<Id>Core`. Production / non-test code
/// leaves the callback unset and falls through to the normal map lookup.
type LiveLookupFn = fn(id: &str, key: &str) -> Option<Value>;
// Write-once registry: the test harness installs it from `main` before any
// worker thread runs and nothing replaces it. One-shot cell, so every read is a
// plain fn-pointer load with no lock and no atomic at the use site.
static LIVE_LOOKUP: std::sync::OnceLock<LiveLookupFn> = std::sync::OnceLock::new();

pub fn set_live_lookup(f: LiveLookupFn) {
    let _ = LIVE_LOOKUP.set(f);
}

fn live_lookup_get() -> Option<LiveLookupFn> {
    LIVE_LOOKUP.get().copied()
}

/// Keys the live-test harness drops from a `__live_id` snapshot so their reads
/// resolve through `LIVE_LOOKUP` off the Core. `get_value` consults the lookup
/// only for a missing or null snapshot key, so a field the Core holds as a typed
/// container (`symbols` is a `List`, empty rather than null before `loadMarkets`)
/// must not be copied into the snapshot, or the empty copy shadows the live value.
pub const LIVE_SNAPSHOT_STRIPPED_KEYS: &[&str] = &[
    "api", "urls", "fees", "timeframes", "exceptions",
    "features", "precision", "limits", "has", "symbols",
];

// Companion to `LiveLookupFn` but for writing: routes `exchange.setMarkets(...)`
// on a `__live_id` snapshot to the registered *live* Core, so the Core's
// `PredictionExchange::set_markets` override (outcome aliasing + populateOutcomes)
// runs against the real instance the method dispatch will use. Returns the
// resulting markets. See `Value::set_markets`.
type LiveSetMarketsFn = fn(id: &str, markets: Value) -> Value;
static LIVE_SET_MARKETS: std::sync::OnceLock<LiveSetMarketsFn> = std::sync::OnceLock::new();

pub fn set_live_set_markets(f: LiveSetMarketsFn) {
    let _ = LIVE_SET_MARKETS.set(f);
}

fn live_set_markets_get() -> Option<LiveSetMarketsFn> {
    LIVE_SET_MARKETS.get().copied()
}

/// Hot-path `get_value` variant that takes the key as a `&str` directly,
/// skipping a `Value::Str` heap allocation. Used by the `safe_*_k`
/// fast-path readers the transpiler routes literal-key calls through.
#[inline]
pub fn get_value_k(obj: &Value, key: &str) -> Value {
    if let Value::Dict(m) = obj { get_map_value_k(m, key) } else { Value::Null }
}

// Keep the shared state markers and their container operations in the same scope.
include!("value/collections.rs");
include!("value/cache.rs");
include!("value/order_book.rs");
include!("value/tests.rs");
