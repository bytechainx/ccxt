/// The shared map a dict-typed local holds; a non-dict value reads like an empty map.
pub type Dict = Arc<HashMap<String, Value>>;
/// The shared list a list-typed local holds; a non-list value reads like an empty list.
pub type List = Arc<Vec<Value>>;

/// A byte buffer (TS `Uint8Array`): the port's existing binary form, a list of `Value::Int` bytes,
/// behind a typed handle. Boxing it (`Value::from`) moves or shares the same list; nothing is copied.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Bytes(pub List);

impl Bytes {
    pub(crate) fn of(bytes: &[u8]) -> Bytes { Bytes(Arc::new(bytes.iter().map(|b| Value::Int(*b as i64)).collect())) }
}
impl From<Bytes> for Value { fn from(b: Bytes) -> Self { Value::Arr(b.0) } }
impl From<&Bytes> for Value { fn from(b: &Bytes) -> Self { Value::Arr(Arc::clone(&b.0)) } }

/// The rows argument of the base `filter_by_*` helpers: any `Value` by value, or a shared list / ws cache
/// handle by reference (an Arc bump of the same list or marker, read by `to_array` as before).
/// `absent` is the `=== undefined` test of the argument (a `Null` value, a missing list or cache).
pub trait Rows: Clone {
    fn rows(self) -> Value;
    fn absent(&self) -> bool;
}
impl Rows for Value {
    fn rows(self) -> Value { self }
    fn absent(&self) -> bool { self.is_null() }
}
impl Rows for &List {
    fn rows(self) -> Value { Value::from(self) }
    fn absent(&self) -> bool { false }
}
impl Rows for &Dict {
    fn rows(self) -> Value { Value::from(self) }
    fn absent(&self) -> bool { false }
}
impl Rows for &Option<List> {
    fn rows(self) -> Value { Value::from(self) }
    fn absent(&self) -> bool { self.is_none() }
}

/// A container the `safe_*` readers accept: a `Value` by value, a map or list by reference.
/// `key_read` takes a literal key, `read` any key (a string key on a list reads nothing, as `get_value` does).
pub trait KeyRead: Clone {
    fn key_read(&self, key: &str) -> Value;
    fn read(&self, key: &Value) -> Value;
}
impl KeyRead for Value {
    fn key_read(&self, key: &str) -> Value { get_value_k(self, key) }
    fn read(&self, key: &Value) -> Value { get_value(self, key) }
}
impl KeyRead for &Value {
    fn key_read(&self, key: &str) -> Value { get_value_k(self, key) }
    fn read(&self, key: &Value) -> Value { get_value(self, key) }
}
impl KeyRead for &Dict {
    fn key_read(&self, key: &str) -> Value { get_map_value_k(self, key) }
    fn read(&self, key: &Value) -> Value { get_map_value(self, key) }
}
impl KeyRead for &HashMap<String, Value> {
    fn key_read(&self, key: &str) -> Value { get_map_value_k(self, key) }
    fn read(&self, key: &Value) -> Value { get_map_value(self, key) }
}
impl KeyRead for &Vec<Value> {
    fn key_read(&self, _key: &str) -> Value { Value::Null }
    fn read(&self, key: &Value) -> Value { get_list_value(self, key) }
}
impl KeyRead for &List {
    fn key_read(&self, _key: &str) -> Value { Value::Null }
    fn read(&self, key: &Value) -> Value { get_list_value(self, key) }
}
impl KeyRead for &Option<Dict> {
    fn key_read(&self, key: &str) -> Value { self.as_ref().map_or(Value::Null, |m| get_map_value_k(m, key)) }
    fn read(&self, key: &Value) -> Value { self.as_ref().map_or(Value::Null, |m| get_map_value(m, key)) }
}
impl KeyRead for &Option<List> {
    fn key_read(&self, _key: &str) -> Value { Value::Null }
    fn read(&self, key: &Value) -> Value { self.as_ref().map_or(Value::Null, |a| get_list_value(a, key)) }
}
/// A market reads its own map, as the boxed record did.
impl KeyRead for &crate::types::Market {
    fn key_read(&self, key: &str) -> Value { get_value_k(&self.raw, key) }
    fn read(&self, key: &Value) -> Value { get_value(&self.raw, key) }
}
/// An optional market argument reads its own map (Null when absent).
impl KeyRead for Option<&crate::types::Market> {
    fn key_read(&self, key: &str) -> Value { if let Some(m) = self { get_value_k(&m.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(m) = self { get_value(&m.raw, key) } else { Value::Null } }
}
/// A lent optional market reads its own map (Null when absent).
impl KeyRead for &Option<&crate::types::Market> {
    fn key_read(&self, key: &str) -> Value { if let Some(m) = self { get_value_k(&m.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(m) = self { get_value(&m.raw, key) } else { Value::Null } }
}
/// An optional market reads its own map, as the boxed local did (Null when empty).
impl KeyRead for &Option<crate::types::Market> {
    fn key_read(&self, key: &str) -> Value { if let Some(m) = self { get_value_k(&m.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(m) = self { get_value(&m.raw, key) } else { Value::Null } }
}

/// A lent optional market handed to a `Value` slot: its stored record (a shared handle, no copy).
impl From<Option<&crate::types::Market>> for Value {
    fn from(m: Option<&crate::types::Market>) -> Self { if let Some(m) = m { m.raw.clone() } else { Value::Null } }
}

/// A typed currency reads its own map, as the boxed record did.
impl KeyRead for &crate::types::Currency {
    fn key_read(&self, key: &str) -> Value { get_value_k(&self.raw, key) }
    fn read(&self, key: &Value) -> Value { get_value(&self.raw, key) }
}
/// An optional typed currency reads its own map (Null when empty).
impl KeyRead for &Option<crate::types::Currency> {
    fn key_read(&self, key: &str) -> Value { if let Some(c) = self { get_value_k(&c.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(c) = self { get_value(&c.raw, key) } else { Value::Null } }
}
/// An optional currency argument reads its own map (Null when absent).
impl KeyRead for Option<&crate::types::Currency> {
    fn key_read(&self, key: &str) -> Value { if let Some(c) = self { get_value_k(&c.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(c) = self { get_value(&c.raw, key) } else { Value::Null } }
}
/// A lent optional currency reads its own map (Null when absent).
impl KeyRead for &Option<&crate::types::Currency> {
    fn key_read(&self, key: &str) -> Value { if let Some(c) = self { get_value_k(&c.raw, key) } else { Value::Null } }
    fn read(&self, key: &Value) -> Value { if let Some(c) = self { get_value(&c.raw, key) } else { Value::Null } }
}

/// A lent optional currency handed to a `Value` slot: its stored record (one shared-handle copy, as `get_arg` made).
impl From<Option<&crate::types::Currency>> for Value {
    fn from(c: Option<&crate::types::Currency>) -> Self { c.map(|c| &c.raw).cloned().unwrap_or_default() }
}

/// Extra operands of `extend` / `deep_extend`: a `Value` slice, or a dict local lent by reference.
pub trait MergeOperands {
    fn for_each_map(self, f: impl FnMut(&HashMap<String, Value>));
    fn for_each_operand(self, f: impl FnMut(Value));
}
impl MergeOperands for &[Value] {
    fn for_each_map(self, mut f: impl FnMut(&HashMap<String, Value>)) { for v in self { if let Value::Dict(m) = v { f(m) } } }
    fn for_each_operand(self, mut f: impl FnMut(Value)) { for v in self { f(v.clone()) } }
}
impl<const N: usize> MergeOperands for &[Value; N] {
    fn for_each_map(self, f: impl FnMut(&HashMap<String, Value>)) { (&self[..]).for_each_map(f) }
    fn for_each_operand(self, f: impl FnMut(Value)) { (&self[..]).for_each_operand(f) }
}
impl MergeOperands for &[&Dict; 1] {
    fn for_each_map(self, mut f: impl FnMut(&HashMap<String, Value>)) { f(self[0]) }
    fn for_each_operand(self, mut f: impl FnMut(Value)) { f(Value::Dict(Arc::clone(self[0]))) }
}
/// An optional dict local lent to `extend`: `Some` merges its map, `None` merges nothing (as the boxed `Null` did).
impl MergeOperands for &[&Option<Dict>; 1] {
    fn for_each_map(self, mut f: impl FnMut(&HashMap<String, Value>)) { if let Some(m) = self[0] { f(m) } }
    fn for_each_operand(self, mut f: impl FnMut(Value)) { f(Value::from(self[0])) }
}

/// The first operand of `extend`: a `Value` or a dict local (owned or lent); the map is copied only when shared.
pub trait ExtendHead { fn into_head(self) -> HashMap<String, Value>; }
impl ExtendHead for Value { fn into_head(self) -> HashMap<String, Value> { if let Value::Dict(m) = self { Arc::try_unwrap(m).unwrap_or_else(|x| (*x).clone()) } else { HashMap::new() } } }
impl ExtendHead for &Value { fn into_head(self) -> HashMap<String, Value> { if let Value::Dict(m) = self { (**m).clone() } else { HashMap::new() } } }
impl ExtendHead for Dict { fn into_head(self) -> HashMap<String, Value> { Arc::try_unwrap(self).unwrap_or_else(|x| (*x).clone()) } }
impl ExtendHead for &Dict { fn into_head(self) -> HashMap<String, Value> { (**self).clone() } }
/// ral-43c: an optional map (`safeDict` with no default, a nil-declared endpoint answer): `None` merges onto an empty map,
/// exactly as the boxed `Value::Null` head did.
impl ExtendHead for Option<Dict> { fn into_head(self) -> HashMap<String, Value> { self.map(ExtendHead::into_head).unwrap_or_default() } }
impl ExtendHead for &Option<Dict> { fn into_head(self) -> HashMap<String, Value> { self.as_ref().map(ExtendHead::into_head).unwrap_or_default() } }

/// ral-43c: the key of the runtime `get_value`: a boxed `&Value`, or a typed string local (`&str`, `Option<&str>`) that is
/// boxed here to the same `Str` / `Null` key the boxed read used, so the lookup is unchanged.
pub trait ValueKey { fn with_key<R>(self, f: impl FnOnce(&Value) -> R) -> R; }
impl ValueKey for &Value { fn with_key<R>(self, f: impl FnOnce(&Value) -> R) -> R { f(self) } }
impl ValueKey for &&Value { fn with_key<R>(self, f: impl FnOnce(&Value) -> R) -> R { f(self) } }
impl ValueKey for &str { fn with_key<R>(self, f: impl FnOnce(&Value) -> R) -> R { f(&Value::from(self)) } }
impl ValueKey for Option<&str> { fn with_key<R>(self, f: impl FnOnce(&Value) -> R) -> R { match self { Some(s) => f(&Value::from(s)), None => f(&Value::Null) } } }

/// The object `omit` drops keys from: a `Value` by value, or a dict local lent by reference (shares the map).
pub trait OmitSource { fn into_operand(self) -> Value; }
impl OmitSource for Value { fn into_operand(self) -> Value { self } }
impl OmitSource for &Dict { fn into_operand(self) -> Value { Value::Dict(Arc::clone(self)) } }
/// ral-48d: an optional map local (`safeDict` with no default, a nil-declared map rewritten by its own omit): `None`
/// answers `Value::Null` exactly as the boxed Null passed through `omit`; `Some(m)` drops keys from the shared map.
impl OmitSource for Option<Dict> { fn into_operand(self) -> Value { self.map(Value::Dict).unwrap_or(Value::Null) } }
impl OmitSource for &Option<Dict> { fn into_operand(self) -> Value { self.as_ref().map(|m| Value::Dict(Arc::clone(m))).unwrap_or(Value::Null) } }
/// The keys `omit` drops: a `Value` (one string, or a list whose string items are keys; anything else drops nothing),
/// or a literal key list printed as `&["a", "b"]`.
pub trait OmitKeys { fn for_each_key(self, f: impl FnMut(&str)); }
impl OmitKeys for Value {
    fn for_each_key(self, mut f: impl FnMut(&str)) {
        match self {
            Value::Arr(ks) => { for k in ks.iter() { if let Value::Str(s) = k { f(s.as_ref()); } } }
            Value::Str(s) => f(s.as_ref()),
            _ => {}
        }
    }
}
impl<const N: usize> OmitKeys for &[&str; N] { fn for_each_key(self, mut f: impl FnMut(&str)) { for k in self.iter() { f(k); } } }
/// A dict local lent to a `params: impl Into<Value>` parameter: the shared map, not a copy.
impl From<&Dict> for Value { fn from(m: &Dict) -> Self { Value::Dict(Arc::clone(m)) } }
impl From<&List> for Value { fn from(a: &List) -> Self { Value::Arr(Arc::clone(a)) } }
/// A dict local moved into a `Value` parameter: the map itself, no copy.
impl From<Dict> for Value { fn from(m: Dict) -> Self { Value::Dict(m) } }
impl From<&Option<List>> for Value { fn from(a: &Option<List>) -> Self { match a { Some(l) => Value::Arr(Arc::clone(l)), None => Value::Null } } }
/// An optional dict local lent to an `impl Into<Value>` parameter: the shared map for `Some`, `Value::Null` for `None`.
impl From<&Option<Dict>> for Value { fn from(m: &Option<Dict>) -> Self { match m { Some(d) => Value::Dict(Arc::clone(d)), None => Value::Null } } }
/// A ws hash or key slot reads a `Value` key as its string (any other variant is no key).
impl<'a> From<&'a Value> for Option<&'a str> { fn from(v: &'a Value) -> Self { v.as_str() } }

/// `get_value_k` on the map itself.
pub fn get_map_value_k(m: &HashMap<String, Value>, key: &str) -> Value {
    {
        // A shared order book keeps its scalar meta (nonce/timestamp/…) in the
        // book store; route those through it so the safe_* helpers (which go via
        // get_value_k) see the shared value, not the empty Dict slot.
        if is_book_meta_key(key) {
            if let Some(id) = book_id_of(m) { return book_meta_get(id, key); }
        }
        if key == "cache" {
            if let Some(id) = book_id_of(m) { return book_cache_handle(id); }
        }
        if let Some(v) = m.get(key) {
            if !matches!(v, Value::Null) {
                return v.clone();
            }
        }
        if let Some(id_val) = m.get("__live_id") {
            if let (Value::Str(id), Some(cb)) = (id_val, live_lookup_get()) {
                if let Some(v) = cb(id, key) { return v; }
            }
        }
    }
    Value::Null
}

/// Access a value in a map by string key, or array by integer key encoded as
/// a `Value::Str` / `Value::Int`. Returns `Value::Null` on miss.
/// ral-43c: the key is `impl ValueKey` (a boxed `&Value`, or a typed `&str` / `Option<&str>` boxed to the same key).
pub fn get_value(obj: &Value, key: impl ValueKey) -> Value {
    key.with_key(|key| get_value_boxed(obj, key))
}

fn get_value_boxed(obj: &Value, key: &Value) -> Value {
    match (obj, key) {
        (Value::Dict(m), _) => get_map_value(m, key),
        (Value::Arr(a), _) => get_list_value(a, key),
        // JS string indexing: `s[i]` returns the i-th character as a
        // 1-char string (e.g. bitfinex `amountString[0] === '-'` to detect
        // a negative). Char-based so multi-byte UTF-8 is handled.
        (Value::Str(s), Value::Int(i)) => {
            if *i < 0 {
                return Value::Null;
            }
            match s.chars().nth(*i as usize) {
                Some(c) => Value::Str(c.to_string().into()),
                None    => Value::Null,
            }
        }
        _ => Value::Null,
    }
}

/// `get_value` on the map itself.
pub fn get_map_value(m: &HashMap<String, Value>, key: &Value) -> Value {
    // Cache / order-book / side markers expose numeric indexing as if
    // they were arrays — `cache[i]` reads `_data[i]`, `side[i]` reads
    // `_entries[i]`. Handle this before the regular dict lookup so the
    // transpiled `get_value(&cache, &Value::Int(0))` calls reach the
    // right backing buffer.
    // The index may arrive as an Int (`get_value(&side, &Value::Int(0))`) or as
    // a numeric string — the `safe_*` helpers stringify their key, so
    // `safe_value(cache, 0)` reaches here as `Str("0")`. Accept both.
    {
        let idx = match key {
            Value::Int(i) if *i >= 0 => Some(*i as usize),
            Value::Str(s) => s.parse::<usize>().ok(),
            _ => None,
        };
        if let Some(i) = idx {
            if let Some(id) = book_cache_id_of(m) {
                return book_cache_at(id, i);
            }
            if m.contains_key("__cacheKind") {
                return cache_at(m, i);
            }
            if m.contains_key("__sideKind") {
                return side_entry_at(m, i);
            }
        }
    }
    match key {
        Value::Str(k) => {
            // A shared order book keeps its scalar meta (nonce/timestamp/…) in
            // the book store so mutations propagate across clones.
            if is_book_meta_key(k) {
                if let Some(id) = book_id_of(m) { return book_meta_get(id, k); }
            }
            if k == "cache" {
                if let Some(id) = book_id_of(m) { return book_cache_handle(id); }
            }
            // A cache marker's `hashmap` (bucket index) lives in the shared
            // store cell, not the marker Dict — route the read there so a
            // transpiled `cache.hashmap` sees live bucket state (the base-ws
            // eviction test counts `Object.keys(cache.hashmap)`).
            if k == "hashmap" && m.contains_key("__cacheKind") {
                if let Some(id) = cache_id_of_m(m) {
                    return with_cache_cell(id, |c| c.get("hashmap").cloned().unwrap_or(Value::Null));
                }
                return m.get("hashmap").cloned().unwrap_or(Value::Null);
            }
            // A client handle (`Map{url, subscriptions, futures}`) serves its
            // subscriptions/futures live from the WS registry, so a read after a
            // write (upbit sets subs then reads them back to build its subscribe
            // frame) is coherent rather than a stale embedded snapshot.
            if (k == "subscriptions" || k == "futures")
                && m.contains_key("subscriptions") && m.contains_key("futures")
            {
                if let Some(field) = crate::pro::ws_client::client_field_live(m, k) {
                    return field;
                }
            }
            // Snapshot value wins WHEN PRESENT AND NON-NULL. Tests that
            // mutate `exchange.options` (e.g. kucoin broker-id test) need
            // the snapshot view to take precedence; but `to_value`
            // pre-populates heavy fields like `markets` with `Null`
            // before `load_markets` runs, so we still need to fall back
            // to the live-lookup if the snapshot value is null.
            let snapshot_val = m.get(k.as_ref());
            if let Some(v) = snapshot_val {
                if !matches!(v, Value::Null) {
                    return v.clone();
                }
            }
            if let Some(id_val) = m.get("__live_id") {
                if let (Value::Str(id), Some(cb)) = (id_val, live_lookup_get()) {
                    if let Some(v) = cb(id, k) { return v; }
                }
            }
            Value::Null
        }
        _ => Value::Null,
    }
}

/// `get_value` on the list itself.
pub fn get_list_value(a: &[Value], key: &Value) -> Value {
    match key {
        Value::Int(i) => a.get(*i as usize).cloned().unwrap_or(Value::Null),
        Value::Str(k) => {
            if let Ok(i) = k.parse::<usize>() {
                a.get(i).cloned().unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
        _ => Value::Null,
    }
}

/// Set a key/index in a map or array value.
pub fn set_value(obj: &mut Value, key: &Value, val: Value) {
    match (obj, key) {
        (Value::Dict(m), Value::Str(k)) => {
            if try_book_meta_write(m, k, &val) { return; }
            // Persist to the live client AND keep the local snapshot coherent so
            // code that reads back what it just wrote (upbit builds its subscribe
            // frame from `object_keys(client.subscriptions)`) sees the new entry.
            try_ws_subs_write(m, k, &val);
            try_ws_sub_field_write(m, k, &val);
            Arc::make_mut(m).insert(k.to_string(), val);
        }
        (Value::Arr(a), Value::Int(i)) => {
            let idx = *i as usize;
            let a = Arc::make_mut(a);
            if idx < a.len() { a[idx] = val; }
        }
        _ => {}
    }
}

// ── safeXxx helpers (mirrors Exchange.ts safe helpers) ─────────────────────

pub fn safe_string(obj: &Value, key: &str, default: Option<&str>) -> Option<String> {
    let v = get_value(obj, &Value::Str(key.to_owned().into()));
    match v {
        Value::Str(s)  => Some(s.to_string()),
        Value::Int(n)  => Some(n.to_string()),
        Value::Float(f)=> Some(f.to_string()),
        // Booleans are not strings/finite numbers → TS `safeString` returns the
        // default for them (not "true"/"false"), same as lists/dicts.
        Value::Null    => default.map(str::to_owned),
        _              => default.map(str::to_owned),
    }
}

pub fn safe_number(obj: &Value, key: &str, default: Option<f64>) -> Option<f64> {
    let v = get_value(obj, &Value::Str(key.to_owned().into()));
    match v {
        Value::Float(f) => Some(f),
        Value::Int(n)   => Some(n as f64),
        Value::Str(s)   => s.parse::<f64>().ok().or(default),
        _               => default,
    }
}

pub fn safe_integer(obj: &Value, key: &str, default: Option<i64>) -> Option<i64> {
    let v = get_value(obj, &Value::Str(key.to_owned().into()));
    match v {
        Value::Int(n)   => Some(n),
        Value::Float(f) => Some(f as i64),
        Value::Str(s)   => s.parse::<i64>().ok().or(default),
        _               => default,
    }
}

pub fn safe_bool(obj: &Value, key: &str, default: Option<bool>) -> Option<bool> {
    let v = get_value(obj, &Value::Str(key.to_owned().into()));
    match v {
        Value::Bool(b)  => Some(b),
        Value::Int(n)   => Some(n != 0),
        Value::Str(s)   => match s.to_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false"| "0" | "no"  => Some(false),
            _                    => default,
        },
        _               => default,
    }
}

/// Recursively merges `src` into `dst`.
/// For map/map overlaps the source fields win (deep extend).
pub fn deep_extend(dst: Value, src: Value) -> Value {
    match (dst, src) {
        (Value::Dict(mut d), Value::Dict(s)) => {
            let dm = Arc::make_mut(&mut d);
            let sm = Arc::try_unwrap(s).unwrap_or_else(|arc| (*arc).clone());
            for (k, v) in sm {
                let entry = dm.shift_remove(&k).unwrap_or(Value::Null);
                dm.insert(k, deep_extend(entry, v));
            }
            Value::Dict(d)
        }
        (_, src) => src,
    }
}
