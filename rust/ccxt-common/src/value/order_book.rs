// ────────────────────────────────────────────────────────────────────────────
// WS order-book helpers — operate on the `Value::Dict` markers from
// `crate::pro::order_book`. Tag layout:
//   * `__bookKind`  ∈ {OrderBook, IndexedOrderBook, CountedOrderBook}
//   * `__sideKind`  ∈ {OrderBookSide, IndexedOrderBookSide,
//                      CountedOrderBookSide}  (carried under `bids`/`asks`)
// ────────────────────────────────────────────────────────────────────────────

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Float(f) => *f,
        Value::Int(n)   => *n as f64,
        Value::Str(s)   => s.parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// Whether `v` is an order-book marker (carries `__bookKind`).
pub(crate) fn book_kind_of(v: &Value) -> bool { book_kind(v).is_some() }

fn book_kind(v: &Value) -> Option<String> {
    match v { Value::Dict(d) => match d.get("__bookKind") {
        Some(Value::Str(s)) => Some(s.to_string()), _ => None,
    }, _ => None }
}

// ────────────────────────────────────────────────────────────────────────────
// Shared book scalar-metadata store.
//
// Like side entries, an OrderBook's scalar fields must be shared across clones:
// WS handlers mutate a book pulled out of `self.orderbooks` (a COW clone) and
// expect the write visible on the next message — okx's per-message seqId nonce
// check reads the book's `nonce`, written inside `handle_order_book_message` on
// a clone. These fields live in a store keyed by a stable `__book_id`; bids/asks
// stay in the Dict (their entries are already shared via `__side_id`).

/// Scalar book fields that live in the shared meta store (not the Dict).
fn is_book_meta_key(k: &str) -> bool {
    matches!(k, "timestamp" | "datetime" | "nonce" | "symbol" | "checksum")
}

pub(crate) fn alloc_book_id() -> i64 {
    store_op(|s| {
        s.last_book_id += 1;
        let id = s.last_book_id;
        s.books.entry(id).or_default();
        id
    })
}

fn book_id_of(m: &HashMap<String, Value>) -> Option<i64> {
    match m.get("__book_id") { Some(Value::Int(n)) => Some(*n), _ => None }
}

fn book_meta_get(id: i64, k: &str) -> Value {
    let k = k.to_string();
    store_op(move |s| {
        s.books.get(&id).and_then(|b| b.meta.get(&k).cloned()).unwrap_or(Value::Null)
    })
}

pub(crate) fn book_meta_set(id: i64, k: &str, v: Value) {
    let k = k.to_string();
    store_op(move |s| { s.books.entry(id).or_default().meta.insert(k, v); });
}

fn book_meta_snapshot(id: i64) -> Vec<(String, Value)> {
    store_op(move |s| {
        s.books.get(&id)
            .map(|b| b.meta.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default()
    })
}

// A JS `OrderBook` also carries a mutable `cache` array — venues that fetch a
// REST/`req` snapshot buffer live deltas into `orderbook.cache` while the
// snapshot is in flight (binance, htx, …). Like the sides/meta, the cache must
// be shared across clones: `orderbook.cache.push(msg)` transpiles to
// `append_to_array(get_value(&book, "cache"), msg)`, and get_value returns a COW
// clone. So `get_value(book, "cache")` returns a lightweight handle carrying
// `__book_cache_id`, and length/index/append/clear route through this store.

/// Build a cache handle for a book id (returned by `get_value(book, "cache")`).
fn book_cache_handle(id: i64) -> Value {
    let mut h = HashMap::new();
    h.insert("__book_cache_id".to_string(), Value::Int(id));
    Value::Dict(Arc::new(h))
}

fn book_cache_id_of(m: &HashMap<String, Value>) -> Option<i64> {
    match m.get("__book_cache_id") { Some(Value::Int(n)) => Some(*n), _ => None }
}

pub(crate) fn book_cache_push(id: i64, v: Value) {
    store_op(move |s| { s.books.entry(id).or_default().cache.push(v); });
}

fn book_cache_len(id: i64) -> usize {
    store_op(move |s| s.books.get(&id).map(|b| b.cache.len()).unwrap_or(0))
}

/// Length of a cache handle Dict's backing store, or None if `m` isn't a handle.
pub(crate) fn book_cache_len_of(m: &HashMap<String, Value>) -> Option<usize> {
    book_cache_id_of(m).map(book_cache_len)
}

/// If `m` is a tagged live-subscriptions snapshot, apply `client.subscriptions
/// [key] = val` to the matching generation.
pub(crate) fn try_ws_subs_write(m: &HashMap<String, Value>, key: &str, val: &Value) -> bool {
    if matches!(key, "__ws_subs_url" | "__ws_client_epoch") { return false; }
    if let (Some(Value::Str(url)), Some(Value::Int(epoch))) =
        (m.get("__ws_subs_url"), m.get("__ws_client_epoch"))
    {
        crate::pro::ws_client::value_subs_insert(url, *epoch, key, val.clone());
        return true;
    }
    false
}

/// If `m` is a tagged subscription dict, persist the field on its generation.
pub(crate) fn try_ws_sub_field_write(m: &HashMap<String, Value>, key: &str, val: &Value) -> bool {
    if matches!(key, "__ws_sub_ref" | "__ws_client_epoch") { return false; }
    if let (Some(Value::Str(subref)), Some(Value::Int(epoch))) =
        (m.get("__ws_sub_ref"), m.get("__ws_client_epoch"))
    {
        crate::pro::ws_client::value_sub_field_write(subref, *epoch, key, val.clone());
        return true;
    }
    false
}

/// If `m` is a tagged live-subscriptions snapshot, delete the entry on its generation.
pub(crate) fn try_ws_subs_remove(m: &HashMap<String, Value>, key: &str) -> bool {
    if let (Some(Value::Str(url)), Some(Value::Int(epoch))) =
        (m.get("__ws_subs_url"), m.get("__ws_client_epoch"))
    {
        crate::pro::ws_client::value_subs_remove(url, *epoch, key);
        return true;
    }
    false
}

/// If `obj` is a cache handle, push `v` into its store and return true.
pub(crate) fn try_book_cache_push(obj: &Value, v: &Value) -> bool {
    if let Value::Dict(m) = obj {
        if let Some(id) = book_cache_id_of(m) { book_cache_push(id, v.clone()); return true; }
    }
    false
}

fn book_cache_at(id: i64, i: usize) -> Value {
    store_op(move |s| s.books.get(&id).and_then(|b| b.cache.get(i).cloned()).unwrap_or(Value::Null))
}

/// Replace a book's cache contents (from `book.cache = [...]`, usually to clear).
pub(crate) fn book_cache_set(id: i64, items: Vec<Value>) {
    store_op(move |s| { s.books.entry(id).or_default().cache = items; });
}

/// Snapshot a WS cache's rolling buffer as a plain array. Handles both the
/// `_data`-backed ArrayCache / ArrayCacheByTimestamp (trades, ohlcv, tickers)
/// and the registry-backed order-book cache handle. Returns `None` when `v`
/// isn't a cache — `to_array` then falls back to its generic Dict handling.
/// Without this, `to_array(cache)` would surface the cache's meta fields
/// (`__cacheKind`, counters, boolean flags) as if they were entries.
pub fn cache_entries_as_value(v: &Value) -> Option<Value> {
    if let Value::Dict(m) = v {
        if let Some(id) = book_cache_id_of(m) {
            let items = store_op(move |s| s.books.get(&id).map(|b| b.cache.clone()).unwrap_or_default());
            return Some(Value::Array(items));
        }
        if m.contains_key("__cacheKind") {
            return Some(Value::Array(cache_data_snapshot(m)));
        }
    }
    None
}

/// If `m` is a shared book and `k` a meta key, write `v` to the book store and
/// return true (the caller should skip its own Dict insert); else false.
pub(crate) fn try_book_meta_write(m: &HashMap<String, Value>, k: &str, v: &Value) -> bool {
    if is_book_meta_key(k) {
        if let Some(id) = book_id_of(m) { book_meta_set(id, k, v.clone()); return true; }
    }
    // `book.cache = [...]` — replace the shared cache store (usually a clear).
    if k == "cache" {
        if let Some(id) = book_id_of(m) {
            let items = match v { Value::Arr(a) => a.as_ref().clone(), _ => Vec::new() };
            book_cache_set(id, items);
            return true;
        }
    }
    false
}

/// Expand a shared book Dict into a plain Dict carrying its meta fields (for
/// serialization / equality). Strips `__book_id` so the result is inert.
pub fn book_fields_as_value(v: &Value) -> Option<Value> {
    match v {
        Value::Dict(d) if d.contains_key("__book_id") => {
            let mut out: HashMap<String, Value> = (**d).clone();
            out.shift_remove("__book_id");
            if let Some(Value::Int(id)) = d.get("__book_id") {
                for (k, val) in book_meta_snapshot(*id) { out.insert(k, val); }
            }
            Some(Value::Dict(Arc::new(out)))
        }
        _ => None,
    }
}

// ────────────────────────────────────────────────────────────────────────────
// Shared side backing store.
//
// In JS an `OrderBookSide` is a mutable object; the WS handlers routinely do
// `const bookside = book['asks']; storeDeltas(bookside, deltas)` where the
// helper mutates `bookside` in place and the change is visible through `book`.
// Our `Value` is copy-on-write (Arc), so cloning the side Dict and mutating the
// clone (the transpiled `handle_deltas(side.clone(), …)` shape) would lose the
// writes. To restore shared mutability we keep the side's `_entries` (and the
// indexed-side `hashmap`) OUTSIDE the Dict, in a global store keyed by a stable
// `__side_id` that survives cloning. All reads and writes go through the store,
// so every clone of a side Dict points at the same buffer — matching JS.
/// One order-book level. The price sort-key is stored inline so the bisect
/// reads it straight from the contiguous `entries` Vec instead of chasing a
/// per-level `Arc<Vec<Value>>` (the scattered-allocation cache cost L1nkus
/// flagged). `entry` keeps the full original level Value (extra columns, string
/// forms) so reads, checksums and serialization stay byte-identical.
struct Level {
    price: f64,   // raw price; the sort key (bids sort on -price)
    entry: Value, // the full [price, amount, …] level as delivered
}
#[derive(Default)]
struct SideCell {
    entries: Vec<Level>,
    hashmap: HashMap<String, Value>,
}


/// Allocate a fresh, empty side cell and return its id.
fn alloc_side_id() -> i64 {
    store_op(|s| {
        s.last_side_id += 1;
        let id = s.last_side_id;
        s.sides.insert(id, SideCell::default());
        id
    })
}

/// Clear (but keep) an existing side cell — used on reset so the id stays
/// stable across reseeds instead of leaking a new cell each time.
fn clear_side_cell(id: i64) {
    store_op(move |s| {
        let cell = s.sides.entry(id).or_default();
        cell.entries.clear();
        cell.hashmap.clear();
    });
}

fn side_id_of(m: &HashMap<String, Value>) -> Option<i64> {
    match m.get("__side_id") { Some(Value::Int(n)) => Some(*n), _ => None }
}

/// Snapshot a side's entries (clone) — for read paths (indexing, length, JSON).
fn side_entries_view(m: &HashMap<String, Value>) -> Vec<Value> {
    match side_id_of(m) {
        Some(id) => store_op(move |s| s.sides.get(&id)
            .map(|c| c.entries.iter().map(|l| l.entry.clone()).collect()).unwrap_or_default()),
        // Legacy fallback: a side Dict that still carries an inline `_entries`.
        None => match m.get("_entries") { Some(Value::Arr(a)) => a.as_ref().clone(), _ => Vec::new() },
    }
}

fn side_entry_at(m: &HashMap<String, Value>, i: usize) -> Value {
    match side_id_of(m) {
        Some(id) => store_op(move |s| s.sides.get(&id)
            .and_then(|c| c.entries.get(i).map(|l| l.entry.clone())).unwrap_or(Value::Null)),
        None => match m.get("_entries") {
            Some(Value::Arr(a)) => a.get(i).cloned().unwrap_or(Value::Null), _ => Value::Null },
    }
}

pub(crate) fn side_entries_len(m: &HashMap<String, Value>) -> usize {
    match side_id_of(m) {
        Some(id) => store_op(move |s| s.sides.get(&id).map(|c| c.entries.len()).unwrap_or(0)),
        None => match m.get("_entries") { Some(Value::Arr(a)) => a.len(), _ => 0 },
    }
}

/// Hand `f` the side's cell on the store's owner thread. No-op if the side
/// carries no `__side_id`.
fn with_side_cell<R>(m: &HashMap<String, Value>, f: impl FnOnce(&mut SideCell) -> R + Send + 'static) -> Option<R>
where
    R: Send + 'static,
{
    let id = side_id_of(m)?;
    Some(store_op(move |s| f(s.sides.entry(id).or_default())))
}

/// Public: snapshot a side marker's entries as a `Value` array, or `None` when
/// `v` is not a side marker. Entries live in the shared side store (not the
/// Dict), so callers that need the raw `[[price, size, …], …]` list — test
/// helpers, serializers — go through this.
pub fn side_entries_as_value(v: &Value) -> Option<Value> {
    match v {
        Value::Dict(d) if d.contains_key("__sideKind") => Some(Value::List(side_entries_view(d))),
        _ => None,
    }
}

/// `[price, amount]` for one level row (`Value::Arr`), coercing Str/Int/Float.
/// Returns `None` for a short/non-numeric row so it can be dropped.
fn row_price_amount(row: &Value) -> Option<[f64; 2]> {
    let r = match row { Value::Arr(a) => a, _ => return None };
    let num = |cell: Option<&Value>| -> f64 {
        match cell {
            Some(Value::Float(f)) => *f,
            Some(Value::Int(n)) => *n as f64,
            Some(Value::Str(s)) => s.parse().unwrap_or(f64::NAN),
            _ => f64::NAN,
        }
    };
    let p = num(r.first());
    let a = num(r.get(1));
    if p.is_nan() || a.is_nan() { None } else { Some([p, a]) }
}

/// Read a side marker's levels as `[price, amount]` pairs straight from the
/// shared side store — no intermediate `Value` list is materialised, so the
/// typed `OrderBook::from_value` decode reads the book without cloning every
/// level. Returns `None` when `v` is not a side marker (the caller then reads a
/// plain `Value::Arr`). NaN/short rows are dropped (not valid book levels).
pub fn side_price_amounts(v: &Value) -> Option<Vec<[f64; 2]>> {
    let d = match v {
        Value::Dict(d) if d.contains_key("__sideKind") => d,
        _ => return None,
    };
    let out = match side_id_of(d) {
        Some(id) => store_op(move |s| match s.sides.get(&id) {
            Some(cell) => cell.entries.iter().filter_map(|l| row_price_amount(&l.entry)).collect(),
            None => Vec::new(),
        }),
        None => match d.get("_entries") {
            Some(Value::Arr(a)) => a.iter().filter_map(row_price_amount).collect(),
            _ => Vec::new(),
        },
    };
    Some(out)
}

/// Build a fresh side marker Dict backed by a new (empty) shared cell.
pub(crate) fn make_side_marker(side_kind: &str, is_bid: bool, depth: i64) -> Value {
    let sid = alloc_side_id();
    let mut m = HashMap::new();
    m.insert("__sideKind".to_string(), Value::Str(side_kind.to_string().into()));
    m.insert("_isBid".to_string(),     Value::Bool(is_bid));
    m.insert("_depth".to_string(),     Value::Int(depth));
    m.insert("__side_id".to_string(),  Value::Int(sid));
    Value::Dict(Arc::new(m))
}

fn side_kind(v: &Value) -> Option<String> {
    match v { Value::Dict(d) => match d.get("__sideKind") {
        Some(Value::Str(s)) => Some(s.to_string()), _ => None,
    }, _ => None }
}

fn side_is_bid(m: &HashMap<String, Value>) -> bool {
    matches!(m.get("_isBid"), Some(Value::Bool(true)))
}

fn side_depth(m: &HashMap<String, Value>) -> usize {
    match m.get("_depth") {
        Some(Value::Int(n)) if *n > 0 => *n as usize,
        _ => usize::MAX / 2,
    }
}

fn level_price(entries: &[Level]) -> impl Fn(usize) -> f64 + '_ {
    move |i: usize| entries[i].price
}

fn bisect_left_by(len: usize, target: f64, is_bid: bool, get_price: impl Fn(usize) -> f64) -> usize {
    let mut lo = 0usize;
    let mut hi = len;
    while lo < hi {
        let mid = (lo + hi) / 2;
        let p = get_price(mid);
        let ip = if is_bid { -p } else { p };
        if ip < target { lo = mid + 1; } else { hi = mid; }
    }
    lo
}

fn delta_field<T>(d: &Value, idx: usize, parse: impl Fn(&Value) -> T, default: T) -> T {
    match d {
        Value::Arr(a) => match a.get(idx) { Some(v) => parse(v), None => default },
        _ => default,
    }
}

fn entry_id(entries: &[Level], i: usize) -> String {
    if let Value::Arr(a) = &entries[i].entry {
        if let Some(v) = a.get(2) {
            return match v {
                Value::Str(s) => s.to_string(),
                Value::Int(n) => n.to_string(),
                _ => String::new(),
            };
        }
    }
    String::new()
}

fn side_store_array(side: &Value, delta: Value) {
    let kind = side_kind(side).unwrap_or_default();
    let m = match side { Value::Dict(d) => d.as_ref(), _ => return };
    let is_bid = side_is_bid(m);
    with_side_cell(m, move |cell| {
    match kind.as_str() {
        "OrderBookSide" => {
            let price = delta_field(&delta, 0, as_f64, 0.0);
            let size  = delta_field(&delta, 1, as_f64, 0.0);
            let target = if is_bid { -price } else { price };
            let entries = &mut cell.entries;
            let idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
            let matches_here = idx < entries.len()
                && (if is_bid { -entries[idx].price } else { entries[idx].price }) == target;
            if size != 0.0 {
                if matches_here {
                    entries[idx] = Level { price, entry: delta };
                } else {
                    entries.insert(idx, Level { price, entry: delta });
                }
            } else if matches_here {
                entries.remove(idx);
            }
        }
        "CountedOrderBookSide" => {
            let price = delta_field(&delta, 0, as_f64, 0.0);
            let size  = delta_field(&delta, 1, as_f64, 0.0);
            let count = delta_field(&delta, 2, as_f64, 0.0);
            // JS gates a counted store on `size && count`, but some venues drive
            // a counted book with no numeric count in slot 2 — bitget stores
            // `[price, size, [rawPrice, rawSize]]` (the raw pair, for checksums).
            // Only treat slot 2 as a count when it's actually a number; otherwise
            // gate on size alone so the entry stores.
            let has_count = matches!(&delta,
                Value::Arr(a) if matches!(a.get(2), Some(Value::Int(_)) | Some(Value::Float(_))));
            let store_it = if has_count { size != 0.0 && count != 0.0 } else { size != 0.0 };
            let target = if is_bid { -price } else { price };
            let entries = &mut cell.entries;
            let idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
            let matches_here = idx < entries.len()
                && (if is_bid { -entries[idx].price } else { entries[idx].price }) == target;
            if store_it {
                if matches_here {
                    entries[idx] = Level { price, entry: delta };
                } else {
                    entries.insert(idx, Level { price, entry: delta });
                }
            } else if matches_here {
                entries.remove(idx);
            }
        }
        "IndexedOrderBookSide" => {
            let price_opt = match &delta {
                Value::Arr(a) => a.first().and_then(|v| match v {
                    Value::Float(f) => Some(*f),
                    Value::Int(n)   => Some(*n as f64),
                    _ => None,
                }),
                _ => None,
            };
            let size = delta_field(&delta, 1, as_f64, 0.0);
            let id = match &delta {
                Value::Arr(a) => match a.get(2) {
                    Some(Value::Str(s)) => s.to_string(),
                    Some(Value::Int(n)) => n.to_string(),
                    _ => String::new(),
                },
                _ => String::new(),
            };
            let mut index_price = price_opt.map(|p| if is_bid { -p } else { p });
            let old_price_opt = {
                match cell.hashmap.get(&id) {
                    Some(Value::Float(f)) => Some(*f),
                    Some(Value::Int(n))   => Some(*n as f64),
                    _ => None,
                }
            };
            if size != 0.0 {
                if let Some(old_price) = old_price_opt {
                    index_price = index_price.or(Some(old_price));
                    if Some(old_price) == index_price {
                        // Find slot by walking from bisect_left
                        let target = old_price;
                        let raw = if is_bid { -old_price } else { old_price };
                        let entries = &mut cell.entries;
                        let mut idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
                        while idx < entries.len() && entry_id(entries, idx) != id { idx += 1; }
                        if idx < entries.len() { entries[idx] = Level { price: raw, entry: delta }; }
                        return;
                    }
                    // Different price — remove old slot
                    let target = old_price;
                    let entries = &mut cell.entries;
                    let mut old_idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
                    while old_idx < entries.len() && entry_id(entries, old_idx) != id { old_idx += 1; }
                    if old_idx < entries.len() { entries.remove(old_idx); }
                }
                let target = match index_price { Some(p) => p, None => return };
                let raw = if is_bid { -target } else { target };
                // Insert sorted with secondary id tiebreaker
                let entries = &mut cell.entries;
                let mut idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
                while idx < entries.len() {
                    let ip = if is_bid { -entries[idx].price } else { entries[idx].price };
                    if ip != target { break; }
                    if entry_id(entries, idx) >= id { break; }
                    idx += 1;
                }
                entries.insert(idx, Level { price: raw, entry: delta });
                cell.hashmap.insert(id, Value::Float(target));
            } else if let Some(old_price) = old_price_opt {
                // Delete by id
                let target = old_price;
                let entries = &mut cell.entries;
                let mut idx = bisect_left_by(entries.len(), target, is_bid, level_price(entries));
                while idx < entries.len() && entry_id(entries, idx) != id { idx += 1; }
                if idx < entries.len() { entries.remove(idx); }
                cell.hashmap.shift_remove(&id);
            }
        }
        _ => {}
    }
    });
}

fn side_limit(side: &Value) {
    let m = match side { Value::Dict(d) => d.as_ref(), _ => return };
    let depth = side_depth(m);
    with_side_cell(m, move |cell| {
        if cell.entries.len() > depth { cell.entries.truncate(depth); }
    });
}

fn book_reseed_sides(book: &mut Value, snapshot: &Value) {
    let kind = book_kind(book).unwrap_or_default();
    let side_kind_str = match kind.as_str() {
        "IndexedOrderBook" => "IndexedOrderBookSide",
        "CountedOrderBook" => "CountedOrderBookSide",
        _                  => "OrderBookSide",
    };
    let bids_deltas = crate::get_value(snapshot, &Value::Str("bids".into()));
    let asks_deltas = crate::get_value(snapshot, &Value::Str("asks".into()));
    if let Value::Dict(book_arc) = book {
        let book_m = Arc::make_mut(book_arc);
        let depth = match book_m.get("_depth") {
            Some(Value::Int(n)) => *n,
            _ => i64::MAX / 2,
        };
        // Rebuild bids/asks. Reuse the existing side's `__side_id` (clearing its
        // backing cell) so repeated resets don't leak a fresh cell each time.
        for (side_key, deltas, is_bid) in [
            ("bids", &bids_deltas, true),
            ("asks", &asks_deltas, false),
        ] {
            let sid = match book_m.get(side_key) {
                Some(Value::Dict(d)) => match d.get("__side_id") {
                    Some(Value::Int(n)) => { clear_side_cell(*n); *n }
                    _ => alloc_side_id(),
                },
                _ => alloc_side_id(),
            };
            let mut m = HashMap::new();
            m.insert("__sideKind".to_string(),  Value::Str(side_kind_str.to_string().into()));
            m.insert("_isBid".to_string(),      Value::Bool(is_bid));
            m.insert("_depth".to_string(),      Value::Int(depth));
            m.insert("__side_id".to_string(),   Value::Int(sid));
            let side = Value::Map(m);
            if let Value::Arr(rows) = deltas {
                for row in rows.iter() {
                    if let Value::Arr(_) = row { side_store_array(&side, row.clone()); }
                }
            }
            book_m.insert(side_key.to_string(), side);
        }
    }
}

pub(crate) fn book_limit(book: &mut Value) {
    if book_kind(book).is_none() { return; }
    if let Value::Dict(arc) = book {
        let m = Arc::make_mut(arc);
        if let Some(side) = m.get_mut("bids") { side_limit(side); }
        if let Some(side) = m.get_mut("asks") { side_limit(side); }
    }
}

pub(crate) fn book_reset(book: &mut Value, snapshot: Value) {
    if book_kind(book).is_none() { return; }
    book_reseed_sides(book, &snapshot);
    let id = match book { Value::Dict(d) => book_id_of(d), _ => None };
    if let Some(id) = id {
        let ts = match crate::get_value(&snapshot, &Value::Str("timestamp".into())) {
            Value::Int(n)   => Some(n),
            Value::Float(f) => Some(f as i64),
            _ => None,
        };
        let dt = ts.and_then(crate::datetime_compat::format_rfc3339_millis);
        book_meta_set(id, "timestamp", ts.map(Value::Int).unwrap_or(Value::Null));
        book_meta_set(id, "datetime",  dt.map(|s| Value::Str(s.into())).unwrap_or(Value::Null));
        book_meta_set(id, "nonce",     crate::get_value(&snapshot, &Value::Str("nonce".into())));
        book_meta_set(id, "symbol",    crate::get_value(&snapshot, &Value::Str("symbol".into())));
    }
}

pub(crate) fn book_update(book: &mut Value, snapshot: Value) {
    if book_kind(book).is_none() { return; }
    // Skip stale updates.
    let new_nonce = match crate::get_value(&snapshot, &Value::Str("nonce".into())) {
        Value::Int(n) => Some(n), _ => None,
    };
    let cur_nonce = match book {
        Value::Dict(d) => match book_id_of(d).map(|id| book_meta_get(id, "nonce")) {
            Some(Value::Int(n)) => Some(n), _ => None,
        },
        _ => None,
    };
    if let (Some(n), Some(cur)) = (new_nonce, cur_nonce) {
        if n <= cur { return; }
    }
    book_reset(book, snapshot);
}

pub(crate) fn book_store_array_side(book: &mut Value, side_key: &str, delta: Value) {
    if let Value::Dict(arc) = book {
        let m = Arc::make_mut(arc);
        if let Some(side) = m.get_mut(side_key) {
            side_store_array(side, delta);
        }
    }
}


// ─── Value method API exposed to the transpiled tests ─────────────────────

impl Value {
    /// `book.timestamp|datetime|nonce|symbol = v` — the shared-store write for a
    /// tagged book, else the generic element write (same result as the helper).
    pub fn set_book_meta(&mut self, k: &str, v: Value) {
        if let Value::Dict(m) = &*self {
            if try_book_meta_write(m, k, &v) { return; }
        }
        crate::runtime::add_element_to_object(self, &Value::Str(k.to_string().into()), v);
    }

    /// `book['bids'|'asks'|'nonce'|...]` read on an order-book-typed local: the same
    /// shared-store lookup `get_value` does for these keys, without the boxed key.
    pub fn book_field(&self, k: &str) -> Value {
        get_value_k(self, k)
    }

    /// `book.limit()` — trim both sides to `_depth`. Returns a clone
    /// of `self` so transpiled `return book.limit();` lines still
    /// match the `-> Value` signature.
    pub fn limit(&mut self) -> Value {
        book_limit(self);
        self.clone()
    }

    /// `book.reset(snapshot)` — wipe + reseed bids/asks + metadata.
    /// Returns self for the same reason as `limit()`. A bare
    /// `book.reset()` is also valid (matches the TS `OrderBook` shape);
    /// when called without a snapshot, we just rebind the existing one
    /// (effectively a no-op metadata refresh).
    pub fn reset(&mut self, snapshot: Value) -> Value {
        // `client.reset(error)` — a WS client handle (carries "url") rejects its
        // pending futures with the error; everything else is an OrderBook
        // snapshot reset.
        if matches!(&self, Value::Dict(d) if d.contains_key("url") && d.contains_key("subscriptions")) {
            return crate::pro::ws_client::value_reset(self, snapshot);
        }
        book_reset(self, snapshot);
        self.clone()
    }
    /// Zero-arg `reset()` form used by per-exchange WS code that just
    /// wants to clear the rolling buffers.
    pub fn reset0(&mut self) -> Value {
        book_reset(self, Value::Null);
        self.clone()
    }

    /// `book.update(snapshot)` — same as reset but only when the
    /// supplied nonce moves forward.
    pub fn update(&mut self, snapshot: Value) -> Value {
        book_update(self, snapshot);
        self.clone()
    }

    /// `side.store(price, size)` — convenience that builds a 2-element
    /// delta. Routed through the side's `store_array`. Only useful on a
    /// side marker (returned by `book['bids']`), not the book itself.
    pub fn store(&mut self, price: impl Into<Value>, size: impl Into<Value>) {
        if side_kind(self).is_some() {
            let delta = Value::List(vec![price.into(), size.into()]);
            side_store_array(self, delta);
        }
    }

    /// Book-level side mutators — the transpiler rewrites side-extraction
    /// patterns (`let bids = book['bids']; bids.X(...)`) into calls on
    /// these methods so the mutation reaches the book's actual side
    /// dict rather than a COW-cloned copy of it.
    pub fn store_to_bids(&mut self, price: impl Into<Value>, size: impl Into<Value>) {
        let delta = Value::List(vec![price.into(), size.into()]);
        book_store_array_side(self, "bids", delta);
    }
    pub fn store_to_asks(&mut self, price: impl Into<Value>, size: impl Into<Value>) {
        let delta = Value::List(vec![price.into(), size.into()]);
        book_store_array_side(self, "asks", delta);
    }
    pub fn store_array_to_bids(&mut self, delta: Value) {
        book_store_array_side(self, "bids", delta);
    }
    pub fn store_array_to_asks(&mut self, delta: Value) {
        book_store_array_side(self, "asks", delta);
    }
}
