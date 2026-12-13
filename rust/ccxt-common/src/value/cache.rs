// ────────────────────────────────────────────────────────────────────────────
// WS cache helpers — operate on the `Value::Dict` marker maps produced by
// `crate::pro::cache`. Logic mirrors `ts/src/base/ws/Cache.ts`.
// ────────────────────────────────────────────────────────────────────────────

fn cache_str_field(item: &Value, key: &str) -> Option<String> {
    match item {
        Value::Dict(d) => match d.get(key) {
            // Coerce to the string the TS uses as an object key: exchanges send
            // integer order ids, and JS `byId[1]` / `byId["1"]` are the same slot,
            // so a numeric id must dedupe like its string form (else the bucket
            // lookup and the _data removal disagree and a duplicate row leaks).
            Some(Value::Str(s)) => Some(s.to_string()),
            Some(Value::Int(n)) => Some(n.to_string()),
            Some(Value::Float(f)) => Some(f.to_string()),
            Some(Value::Bool(b)) => Some(b.to_string()),
            _ => None,
        },
        _ => None,
    }
}

/// Tag every symbol bucket of a cache hashmap copy with a `__cache_backref`
/// = [cache_id, symbol] so a later `bucket[id] = order` write can be routed
/// back into the shared WS state store (see `try_cache_hashmap_write`). Mirrors
/// the JS reference semantics where `cache.hashmap[symbol]` is the live row.
fn tag_cache_hashmap_buckets(hm: Value, id: i64) -> Value {
    if let Value::Dict(d) = &hm {
        let mut out: HashMap<String, Value> = HashMap::new();
        for (sym, bucket) in d.iter() {
            if let Value::Dict(bd) = bucket {
                let mut nb: HashMap<String, Value> = (**bd).clone();
                nb.insert(
                    "__cache_backref".to_string(),
                    Value::Arr(std::sync::Arc::new(vec![Value::Int(id), Value::Str(sym.clone().into())])),
                );
                out.insert(sym.clone(), Value::Dict(std::sync::Arc::new(nb)));
            } else {
                out.insert(sym.clone(), bucket.clone());
            }
        }
        return Value::Dict(std::sync::Arc::new(out));
    }
    hm
}

/// When a transpiled `bucket[key] = item` write lands on a cache-hashmap bucket
/// tagged by `tag_cache_hashmap_buckets`, persist `item` into the shared
/// store: update `hashmap[symbol][key]` and the matching `_data` row.
/// This is how cross-handler mutations of a cached order (fee/trades
/// accumulation in handleMyTrade, later read by handleOrder) survive Rust's
/// copy-on-write `Value` semantics. Returns true if a write-through happened.
pub(crate) fn try_cache_hashmap_write(bucket: &HashMap<String, Value>, key: &str, item: &Value) -> bool {
    let (id, sym) = match bucket.get("__cache_backref") {
        Some(Value::Arr(a)) => match (a.first(), a.get(1)) {
            (Some(Value::Int(id)), Some(Value::Str(s))) => (*id, s.to_string()),
            _ => return false,
        },
        _ => return false,
    };
    let key = key.to_string();
    let item = item.clone();
    with_cache_cell(id, move |m| {
        // hashmap[sym][key] = item
        {
            let hm = cache_dict_field_mut(m, "hashmap");
            let b = hm.entry(sym.clone()).or_insert_with(|| Value::Map(HashMap::new()));
            if let Value::Dict(bd) = b {
                Arc::make_mut(bd).insert(key.clone(), item.clone());
            }
        }
        // update the matching _data row (matched by symbol + id/side == key)
        let data = cache_data_mut(m);
        for x in data.iter_mut() {
            if cache_str_field(x, "symbol").as_deref() == Some(sym.as_str())
                && (cache_str_field(x, "id").as_deref() == Some(key.as_str())
                    || cache_str_field(x, "side").as_deref() == Some(key.as_str()))
            {
                *x = item.clone();
                break;
            }
        }
    });
    true
}

pub(crate) fn cache_kind_of(v: &Value) -> bool { cache_kind(v).is_some() }

fn cache_kind(v: &Value) -> Option<String> {
    match v {
        Value::Dict(d) => match d.get("__cacheKind") {
            Some(Value::Str(s)) => Some(s.to_string()),
            _ => None,
        },
        _ => None,
    }
}

fn cache_max_size(v: &Value) -> Option<usize> {
    match v {
        Value::Dict(d) => match d.get("maxSize") {
            Some(Value::Int(n)) if *n > 0 => Some(*n as usize),
            _ => None,
        },
        _ => None,
    }
}

/// `_data` is the rolling buffer Vec for every cache kind. Returns a
/// mutable handle to the inner Vec by going through `Arc::make_mut`.
fn cache_data_mut(m: &mut HashMap<String, Value>) -> &mut Vec<Value> {
    let entry = m.entry("_data".to_string()).or_insert_with(|| Value::Array(Vec::new()));
    if let Value::Arr(a) = entry {
        return Arc::make_mut(a);
    }
    *entry = Value::Array(Vec::new());
    if let Value::Arr(a) = entry {
        return Arc::make_mut(a);
    }
    unreachable!()
}

fn cache_dict_field_mut<'a>(m: &'a mut HashMap<String, Value>, key: &str) -> &'a mut HashMap<String, Value> {
    let entry = m.entry(key.to_string()).or_insert_with(|| Value::Map(HashMap::new()));
    if let Value::Dict(d) = entry {
        return Arc::make_mut(d);
    }
    *entry = Value::Map(HashMap::new());
    if let Value::Dict(d) = entry {
        return Arc::make_mut(d);
    }
    unreachable!()
}

fn cache_int_field(m: &HashMap<String, Value>, key: &str) -> i64 {
    match m.get(key) { Some(Value::Int(n)) => *n, _ => 0 }
}

fn cache_set_int(m: &mut HashMap<String, Value>, key: &str, value: i64) {
    m.insert(key.to_string(), Value::Int(value));
}

fn cache_bool_field(m: &HashMap<String, Value>, key: &str) -> bool {
    matches!(m.get(key), Some(Value::Bool(true)))
}

fn cache_set_bool(m: &mut HashMap<String, Value>, key: &str, value: bool) {
    m.insert(key.to_string(), Value::Bool(value));
}

// Reset the per-kind bookkeeping that a `clear()` must drop, mirroring the TS
// `ArrayCache` / `ArrayCacheByTimestamp` `clear()` overrides (base/ws/Cache.ts):
// the keyed caches find rows through the hashmap and report new-update counts,
// so a `clear()` that only truncates `_data` leaves the hashmap + counters
// claiming rows that are gone — `getLimit()` then keeps reporting phantom
// updates and the next `append` merges into an orphaned reference. Only fields
// already present are reset (guards the bare-marker fallback path). The caller
// truncates `_data` separately.
fn cache_reset_bookkeeping(state: &mut HashMap<String, Value>) {
    for k in ["hashmap", "_newUpdatesBySymbol", "_seenUpdatesBySymbol", "_seenUpdatesAll",
              "_clearUpdatesBySymbol", "_sizeTracker"] {
        if state.contains_key(k) {
            state.insert(k.to_string(), Value::Map(HashMap::new()));
        }
    }
    if state.contains_key("_allNewUpdates") { cache_set_int(state, "_allNewUpdates", 0); }
    if state.contains_key("_newUpdates") { cache_set_int(state, "_newUpdates", 0); }
    if state.contains_key("_clearAllUpdates") { cache_set_bool(state, "_clearAllUpdates", false); }
    if state.contains_key("_clearUpdates") { cache_set_bool(state, "_clearUpdates", false); }
}

// ── ArrayCache update-counter scopes ────────────────────────────────────────
// The keyed caches (BySymbolById / ByOutcomeById / BySymbolBySide) count the
// distinct second-level keys (id / side) seen since the last poll, kept in TWO
// independent scopes so a symbol-scoped poll and a global poll clear each other
// without interfering (mirrors `seenUpdatesBySymbol` / `seenUpdatesAll` in
// base/ws/Cache.ts). A "set" is a `Map<key2, Bool>` nested under `field[key1]`.

// Apply a pending global-scope clear at the top of `append` (TS `clearAllUpdates`).
fn cache_apply_clear_all(m: &mut HashMap<String, Value>) {
    if cache_bool_field(m, "_clearAllUpdates") {
        cache_set_bool(m, "_clearAllUpdates", false);
        cache_set_int(m, "_allNewUpdates", 0);
        cache_dict_field_mut(m, "_seenUpdatesAll").clear();
    }
}

// Take (and reset) the pending symbol-scoped clear flag for `key1`.
fn cache_take_symbol_clear(m: &mut HashMap<String, Value>, key1: &str) -> bool {
    let cs = cache_dict_field_mut(m, "_clearUpdatesBySymbol");
    if matches!(cs.get(key1), Some(Value::Bool(true))) {
        cs.insert(key1.to_string(), Value::Bool(false));
        true
    } else {
        false
    }
}

// Add `key2` to the seen-set `field[key1]`; returns the resulting set size.
fn cache_seen_add(m: &mut HashMap<String, Value>, field: &str, key1: &str, key2: &str) -> i64 {
    let outer = cache_dict_field_mut(m, field);
    let set = outer.entry(key1.to_string()).or_insert_with(|| Value::Map(HashMap::new()));
    if let Value::Dict(sd) = set {
        let sd = Arc::make_mut(sd);
        sd.insert(key2.to_string(), Value::Bool(true));
        sd.len() as i64
    } else {
        0
    }
}

// Size of the seen-set `field[key1]` (0 if absent).
fn cache_seen_size(m: &mut HashMap<String, Value>, field: &str, key1: &str) -> i64 {
    match cache_dict_field_mut(m, field).get(key1) {
        Some(Value::Dict(sd)) => sd.len() as i64,
        _ => 0,
    }
}

// Empty the seen-set `field[key1]` (leaves the bucket in place).
fn cache_seen_clear(m: &mut HashMap<String, Value>, field: &str, key1: &str) {
    if let Some(Value::Dict(sd)) = cache_dict_field_mut(m, field).get_mut(key1) {
        Arc::make_mut(sd).clear();
    }
}

// Remove `key2` from the seen-set `field[key1]`; returns whether it was present.
// Drops the outer bucket once its set is empty (TS eviction cleanup).
fn cache_seen_remove(m: &mut HashMap<String, Value>, field: &str, key1: &str, key2: &str) -> bool {
    let outer = cache_dict_field_mut(m, field);
    let (removed, empty) = if let Some(Value::Dict(sd)) = outer.get_mut(key1) {
        let sd = Arc::make_mut(sd);
        let removed = sd.shift_remove(key2).is_some();
        (removed, sd.is_empty())
    } else {
        (false, false)
    };
    if empty { outer.shift_remove(key1); }
    removed
}

// ── Shared cache backing store ──────────────────────────────────────────────
// ArrayCache & friends must survive COW clones the way order-book sides do: a
// handler creates a cache, stores a *clone* in `self.ohlcvs[sym][tf]`, appends
// to the local, then re-reads the stored clone to resolve (gate watchOHLCV).
// With the rolling buffer + hashmap + counters kept in the Dict, the clone and
// the local diverge on the first append (Arc::make_mut) and the re-read is
// empty. So hold the whole mutable cache state (`_data`, `hashmap`, counters)
// in a registry keyed by a stable `__cache_id`; every COW clone shares it.
// ── Ws state store: one owner, channel hand-off ─────────────────────────────
// Every shared WS cell (cache, book, side) lives in one `WsStateStore`. The
// cells must outlive COW clones and task migration, so they cannot be thread
// local; and no lock may be held at a use site across an await. So a single
// owner thread holds the whole store and every other task hands it a job over a
// channel, then waits for the reply (`store_op`). Nothing is shared, so there is
// no lock to nest, poison or forget, and no cell can be read half-applied.
struct BookCell {
    meta: HashMap<String, Value>,
    cache: Vec<Value>,
}

impl Default for BookCell {
    fn default() -> Self {
        BookCell { meta: HashMap::new(), cache: Vec::new() }
    }
}

#[derive(Default)]
struct WsStateStore {
    caches: HashMap<i64, HashMap<String, Value>>,
    books: HashMap<i64, BookCell>,
    sides: HashMap<i64, SideCell>,
    last_cache_id: i64,
    last_book_id: i64,
    last_side_id: i64,
}

type StoreJob = Box<dyn FnOnce(&mut WsStateStore) + Send + 'static>;

// Marks the owner thread while a job runs: a job that calls back into the
// store would wait on its own reply forever, so `store_op` turns that into a
// panic instead of a hang.
thread_local! {
    static IN_STORE_JOB: std::cell::Cell<bool> = std::cell::Cell::new(false);
}

struct InStoreJob;

impl InStoreJob {
    fn enter() -> Self {
        IN_STORE_JOB.with(|f| f.set(true));
        InStoreJob
    }
}

impl Drop for InStoreJob {
    fn drop(&mut self) { IN_STORE_JOB.with(|f| f.set(false)); }
}

static STORE_TX: std::sync::LazyLock<tokio::sync::mpsc::UnboundedSender<StoreJob>> =
    std::sync::LazyLock::new(|| {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<StoreJob>();
        std::thread::Builder::new()
            .name("ccxt-ws-store".to_string())
            .spawn(move || {
                let mut store = WsStateStore::default();
                while let Some(job) = rx.blocking_recv() {
                    let _in_job = InStoreJob::enter();
                    job(&mut store);
                }
            })
            .expect("ccxt: cannot start the WS state store owner");
        tx
    });

/// Hand `f` to the store's owner thread and return its result. The owner runs
/// only store jobs; a job that calls back into the store would wait on itself,
/// so that case panics rather than deadlocking.
fn store_op<R, F>(f: F) -> R
where
    R: Send + 'static,
    F: FnOnce(&mut WsStateStore) -> R + Send + 'static,
{
    if IN_STORE_JOB.with(|flag| flag.get()) {
        panic!("ccxt: WS state store job called back into the store (would deadlock)");
    }
    let (tx, rx) = std::sync::mpsc::sync_channel::<Result<R, Box<dyn std::any::Any + Send>>>(1);
    let job: StoreJob = Box::new(move |store: &mut WsStateStore| {
        let _ = tx.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(store))));
    });
    if STORE_TX.send(job).is_err() {
        panic!("ccxt: WS state store owner is gone");
    }
    match rx.recv() {
        Ok(Ok(v)) => v,
        Ok(Err(payload)) => std::panic::resume_unwind(payload),
        Err(_) => panic!("ccxt: WS state store owner dropped the reply"),
    }
}

// ── Owner thread: one writer, channel hand-off ──────────────────────────────
// State several tasks must reach but that no lock may guard at a use site: one
// plain thread owns it, callers hand it a job and wait for the reply. Nothing is
// shared, so there is no lock to nest, poison or forget, and no reader can see
// the state half-applied.
pub(crate) type OwnerJob<S> = Box<dyn FnOnce(&mut S) + Send + 'static>;

pub(crate) struct OwnerThread<S> {
    tx: tokio::sync::mpsc::UnboundedSender<OwnerJob<S>>,
    owner: std::sync::OnceLock<std::thread::ThreadId>,
}

impl<S: Send + 'static> OwnerThread<S> {
    pub(crate) fn spawn(name: &str, init: S) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<OwnerJob<S>>();
        let handle = std::thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let mut state = init;
                while let Some(job) = rx.blocking_recv() { job(&mut state); }
            })
            .expect("ccxt: cannot start an owner thread");
        let owner = std::sync::OnceLock::new();
        let _ = owner.set(handle.thread().id());
        OwnerThread { tx, owner }
    }

    /// Runs `f` on the owner and returns its result. A job that calls back into
    /// its own owner would wait on itself, so that panics instead of hanging.
    pub(crate) fn run<R, F>(&self, f: F) -> R
    where R: Send + 'static, F: FnOnce(&mut S) -> R + Send + 'static {
        if self.owner.get() == Some(&std::thread::current().id()) {
            panic!("ccxt: owner-thread job called back into its own state (would deadlock)");
        }
        let (tx, rx) = std::sync::mpsc::sync_channel::<std::thread::Result<R>>(1);
        self.tx.send(Box::new(move |state: &mut S| {
            let _ = tx.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(state))));
        })).unwrap_or_else(|_| panic!("ccxt: owner thread is gone"));
        match rx.recv() {
            Ok(Ok(v)) => v,
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => panic!("ccxt: owner thread dropped the reply"),
        }
    }

    /// Hands `f` over without waiting; a no-op once the owner is gone.
    pub(crate) fn post<F>(&self, f: F)
    where F: FnOnce(&mut S) + Send + 'static {
        let _ = self.tx.send(Box::new(f));
    }
}

/// Register a cache's initial mutable state, returning its shared id.
pub(crate) fn alloc_cache_id(initial: HashMap<String, Value>) -> i64 {
    store_op(move |s| {
        s.last_cache_id += 1;
        let id = s.last_cache_id;
        s.caches.insert(id, initial);
        id
    })
}

fn cache_id_of(v: &Value) -> Option<i64> {
    match v {
        Value::Dict(d) => match d.get("__cache_id") { Some(Value::Int(n)) => Some(*n), _ => None },
        _ => None,
    }
}
fn cache_id_of_m(m: &HashMap<String, Value>) -> Option<i64> {
    match m.get("__cache_id") { Some(Value::Int(n)) => Some(*n), _ => None }
}

fn with_cache_cell<R>(id: i64, f: impl FnOnce(&mut HashMap<String, Value>) -> R + Send + 'static) -> R
where
    R: Send + 'static,
{
    store_op(move |s| f(s.caches.entry(id).or_default()))
}

/// Snapshot a cache marker's rolling buffer (from the shared cell if it carries
/// a `__cache_id`, else the inline `_data` field for legacy markers).
fn cache_data_snapshot(m: &HashMap<String, Value>) -> Vec<Value> {
    if let Some(id) = cache_id_of_m(m) {
        return with_cache_cell(id, |c| match c.get("_data") {
            Some(Value::Arr(a)) => (**a).clone(),
            _ => Vec::new(),
        });
    }
    match m.get("_data") { Some(Value::Arr(a)) => (**a).clone(), _ => Vec::new() }
}

fn cache_len_of(m: &HashMap<String, Value>) -> usize {
    if let Some(id) = cache_id_of_m(m) {
        return with_cache_cell(id, |c| match c.get("_data") { Some(Value::Arr(a)) => a.len(), _ => 0 });
    }
    match m.get("_data") { Some(Value::Arr(a)) => a.len(), _ => 0 }
}

fn cache_at(m: &HashMap<String, Value>, i: usize) -> Value {
    if let Some(id) = cache_id_of_m(m) {
        return with_cache_cell(id, move |c| match c.get("_data") {
            Some(Value::Arr(a)) => a.get(i).cloned().unwrap_or(Value::Null),
            _ => Value::Null,
        });
    }
    match m.get("_data") { Some(Value::Arr(a)) => a.get(i).cloned().unwrap_or(Value::Null), _ => Value::Null }
}

/// Public: cache buffer length, or None when `m` isn't a cache marker.
pub(crate) fn cache_len_of_marker(m: &HashMap<String, Value>) -> Option<usize> {
    if m.contains_key("__cacheKind") { Some(cache_len_of(m)) } else { None }
}

pub(crate) fn cache_append(target: &mut Value, item: Value) {
    let kind = cache_kind(target).unwrap_or_default();
    let cap = cache_max_size(target);
    if let Some(id) = cache_id_of(target) {
        with_cache_cell(id, move |m| cache_append_inner(m, &kind, cap, item));
    } else if let Value::Dict(m_arc) = target {
        let m = Arc::make_mut(m_arc);
        cache_append_inner(m, &kind, cap, item);
    }
}

fn cache_append_inner(m: &mut HashMap<String, Value>, kind: &str, cap: Option<usize>, item: Value) {
    {
        match kind {
            "ArrayCache" => {
                let data = cache_data_mut(m);
                if let Some(cap) = cap { if data.len() == cap { data.remove(0); } }
                data.push(item.clone());
                // Base ArrayCache counts every append (not distinct ids), per scope.
                cache_apply_clear_all(m);
                let sym = cache_str_field(&item, "symbol").unwrap_or_default();
                if cache_take_symbol_clear(m, &sym) {
                    cache_dict_field_mut(m, "_newUpdatesBySymbol").insert(sym.clone(), Value::Int(0));
                }
                {
                    let nubs = cache_dict_field_mut(m, "_newUpdatesBySymbol");
                    let cur = match nubs.get(&sym) { Some(Value::Int(n)) => *n, _ => 0 };
                    nubs.insert(sym, Value::Int(cur + 1));
                }
                let all = cache_int_field(m, "_allNewUpdates");
                cache_set_int(m, "_allNewUpdates", all + 1);
            }
            "ArrayCacheByTimestamp" => {
                let ts_key = match item {
                    Value::Arr(ref a) => match a.first() {
                        Some(Value::Int(n))   => n.to_string(),
                        Some(Value::Float(f)) => f.to_string(),
                        Some(Value::Str(s))   => s.to_string(),
                        _ => String::new(),
                    },
                    _ => String::new(),
                };
                let existing_idx = {
                    let hm = cache_dict_field_mut(m, "hashmap");
                    match hm.get(&ts_key) { Some(Value::Int(n)) => Some(*n as usize), _ => None }
                };
                if let Some(idx) = existing_idx {
                    let data = cache_data_mut(m);
                    if idx < data.len() && data[idx] != item { data[idx] = item.clone(); }
                } else {
                    // Evict if at cap; shift hashmap indices down.
                    let evicting = match cap { Some(c) => {
                        let data_len = cache_data_mut(m).len();
                        data_len == c
                    }, None => false };
                    if evicting {
                        let removed = {
                            let data = cache_data_mut(m);
                            if data.is_empty() { Value::Null } else { data.remove(0) }
                        };
                        let removed_key = match &removed {
                            Value::Arr(a) => match a.first() {
                                Some(Value::Int(n))   => n.to_string(),
                                Some(Value::Float(f)) => f.to_string(),
                                Some(Value::Str(s))   => s.to_string(),
                                _ => String::new(),
                            },
                            _ => String::new(),
                        };
                        let hm = cache_dict_field_mut(m, "hashmap");
                        hm.shift_remove(&removed_key);
                        for v in hm.values_mut() {
                            if let Value::Int(n) = v { *n = n.saturating_sub(1); }
                        }
                    }
                    let new_idx = {
                        let data = cache_data_mut(m);
                        let i = data.len();
                        data.push(item);
                        i
                    };
                    let hm = cache_dict_field_mut(m, "hashmap");
                    hm.insert(ts_key.clone(), Value::Int(new_idx as i64));
                }
                // size tracker / new updates
                if cache_bool_field(m, "_clearUpdates") {
                    cache_set_bool(m, "_clearUpdates", false);
                    let st = cache_dict_field_mut(m, "_sizeTracker");
                    st.clear();
                }
                {
                    let st = cache_dict_field_mut(m, "_sizeTracker");
                    st.insert(ts_key, Value::Bool(true));
                }
                let st_len = match m.get("_sizeTracker") {
                    Some(Value::Dict(d)) => d.len() as i64,
                    _ => 0,
                };
                cache_set_int(m, "_newUpdates", st_len);
            }
            "ArrayCacheBySymbolById" | "ArrayCacheBySymbolBySide" | "ArrayCacheByOutcomeById" => {
                // ArrayCacheByOutcomeById keys the outer bucket on `outcome` — prediction
                // markets stream several outcomes of one market that can share an order id,
                // so a symbol-keyed lookup would merge two distinct outcomes into one row.
                // The others key on `symbol`. Second level is `id` except BySymbolBySide.
                let key1_name = if kind == "ArrayCacheByOutcomeById" { "outcome" } else { "symbol" };
                let symbol = cache_str_field(&item, key1_name).unwrap_or_default();
                let key2_name = if kind == "ArrayCacheBySymbolBySide" { "side" } else { "id" };
                let key2 = cache_str_field(&item, key2_name).unwrap_or_default();
                let was_duplicate = {
                    let hm = cache_dict_field_mut(m, "hashmap");
                    let bucket = hm.entry(symbol.clone())
                        .or_insert_with(|| Value::Map(HashMap::new()));
                    if let Value::Dict(bd) = bucket {
                        Arc::make_mut(bd);
                    }
                    if let Some(Value::Dict(bd)) = hm.get(&symbol) {
                        bd.contains_key(&key2)
                    } else { false }
                };
                let item_to_store = if was_duplicate {
                    let merged = {
                        let hm = cache_dict_field_mut(m, "hashmap");
                        let bucket = hm.get(&symbol).cloned();
                        let existing = match bucket {
                            Some(Value::Dict(bd)) => bd.get(&key2).cloned(),
                            _ => None,
                        };
                        match (existing, item.clone()) {
                            (Some(Value::Dict(old)), Value::Dict(new_)) => {
                                let mut merged = (*old).clone();
                                for (k, v) in new_.iter() { merged.insert(k.clone(), v.clone()); }
                                Value::Dict(Arc::new(merged))
                            }
                            (_, new_) => new_,
                        }
                    };
                    {
                        let hm = cache_dict_field_mut(m, "hashmap");
                        let bucket = hm.entry(symbol.clone())
                            .or_insert_with(|| Value::Map(HashMap::new()));
                        if let Value::Dict(bd) = bucket {
                            Arc::make_mut(bd).insert(key2.clone(), merged.clone());
                        }
                    }
                    // Remove the existing slot from _data.
                    {
                        let data = cache_data_mut(m);
                        if let Some(pos) = data.iter().position(|x| {
                            cache_str_field(x, key2_name).as_deref() == Some(&key2)
                                && cache_str_field(x, key1_name).as_deref() == Some(&symbol)
                        }) { data.remove(pos); }
                    }
                    merged
                } else {
                    let hm = cache_dict_field_mut(m, "hashmap");
                    let bucket = hm.entry(symbol.clone())
                        .or_insert_with(|| Value::Map(HashMap::new()));
                    if let Value::Dict(bd) = bucket {
                        Arc::make_mut(bd).insert(key2.clone(), item.clone());
                    }
                    item.clone()
                };
                // Evict from front if at cap.
                let evicting = match cap { Some(c) => {
                    cache_data_mut(m).len() == c
                }, None => false };
                if evicting {
                    let removed = {
                        let data = cache_data_mut(m);
                        if data.is_empty() { Value::Null } else { data.remove(0) }
                    };
                    let r_sym = cache_str_field(&removed, key1_name).unwrap_or_default();
                    let r_key2 = cache_str_field(&removed, key2_name).unwrap_or_default();
                    {
                        let hm = cache_dict_field_mut(m, "hashmap");
                        let now_empty = if let Some(Value::Dict(bd)) = hm.get_mut(&r_sym) {
                            let bd = Arc::make_mut(bd);
                            bd.shift_remove(&r_key2);
                            bd.is_empty()
                        } else { false };
                        // Drop the emptied outer bucket, else a stream of short-lived
                        // keys leaks one empty object per key forever (mirrors TS
                        // `delete this.hashmap[deleteKey]` when its last id is gone).
                        if now_empty { hm.shift_remove(&r_sym); }
                    }
                    // The evicted key2 leaves both update scopes; a single-scope
                    // poller never fires the other scope's clear, so decrement the
                    // counts here or they would report the evicted id forever.
                    if cache_seen_remove(m, "_seenUpdatesBySymbol", &r_sym, &r_key2) {
                        let nubs = cache_dict_field_mut(m, "_newUpdatesBySymbol");
                        if let Some(Value::Int(n)) = nubs.get(&r_sym).cloned() {
                            nubs.insert(r_sym.clone(), Value::Int(n - 1));
                        }
                    }
                    if cache_seen_remove(m, "_seenUpdatesAll", &r_sym, &r_key2) {
                        let all = cache_int_field(m, "_allNewUpdates");
                        cache_set_int(m, "_allNewUpdates", all - 1);
                    }
                }
                cache_data_mut(m).push(item_to_store);

                // Keyed caches count the distinct second-level keys (id / side)
                // seen per scope. Mirror ArrayCacheBySymbolById/BySymbolBySide
                // .append (base/ws/Cache.ts): symbol scope and global scope keep
                // independent seen-sets, each cleared only by its own poll.
                cache_apply_clear_all(m);
                if cache_take_symbol_clear(m, &symbol) {
                    cache_seen_clear(m, "_seenUpdatesBySymbol", &symbol);
                }
                let sz = cache_seen_add(m, "_seenUpdatesBySymbol", &symbol, &key2);
                cache_dict_field_mut(m, "_newUpdatesBySymbol").insert(symbol.clone(), Value::Int(sz));
                let before = cache_seen_size(m, "_seenUpdatesAll", &symbol);
                let after = cache_seen_add(m, "_seenUpdatesAll", &symbol, &key2);
                let all = cache_int_field(m, "_allNewUpdates");
                cache_set_int(m, "_allNewUpdates", all + (after - before));
            }
            _ => {}
        }
    }
}


pub(crate) fn cache_get_limit(target: &mut Value, symbol: Option<&str>, limit: Option<i64>) -> Option<i64> {
    let kind = cache_kind(target).unwrap_or_default();
    let symbol: Option<String> = symbol.map(String::from);
    if let Some(id) = cache_id_of(target) {
        return with_cache_cell(id, move |m| cache_get_limit_inner(m, &kind, symbol, limit));
    }
    if let Value::Dict(m_arc) = target {
        let m = Arc::make_mut(m_arc);
        cache_get_limit_inner(m, &kind, symbol, limit)
    } else {
        limit
    }
}

// Mirrors `ArrayCache.getLimit` (base/ws/Cache.ts). A `symbol` arg polls the
// symbol scope and arms its clear; `undefined` (Null) polls the global scope.
// The count is `undefined` only when the key was never seen — then the caller's
// `limit` passes through unclamped.
fn cache_get_limit_inner(m: &mut HashMap<String, Value>, kind: &str, symbol: Option<String>, limit: Option<i64>) -> Option<i64> {
    // `ArrayCacheByTimestamp` doesn't track per-symbol updates: both scopes
    // return `this.newUpdates` and arm a single global `clearUpdates` flag.
    if kind == "ArrayCacheByTimestamp" {
        let v = cache_int_field(m, "_newUpdates");
        cache_set_bool(m, "_clearUpdates", true);
        return Some(match limit { Some(l) => v.min(l), None => v });
    }
    let new_updates_value: Option<i64> = match &symbol {
        None => {
            cache_set_bool(m, "_clearAllUpdates", true);
            Some(cache_int_field(m, "_allNewUpdates"))
        }
        Some(sym) => {
            let v = match cache_dict_field_mut(m, "_newUpdatesBySymbol").get(sym.as_str()) {
                Some(Value::Int(n)) => Some(*n),
                _ => None,
            };
            cache_dict_field_mut(m, "_clearUpdatesBySymbol")
                .insert(sym.clone(), Value::Bool(true));
            v
        }
    };
    match (new_updates_value, limit) {
        (None,    _)       => limit,
        (Some(v), Some(l)) => Some(v.min(l)),
        (Some(v), None)    => Some(v),
    }
}
