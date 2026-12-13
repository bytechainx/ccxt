#[cfg(test)]
mod as_text_tests {
    use super::*;
    #[test]
    fn string_slot_reads_strings_and_numbers_as_text() {
        let table: [(Value, Option<&str>); 6] = [
            (Value::from("abc"), Some("abc")),
            (Value::Int(12345678), Some("12345678")),
            (Value::Float(7.0), Some("7")),
            (Value::Float(1.5), Some("1.5")),
            (Value::Null, None),
            (Value::Bool(true), None),
        ];
        for (v, want) in table.iter() { assert_eq!(v.as_text().as_deref(), *want); }
    }
}

#[cfg(test)]
mod json_int_precision_tests {
    use super::Value;

    #[test]
    fn preserves_large_u64_ids_losslessly() {
        // 12345678901234567890 > i64::MAX but ≤ u64::MAX — must not round.
        let v: serde_json::Value = serde_json::from_str(r#"{"id": 12345678901234567890}"#).unwrap();
        let parsed = Value::from_json(&v);
        let id = crate::runtime::get_value(&parsed, &Value::Str("id".into()));
        assert_eq!(id, Value::Str("12345678901234567890".into()));
    }

    #[test]
    fn small_ints_stay_ints_floats_stay_floats() {
        let v: serde_json::Value = serde_json::from_str(r#"{"a": 42, "b": -7, "c": 1.5}"#).unwrap();
        let p = Value::from_json(&v);
        assert_eq!(crate::runtime::get_value(&p, &Value::Str("a".into())), Value::Int(42));
        assert_eq!(crate::runtime::get_value(&p, &Value::Str("b".into())), Value::Int(-7));
        assert_eq!(crate::runtime::get_value(&p, &Value::Str("c".into())), Value::Float(1.5));
    }
}

#[cfg(test)]
mod value_len_tests {
    use super::*;

    #[test]
    fn len_of_book_cache_handle_reports_backing_store() {
        // `typedBook.cache.length` lowers to `Value::len()` on the handle dict;
        // it must report the registry-backed store, not the handle's one key.
        let id = -424242; // private id, never handed out to a registered book
        let handle = book_cache_handle(id);
        assert_eq!(handle.len(), 0);
        book_cache_push(id, Value::Int(1));
        book_cache_push(id, Value::Int(2));
        assert_eq!(handle.len(), 2);
    }

    #[test]
    fn len_of_plain_dict_still_counts_keys() {
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Int(1));
        m.insert("b".to_string(), Value::Int(2));
        assert_eq!(Value::Dict(Arc::new(m)).len(), 2);
    }

    #[test]
    fn store_serves_concurrent_writers_over_the_channel() {
        // Every mutation is a job on the store's owner thread; concurrent
        // callers must neither lose a write nor deadlock on each other.
        let id = alloc_book_id();
        let mut hs = Vec::new();
        for _ in 0..4 {
            hs.push(std::thread::spawn(move || {
                for i in 0..64i64 { book_cache_push(id, Value::Int(i)); }
            }));
        }
        for h in hs { h.join().unwrap(); }
        assert_eq!(book_cache_len(id), 256);
    }

    #[test]
    fn store_panic_reaches_the_caller_and_leaves_the_owner_alive() {
        let hit = std::panic::catch_unwind(|| {
            let _: () = store_op(|_s: &mut WsStateStore| panic!("boom"));
        })
        .is_err();
        assert!(hit);
        // The owner catches job panics, so a dead store must not follow.
        let id = alloc_book_id();
        book_cache_push(id, Value::Int(1));
        assert_eq!(book_cache_len(id), 1);
    }

    #[test]
    fn nested_store_op_panics_instead_of_deadlocking() {
        // A job must not re-enter the store: the owner would wait on itself.
        let hit = std::panic::catch_unwind(|| {
            store_op(|_s: &mut WsStateStore| { let _ = alloc_book_id(); });
        })
        .is_err();
        assert!(hit);
        // The owner survives the rejected nesting and keeps serving.
        let id = alloc_book_id();
        book_cache_push(id, Value::Int(7));
        assert_eq!(book_cache_len(id), 1);
    }
}

#[cfg(test)]
mod list_alias_parity_tests {
    // Typed list-alias forms (ral-tf / ral-uf printers) against the `Value` forms they replace; each source is built twice.
    use super::*;
    // the runtime push the boxed form printed, called under a local name (no generated call site)
    use crate::runtime::append_to_array as boxed_push;

    fn rows() -> Vec<Value> { vec![Value::Int(1), Value::Str("a".into()), Value::Null] }
    fn opt(k: u8) -> Option<List> { match k { 0 => Some(Arc::new(rows())), 1 => Some(Arc::new(Vec::new())), _ => None } }
    fn src(k: u8) -> Value {
        match k { 0 => Value::from(rows()), 1 => Value::from(vec![]), 2 => Value::Null, 3 => Value::Str("x".into()), _ => Value::Dict(Arc::new(HashMap::new())) }
    }
    fn same(typed: &List, boxed: &Value) {
        assert_eq!(&Value::Arr(Arc::new(typed.to_vec())), boxed);
        assert_eq!(typed.len(), boxed.len());
        for i in 0..4 { assert_eq!(typed.read(&Value::Int(i)), boxed.read(&Value::Int(i))); }
    }

    #[test]
    fn opt_list_guarded_move_matches_value_alias() {
        for k in 0..3u8 {
            let mut boxed: Value = Value::from(vec![]);
            if opt(k).is_some() { boxed = opt(k).map_or(Value::Null, Value::Arr); }
            let mut typed: List = Arc::new(Vec::new());
            if opt(k).is_some() { typed = opt(k).unwrap_or_default(); }
            same(&typed, &boxed);
        }
    }

    #[test]
    fn opt_list_none_boxes_to_exactly_null() {
        assert!(matches!(opt(2).map_or(Value::Null, Value::Arr), Value::Null));
        assert_eq!(opt(0).map_or(Value::Null, Value::Arr), Value::from(rows()));
    }

    #[test]
    fn array_guarded_and_defaulted_into_list_match_value_alias() {
        for k in 0..5u8 {
            let guarded = matches!(src(k), Value::Arr(_));
            let mut boxed: Value = Value::from(vec![]);
            let mut typed: List = Arc::new(Vec::new());
            if guarded { boxed = src(k); typed = src(k).into_list(); } else { boxed_push(&mut boxed, src(k)); Arc::make_mut(&mut typed).push(src(k)); }
            same(&typed, &boxed);
        }
        assert_eq!(Value::Arr(src(0).into_list()), src(0));
    }
}

#[cfg(test)]
mod self_write_read_parity_tests {
    // ral-wf: the native read of a literal map at a proven-string key (`m.get(k).cloned()`) against the runtime read.
    use super::*;
    use crate::value::get_value as boxed_read;
    use crate::runtime::add_element_to_object as boxed_write;

    fn literal() -> HashMap<String, Value> {
        let mut m = HashMap::new();
        m.insert("info".to_string(), Value::Null);
        m.insert("BTC".to_string(), Value::Str("x".into()));
        m.insert("n".to_string(), Value::Int(3));
        m
    }

    #[test]
    fn native_get_matches_runtime_read_for_present_missing_and_wrong_kind() {
        for key in ["BTC", "n", "info", "ETH", ""] {
            let k = Value::Str(key.into());
            let typed = literal();
            let boxed = Value::Dict(Arc::new(literal()));
            let native = typed.get(k.as_str().unwrap_or("")).cloned().unwrap_or(Value::Null);
            assert_eq!(native, boxed_read(&boxed, &k));
        }
    }

    #[test]
    fn native_insert_after_read_matches_runtime_write() {
        let k = Value::Str("BTC".into());
        let mut typed = literal();
        let mut boxed = Value::Dict(Arc::new(literal()));
        let read = typed.get(k.as_str().unwrap_or("")).cloned().unwrap_or(Value::Null);
        typed.insert("BTC".to_string(), read);
        let again = boxed_read(&boxed, &k);
        boxed_write(&mut boxed, &k, again);
        assert_eq!(Value::Dict(Arc::new(typed)), boxed);
    }

    // ral-xf: `let e = m.get(k..)..; <push on e>; if let Some(__k) = k.as_str() { m.insert(__k.to_string(), e) }` (the
    // write-back of a typed literal map) against the runtime read + `set_value` write-back, for a present list, a missing
    // key, a wrong-kind value and Null / Int keys.
    #[test]
    fn typed_write_back_matches_runtime_set_value() {
        use crate::value::set_value as boxed_write_back;
        let keys = [Value::Str("BTC".into()), Value::Str("ETH".into()), Value::Str("n".into()), Value::Null, Value::Int(1)];
        for k in keys {
            let mut typed = literal();
            typed.insert("BTC".to_string(), Value::from(vec![Value::Int(1)]));
            let mut boxed = Value::Dict(Arc::new(literal()));
            boxed_write(&mut boxed, &Value::Str("BTC".into()), Value::from(vec![Value::Int(1)]));
            let mut e = typed.get(k.as_str().unwrap_or("")).cloned().unwrap_or(Value::Null);
            if let Value::Arr(__a) = &mut e { Arc::make_mut(__a).push(Value::Int(2)); }
            if let Some(__k) = k.as_str() { typed.insert(__k.to_string(), e); }
            let mut b = boxed_read(&boxed, &k);
            if let Value::Arr(__a) = &mut b { Arc::make_mut(__a).push(Value::Int(2)); }
            boxed_write_back(&mut boxed, &k, b);
            assert_eq!(Value::Dict(Arc::new(typed)), boxed);
        }
    }

    // ral-xf: `m[k].push(v)` on a literal map (`if let Some(__k) = k.as_str() { if let Value::Arr(__a) =
    // m.entry(..).or_insert_with(empty) { push } }`) against append_to_object_array, and a `symbol` key read / write
    // against get_value / add_element_to_object (no __book_id in a literal), for a present list, a missing key, a
    // wrong-kind (Int) value and Null / Int keys.
    #[test]
    fn typed_entry_push_and_symbol_key_match_runtime() {
        use crate::runtime::append_to_object_array as boxed_push;
        let keys = [Value::Str("BTC".into()), Value::Str("ETH".into()), Value::Str("n".into()), Value::Str("symbol".into()), Value::Null, Value::Int(1)];
        for k in keys {
            let mut typed = literal();
            typed.insert("BTC".to_string(), Value::from(vec![Value::Int(1)]));
            let mut boxed = Value::Dict(Arc::new(literal()));
            boxed_write(&mut boxed, &Value::Str("BTC".into()), Value::from(vec![Value::Int(1)]));
            if let Some(__k) = k.as_str() { if let Value::Arr(__a) = typed.entry(__k.to_string()).or_insert_with(|| Value::Array(Vec::new())) { Arc::make_mut(__a).push(Value::Int(2)); } }
            boxed_push(&mut boxed, &k, Value::Int(2));
            assert_eq!(typed.get(k.as_str().unwrap_or("")).cloned().unwrap_or(Value::Null), boxed_read(&boxed, &k));
            assert_eq!(Value::Dict(Arc::new(typed)), boxed);
        }
    }
}

#[cfg(test)]
mod typed_counter_write_back_tests {
    // ral-zf: an `i64` loop counter keys the bind and the ccxt write-back as `&Value::Int(i)`; the `Value` counter held
    // that same `Int`. Same helpers, same key: identical for in-range, out-of-range and negative indexes.
    use super::*;
    use crate::runtime::add_element_to_object as boxed_write;

    fn rows() -> Value {
        let mut m = HashMap::new();
        m.insert("id".to_string(), Value::Int(1));
        Value::from(vec![Value::Dict(Arc::new(m)), Value::Int(7), Value::Null])
    }

    fn tag(rows: &mut Value, key: &Value) {
        let mut entry = get_value(rows, key);
        boxed_write(&mut entry, &Value::Str("page".into()), Value::Int(1));
        set_value(rows, key, entry);
    }

    #[test]
    fn typed_counter_key_matches_value_counter() {
        for n in [0i64, 1, 2, 3, 99, -1, i64::MIN] {
            let counter = Value::Int(n);
            let mut boxed = rows();
            tag(&mut boxed, &counter);
            let mut typed = rows();
            tag(&mut typed, &Value::Int(n));
            assert_eq!(typed, boxed);
        }
    }
}

#[cfg(test)]
mod nested_slot_insert_tests {
    // ral-40f: `p['params']['k'] = v` on a typed params slot takes the first hop in place on the `Dict`
    // (`entry(..).or_insert(Value::Null)`), the write stays `add_element_to_object`; the `Value` local printed
    // `add_element_to_object(get_value_mut(&mut p, "params"), "k", v)`. Same map for a missing inner key, a `Null`
    // inner, a wrong-kind inner and a map inner.
    use super::*;
    use crate::runtime::{add_element_to_object as boxed_write, get_value_mut as boxed_hop};

    fn slot(inner: Option<Value>) -> Dict {
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Int(1));
        if let Some(v) = inner { m.insert("params".to_string(), v); }
        Arc::new(m)
    }

    fn typed(mut p: Dict, v: Value) -> Dict {
        boxed_write(std::sync::Arc::make_mut(&mut p).entry("params".to_string()).or_insert(Value::Null), &Value::Str("k".into()), v);
        p
    }

    fn boxed(p: Dict, v: Value) -> Value {
        let mut b = Value::Dict(p);
        boxed_write(boxed_hop(&mut b, &Value::Str("params".into())), &Value::Str("k".into()), v);
        b
    }

    fn inner(n: usize) -> Option<Value> {
        match n { 0 => None, 1 => Some(Value::Null), 2 => Some(Value::Int(5)), 3 => Some(Value::Str("s".into())), 4 => Some(Value::from(vec![Value::Int(1)])), _ => Some(Value::Dict(slot(None))) }
    }

    #[test]
    fn typed_nested_insert_matches_helper_chain() {
        for n in 0..6 {
            assert_eq!(Value::Dict(typed(slot(inner(n)), Value::Str("v".into()))), boxed(slot(inner(n)), Value::Str("v".into())));
        }
    }
}

#[cfg(test)]
mod into_opt_string_tests {
    use super::*;

    // each case is built twice (one copy read by `as_str`, one moved into `into_opt_string`)
    fn case(k: u8) -> Value {
        match k {
            0 => Value::Null, 1 => Value::Bool(true), 2 => Value::Bool(false), 3 => Value::Int(0), 4 => Value::Int(7), 5 => Value::Float(1.5),
            6 => Value::Str("".into()), 7 => Value::Str("lit".into()), 8 => Value::Str(Cow::Owned("owned".to_string())),
            9 => Value::Map(HashMap::new()), _ => Value::List(vec![Value::Str("x".into())]),
        }
    }

    #[test]
    fn into_opt_string_matches_the_borrowed_string_read() {
        for k in 0..=10u8 {
            let read = case(k);
            let borrowed = read.as_str().map(str::to_owned);
            assert_eq!(case(k).into_opt_string(), borrowed, "{:?}", read);
            assert_eq!(Value::from(case(k).into_opt_string()), Value::from(read.as_str()), "{:?}", read);
        }
    }

    #[test]
    fn into_opt_string_moves_an_owned_string() {
        let s = String::from("BTC/USDT");
        let at = s.as_ptr();
        let out = Value::Str(Cow::Owned(s)).into_opt_string().unwrap();
        assert_eq!(out.as_ptr(), at);
        assert_eq!(out, "BTC/USDT");
    }
}

#[cfg(test)]
mod live_snapshot_symbols_tests {
    // ral-40j: a live-test snapshot must read `symbols` off the Core after
    // `set_markets`; the empty typed list copied by `to_value()` shadowed it
    // (89 venues failed loadMarkets `symbolsLength > 0` on PR 31136).
    use super::*;
    use crate::exchange::{BaseCore, Exchange};

    thread_local! {
        static CORE_SYMBOLS: std::cell::RefCell<List> = std::cell::RefCell::new(Arc::new(Vec::new()));
    }
    fn lookup(_id: &str, key: &str) -> Option<Value> {
        if key == "symbols" { Some(CORE_SYMBOLS.with(|c| Value::Arr(Arc::clone(&c.borrow())))) } else { None }
    }
    fn market(symbol: &str, id: &str) -> Value {
        let (base, quote) = symbol.split_once('/').unwrap();
        let mut m = HashMap::new();
        for (k, v) in [("id", id), ("symbol", symbol), ("base", base), ("quote", quote), ("baseId", base), ("quoteId", quote), ("type", "spot")] {
            m.insert(k.to_string(), Value::Str(v.to_string().into()));
        }
        m.insert("spot".to_string(), Value::Bool(true));
        Value::Map(m)
    }
    // the harness snapshot of a Core: `__live_id`, minus `strip`
    fn snapshot(core: &BaseCore, strip: &[&str]) -> Value {
        let mut snap = core.to_value();
        if let Value::Dict(m) = &mut snap {
            let m = Arc::make_mut(m);
            for k in strip { m.shift_remove(*k); }
            m.insert("__live_id".to_string(), Value::Str("venue".into()));
        }
        snap
    }

    #[test]
    fn symbols_non_empty_after_set_markets_and_readable_through_live_snapshot() {
        use crate::exchange_generated::ExchangeBase;
        set_live_lookup(lookup);
        let mut core = BaseCore::new(Exchange::new(None));
        let live = snapshot(&core, LIVE_SNAPSHOT_STRIPPED_KEYS);
        // the pre-load copy: the typed field is an empty list, not null
        let stale = snapshot(&core, &[]);
        assert!(matches!(get_value(&stale, &Value::Str("symbols".into())), Value::Arr(ref a) if a.is_empty()));
        core.set_markets(Value::List(vec![market("BTC/USDT", "btcusdt"), market("ETH/USDT", "ethusdt")]), &[]);
        assert_eq!(core.symbols.len(), 2, "set_markets fills the typed symbols list");
        CORE_SYMBOLS.with(|c| *c.borrow_mut() = Arc::clone(&core.symbols));
        assert_eq!(get_value(&live, &Value::Str("symbols".into())).len(), 2, "the live snapshot reads the Core's symbols");
        // a snapshot that kept the pre-load copy still answers the empty list
        assert_eq!(get_value(&stale, &Value::Str("symbols".into())).len(), 0);
    }
}

#[cfg(test)]
mod opt_dict_merge_operand_tests {
    use super::*;

    // the optional dict local `x` (None / Some(map)) beside the boxed operand the Value local held for it
    fn map(k: u8) -> HashMap<String, Value> {
        let mut m = HashMap::new();
        if k >= 1 { m.insert("a".to_string(), Value::Int(1)); }
        if k >= 2 { m.insert("b".to_string(), Value::Null); }
        m
    }
    fn head(k: u8) -> Value {
        match k { 0 => Value::Null, 1 => Value::Map(HashMap::new()), 2 => Value::Map(map(2)), _ => Value::List(vec![Value::Int(1)]) }
    }
    fn merged(op: impl MergeOperands) -> Vec<(String, Value)> {
        let mut out = Vec::new();
        op.for_each_map(|m| for (k, v) in m.iter() { out.push((k.to_string(), v.to_owned())) });
        out
    }

    #[test]
    fn none_merges_as_null_and_some_as_its_map() {
        // None vs Null; Some(empty) / Some(map) vs the boxed map
        for k in 0..=2u8 {
            let typed: Option<Dict> = if k == 0 { None } else { Some(Arc::new(map(k - 1))) };
            let boxed: Value = if k == 0 { Value::Null } else { Value::Map(map(k - 1)) };
            assert_eq!(merged(&[&typed]), merged(&[boxed]), "case {}", k);
        }
    }

    #[test]
    fn extend_result_is_unchanged_for_every_head() {
        // wrong-kind peers (Null / list heads) and map heads: `extend` answers the same map either way
        let ex = |h: Value, op: &[Value]| { let mut out = h.into_head(); op.for_each_map(|m| for (k, v) in m.iter() { out.insert(k.to_string(), v.to_owned()); }); Value::Map(out) };
        let ex_opt = |h: Value, op: &Option<Dict>| { let mut out = h.into_head(); (&[op]).for_each_map(|m| for (k, v) in m.iter() { out.insert(k.to_string(), v.to_owned()); }); Value::Map(out) };
        for h in 0..=3u8 {
            for k in 0..=2u8 {
                let typed: Option<Dict> = if k == 0 { None } else { Some(Arc::new(map(k))) };
                let boxed: Value = if k == 0 { Value::Null } else { Value::Map(map(k)) };
                assert_eq!(ex_opt(head(h), &typed), ex(head(h), &[boxed]), "head {} operand {}", h, k);
            }
        }
    }

    #[test]
    fn some_is_lent_without_a_copy() {
        let d: Dict = Arc::new(map(2));
        let x: Option<Dict> = Some(Arc::clone(&d));
        let mut seen = std::ptr::null();
        (&[&x]).for_each_map(|m| seen = m as *const _);
        assert_eq!(seen, Arc::as_ptr(&d));
        let mut ops = Vec::new();
        (&[&x]).for_each_operand(|v| ops.push(v));
        assert_eq!(ops, vec![Value::Dict(d)]);
        let none: Option<Dict> = None;
        let mut nops = Vec::new();
        (&[&none]).for_each_operand(|v| nops.push(v));
        assert_eq!(nops, vec![Value::Null]);
    }
}

#[cfg(test)]
mod reader_default_split_tests {
    // ral-41d: a reader whose default is another reader (or an `i64` / `String` expression) prints that default into a
    // typed temp first and hands it on as `Value::from(tmp)`. The nested reader answers `Str|Null` (`Int|Null`), so the
    // native read and the box give back the very `Value` the nested reader handed the outer one before.
    use super::*;

    fn nested(k: u8) -> Value {
        match k {
            0 => Value::Null, 1 => Value::Str("".into()), 2 => Value::Str("l2Vault".into()),
            3 => Value::Str(Cow::Owned("0xabc".to_string())), 4 => Value::Int(0), 5 => Value::Int(-7), _ => Value::Int(i64::MAX),
        }
    }

    #[test]
    fn typed_temp_boxes_back_to_the_nested_value() {
        for k in 0..=6u8 {
            let held = nested(k);
            let typed = if k < 4 { Value::from(nested(k).as_str().map(str::to_owned)) } else { Value::from(nested(k).as_i64()) };
            assert_eq!(typed, held, "{:?}", held);
        }
    }

    #[test]
    fn ral43c_value_key_typed_keys_read_like_the_boxed_key() {
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Int(1));
        m.insert("2".to_string(), Value::Int(7));
        let d = Value::Dict(Arc::new(m));
        let l = Value::Arr(Arc::new(vec![Value::Int(10), Value::Int(11), Value::Int(12)]));
        for (obj, k) in [(&d, "a"), (&d, "zz"), (&d, "2"), (&l, "1"), (&l, "x")] {
            let boxed = crate::runtime::get_value(obj, &Value::Str(k.into()));
            assert_eq!(crate::runtime::get_value(obj, k), boxed);
            assert_eq!(crate::runtime::get_value(obj, Some(k)), boxed);
        }
        // a None key reads exactly as the boxed Null key
        assert_eq!(crate::runtime::get_value(&d, None::<&str>), crate::runtime::get_value(&d, &Value::Null));
        assert_eq!(crate::runtime::get_value(&l, None::<&str>), crate::runtime::get_value(&l, &Value::Null));
        let s: Option<String> = Some("a".into());
        assert_eq!(crate::runtime::get_value(&d, s.as_deref()), Value::Int(1));
    }

    #[test]
    fn ral43c_extend_head_option_dict() {
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Int(1));
        let d: Dict = Arc::new(m);
        let some: Option<Dict> = Some(Arc::clone(&d));
        // lent: the shared map is copied, the local keeps it
        let h = ExtendHead::into_head(&some);
        assert_eq!(h.get("a"), Some(&Value::Int(1)));
        assert!(some.is_some());
        // owned: same keys as the boxed head
        let boxed = ExtendHead::into_head(Value::Dict(Arc::clone(&d)));
        assert_eq!(ExtendHead::into_head(some), boxed);
        // None merges nothing, exactly as the boxed Null head
        let none: Option<Dict> = None;
        assert!(ExtendHead::into_head(&none).is_empty());
        assert!(ExtendHead::into_head(none).is_empty());
        assert_eq!(ExtendHead::into_head(Value::Null), HashMap::new());
    }

    #[test]
    fn i64_expression_default_boxes_to_the_int_the_helper_added() {
        for (a, b) in [(0i64, 7776000i64), (1_700_000_000, 7776000), (-5, 5)] {
            let helper = match (&Value::Int(a), &Value::Int(b)) { (Value::Int(x), Value::Int(y)) => Value::Int(x + y), _ => Value::Null };
            assert_eq!(Value::from(a + b), helper);
        }
    }
}

#[cfg(test)]
mod omit_opt_dict_source_tests {
    use super::*;
    fn omit(obj: impl OmitSource, keys: impl OmitKeys) -> Value {
        match obj.into_operand() {
            Value::Dict(mut m) => { let mm = Arc::make_mut(&mut m); keys.for_each_key(|k| { mm.shift_remove(k); }); Value::Dict(m) }
            other => other,
        }
    }
    #[test]
    fn none_passes_null_through() {
        let p: Option<Dict> = None;
        assert!(omit(&p, &["a"]).is_null());
        assert!(omit(p, &["a"]).into_opt_dict().is_none());
    }
    #[test]
    fn some_drops_keys_and_keeps_the_lent_map() {
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Int(1));
        m.insert("b".to_string(), Value::Int(2));
        let p: Option<Dict> = Some(Arc::new(m));
        let out = omit(&p, &["a"]).into_opt_dict().expect("map");
        assert!(out.get("a").is_none());
        assert!(matches!(out.get("b"), Some(Value::Int(2))));
        assert!(matches!(p.as_ref().and_then(|x| x.get("a")), Some(Value::Int(1))));
        let moved = omit(p, Value::Str("b".into())).into_opt_dict().expect("map");
        assert!(moved.get("b").is_none() && moved.get("a").is_some());
    }
}

#[cfg(test)]
mod json_number_projection_tests {
    use super::Value;
    use crate::RawPayload;

    #[test]
    fn negative_zero_preserves_float_type_and_serialization() {
        let json: serde_json::Value = serde_json::from_str("-0").unwrap();
        let projected = Value::from_json(&json);
        match projected {
            Value::Float(f) => {
                assert_eq!(f, 0.0);
                assert!(f.is_sign_negative(), "bare -0 must keep negative sign");
            }
            other => panic!("bare -0 must project to Value::Float(-0.0), got {other:?}"),
        }
        assert_eq!(serde_json::to_string(&projected.to_json()).unwrap(), "-0.0");
        assert_eq!(
            RawPayload::new(b"-0")
                .json()
                .unwrap()
                .decimal_lexeme()
                .as_deref(),
            Some("-0")
        );
    }

    #[test]
    fn integer_boundary_projection_matches_documented_i64_and_u64_limits() {
        let parse = |raw: &str| {
            let v: serde_json::Value = serde_json::from_str(raw).unwrap();
            Value::from_json(&v)
        };
        assert_eq!(parse("-9223372036854775808"), Value::Int(i64::MIN));
        assert_eq!(parse("9223372036854775807"), Value::Int(i64::MAX));
        assert_eq!(
            parse("9223372036854775808"),
            Value::Str("9223372036854775808".into())
        );
        assert_eq!(
            parse("18446744073709551615"),
            Value::Str("18446744073709551615".into())
        );
        assert!(matches!(parse("18446744073709551616"), Value::Float(_)));
        assert!(matches!(parse("-9223372036854775809"), Value::Float(_)));

        // 无损原始载荷路径对任意精度整数保留完整十进制词素。
        for raw in ["9223372036854775808", "18446744073709551616", "-9223372036854775809"] {
            assert_eq!(
                RawPayload::new(raw.as_bytes())
                    .json()
                    .unwrap()
                    .decimal_lexeme()
                    .as_deref(),
                Some(raw)
            );
        }
    }
}
