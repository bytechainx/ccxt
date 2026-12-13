// ── Value helpers used by transpiled code in HashMap-construction blocks ─────

#[cfg(test)]
mod ral48b_add_target_tests {
    use super::*;
    use crate::value::Dict;

    fn map(pairs: &[(&str, i64)]) -> HashMap<String, Value> {
        pairs.iter().map(|(k, v)| (k.to_string(), Value::Int(*v))).collect()
    }

    /// A typed `Dict` / `Option<Dict>` receiver writes exactly what the boxed `Value::Dict` receiver wrote, for a string
    /// key, a typed string key, a non-string key and a `None` receiver (skipped, as the boxed `Null` was).
    #[test]
    fn ral48b_add_target_typed_maps_write_like_the_boxed_map() {
        for key in [Value::Str("a".into()), Value::Str("new".into()), Value::Int(3), Value::Null] {
            let mut boxed = Value::Dict(Arc::new(map(&[("a", 1)])));
            let mut typed: Dict = Arc::new(map(&[("a", 1)]));
            let mut opt: Option<Dict> = Some(Arc::new(map(&[("a", 1)])));
            add_element_to_object(&mut boxed, &key, Value::Int(9));
            add_element_to_object(&mut typed, &key, 9i64);
            add_element_to_object(&mut opt, &key, Value::Int(9));
            assert_eq!(Value::Dict(typed), boxed);
            assert_eq!(opt.map(Value::Dict).unwrap_or(Value::Null), boxed);
        }
        let mut typed: Dict = Arc::new(map(&[]));
        add_element_to_object(&mut typed, "k", Value::Int(1));
        add_element_to_object(&mut typed, Some("j"), Value::Int(2));
        assert_eq!(Value::Dict(typed), Value::Dict(Arc::new(map(&[("k", 1), ("j", 2)]))));
        let mut none: Option<Dict> = None;
        let mut null = Value::Null;
        add_element_to_object(&mut none, "k", Value::Int(1));
        add_element_to_object(&mut null, "k", Value::Int(1));
        assert!(none.is_none());
        assert_eq!(null, Value::Null);
    }

    /// The `Dict` arm writes through the local's own handle: a shared map copies on write, the other holder keeps the old
    /// map, the very copy-on-write the boxed arm made; a list receiver still writes its index.
    #[test]
    fn ral48b_add_target_copy_on_write_and_list_index() {
        let shared: Dict = Arc::new(map(&[("a", 1)]));
        let mut typed = Arc::clone(&shared);
        add_element_to_object(&mut typed, "b", Value::Int(2));
        assert_eq!(shared.len(), 1);
        assert_eq!(typed.get("b"), Some(&Value::Int(2)));
        let mut list = Value::Arr(Arc::new(vec![Value::Int(0)]));
        add_element_to_object(&mut list, &Value::Int(2), Value::Int(5));
        assert_eq!(list, Value::Arr(Arc::new(vec![Value::Int(0), Value::Null, Value::Int(5)])));
    }
}

#[cfg(test)]
mod ral50b_add_target_list_tests {
    // ral-50b: `xs[i] = v` on a typed `List` local writes exactly what the boxed `Value::Arr` receiver wrote.
    use super::*;
    fn rows() -> crate::value::List { Arc::new(vec![Value::Int(0), Value::Int(1)]) }
    #[test]
    fn ral50b_list_target_writes_like_the_boxed_list() {
        for key in [Value::Int(0), Value::Int(1), Value::Int(4), Value::Str("a".into()), Value::Null] {
            let mut typed = rows();
            let mut boxed = Value::Arr(rows());
            add_element_to_object(&mut typed, &key, Value::Int(9));
            add_element_to_object(&mut boxed, &key, Value::Int(9));
            assert_eq!(Value::Arr(typed), boxed);
        }
        let shared = rows();
        let mut typed = Arc::clone(&shared);
        add_element_to_object(&mut typed, &Value::Int(0), Value::Int(7));
        assert_eq!(shared[0], Value::Int(0));
        assert_eq!(typed[0], Value::Int(7));
    }
}

#[cfg(test)]
mod list_hop_tests {
    // ral-48e: `xs[i]['k'] = v` on a held `List` local hops the slot as the boxed `Value::Arr` did.
    use super::*;
    fn rows() -> crate::value::List { Arc::new(vec![Value::from(HashMap::<String, Value>::new()), Value::Int(3)]) }
    #[test]
    fn list_hop_matches_the_boxed_hop() {
        for k in [0i64, 1, 4] {
            let mut typed = rows();
            add_element_to_object(get_value_mut(&mut typed, &Value::Int(k)), &Value::Str("k".into()), Value::Bool(true));
            let mut boxed = Value::Arr(rows());
            add_element_to_object(get_value_mut(&mut boxed, &Value::Int(k)), &Value::Str("k".into()), Value::Bool(true));
            assert_eq!(Value::Arr(typed), boxed);
        }
        let mut typed = rows();
        add_element_to_object(get_value_mut(&mut typed, &Value::Str("x".into())), &Value::Str("k".into()), Value::Int(1));
        let mut boxed = Value::Arr(rows());
        add_element_to_object(get_value_mut(&mut boxed, &Value::Str("x".into())), &Value::Str("k".into()), Value::Int(1));
        assert_eq!(Value::Arr(typed), boxed);
    }
}
