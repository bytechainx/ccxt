impl Exchange {
    /// Builds the `name → (path, scope, verb)` dispatch table by walking
    /// the `self.api` Value::Map. Called lazily on first dynamic call.
    ///
    /// The `api` block layout is:
    ///   { <scope>: { <verb>: [path, path, ...] } }
    ///   { <scope>: { <subscope>: { <verb>: [path, ...] } } }
    /// — arbitrary nesting before the verb level. The verb is one of
    /// `get`/`post`/`put`/`delete`/`patch` (any case). All path components
    /// before the verb concatenate into the scope (joined by `_`).
    pub fn build_implicit_api(&mut self) {
        let mut map: HashMap<String, (String, Vec<String>, String, Value)> = HashMap::new();
        Self::walk_api_node(&self.api, &[], &mut map);
        self.internals.implicit_api = map;
    }

    fn walk_api_node(
        node: &Value,
        crumbs: &[String],
        out: &mut HashMap<String, (String, Vec<String>, String, Value)>,
    ) {
        let known_verbs = ["get", "post", "put", "delete", "patch"];
        let last_is_verb = crumbs.last()
            .map(|c| known_verbs.iter().any(|v| *v == c.to_lowercase().as_str()))
            .unwrap_or(false);
        match node {
            // If the current level is a verb (`get`/`post`/…) and its child
            // is a Map, the keys ARE the paths (and values are rate-limit
            // costs — exchange-specific).
            Value::Dict(m) if last_is_verb => {
                let verb = crumbs.last().unwrap().to_lowercase();
                // Method name uses snake-cased scope (`fapi_public_get_X`).
                let scope_snake = Self::api_scope_from_crumbs(&crumbs[..crumbs.len() - 1]);
                // But sign()/urls.api lookup uses the original segments
                // (camelCase, e.g. `["fapiPublic"]` for binance,
                //  `["public","common"]` for bitget, `["public","spot"]`
                //  for gate). Preserve as Vec<String> so the dispatcher
                //  can choose Value::Str (single) vs Value::Array (multi).
                let scope_segments: Vec<String> = crumbs[..crumbs.len() - 1].to_vec();
                for (path_key, endpoint_config) in m.iter() {
                    let config = match endpoint_config {
                        Value::Dict(_) => endpoint_config.clone(),
                        Value::Int(_) | Value::Float(_) => Value::Map({
                            let mut config = crate::value::HashMap::new();
                            config.insert("cost".to_string(), endpoint_config.clone());
                            config
                        }),
                        _ => Value::Map(crate::value::HashMap::new()),
                    };
                    Self::register_implicit(&verb, &scope_snake, &scope_segments, path_key, config, out);
                }
            }
            Value::Dict(m) => {
                for (key, child) in m.iter() {
                    let mut next = crumbs.to_vec();
                    next.push(key.clone());
                    Self::walk_api_node(child, &next, out);
                }
            }
            // Some exchanges use `Array<path-string>` at the verb level.
            Value::Arr(a) if last_is_verb => {
                let verb = crumbs.last().unwrap().to_lowercase();
                let scope_snake = Self::api_scope_from_crumbs(&crumbs[..crumbs.len() - 1]);
                let scope_segments: Vec<String> = crumbs[..crumbs.len() - 1].to_vec();
                for path in a.iter() {
                    let (path_str, config) = match path {
                        Value::Str(s) => (s.clone(), Value::Map(crate::value::HashMap::new())),
                        Value::Dict(pm) => match pm.get("method").or_else(|| pm.get("path")) {
                            Some(Value::Str(s)) => (s.clone(), path.clone()),
                            _ => continue,
                        },
                        _ => continue,
                    };
                    Self::register_implicit(&verb, &scope_snake, &scope_segments, &path_str, config, out);
                }
            }
            _ => {}
        }
    }

    fn api_scope_from_crumbs(crumbs: &[String]) -> String {
        // The scope identifier in TS is camelCase (e.g. `fapiPrivate`),
        // but transpiled call sites are snake_case (`fapi_private_get_X`).
        // Convert each crumb camelCase → snake_case and join with `_`.
        crumbs.iter()
            .map(|s| s
                .chars()
                .enumerate()
                .flat_map(|(i, c)| {
                    if c.is_ascii_uppercase() && i > 0 {
                        vec!['_', c.to_ascii_lowercase()]
                    } else {
                        vec![c.to_ascii_lowercase()]
                    }
                })
                .collect::<String>())
            .collect::<Vec<_>>()
            .join("_")
    }

    fn register_implicit(
        verb: &str,
        scope_snake: &str,
        scope_segments: &[String],
        path: &str,
        config: Value,
        out: &mut HashMap<String, (String, Vec<String>, String, Value)>,
    ) {
        // CCXT's TS `defineRestApiEndpoint` builds the method name by
        // splitting the path on EVERY non-alphanumeric character:
        //   `path.split(/[^a-zA-Z0-9]/)` → capitalize each part → join.
        // So `:`, `{`, `}`, `/`, `.`, `-` are all separators. Examples:
        //   `ticker/24hr`                      → `Ticker24hr` → `ticker24hr`
        //   `lending/auto-invest`              → `LendingAutoInvest` → `lending_auto_invest`
        //   `candles/trade:{tf}:{sym}/hist`    → `CandlesTradeTfSymHist`
        //                                      → `candles_trade_tf_sym_hist`
        let camel: String = path
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|s| !s.is_empty())
            .map(|seg| {
                let mut chars = seg.chars();
                match chars.next() {
                    None => String::new(),
                    Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
                }
            })
            .collect();
        // snake_case from camel: insert `_` between [a-z\d] and [A-Z],
        // and between [A-Z]+ and [A-Z][a-z]. Mirrors the transpiler's
        // toSnakeCase exactly.
        let snake = Self::to_snake_case(&camel);
        // An empty path (e.g. nado's `archive: { post: { '': 1 } }`, method
        // name `archivePost`) must NOT append a trailing `_` — the transpiled
        // call site looks up `archive_post`, not `archive_post_`.
        let snake_name = if snake.is_empty() {
            format!("{scope_snake}_{verb}")
        } else {
            format!("{scope_snake}_{verb}_{snake}")
        };
        // CamelCase variant: `<scope_camel><Verb><PathCamel>` — TS often
        // constructs method names dynamically as camelCase (e.g. bit2c's
        // `"privatePostOrderAddOrder"`). `self.call_method(name, ...)`
        // looks up by exact string, so register both keys.
        let scope_camel: String = scope_segments.iter()
            .enumerate()
            .map(|(i, s)| {
                if i == 0 {
                    s.to_string()
                } else {
                    let mut chars = s.chars();
                    match chars.next() {
                        None => String::new(),
                        Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
                    }
                }
            })
            .collect();
        let verb_camel = {
            let mut chars = verb.chars();
            match chars.next() {
                None => String::new(),
                Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str().to_lowercase().as_str(),
            }
        };
        let camel_name = format!("{scope_camel}{verb_camel}{camel}");
        // Snake-cased from the WHOLE camel name, which is what the transpiler
        // does to produce the call site. It usually equals `snake_name` above,
        // but the two diverge when a path segment starts with a digit: joining
        // pre-snaked parts forces a separator the transpiler never inserts, so
        // revolutx's `1.0/public/tickers` registers as
        // `public_get_10_public_tickers` while the generated code calls
        // `public_get10_public_tickers` (toSnakeCase puts no `_` between a
        // digit and the preceding letter). Register both spellings so either
        // resolves.
        let camel_snake_name = Self::to_snake_case(&camel_name);
        let entry = (path.to_string(), scope_segments.to_vec(), verb.to_uppercase(), config);
        out.insert(snake_name, entry.clone());
        if !out.contains_key(&camel_snake_name) {
            out.insert(camel_snake_name, entry.clone());
        }
        if !out.contains_key(&camel_name) {
            out.insert(camel_name, entry);
        }
    }

    fn to_snake_case(s: &str) -> String {
        // 1st pass: `[A-Z]+([A-Z][a-z])` → `$1_$2`
        let bytes: Vec<char> = s.chars().collect();
        let mut out = String::with_capacity(s.len() + 4);
        for i in 0..bytes.len() {
            let c = bytes[i];
            let prev = if i > 0 { Some(bytes[i - 1]) } else { None };
            let next = if i + 1 < bytes.len() { Some(bytes[i + 1]) } else { None };
            if c.is_ascii_uppercase() {
                let prev_lower_or_digit = prev
                    .map(|p| p.is_ascii_lowercase() || p.is_ascii_digit())
                    .unwrap_or(false);
                let prev_upper = prev.map(|p| p.is_ascii_uppercase()).unwrap_or(false);
                let next_lower = next.map(|n| n.is_ascii_lowercase()).unwrap_or(false);
                if prev_lower_or_digit {
                    out.push('_');
                } else if prev_upper && next_lower {
                    out.push('_');
                }
            }
            out.push(c.to_ascii_lowercase());
        }
        // Collapse any `__` runs introduced by underscores already in input.
        while out.contains("__") {
            out = out.replace("__", "_");
        }
        out.trim_matches('_').to_string()
    }

    /// Resolves the base URL for a given api scope. Looks up
    /// `urls.api.<scope>`; if that's itself a map, prefers `rest`.
    fn url_for_scope(&self, scope: &str) -> Option<String> {
        let api = crate::get_value(&self.urls, &Value::Str("api".into()));
        // Try scoped first (binance-style: urls.api.public, urls.api.private).
        let scoped = crate::get_value(&api, &Value::Str(scope.to_string().into()));
        let raw = match scoped {
            Value::Str(s) => s,
            Value::Dict(m) => match m.get("rest").or_else(|| m.get("current")) {
                Some(Value::Str(s)) => s.clone(),
                _ => return self.fallback_rest_url(&api),
            },
            _ => return self.fallback_rest_url(&api),
        };
        Some(self.implode_hostname_typed(&raw))
    }

    /// Many exchanges (okx, kucoin, bitget, gate, hyperliquid, …) use
    /// a single `urls.api.rest` URL for all scopes. Fall back to it
    /// when the per-scope lookup misses.
    fn fallback_rest_url(&self, api: &Value) -> Option<String> {
        let rest = crate::get_value(api, &Value::Str("rest".into()));
        if let Value::Str(s) = rest {
            return Some(self.implode_hostname_typed(&s));
        }
        // Last resort: if urls.api itself is a string, use it.
        if let Value::Str(s) = api {
            return Some(self.implode_hostname_typed(s));
        }
        None
    }

    /// Internal typed `{hostname}` substitution.
    fn implode_hostname_typed(&self, url: &str) -> String {
        let host = match &self.hostname {
            Value::Str(s) => s.clone(),
            _ => return url.to_string(),
        };
        url.replace("{hostname}", &host)
    }

    // Dispatches an implicit API call. Looks the method up in the dispatch
    // table (building it on first use) and routes through `request`.
    // Public-endpoint request: imploding params into the path/query and
    // hitting `fetch`. Private endpoints need per-exchange signing — for
    // now we treat anything outside `public` as a stub that returns Null.
    fn extract_path_params(&self, path: &str) -> Vec<String> {
        let mut out: Vec<String> = vec![];
        let mut chars = path.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '{' {
                let mut name = String::new();
                while let Some(&nc) = chars.peek() {
                    if nc == '}' { chars.next(); break; }
                    name.push(nc); chars.next();
                }
                if !name.is_empty() { out.push(name); }
            }
        }
        out
    }
}

/// Raw digest bytes for a named hash algorithm — includes Keccak-256
/// (`keccak`), used by ETH-style signing (hyperliquid, etc.).
pub(crate) fn hash_raw(data: &[u8], algo: &str) -> Vec<u8> {
    match algo.to_ascii_lowercase().as_str() {
        "sha256" => { let mut h = Sha256::new(); h.update(data); h.finalize().to_vec() }
        "sha384" => { let mut h = Sha384::new(); h.update(data); h.finalize().to_vec() }
        "sha512" => { let mut h = Sha512::new(); h.update(data); h.finalize().to_vec() }
        "sha1"   => { let mut h = Sha1::new();   h.update(data); h.finalize().to_vec() }
        "md5"    => { let mut h = Md5::new();    h.update(data); h.finalize().to_vec() }
        "keccak" | "keccak256" => {
            use sha3::{Keccak256, Digest as _};
            let mut h = Keccak256::new();
            h.update(data);
            h.finalize().to_vec()
        }
        _ => Vec::new(),
    }
}

/// The one HMAC dispatch for every hmac path; `None` for an unknown algorithm.
pub(crate) fn hmac_raw(data: &[u8], secret: &[u8], algo: &str) -> Option<Vec<u8>> {
    fn mac<D: Mac + hmac::digest::KeyInit>(data: &[u8], secret: &[u8]) -> Vec<u8> {
        let mut m = <D as Mac>::new_from_slice(secret).expect("HMAC accepts any key length");
        m.update(data);
        m.finalize().into_bytes().to_vec()
    }
    Some(match algo.to_ascii_lowercase().as_str() {
        "sha256" => mac::<Hmac<Sha256>>(data, secret),
        "sha384" => mac::<Hmac<Sha384>>(data, secret),
        "sha512" => mac::<Hmac<Sha512>>(data, secret),
        "sha1"   => mac::<Hmac<Sha1>>(data, secret),
        "md5"    => mac::<Hmac<Md5>>(data, secret),
        _ => return None,
    })
}

/// Formats a raw digest: `binary` is a byte-array Value, `base64`, else hex.
pub(crate) fn digest_value(raw: &[u8], digest: &str) -> Value {
    match digest {
        "binary" => Value::Array(raw.iter().map(|b| Value::Int(*b as i64)).collect()),
        "base64" => Value::Str(B64.encode(raw).into()),
        _        => Value::Str(hex_encode(raw).into()),
    }
}

/// EIP-712 `encode` — produces the `\x19\x01 || domainSeparator ||
/// hashStruct(message)` preimage. The caller keccak-hashes this into the
/// 32-byte digest that gets ECDSA-signed (hyperliquid, etc.).
type Eip712Types = std::collections::BTreeMap<String, Vec<(String, String)>>;

/// Strip a trailing `[...]` array suffix from an EIP-712 field type, so
/// `Order[]` and `Order` both resolve to the struct name `Order`.
fn eip712_base_type(ty: &str) -> &str {
    match ty.find('[') { Some(i) => &ty[..i], None => ty }
}

/// EIP-712 `encodeType`: the primary type's signature followed by every
/// referenced struct type, sorted alphabetically (per the spec), so a nested
/// `TypedDataSign(Order contents,…)` correctly appends `Order(uint256 salt,…)`.
fn eip712_encode_type(primary: &str, types: &Eip712Types) -> String {
    fn collect(name: &str, types: &Eip712Types, deps: &mut std::collections::BTreeSet<String>) {
        if let Some(fields) = types.get(name) {
            for (_, ty) in fields {
                let base = eip712_base_type(ty).to_string();
                if types.contains_key(&base) && deps.insert(base.clone()) {
                    collect(&base, types, deps);
                }
            }
        }
    }
    let fmt = |name: &str| -> String {
        let fields = types.get(name).cloned().unwrap_or_default();
        let inner: Vec<String> = fields.iter().map(|(n, t)| format!("{t} {n}")).collect();
        format!("{}({})", name, inner.join(","))
    };
    let mut deps = std::collections::BTreeSet::new();
    collect(primary, types, &mut deps);
    deps.remove(primary);
    let mut out = fmt(primary);
    for dep in &deps { out.push_str(&fmt(dep)); } // BTreeSet iterates sorted
    out
}

pub(crate) fn eip712_encode(domain: &Value, types: &Value, message: &Value) -> Vec<u8> {
    let dm = match domain { Value::Dict(m) => m, _ => return Vec::new() };
    // EIP712Domain field set — canonical order, only the keys present.
    let mut domain_fields: Vec<(String, String)> = Vec::new();
    for (n, t) in [("name", "string"), ("version", "string"), ("chainId", "uint256"),
                   ("verifyingContract", "address"), ("salt", "bytes32")] {
        if dm.contains_key(n) { domain_fields.push((n.to_string(), t.to_string())); }
    }
    // Domain has no nested structs — a flat (empty type-map) hash.
    let mut domain_types: Eip712Types = Eip712Types::new();
    domain_types.insert("EIP712Domain".to_string(), domain_fields);
    let domain_sep = eip712_hash_struct("EIP712Domain", domain, &domain_types);

    // Collect all user-defined types (name → fields), excluding EIP712Domain.
    let mut type_map: Eip712Types = Eip712Types::new();
    if let Value::Dict(m) = types {
        for (name, def) in m.iter() {
            if name == "EIP712Domain" { continue; }
            if let Value::Arr(arr) = def {
                let fields: Vec<(String, String)> = arr.iter().filter_map(|it| match it {
                    Value::Dict(fm) => Some((
                        fm.get("name")?.as_str()?.to_string(),
                        fm.get("type")?.as_str()?.to_string(),
                    )),
                    _ => None,
                }).collect();
                type_map.insert(name.clone(), fields);
            }
        }
    }
    if type_map.is_empty() { return Vec::new(); }
    // Primary type = the one not referenced as a field type by any other type
    // (the top-level struct). Falls back to the first key.
    let referenced: std::collections::HashSet<String> = type_map.values()
        .flat_map(|fs| fs.iter().map(|(_, t)| eip712_base_type(t).to_string()))
        .collect();
    let primary = type_map.keys().find(|k| !referenced.contains(*k)).cloned()
        .unwrap_or_else(|| type_map.keys().next().cloned().unwrap_or_default());
    let struct_hash = eip712_hash_struct(&primary, message, &type_map);
    let mut out = vec![0x19u8, 0x01u8];
    out.extend_from_slice(&domain_sep);
    out.extend_from_slice(&struct_hash);
    out
}

/// EIP-712 `hashStruct(typeName, data)`: keccak(typeHash ‖ encoded-fields),
/// where a field whose type is itself a struct in `types` is hashed recursively.
fn eip712_hash_struct(type_name: &str, data: &Value, types: &Eip712Types) -> Vec<u8> {
    let type_str = eip712_encode_type(type_name, types);
    let mut enc = hash_raw(type_str.as_bytes(), "keccak"); // typeHash (32 bytes)
    let dm = match data { Value::Dict(m) => Some(m), _ => None };
    let fields = types.get(type_name).cloned().unwrap_or_default();
    for (name, ty) in &fields {
        let v = dm.and_then(|m| m.get(name)).cloned().unwrap_or(Value::Null);
        let base = eip712_base_type(ty);
        if types.contains_key(base) {
            // Nested struct field — recurse.
            enc.extend_from_slice(&eip712_hash_struct(base, &v, types));
        } else {
            enc.extend_from_slice(&eip712_encode_value(ty, &v));
        }
    }
    hash_raw(&enc, "keccak")
}

/// Encodes an integer into a 32-byte EIP-712 / ABI word for a `uintN`/`intN`
/// type, validating the declared bit width. Fails closed (panics) on a negative
/// value in an unsigned type, or any value that overflows the declared width,
/// instead of silently truncating to 32 bytes or routing a negative through the
/// unsigned branch (review #15). Valid, in-range values encode exactly as
/// before (big-endian right-aligned for uint; two's-complement sign-extended
/// for int), so signing of well-formed payloads is unchanged.
pub(crate) fn eip712_int_word(ty: &str, n: &num_bigint::BigInt) -> [u8; 32] {
    use num_bigint::{BigInt, Sign};
    let signed = ty.starts_with("int");
    let digits = ty.trim_start_matches(if signed { "int" } else { "uint" });
    let mut width: usize = if digits.is_empty() { 256 } else { digits.parse().unwrap_or(256) };
    if !((8..=256).contains(&width) && width % 8 == 0) { width = 256; }
    let mut out = [0u8; 32];
    if !signed {
        if n.sign() == Sign::Minus {
            panic!("eip712/abi: negative value {n} supplied for unsigned type {ty}");
        }
        let max = (BigInt::from(1) << width) - 1;
        if n > &max {
            panic!("eip712/abi: value {n} overflows {ty} (max {max})");
        }
        let (_, be) = n.to_bytes_be();
        let take = be.len().min(32);
        out[32 - take..].copy_from_slice(&be[be.len() - take..]);
    } else {
        let min = -(BigInt::from(1) << (width - 1));
        let max = (BigInt::from(1) << (width - 1)) - 1;
        if n < &min || n > &max {
            panic!("eip712/abi: value {n} out of range for {ty} ([{min}, {max}])");
        }
        if n.sign() == Sign::Minus { out = [0xff; 32]; }
        let be = n.to_signed_bytes_be();
        let take = be.len().min(32);
        out[32 - take..].copy_from_slice(&be[be.len() - take..]);
    }
    out
}

fn eip712_encode_value(ty: &str, v: &Value) -> [u8; 32] {
    let mut out = [0u8; 32];
    if ty == "string" || ty == "bytes" {
        out.copy_from_slice(&hash_raw(&value_to_bytes(v), "keccak"));
    } else if ty.starts_with("bytes") {
        // bytesN — left-aligned.
        let b = eip712_bytes(v);
        let n = b.len().min(32);
        out[..n].copy_from_slice(&b[..n]);
    } else if ty == "address" {
        // 20-byte address, right-aligned (left-padded with zeros).
        let b = eip712_bytes(v);
        let take = b.len().min(20);
        out[32 - take..].copy_from_slice(&b[b.len() - take..]);
    } else if ty == "bool" {
        if matches!(v, Value::Bool(true)) { out[31] = 1; }
    } else if ty.starts_with("uint") || ty.starts_with("int") {
        // uint256 (e.g. polymarket tokenId) exceeds u128 — use BigInt. Signed
        // intN uses two's-complement, sign-extended to 32 bytes.
        use num_bigint::BigInt;
        let n: BigInt = match v {
            Value::Int(i)   => BigInt::from(*i),
            Value::Float(f) => BigInt::from(*f as i64),
            Value::Str(s)   => {
                let t = s.trim();
                if let Some(h) = t.strip_prefix("0x") {
                    BigInt::parse_bytes(h.as_bytes(), 16).unwrap_or_default()
                } else {
                    BigInt::parse_bytes(t.as_bytes(), 10).unwrap_or_default()
                }
            }
            _ => BigInt::from(0),
        };
        out = eip712_int_word(ty, &n);
    }
    out
}

/// Decode an EIP-712 byte value: a `0x`-hex string or a byte-array Value.
fn eip712_bytes(v: &Value) -> Vec<u8> {
    match v {
        Value::Str(s) => {
            let h = s.strip_prefix("0x").unwrap_or(s);
            hex_decode(h).unwrap_or_else(|| s.as_bytes().to_vec())
        }
        _ => value_to_bytes(v),
    }
}

/// Lowercase hex of `bytes`.
pub(crate) fn hex_encode(bytes: impl AsRef<[u8]>) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let bytes = bytes.as_ref();
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 0x0f) as usize] as char);
    }
    out
}

/// Hex (either case) to bytes; `None` on odd length or a non-hex char.
pub(crate) fn hex_decode(s: impl AsRef<[u8]>) -> Option<Vec<u8>> {
    fn nibble(c: u8) -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    }
    let s = s.as_ref();
    if s.len() % 2 != 0 {
        return None;
    }
    s.chunks_exact(2).map(|p| Some((nibble(p[0])? << 4) | nibble(p[1])?)).collect()
}

pub(crate) fn value_to_bytes(v: &Value) -> Vec<u8> {
    match v {
        Value::Str(s) => s.as_bytes().to_vec(),
        Value::Arr(a) => a.iter().filter_map(|x| match x {
            Value::Int(n) => Some(*n as u8),
            _ => None,
        }).collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn url_pct(s: &str) -> String {
    s.bytes().map(|b| match b {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
        _ => format!("%{b:02X}"),
    }).collect()
}
