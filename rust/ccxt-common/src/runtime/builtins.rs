// ── Math (TS Math.min/max/abs/pow) ──────────────────────────────────────────

#[allow(non_snake_case)]
pub mod Math {
    use super::Value;
    use super::{as_f64, as_i64, both_ints};
    // integer inputs to min/max/abs must stay integers (same contract as add/sub/mul above):
    // a Float result serializes as `10.0` in request JSON bodies, which servers
    // with strict integer fields reject (e.g. nado archive `limit: u32` -> HTTP 422),
    // which matches how the other language ports treat these three helpers
    pub fn min(a: &Value, b: &Value) -> Value {
        if both_ints(a, b) { return Value::Int(as_i64(a).unwrap().min(as_i64(b).unwrap())); }
        match (as_f64(a), as_f64(b)) { (Some(x), Some(y)) => Value::Float(x.min(y)), _ => Value::Null }
    }
    pub fn max(a: &Value, b: &Value) -> Value {
        if both_ints(a, b) { return Value::Int(as_i64(a).unwrap().max(as_i64(b).unwrap())); }
        match (as_f64(a), as_f64(b)) { (Some(x), Some(y)) => Value::Float(x.max(y)), _ => Value::Null }
    }
    pub fn abs(a: &Value) -> Value {
        // checked_abs so i64::MIN falls through to the float branch instead of
        // panicking on overflow, keeping the module's lenient no-panic contract
        if let Value::Int(n) = a { if let Some(v) = n.checked_abs() { return Value::Int(v); } }
        match as_f64(a) { Some(x) => Value::Float(x.abs()), None => Value::Null }
    }
    pub fn pow(a: &Value, b: &Value) -> Value {
        match (as_f64(a), as_f64(b)) { (Some(x), Some(y)) => Value::Float(x.powf(y)), _ => Value::Null }
    }
    pub fn floor(v: &Value) -> Value { super::math_floor(v) }
    pub fn round(v: &Value) -> Value { super::math_round(v) }
    pub fn ceil(v: &Value)  -> Value { super::math_ceil(v) }
    pub fn log(v: &Value) -> Value {
        match as_f64(v) { Some(x) => Value::Float(x.ln()), None => Value::Null }
    }
}

// Allow `Math.min(...)` style access through a Math singleton with method
// syntax (transpiler emits `Math.X(...)` which becomes `Math::X(...)` only
// if the rust transpiler picks up FullPropertyAccessReplacements). Post-
// processing in build/rustTranspiler.ts converts `Math.X(...)` to
// `crate::runtime::Math::X(...)`.

/// `join(array, separator)` — joins array elements into a string.
pub fn join(arr: &Value, sep: &Value) -> Value {
    let s = stringify_simple(sep);
    if let Value::Arr(a) = arr {
        let parts: Vec<String> = a.iter().map(stringify_simple).collect();
        Value::Str(parts.join(&s).into())
    } else { Value::Str(String::new().into()) }
}

/// Generic `.toString()` for Value.
pub fn to_string_val(v: &Value) -> Value {
    Value::Str(stringify_simple(v).into())
}

/// `parse_int(value)` — best-effort to integer.
pub fn parse_int(v: &Value) -> Value {
    match v {
        Value::Int(_)   => v.clone(),
        Value::Float(f) => Value::Int(*f as i64),
        Value::Str(s)   => s.trim().parse::<i64>().map(Value::Int).unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

/// `parse_float(value)` — best-effort to float.
pub fn parse_float(v: &Value) -> Value {
    match v {
        Value::Float(_) => v.clone(),
        Value::Int(n)   => Value::Float(*n as f64),
        Value::Str(s)   => s.trim().parse::<f64>().map(Value::Float).unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

/// `starts_with(haystack, prefix)` — true if Value haystack starts with prefix.
pub fn starts_with(haystack: &Value, prefix: &Value) -> bool {
    match (haystack, prefix) {
        (Value::Str(h), Value::Str(p)) => h.starts_with(p.as_ref()),
        _ => false,
    }
}

/// `ends_with(haystack, suffix)` — true if Value haystack ends with suffix.
pub fn ends_with(haystack: &Value, suffix: &Value) -> bool {
    match (haystack, suffix) {
        (Value::Str(h), Value::Str(s)) => h.ends_with(s.as_ref()),
        _ => false,
    }
}

/// `trim(s)` — string trim.
pub fn trim(v: &Value) -> Value {
    match v { Value::Str(s) => Value::Str(s.trim().to_string().into()), _ => Value::Null }
}

/// `contains(haystack, needle)` — substring check for `Value::Str`,
/// element check for `Value::Array`. Used by the transpiled tests
/// for `string.includes(...)` / `array.includes(...)` (the regex
/// transpiler rewrites both into this free function).
pub fn contains(haystack: &Value, needle: &Value) -> bool {
    match (haystack, needle) {
        (Value::Str(h), Value::Str(n))   => h.contains(n.as_ref()),
        (Value::Arr(a), n)             => a.iter().any(|el| is_equal(el, n)),
        _ => false,
    }
}

// ── Numeric / precision constants (mirrors decimal_to_precision.ts) ─────────

pub const TRUNCATE:  i64 = 0;
pub const ROUND:     i64 = 1;
pub const ROUND_UP:  i64 = 2;
pub const ROUND_DOWN: i64 = 3;
pub const DECIMAL_PLACES:       i64 = 2;
pub const SIGNIFICANT_DIGITS:   i64 = 3;
pub const TICK_SIZE: i64 = 4;
pub const NO_PADDING:           i64 = 5;
pub const PAD_WITH_ZERO:        i64 = 6;

/// `string_replace(s, old, new)` — string replacement.
pub fn string_replace(s: &Value, old: &Value, new_val: &Value) -> Value {
    match (s, old, new_val) {
        (Value::Str(s), Value::Str(o), Value::Str(n)) => Value::Str(s.replace(o.as_ref(), n.as_ref()).into()),
        _ => s.clone(),
    }
}

/// `split(s, delim)` — string split returning Value::Array of Value::Str.
pub fn split(s: &Value, delim: &Value) -> Value {
    match (s, delim) {
        (Value::Str(s), Value::Str(d)) => {
            Value::Array(s.split(d.as_ref()).map(|p| Value::Str(p.to_string().into())).collect())
        }
        _ => Value::Array(vec![]),
    }
}

/// `repeat(s, n)` — repeat string n times.
pub fn repeat(s: &Value, n: &Value) -> Value {
    let count = match as_i64(n) { Some(v) => v as usize, None => 0 };
    match s { Value::Str(s) => Value::Str(s.repeat(count).into()), _ => Value::Null }
}

/// RFC 4648 base32 decode (upper-case A–Z 2–7, `=` padding ignored). Unknown
/// characters (e.g. spaces already stripped by `totp`) are skipped.
fn base32_decode(s: &str) -> Vec<u8> {
    const ALPHA: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    let mut out = Vec::new();
    for c in s.bytes() {
        let up = c.to_ascii_uppercase();
        let val = match ALPHA.iter().position(|&x| x == up) {
            Some(v) => v as u32,
            None => continue,
        };
        buf = (buf << 5) | val;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    out
}

/// `totp(secret)` — RFC 6238 time-based one-time password (HMAC-SHA1, 30s step,
/// 6 digits), mirroring `ts/src/base/functions/totp.ts`. The `secret` is a
/// base32 string (spaces allowed, as in "4TDV WOGO"). Returns `Value::Null` for
/// a non-string secret.
pub fn totp(secret: Value) -> Value {
    use hmac::{Hmac, Mac};
    use sha1::Sha1;
    let sec = match &secret {
        Value::Str(s) => s.replace(' ', ""),
        _ => return Value::Null,
    };
    let key = base32_decode(&sec);
    let epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let counter: u64 = epoch / 30;
    let mut mac = match Hmac::<Sha1>::new_from_slice(&key) {
        Ok(m) => m,
        Err(_) => return Value::Null,
    };
    mac.update(&counter.to_be_bytes());
    let digest = mac.finalize().into_bytes(); // 20 bytes
    let offset = (digest[19] & 0x0f) as usize;
    let code = ((digest[offset] as u32 & 0x7f) << 24)
        | ((digest[offset + 1] as u32) << 16)
        | ((digest[offset + 2] as u32) << 8)
        | (digest[offset + 3] as u32);
    Value::Str(format!("{:06}", code % 1_000_000).into())
}

/// `encode(s)` — UTF-8 bytes of a string as a byte-array Value.
pub fn encode(s: Value) -> Value {
    match &s {
        Value::Str(st) => Value::Array(st.bytes().map(|b| Value::Int(b as i64)).collect()),
        Value::Arr(_) => s,
        _ => Value::Array(vec![]),
    }
}

/// Free-function `hash(data, algo, digest)` with a `'hex'` / `'base64'` digest (`base/functions/crypto.js`).
pub fn hash(data: Value, algo: Value, digest: Value) -> String {
    let dbytes = crate::exchange::value_to_bytes(&data);
    let a = match &algo { Value::Str(s) => s.as_ref(), _ => "sha256" };
    let dg = match &digest { Value::Str(s) => s.as_ref(), _ => "hex" };
    let raw = crate::exchange::hash_raw(&dbytes, a);
    match dg {
        "base64" => b64_encode(&raw),
        _        => crate::exchange::hex_encode(&raw),
    }
}

/// Free-function `hmac(data, secret, algo, digest)`.
pub fn hmac(data: Value, secret: Value, algo: Value, digest: Value) -> Value {
    let dbytes = crate::exchange::value_to_bytes(&data);
    let sbytes = crate::exchange::value_to_bytes(&secret);
    let a = match &algo { Value::Str(s) => s.as_ref(), _ => "sha256" };
    let dg = match &digest { Value::Str(s) => s.as_ref(), _ => "hex" };
    match crate::exchange::hmac_raw(&dbytes, &sbytes, a) {
        Some(raw) => crate::exchange::digest_value(&raw, dg),
        None => Value::Null,
    }
}

/// `crc32(string, signed)` — IEEE CRC-32. With `signed = true` the u32 is
/// reinterpreted as a signed 32-bit integer.
pub fn crc32(s: Value, signed: Value) -> Value {
    let bytes = crate::exchange::value_to_bytes(&s);
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in &bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
        }
    }
    crc = !crc;
    if matches!(signed, Value::Bool(true)) {
        Value::Int(crc as i32 as i64)
    } else {
        Value::Int(crc as i64)
    }
}

/// Minimal protobuf wire-format reader over a byte slice, sufficient to
/// decode mexc's `PushDataV3ApiWrapper` order-book frames.
struct PbReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> PbReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn eof(&self) -> bool {
        self.pos >= self.buf.len()
    }
    /// Read a base-128 varint (LEB128, little-endian groups).
    fn read_varint(&mut self) -> u64 {
        let mut result: u64 = 0;
        let mut shift = 0u32;
        while self.pos < self.buf.len() && shift < 64 {
            let b = self.buf[self.pos];
            self.pos += 1;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        result
    }
    /// Read a tag → (field number, wire type).
    fn read_tag(&mut self) -> (u64, u8) {
        let t = self.read_varint();
        (t >> 3, (t & 7) as u8)
    }
    /// Read a length-delimited chunk (wire type 2).
    fn read_bytes(&mut self) -> &'a [u8] {
        let len = self.read_varint() as usize;
        let end = self.pos.saturating_add(len).min(self.buf.len());
        let s = &self.buf[self.pos..end];
        self.pos = end;
        s
    }
    /// Skip an unrecognised field by wire type.
    fn skip(&mut self, wire: u8) {
        match wire {
            0 => {
                self.read_varint();
            }
            1 => self.pos = self.pos.saturating_add(8).min(self.buf.len()),
            2 => {
                let len = self.read_varint() as usize;
                self.pos = self.pos.saturating_add(len).min(self.buf.len());
            }
            5 => self.pos = self.pos.saturating_add(4).min(self.buf.len()),
            _ => self.pos = self.buf.len(),
        }
    }
}

fn pb_string(b: &[u8]) -> Value {
    Value::Str(String::from_utf8_lossy(b).into_owned().into())
}

/// Decode a `Public*DepthV3ApiItem` — a `{ price, quantity }` pair.
fn pb_decode_depth_item(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => {
                m.insert("price".to_string(), pb_string(r.read_bytes()));
            }
            (2, 2) => {
                m.insert("quantity".to_string(), pb_string(r.read_bytes()));
            }
            (_, wire) => r.skip(wire),
        }
    }
    Value::Map(m)
}

/// Decode a depth body (`PublicAggreDepthsV3Api` / `PublicIncreaseDepthsV3Api`
/// / `PublicLimitDepthsV3Api` — all share `asks`=1, `bids`=2, `eventType`=3).
fn pb_decode_depths(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut asks: Vec<Value> = Vec::new();
    let mut bids: Vec<Value> = Vec::new();
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => asks.push(pb_decode_depth_item(r.read_bytes())),
            (2, 2) => bids.push(pb_decode_depth_item(r.read_bytes())),
            (3, 2) => {
                m.insert("eventType".to_string(), pb_string(r.read_bytes()));
            }
            (4, 2) => {
                m.insert("fromVersion".to_string(), pb_string(r.read_bytes()));
            }
            (5, 2) => {
                m.insert("toVersion".to_string(), pb_string(r.read_bytes()));
            }
            (_, wire) => r.skip(wire),
        }
    }
    m.insert("asks".to_string(), Value::List(asks));
    m.insert("bids".to_string(), Value::List(bids));
    Value::Map(m)
}

/// Decode a book-ticker body (`PublicBookTickerV3Api` / `PublicAggreBook
/// TickerV3Api` — bidPrice=1, bidQuantity=2, askPrice=3, askQuantity=4).
fn pb_decode_book_ticker(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut m: HashMap<String, Value> = HashMap::new();
    let fields = ["bidPrice", "bidQuantity", "askPrice", "askQuantity"];
    while !r.eof() {
        match r.read_tag() {
            (n @ 1..=4, 2) => {
                m.insert(fields[(n - 1) as usize].to_string(), pb_string(r.read_bytes()));
            }
            (_, wire) => r.skip(wire),
        }
    }
    Value::Map(m)
}

/// Decode a deal item (`PublicDealsV3ApiItem` / `PublicAggreDealsV3ApiItem` —
/// price=1, quantity=2, tradeType=3 (varint), time=4 (varint)).
fn pb_decode_deal_item(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => { m.insert("price".to_string(), pb_string(r.read_bytes())); }
            (2, 2) => { m.insert("quantity".to_string(), pb_string(r.read_bytes())); }
            (3, 0) => { m.insert("tradeType".to_string(), Value::Int(r.read_varint() as i64)); }
            (4, 0) => { m.insert("time".to_string(), Value::Int(r.read_varint() as i64)); }
            (_, wire) => r.skip(wire),
        }
    }
    Value::Map(m)
}

/// Decode a deals body (`PublicDealsV3Api` / `PublicAggreDealsV3Api` —
/// deals=1 (repeated), eventType=2).
fn pb_decode_deals(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut deals: Vec<Value> = Vec::new();
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => deals.push(pb_decode_deal_item(r.read_bytes())),
            (2, 2) => { m.insert("eventType".to_string(), pb_string(r.read_bytes())); }
            (_, wire) => r.skip(wire),
        }
    }
    m.insert("deals".to_string(), Value::List(deals));
    Value::Map(m)
}

/// Decode a spot-kline body (`PublicSpotKlineV3Api`).
fn pb_decode_spot_kline(b: &[u8]) -> Value {
    let mut r = PbReader::new(b);
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => { m.insert("interval".to_string(), pb_string(r.read_bytes())); }
            (2, 0) => { m.insert("windowStart".to_string(), Value::Int(r.read_varint() as i64)); }
            (3, 2) => { m.insert("openingPrice".to_string(), pb_string(r.read_bytes())); }
            (4, 2) => { m.insert("closingPrice".to_string(), pb_string(r.read_bytes())); }
            (5, 2) => { m.insert("highestPrice".to_string(), pb_string(r.read_bytes())); }
            (6, 2) => { m.insert("lowestPrice".to_string(), pb_string(r.read_bytes())); }
            (7, 2) => { m.insert("volume".to_string(), pb_string(r.read_bytes())); }
            (8, 2) => { m.insert("amount".to_string(), pb_string(r.read_bytes())); }
            (9, 0) => { m.insert("windowEnd".to_string(), Value::Int(r.read_varint() as i64)); }
            (_, wire) => r.skip(wire),
        }
    }
    Value::Map(m)
}

/// Decode mexc's `PushDataV3ApiWrapper` protobuf frame into the same shape
/// protobufjs' `.toJSON()` produces, so the ported handlers read it unchanged.
/// Wires the public order-book (depth), book-ticker, deals and kline bodies.
pub fn decode_mexc_push_data(bytes: &[u8]) -> Value {
    let mut r = PbReader::new(bytes);
    let mut m: HashMap<String, Value> = HashMap::new();
    while !r.eof() {
        match r.read_tag() {
            (1, 2) => {
                m.insert("channel".to_string(), pb_string(r.read_bytes()));
            }
            (3, 2) => {
                m.insert("symbol".to_string(), pb_string(r.read_bytes()));
            }
            (4, 2) => {
                m.insert("symbolId".to_string(), pb_string(r.read_bytes()));
            }
            (5, 0) => {
                m.insert("createTime".to_string(), Value::Int(r.read_varint() as i64));
            }
            (6, 0) => {
                m.insert("sendTime".to_string(), Value::Int(r.read_varint() as i64));
            }
            (302, 2) => {
                m.insert("publicIncreaseDepths".to_string(), pb_decode_depths(r.read_bytes()));
            }
            (303, 2) => {
                m.insert("publicLimitDepths".to_string(), pb_decode_depths(r.read_bytes()));
            }
            (313, 2) => {
                m.insert("publicAggreDepths".to_string(), pb_decode_depths(r.read_bytes()));
            }
            (301, 2) => {
                m.insert("publicDeals".to_string(), pb_decode_deals(r.read_bytes()));
            }
            (314, 2) => {
                m.insert("publicAggreDeals".to_string(), pb_decode_deals(r.read_bytes()));
            }
            (305, 2) => {
                m.insert("publicBookTicker".to_string(), pb_decode_book_ticker(r.read_bytes()));
            }
            (315, 2) => {
                m.insert("publicAggreBookTicker".to_string(), pb_decode_book_ticker(r.read_bytes()));
            }
            (308, 2) => {
                m.insert("publicSpotKline".to_string(), pb_decode_spot_kline(r.read_bytes()));
            }
            (_, wire) => r.skip(wire),
        }
    }
    Value::Map(m)
}

/// `rsa(message, key, hash)` — RSA PKCS#1 v1.5 signature (SHA-256),
/// returned base64-encoded. `key` is a PKCS#1 PEM private key.
pub fn rsa(message: Value, key: Value, _hash: Value) -> String {
    use rsa::RsaPrivateKey;
    use rsa::pkcs1::DecodeRsaPrivateKey;
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};
    let msg = crate::exchange::value_to_bytes(&message);
    let pem = String::from_utf8_lossy(&crate::exchange::value_to_bytes(&key)).into_owned();
    let pk = match RsaPrivateKey::from_pkcs1_pem(pem.trim()) {
        Ok(k) => k,
        Err(_) => return String::new(),
    };
    let signing_key = SigningKey::<sha2::Sha256>::new(pk);
    let sig = signing_key.sign(&msg);
    b64_encode(&sig.to_bytes())
}

/// `ecdsa(message, secret, curve, preHash)` — secp256k1 ECDSA signature
/// with public-key recovery. Returns `{r, s, v}` (hex r/s, integer
/// recovery id). `message` is a hex digest (already hashed) unless
/// `preHash` names a hash algorithm to apply first.
pub fn ecdsa(message: Value, secret: Value, _curve: Value, pre_hash: Value) -> crate::value::Dict {
    use k256::ecdsa::SigningKey;
    let empty = || std::sync::Arc::new(indexmap::IndexMap::new());
    let msg_s = match &message { Value::Str(s) => s.trim_start_matches("0x").to_string(), _ => return empty() };
    let sk_s  = match &secret  { Value::Str(s) => s.trim_start_matches("0x").to_string(), _ => return empty() };
    let sk_bytes = match crate::exchange::hex_decode(&sk_s) { Some(b) => b, None => return empty() };
    // The 32-byte digest to sign.
    let digest: Vec<u8> = match &pre_hash {
        Value::Str(algo) => crate::exchange::hash_raw(
            &crate::exchange::value_to_bytes(&message), algo),
        _ => match crate::exchange::hex_decode(&msg_s) { Some(b) => b, None => return empty() },
    };
    let sk = match SigningKey::from_slice(&sk_bytes) { Ok(k) => k, Err(_) => return empty() };
    let (sig, recid) = match sk.sign_prehash_recoverable(&digest) {
        Ok(x) => x,
        Err(_) => return empty(),
    };
    let bytes = sig.to_bytes(); // 64 bytes: r || s, low-S normalized
    let mut m = indexmap::IndexMap::new();
    m.insert("r".to_string(), Value::Str(crate::exchange::hex_encode(&bytes[0..32]).into()));
    m.insert("s".to_string(), Value::Str(crate::exchange::hex_encode(&bytes[32..64]).into()));
    m.insert("v".to_string(), Value::Int(recid.to_byte() as i64));
    std::sync::Arc::new(m)
}

/// Strip PEM armor (`-----BEGIN…-----` / `-----END…-----`) and base64-decode the
/// body to DER bytes. Returns the input's raw base64 decode if there is no armor.
fn pem_to_der(pem: &str) -> Vec<u8> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let body: String = pem
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .collect::<Vec<_>>()
        .join("");
    STANDARD.decode(body.trim()).unwrap_or_default()
}

/// `eddsa(request, secret, curve)` — Ed25519 signature, mirroring
/// `ts/src/base/functions/crypto.ts`. `request` is the message (already-bytes
/// `Value::Arr` as produced by `encode(...)`, or a hex/utf8 string); `secret` is
/// either a 32-byte raw seed string or a base64/PEM PKCS#8 key (seed at DER
/// offset 16). Returns the standard-base64 signature. Fails loudly (NotSupported
/// panic) rather than returning an empty/invalid signature.
pub fn eddsa(request: impl Into<Value>, secret: impl Into<Value>, _curve: Value) -> String {
    use ed25519_dalek::{Signer, SigningKey};
    let bad = |why: &str| -> ! {
        panic!("{}", crate::exchange_errors::not_supported(
            Value::Str(format!("eddsa: {why}").into())));
    };
    let msg: Vec<u8> = match &request.into() {
        request @ Value::Arr(_) => crate::exchange::value_to_bytes(request),
        Value::Str(s) => {
            let t = s.trim_start_matches("0x");
            crate::exchange::hex_decode(t).unwrap_or_else(|| s.as_bytes().to_vec())
        }
        _ => bad("request must be bytes or a string"),
    };
    // The seed (32 bytes) comes in as either raw bytes (`Value::Arr`, e.g.
    // pacifica's base58-decoded key sliced to 32), a 32-char raw string, or a
    // base64/PEM PKCS#8 key (seed at DER offset 16).
    let seed: [u8; 32] = match &secret.into() {
        secret @ Value::Arr(_) => {
            let b = crate::exchange::value_to_bytes(secret);
            if b.len() >= 32 { b[..32].try_into().unwrap() } else { bad("seed shorter than 32 bytes") }
        }
        Value::Str(sec_s) if sec_s.len() == 32 => {
            sec_s.as_bytes().try_into().unwrap()
        }
        Value::Str(sec_s) => {
            let der = pem_to_der(sec_s);
            if der.len() >= 48 {
                der[16..48].try_into().unwrap()
            } else if der.len() >= 32 {
                der[der.len() - 32..].try_into().unwrap()
            } else {
                bad("secret is not a 32-byte seed or a decodable PKCS#8 key");
            }
        }
        _ => bad("secret must be a string or byte array"),
    };
    let sk = SigningKey::from_bytes(&seed);
    let sig = sk.sign(&msg);
    b64_encode(&sig.to_bytes())
}

/// Standard base64.
fn b64_encode(data: &[u8]) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.encode(data)
}

/// URL-safe base64, no padding (the `urlencodeBase64` of CCXT).
fn b64url_encode(data: &[u8]) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    URL_SAFE_NO_PAD.encode(data)
}

/// `jwt(request, secret, algorithm, isRsa, opts)` — JSON Web Token.
/// HS256 (HMAC) or RS256 (RSA), signing `header.payload`.
pub fn jwt(request: impl Into<Value>, secret: impl Into<Value>, algorithm: Value, is_rsa: Value, _opts: Value) -> String {
    let rsa_mode = matches!(is_rsa, Value::Bool(true));
    let bits = match algorithm.as_str() {
        Some("sha512") => "512",
        Some("sha384") => "384",
        _ => "256",
    };
    let alg = format!("{}{}", if rsa_mode { "RS" } else { "HS" }, bits);
    // Header keys must be in a fixed order — build the JSON literally.
    let header = format!("{{\"alg\":\"{alg}\",\"typ\":\"JWT\"}}");
    let payload = serde_json::to_string(&request.into().to_json()).unwrap_or_else(|_| "{}".to_string());
    let token = format!("{}.{}",
        b64url_encode(header.as_bytes()),
        b64url_encode(payload.as_bytes()));
    // Signature: standard base64 from rsa()/hmac(), then made URL-safe.
    let sig_std: String = if rsa_mode {
        rsa(Value::Str(token.clone().into()), secret.into(), algorithm)
    } else {
        match hmac(encode(Value::Str(token.clone().into())), secret.into(), algorithm,
                   Value::Str("base64".into())) {
            Value::Str(s) => s.to_string(),
            _ => String::new(),
        }
    };
    let sig_url = sig_std.replace('+', "-").replace('/', "_")
        .trim_end_matches('=').to_string();
    format!("{token}.{sig_url}")
}

/// `replace_str(s, old, new)` — string replacement, alias for string_replace.
pub fn replace_str(s: &Value, old: &Value, new_val: &Value) -> Value {
    string_replace(s, old, new_val)
}

/// `replace_all_str(s, old, new)` — replace every occurrence (TS String.replaceAll).
pub fn replace_all_str(s: &Value, old: &Value, new_val: &Value) -> Value {
    let (Value::Str(sv), Value::Str(ov), Value::Str(nv)) = (s, old, new_val) else {
        return s.clone();
    };
    Value::Str(sv.replace(ov.as_ref(), nv.as_ref()).into())
}

/// `Date.now()` — current Unix time in milliseconds.
pub fn date_now() -> Value {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Value::Int(ms)
}

/// `pad_start(s, len, pad)` / `pad_end` — left/right pad strings.
pub fn pad_start(s: &Value, len: &Value, pad: &Value) -> Value {
    let target = match as_i64(len) { Some(v) => v as usize, None => 0 };
    let p = match pad { Value::Str(p) => p.clone(), _ => " ".to_string().into() };
    match s {
        Value::Str(sv) => {
            if sv.chars().count() >= target { Value::Str(sv.clone()) }
            else {
                let need = target - sv.chars().count();
                Value::Str(format!("{}{}", p.repeat((need / p.chars().count().max(1)).max(1)), sv).into())
            }
        }
        _ => Value::Null,
    }
}

pub fn pad_end(s: &Value, len: &Value, pad: &Value) -> Value {
    let target = match as_i64(len) { Some(v) => v as usize, None => 0 };
    let p = match pad { Value::Str(p) => p.clone(), _ => " ".to_string().into() };
    match s {
        Value::Str(sv) => {
            if sv.chars().count() >= target { Value::Str(sv.clone()) }
            else {
                let need = target - sv.chars().count();
                Value::Str(format!("{}{}", sv, p.repeat((need / p.chars().count().max(1)).max(1))).into())
            }
        }
        _ => Value::Null,
    }
}

/// `to_fixed(x, digits)` — JS `Number.prototype.toFixed`: format a number
/// with a fixed number of decimal places, returned as a string.
pub fn to_fixed(x: &Value, digits: &Value) -> Value {
    let d = match as_i64(digits) { Some(v) => v.max(0) as usize, None => 0 };
    let n = match x {
        Value::Int(i) => *i as f64,
        Value::Float(f) => *f,
        Value::Str(s) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    };
    Value::Str(format!("{:.*}", d, n).into())
}
