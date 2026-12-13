//! [INPUT]: 依赖 ws_client 注册表、raw_hook 连接键编解码与 Value 运行时
//! [OUTPUT]: 提供 ClientHandle、Flight 单飞等待以及 Value 桥接函数
//! [POS]: ws_client 的上层句柄与单飞调度子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::Arc;

use super::{
    client_key_of, ensure_slot_for_key, get_client, put_client_url, registry_url,
};
use crate::Value;

/// `client.subscriptions[key] = val` written on a tagged snapshot.
pub fn value_subs_insert(url: &str, key: &str, val: Value) {
    if let Some(c) = get_client(url) {
        c.set_subscription(key, val);
    }
}

/// `delete client.subscriptions[key]` on a tagged snapshot.
pub fn value_subs_remove(url: &str, key: &str) {
    let k = key.to_string();
    if let Some(c) = get_client(url) {
        c.with(move |core| {
            core.subscriptions.remove(&k);
        });
    }
}

/// `client.subscriptions[hash][key] = val` written on a tagged subscription dict.
pub fn value_sub_field_write(subref: &str, key: &str, val: Value) {
    if let Some((url, hash)) = subref.split_once('\u{1}') {
        if let Some(c) = get_client(url) {
            c.set_subscription_field(hash, key, val);
        }
    }
}

/// Typed client handle for the ws drive loop.
#[allow(dead_code)]
#[derive(Clone)]
pub struct ClientHandle {
    pub url: Value,
    pub subscriptions: Value,
    pub futures: Value,
    pub rejections: Value,
    value: Value,
}

#[allow(dead_code)]
impl ClientHandle {
    pub fn from_value(value: Value) -> ClientHandle {
        let read = |k: &str| crate::get_value(&value, &Value::Str(k.to_string().into()));
        ClientHandle {
            url: read("url"),
            subscriptions: read("subscriptions"),
            futures: read("futures"),
            rejections: read("rejections"),
            value,
        }
    }

    pub fn url(&self) -> Option<String> {
        match &self.url {
            Value::Str(s) => Some(s.to_string()),
            _ => None,
        }
    }

    pub fn as_value(&self) -> Value {
        self.value.clone()
    }

    pub fn resolve<'k>(&self, value: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        value_resolve(&self.value, value.into(), hash.into())
    }
    pub fn reject<'k>(&self, err: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        value_reject(&self.value, err.into(), hash.into())
    }
    pub fn send(&self, args: &[Value]) -> Value {
        value_send(&self.value, args)
    }
    pub fn reset(&self, error: Value) -> Value {
        value_reset(&self.value, error)
    }
    pub fn on_pong(&self) -> Value {
        value_on_pong(&self.value)
    }
    pub fn as_map(&self) -> Option<&indexmap::IndexMap<String, Value>> {
        self.value.as_map()
    }

    pub fn remove_subscription<'k>(&mut self, key: impl Into<Option<&'k str>>) {
        if let (Value::Dict(m), Some(k)) = (&mut self.subscriptions, key.into()) {
            crate::value::try_ws_subs_remove(m, k);
            Arc::make_mut(m).shift_remove(k);
        }
    }

    pub fn add_subscription(&mut self, key: impl crate::value::ValueKey, val: Value) {
        key.with_key(|key| match (&mut self.subscriptions, key) {
            (Value::Dict(m), Value::Str(k)) => {
                crate::value::try_ws_subs_write(m, k, &val);
                Arc::make_mut(m).insert(k.to_string(), val);
            }
            (other, _) => crate::runtime::add_element_to_object(other, key, val),
        })
    }
    pub fn has_subscription<'k>(&self, key: impl Into<Option<&'k str>>) -> bool {
        handle_has(&self.subscriptions, key.into())
    }
    pub fn get_subscription<'k>(&self, key: impl Into<Option<&'k str>>) -> Value {
        handle_get(&self.subscriptions, key.into())
    }
    pub fn subscription_keys(&self) -> Vec<Value> {
        crate::runtime::object_keys(&self.subscriptions)
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
    pub fn has_future<'k>(&self, key: impl Into<Option<&'k str>>) -> bool {
        handle_has(&self.futures, key.into())
    }
    pub fn get_future<'k>(&self, key: impl Into<Option<&'k str>>) -> Flight {
        Flight::from(&handle_get(&self.futures, key.into()))
    }
    pub fn future_keys(&self) -> Vec<Value> {
        crate::runtime::object_keys(&self.futures)
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
    pub fn future(&self, hash: impl Into<Value>) -> Flight {
        self.value.future(hash)
    }
    pub fn reusable_future(&self, hash: impl Into<Value>) -> Flight {
        self.value.reusable_future(hash)
    }
}

/// Open-or-join the single-flight for `hash` on `url`.
pub fn begin_flight(url: &str, hash: &str) -> bool {
    ensure_slot_for_key(url.to_owned()).flight_begin(hash)
}

/// The `Value` a `client.future ()` / `client.reusableFuture ()` call hands back.
pub fn flight_handle(url: &str, hash: &str, led: bool) -> Value {
    Value::from(Flight {
        url: Some(url.to_string()),
        hash: Some(hash.to_string()),
        led,
        entry: false,
    })
}

/// A single-flight handle.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flight {
    pub url: Option<String>,
    pub hash: Option<String>,
    pub led: bool,
    pub entry: bool,
}

impl Flight {
    pub fn resolve<'k>(&self, value: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        value_resolve(&Value::from(self), value.into(), hash.into())
    }
    pub fn reject<'k>(&self, err: impl Into<Value>, hash: impl Into<Option<&'k str>>) -> Value {
        value_reject(&Value::from(self), err.into(), hash.into())
    }
}

impl From<&Flight> for Value {
    fn from(f: &Flight) -> Value {
        let (url, hash) = match (f.url.as_deref(), f.hash.as_deref()) {
            (Some(u), Some(h)) => (u, h),
            (_, h) => return Value::from(h),
        };
        let mut m = indexmap::IndexMap::new();
        put_client_url(&mut m, url);
        if f.entry {
            m.insert("__ws_future_hash".to_string(), Value::from(hash));
        } else {
            m.insert("__ws_flight_hash".to_string(), Value::from(hash));
            m.insert("__ws_flight_led".to_string(), Value::Bool(f.led));
        }
        Value::Map(m)
    }
}

impl From<Flight> for Value {
    fn from(f: Flight) -> Value {
        Value::from(&f)
    }
}

impl From<&Value> for Flight {
    fn from(v: &Value) -> Flight {
        let led = matches!(
            crate::get_value(v, &Value::Str("__ws_flight_led".into())),
            Value::Bool(true)
        );
        let entry = crate::get_value(v, &Value::Str("__ws_flight_hash".into())).is_null()
            && future_hash_of(v).is_some();
        Flight {
            url: client_key_of(v),
            hash: flight_hash_of(v),
            led,
            entry,
        }
    }
}

impl From<&Flight> for Flight {
    fn from(f: &Flight) -> Flight {
        Flight {
            url: f.url.as_deref().map(str::to_owned),
            hash: f.hash.as_deref().map(str::to_owned),
            led: f.led,
            entry: f.entry,
        }
    }
}

fn flight_hash_of(handle: &Value) -> Option<String> {
    for key in ["__ws_flight_hash", "__ws_future_hash"] {
        if let Value::Str(h) = crate::get_value(handle, &Value::Str(key.to_string().into())) {
            return Some(h.to_string());
        }
    }
    None
}

fn unwrap_flight_outcome(res: Result<Value, Value>) -> Value {
    match res {
        Ok(v) => v,
        Err(e) => panic!(
            "{}",
            match &e {
                Value::Str(s) => s.clone(),
                v => crate::runtime::stringify_param(v).into(),
            }
        ),
    }
}

/// Await a flight handle. Returns `Value::Null` consistently if the flight or
/// owning client is closed/removed while waiting.
pub async fn ws_await_flight(handle: impl Into<Flight>) -> Value {
    let handle: Flight = handle.into();
    let (url, hash) = match (handle.url, handle.hash) {
        (Some(u), Some(h)) => (u, h),
        _ => return Value::Null,
    };
    let client = match get_client(&url) {
        Some(c) => c,
        None => return Value::Null,
    };
    let Some((open, settled)) = client.flight_state(&hash) else {
        return Value::Null;
    };
    if handle.led || !open {
        return match settled {
            Some(res) => unwrap_flight_outcome(res),
            None => Value::Null,
        };
    }
    let budget = if client.is_mock() {
        std::time::Duration::from_millis(1500)
    } else {
        std::time::Duration::from_secs(60)
    };
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let mut rx = client.waiter();
        match client.flight_state(&hash) {
            None => return Value::Null,
            Some((_, Some(res))) => return unwrap_flight_outcome(res),
            Some((false, None)) => return Value::Null,
            Some((true, None)) => {}
        }
        match tokio::time::timeout_at(deadline, rx.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(_)) => {
                // 通知通道已关闭（连接被移除）：若尚无已结算值则返回一致的关闭结果 Null。
                return match client.flight_state(&hash) {
                    Some((_, Some(res))) => unwrap_flight_outcome(res),
                    _ => Value::Null,
                };
            }
            Err(_) => {
                panic!(
                    "[NetworkError] timed out waiting for the in-flight '{}' on {}",
                    hash,
                    registry_url(&url)
                );
            }
        }
    }
}

/// Extract the `url` from a client-handle `Value` (`Map{"url": ...}`).
pub fn url_of(client: &Value) -> Option<String> {
    match crate::get_value(client, &Value::Str("url".into())) {
        Value::Str(s) => Some(s.to_string()),
        _ => None,
    }
}

fn handle_has(map: &Value, key: Option<&str>) -> bool {
    matches!((map, key), (Value::Dict(m), Some(k)) if m.contains_key(k))
}

fn handle_get(map: &Value, key: Option<&str>) -> Value {
    match key {
        Some(k) => crate::get_value(map, &Value::from(k)),
        None => Value::Null,
    }
}

/// `client.resolve(value, messageHash)` routed by connection key.
pub fn value_resolve(client: &Value, value: Value, hash: Option<&str>) -> Value {
    if let Some(hash) = future_hash_of(client) {
        if let Some(url) = client_key_of(client) {
            if let Some(c) = get_client(&url) {
                c.resolve(&hash, value.clone());
            }
        }
        return value;
    }
    if let (Some(url), Some(hash)) = (client_key_of(client), hash) {
        if let Some(c) = get_client(&url) {
            c.resolve(hash, value.clone());
        }
    }
    value
}

fn future_hash_of(client: &Value) -> Option<String> {
    match crate::get_value(client, &Value::Str("__ws_future_hash".into())) {
        Value::Str(s) => Some(s.to_string()),
        _ => None,
    }
}

/// `client.reject(error, messageHash)` routed by connection key.
pub fn value_reject(client: &Value, err: Value, hash: Option<&str>) -> Value {
    if let Some(hash) = future_hash_of(client) {
        if let Some(url) = client_key_of(client) {
            if let Some(c) = get_client(&url) {
                c.reject(&hash, err.clone());
            }
        }
        return err;
    }
    if let Some(url) = client_key_of(client) {
        if let Some(c) = get_client(&url) {
            match hash {
                Some(hash) => c.reject(hash, err.clone()),
                None => c.reject_pending_futures(err.clone()),
            }
        }
    }
    err
}

/// `client.send(message)` routed by connection key.
pub fn value_send(client: &Value, args: &[Value]) -> Value {
    if let Some(url) = client_key_of(client) {
        if let Some(c) = get_client(&url) {
            let payload = match args.first() {
                Some(Value::Str(s)) => s.to_string(),
                Some(v) => v.to_json().to_string(),
                None => String::new(),
            };
            c.send_text(payload);
        }
    }
    Value::Null
}

/// `client.reset(...)` routed by connection key.
pub fn value_reset(client: &Value, error: Value) -> Value {
    if let Some(url) = client_key_of(client) {
        if let Some(c) = get_client(&url) {
            if matches!(error, Value::Null) {
                c.reset();
            } else {
                c.reset_with_error(error);
            }
        }
    }
    Value::Null
}

/// `client.on_pong(...)` routed by connection key.
pub fn value_on_pong(client: &Value) -> Value {
    if let Some(url) = client_key_of(client) {
        if let Some(c) = get_client(&url) {
            c.on_pong();
        }
    }
    Value::Null
}
