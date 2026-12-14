//! [INPUT]: 依赖 ws_client 注册表、发送准入入口、连接键编解码与 Value 运行时
//! [OUTPUT]: 提供 ClientHandle、Flight 单飞等待、订阅发送回滚与匹配的传输故障确认
//! [POS]: ws_client 的上层句柄与单飞调度子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::Arc;

use super::raw_hook::{client_key_from_fields, client_key_of};
use super::{
    core_flight_settle, ensure_slot, get_client, get_client_for_epoch, put_client_url,
    registry_url, ClientState,
};
use crate::Value;

/// Roll back pending state if a watch exits before its subscription is sent.
pub(crate) struct SubscriptionSendGuard<'a> {
    client: &'a ClientState,
    hashes: &'a [String],
    added: Vec<String>,
    error: Option<String>,
    consume_failure: bool,
    armed: bool,
}

impl<'a> SubscriptionSendGuard<'a> {
    pub(crate) fn new(client: &'a ClientState, hashes: &'a [String]) -> Self {
        Self {
            client,
            hashes,
            added: Vec::new(),
            error: None,
            consume_failure: false,
            armed: true,
        }
    }

    pub(crate) fn subscribe(&mut self, hashes: Vec<String>, subscription: Value) -> bool {
        for hash in hashes {
            if self.client.subscribe_once(&hash, subscription.clone()) {
                self.added.push(hash);
            }
        }
        !self.added.is_empty()
    }

    pub(crate) fn record_error(&mut self, error: &str, consume_failure: bool) {
        self.error = Some(error.to_owned());
        self.consume_failure = consume_failure;
    }

    pub(crate) fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for SubscriptionSendGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.client.reject_subscription_send(
                self.hashes,
                std::mem::take(&mut self.added),
                self.error
                    .as_deref()
                    .unwrap_or("[ExchangeError] websocket subscription send interrupted"),
                self.consume_failure,
            );
        }
    }
}

impl ClientState {
    fn reject_subscription_send(
        &self,
        hashes: &[String],
        added: Vec<String>,
        error: &str,
        consume_failure: bool,
    ) {
        let hashes = hashes.to_vec();
        let error_str = error.to_owned();
        self.with_current_mut(move |core| {
            // Acknowledge only the transport failure reported by the sending watch.
            if consume_failure
                && core.failure_pending
                && core.handle.connection_failure() == Some(error_str.as_str())
            {
                let _ = core.take_failure();
            }
            let error = Value::from(error_str);
            for hash in added {
                core.subscriptions.remove(&hash);
            }
            for hash in hashes {
                core_flight_settle(core, &hash, Err(error.clone()));
                core.futures.remove(&hash);
            }
        });
    }
}

/// `client.subscriptions[key] = val` written on a tagged snapshot.
pub fn value_subs_insert(url: &str, epoch: i64, key: &str, val: Value) {
    if let Some(c) = get_client_for_epoch(url, epoch) {
        c.set_subscription(key, val);
    }
}

/// `delete client.subscriptions[key]` on a tagged snapshot.
pub fn value_subs_remove(url: &str, epoch: i64, key: &str) {
    if let Some(c) = get_client_for_epoch(url, epoch) {
        let key = key.to_owned();
        c.with_current(move |core| core.subscriptions.remove(&key));
    }
}

/// `client.subscriptions[hash][key] = val` written on a tagged subscription dict.
pub fn value_sub_field_write(subref: &str, epoch: i64, key: &str, val: Value) {
    if let Some((url, hash)) = subref.split_once('\u{1}') {
        if let Some(c) = get_client_for_epoch(url, epoch) {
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
    /// Update a live subscription only if it still belongs to this request.
    pub fn update_subscription_for_request<R, F>(
        &self,
        hash: &str,
        request_id: Value,
        update: F,
    ) -> Option<R>
    where
        R: Send + 'static,
        F: FnOnce(&mut indexmap::IndexMap<String, Value>) -> R + Send + 'static,
    {
        let hash = hash.to_owned();
        current_handle(&self.value)?
            .with_current(move |core| {
                let Value::Dict(fields) = core.subscriptions.get_mut(&hash)? else {
                    return None;
                };
                if fields.get("id") != Some(&request_id) {
                    return None;
                }
                Some(update(Arc::make_mut(fields)))
            })
            .flatten()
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
    ensure_slot(url).flight_begin(hash)
}

/// Build a flight handle for a caller that intentionally addresses the current URL.
pub fn flight_handle(url: &str, hash: &str, led: bool) -> Value {
    Value::from(Flight {
        url: Some(url.to_string()),
        epoch: get_client(url).map(|client| client.epoch),
        hash: Some(hash.to_string()),
        led,
        entry: false,
    })
}

pub(crate) fn open_flight(value: &Value, hash: String) -> Flight {
    let client = current_handle(value);
    let led = client
        .as_ref()
        .is_some_and(|client| client.flight_begin(&hash));
    Flight {
        url: client_key_of(value),
        epoch: handle_epoch(value),
        hash: Some(hash),
        led,
        entry: false,
    }
}

/// A single-flight handle.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flight {
    pub url: Option<String>,
    pub epoch: Option<i64>,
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
        if let Some(epoch) = f.epoch {
            m.insert("__ws_client_epoch".to_string(), Value::Int(epoch));
        }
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
            epoch: handle_epoch(v),
            hash: flight_hash_of(v),
            led,
            entry,
        }
    }
}

impl From<&Flight> for Flight {
    fn from(f: &Flight) -> Flight {
        f.clone()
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

pub(crate) fn unwrap_ws_outcome(res: Result<Value, Value>) -> Value {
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

/// Await a flight handle. A terminal transport failure in the owning epoch
/// propagates as a network error. An ordinary close settles an open flight to `Value::Null`.
pub async fn ws_await_flight(handle: impl Into<Flight>) -> Value {
    let handle: Flight = handle.into();
    let (Some(url), Some(hash), Some(epoch)) = (handle.url, handle.hash, handle.epoch) else {
        return Value::Null;
    };
    let Some(client) = get_client_for_epoch(&url, epoch) else {
        return Value::Null;
    };
    let state = client.flight_state(&hash);
    if let Some(error) = client.take_failure() {
        panic!("{error}");
    }
    let Some((open, settled)) = state else {
        return Value::Null;
    };
    if handle.led || !open {
        return match settled {
            Some(res) => unwrap_ws_outcome(res),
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
        let state = client.flight_state(&hash);
        if let Some(error) = client.take_failure() {
            panic!("{error}");
        }
        match state {
            None => return Value::Null,
            Some((_, Some(res))) => return unwrap_ws_outcome(res),
            Some((false, None)) => return Value::Null,
            Some((true, None)) => {}
        }
        if tokio::time::timeout_at(deadline, rx.changed())
            .await
            .is_err()
        {
            panic!(
                "[NetworkError] timed out waiting for the in-flight '{}' on {}",
                hash,
                registry_url(&url)
            );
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

fn epoch_from_fields(fields: &indexmap::IndexMap<String, Value>) -> Option<i64> {
    match fields.get("__ws_client_epoch")? {
        Value::Int(epoch) => Some(*epoch),
        _ => None,
    }
}

fn handle_epoch(value: &Value) -> Option<i64> {
    epoch_from_fields(value.as_map()?)
}

fn current_handle(value: &Value) -> Option<Arc<super::ClientState>> {
    let fields = value.as_map()?;
    get_client_for_epoch(client_key_from_fields(fields)?, epoch_from_fields(fields)?)
}

pub(crate) fn client_field_live(
    fields: &indexmap::IndexMap<String, Value>,
    field: &str,
) -> Option<Value> {
    let key = client_key_from_fields(fields)?;
    let client = epoch_from_fields(fields).and_then(|epoch| get_client_for_epoch(key, epoch));
    Some(match client {
        Some(c) if field == "futures" => c.futures_value(),
        Some(c) => c.subscriptions_value(),
        None => Value::Map(indexmap::IndexMap::new()),
    })
}

/// `client.resolve(value, messageHash)` routed by connection key and epoch.
pub fn value_resolve(client: &Value, value: Value, hash: Option<&str>) -> Value {
    let handle_hash = flight_hash_of(client);
    if let (Some(current), Some(hash)) = (current_handle(client), handle_hash.as_deref().or(hash)) {
        current.resolve(hash, value.clone());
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
    if let Some(current) = current_handle(client) {
        match flight_hash_of(client).as_deref().or(hash) {
            Some(hash) => current.reject(hash, err.clone()),
            None => current.reject_pending_futures(err.clone()),
        }
    }
    err
}

/// `client.send(message)` routed by connection key through text send admission.
pub fn value_send(client: &Value, args: &[Value]) -> Value {
    if let Some(current) = current_handle(client) {
        let payload = match args.first() {
            Some(Value::Str(s)) => s.to_string(),
            Some(v) => v.to_json().to_string(),
            None => String::new(),
        };
        let _ = current.try_send_text(payload);
    }
    Value::Null
}

/// `client.reset(...)` routed by connection key.
pub fn value_reset(client: &Value, error: Value) -> Value {
    if let Some(current) = current_handle(client) {
        if matches!(error, Value::Null) {
            current.reset();
        } else {
            current.reset_with_error(error);
        }
    }
    Value::Null
}

/// `client.on_pong(...)` routed by connection key.
pub fn value_on_pong(client: &Value) -> Value {
    if let Some(current) = current_handle(client) {
        current.on_pong();
    }
    Value::Null
}
