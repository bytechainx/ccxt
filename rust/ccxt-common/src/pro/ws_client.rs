//! [INPUT]: 依赖 tokio-tungstenite 消息类型、flate2 解压器与 ExchangeRuntime 的连接配置
//! [OUTPUT]: 提供 WebSocket 连接注册表、代次级失败状态与有界发送槽位
//! [POS]: Pro Exchange 共用接收层入口，按连接键路由，传输/句柄/raw hook/测试拆入同名子目录
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![allow(dead_code)]

mod handle;
mod raw_hook;
pub mod raw_stream;
#[cfg(test)]
mod tests;
mod transport;

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, OnceLock};

use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::Value;

pub use handle::{
    begin_flight, flight_handle, url_of, value_on_pong, value_reject, value_reset, value_resolve,
    value_send, value_sub_field_write, value_subs_insert, value_subs_remove, ws_await_flight,
    ClientHandle, Flight,
};
pub(crate) use handle::{client_field_live, open_flight, unwrap_ws_outcome};
pub use raw_hook::client_value;
pub(crate) use raw_hook::{client_value_for_exchange, put_client_url, registry_url, RawWsHook};
pub use raw_stream::{RawWsFrame, RawWsStream};
pub(crate) use transport::ensure_client_for_exchange;
pub use transport::{ensure_client, ensure_client_with_headers, ensure_client_with_options};

const DEFAULT_QUEUE_CAPACITY: usize = 1024;

/// Handle to one per-connection state. The state itself lives on the client
/// store's owner thread; a handle carries only the key (`url` / `registry_key`)
/// and the wakeup channel its waiters await.
pub struct ClientState {
    pub url: String,
    registry_key: String,
    epoch: i64,
    // Waiters on this generation still need the cause after another caller
    // has acknowledged it and installed the next generation.
    failure: OnceLock<&'static str>,
    /// Bumped by the owner on every observable state change.
    gen_rx: watch::Receiver<u64>,
    shutdown: watch::Receiver<bool>,
}

/// Per-connection state. Created, mutated and dropped only on the client
/// store's owner thread, so nothing here is behind a lock.
struct ClientCore {
    handle: Arc<ClientState>,
    outgoing: mpsc::Sender<Message>,
    pending_rx: Option<mpsc::Receiver<Message>>,
    connecting: bool,
    incoming: VecDeque<Value>,
    resolved: HashMap<String, Value>,
    rejections: HashMap<String, Value>,
    subscriptions: HashMap<String, Value>,
    futures: HashSet<String>,
    flights: HashMap<String, FlightSlot>,
    connected: bool,
    closed: bool,
    failure_pending: bool,
    last_pong_ms: i64,
    mock: bool,
    mock_sent: Vec<Value>,
    ws_test_completed: bool,
    gen_tx: watch::Sender<u64>,
    shutdown: watch::Sender<bool>,
}

/// One single-flight slot. `settled` stays populated after the flight closes so
/// waiters that poll late still observe the result.
#[derive(Clone)]
struct FlightSlot {
    open: bool,
    settled: Option<Result<Value, Value>>,
}

/// All live clients, owned by one thread.
#[derive(Default)]
struct WsClientStore {
    clients: HashMap<String, ClientCore>,
}

type ClientJob = Box<dyn FnOnce(&mut WsClientStore) + Send + 'static>;

thread_local! {
    static IN_CLIENT_JOB: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct InClientJob;

impl InClientJob {
    fn enter() -> Self {
        IN_CLIENT_JOB.with(|f| f.set(true));
        InClientJob
    }
}

impl Drop for InClientJob {
    fn drop(&mut self) {
        IN_CLIENT_JOB.with(|f| f.set(false));
    }
}

/// Wake this client's waiters.
fn bump(c: &mut ClientCore) {
    let next = *c.gen_tx.borrow() + 1;
    let _ = c.gen_tx.send(next);
}

impl ClientCore {
    fn close(&mut self) {
        if self.closed {
            return;
        }
        self.connected = false;
        self.closed = true;
        self.pending_rx.take();
        for slot in self.flights.values_mut() {
            slot.open = false;
        }
        self.shutdown.send_replace(true);
        bump(self);
    }

    fn fail(&mut self, error: &'static str) {
        let _ = self.handle.failure.set(error);
        self.failure_pending = true;
        self.incoming.clear();
        self.resolved.clear();
        self.rejections.clear();
        self.subscriptions.clear();
        self.futures.clear();
        self.flights.clear();
        self.close();
    }

    fn take_failure(&mut self) -> Option<&'static str> {
        let error = *self.handle.failure.get()?;
        self.failure_pending = false;
        Some(error)
    }
}

/// Settle an open single-flight and clear its `futures` entry.
fn core_flight_settle(c: &mut ClientCore, hash: &str, res: Result<Value, Value>) -> bool {
    match c.flights.get_mut(hash) {
        Some(slot) if slot.open => {
            slot.open = false;
            slot.settled = Some(res);
        }
        _ => return false,
    }
    c.futures.remove(hash);
    true
}

/// Hand `f` to the store's owner thread and return its result.
fn client_op<R, F>(f: F) -> R
where
    R: Send + 'static,
    F: FnOnce(&mut WsClientStore) -> R + Send + 'static,
{
    if IN_CLIENT_JOB.with(|flag| flag.get()) {
        panic!("ccxt: ws client job called back into the client store (would deadlock)");
    }
    let (tx, rx) = std::sync::mpsc::sync_channel::<Result<R, Box<dyn std::any::Any + Send>>>(1);
    let job: ClientJob = Box::new(move |store: &mut WsClientStore| {
        let _ = tx.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || f(store),
        )));
    });
    if WS_CLIENTS_TX.send(job).is_err() {
        panic!("ccxt: ws client owner is gone");
    }
    match rx.recv() {
        Ok(Ok(v)) => v,
        Ok(Err(payload)) => std::panic::resume_unwind(payload),
        Err(_) => panic!("ccxt: ws client owner dropped the reply"),
    }
}

static WS_CLIENTS_TX: LazyLock<mpsc::UnboundedSender<ClientJob>> = LazyLock::new(|| {
    let (tx, mut rx) = mpsc::unbounded_channel::<ClientJob>();
    std::thread::Builder::new()
        .name("ccxt-ws-clients".to_string())
        .spawn(move || {
            let mut store = WsClientStore::default();
            while let Some(job) = rx.blocking_recv() {
                let _in_job = InClientJob::enter();
                job(&mut store);
            }
        })
        .expect("ccxt: cannot start the ws client owner");
    tx
});

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Decode a text frame into a `Value` — JSON when it parses, else a raw string.
fn parse_text(t: &str) -> Value {
    match serde_json::from_str::<serde_json::Value>(t) {
        Ok(j) => Value::from_json(&j),
        Err(_) => Value::Str(t.to_string().into()),
    }
}

/// Decode a binary frame: try gzip then raw-inflate, fall back to UTF-8 or raw bytes.
fn parse_binary(b: &[u8]) -> Value {
    use std::io::Read;
    {
        let mut d = flate2::read::GzDecoder::new(b);
        let mut s = String::new();
        if d.read_to_string(&mut s).is_ok() && !s.is_empty() {
            return parse_text(&s);
        }
    }
    {
        let mut d = flate2::read::DeflateDecoder::new(b);
        let mut s = String::new();
        if d.read_to_string(&mut s).is_ok() && !s.is_empty() {
            return parse_text(&s);
        }
    }
    if let Ok(s) = std::str::from_utf8(b) {
        return parse_text(s);
    }
    crate::exchange_stubs::bytes_to_value(b)
}

/// Decode a binary frame for a client with `decompressBinary` off.
fn parse_raw_binary(b: &[u8]) -> Value {
    match serde_json::from_slice::<serde_json::Value>(b) {
        Ok(j) => Value::from_json(&j),
        Err(_) => crate::exchange_stubs::bytes_to_value(b),
    }
}

impl ClientState {
    pub(crate) fn registry_key(&self) -> &str {
        &self.registry_key
    }

    // 后台任务和等待者可能持有已释放连接的 handle。返回 None 以免触发内部 panic。
    fn with_current<R, F>(&self, f: F) -> Option<R>
    where
        R: Send + 'static,
        F: FnOnce(&mut ClientCore) -> R + Send + 'static,
    {
        let key = self.registry_key.clone();
        let receiver = self.gen_rx.clone();
        client_op(move |store| {
            let core = store.clients.get_mut(&key)?;
            receiver.same_channel(&core.handle.gen_rx).then(|| f(core))
        })
    }

    fn with_current_mut<R, F>(&self, f: F) -> Option<R>
    where
        R: Send + 'static,
        F: FnOnce(&mut ClientCore) -> R + Send + 'static,
    {
        self.with_current(move |c| {
            let result = f(c);
            bump(c);
            result
        })
    }

    fn fail(&self, error: &'static str) {
        self.with_current(move |c| {
            if !c.closed {
                c.fail(error);
            }
        });
    }

    /// Identifier of this connection generation, including after it has failed.
    pub fn connection_epoch(&self) -> i64 {
        self.epoch
    }

    /// Terminal transport error for this epoch, including queue overflow.
    /// Reading it leaves the error pending for the next watch.
    pub fn connection_failure(&self) -> Option<&'static str> {
        self.failure.get().copied()
    }

    fn take_failure(&self) -> Option<&'static str> {
        let error = self.connection_failure()?;
        self.with_current(ClientCore::take_failure);
        Some(error)
    }

    fn waiter(&self) -> watch::Receiver<u64> {
        let mut rx = self.gen_rx.clone();
        rx.borrow_and_update();
        rx
    }

    /// Await the next inbound message. `None` once the socket is closed/removed
    /// and the backlog is drained.
    pub async fn next_message(&self) -> Option<Value> {
        let mock = self.with_current(|c| c.mock)?;
        let mut rx = self.waiter();
        loop {
            let (next, closed) = self.with_current(|c| (c.incoming.pop_front(), c.closed))?;
            if next.is_some() {
                return next;
            }
            if closed {
                return None;
            }
            if mock {
                if tokio::time::timeout(std::time::Duration::from_millis(1500), rx.changed())
                    .await
                    .is_err()
                {
                    return None;
                }
            } else if rx.changed().await.is_err() {
                return None;
            }
        }
    }

    pub fn resolve(&self, hash: &str, value: Value) {
        let h = hash.to_string();
        self.with_current(move |c| {
            if c.handle.connection_failure().is_some() {
                return;
            }
            core_flight_settle(c, &h, Ok(value.clone()));
            c.resolved.insert(h, value);
            bump(c);
        });
    }

    pub fn reject(&self, hash: &str, err: Value) {
        let h = hash.to_string();
        self.with_current(move |c| {
            if c.handle.connection_failure().is_some() {
                return;
            }
            core_flight_settle(c, &h, Err(err.clone()));
            c.rejections.insert(h, err);
            bump(c);
        });
    }

    pub fn take_settled(&self, hashes: &[String]) -> Option<Result<Value, Value>> {
        let hs = hashes.to_vec();
        self.with_current(move |c| {
            if let Some(error) = c.take_failure() {
                return Some(Err(Value::from(error)));
            }
            for h in &hs {
                if let Some(e) = c.rejections.remove(h) {
                    return Some(Err(e));
                }
            }
            for h in &hs {
                if let Some(v) = c.resolved.remove(h) {
                    return Some(Ok(v));
                }
            }
            None
        })
        .unwrap_or_else(|| self.failure.get().map(|error| Err(Value::from(*error))))
    }

    pub fn note_futures(&self, hashes: &[String]) {
        let hs = hashes.to_vec();
        self.with_current(move |c| {
            if !c.closed {
                c.futures.extend(hs);
            }
        });
    }

    pub fn flight_begin(&self, hash: &str) -> bool {
        let h = hash.to_string();
        self.with_current(move |c| match c.flights.get_mut(&h) {
            _ if c.closed => false,
            Some(slot) if slot.open => false,
            Some(slot) => {
                slot.open = true;
                c.futures.insert(h.clone());
                true
            }
            None => {
                c.flights.insert(
                    h.clone(),
                    FlightSlot {
                        open: true,
                        settled: None,
                    },
                );
                c.futures.insert(h);
                true
            }
        })
        .unwrap_or(false)
    }

    /// 原子读取 flight 的开关状态、结算结果及 mock 标志；连接已移除时返回 `None`。
    pub(crate) fn flight_state(&self, hash: &str) -> Option<(bool, Option<Result<Value, Value>>)> {
        let h = hash.to_string();
        self.with_current(move |c| match c.flights.get(&h) {
            Some(slot) => (slot.open, slot.settled.clone()),
            None => (false, None),
        })
    }

    pub fn flight_peek(&self, hash: &str) -> Option<Result<Value, Value>> {
        self.flight_state(hash).and_then(|(_, settled)| settled)
    }

    pub fn flight_is_open(&self, hash: &str) -> bool {
        self.flight_state(hash).is_some_and(|(open, _)| open)
    }

    pub fn flight_settle(&self, hash: &str, res: Result<Value, Value>) -> bool {
        let h = hash.to_string();
        self.with_current_mut(move |c| core_flight_settle(c, &h, res))
            .unwrap_or(false)
    }

    pub fn subscribe_once(&self, subscribe_hash: &str, subscription: Value) -> bool {
        let sh = subscribe_hash.to_string();
        self.with_current(move |c| {
            if c.closed || c.subscriptions.contains_key(&sh) {
                return false;
            }
            let stored = if matches!(subscription, Value::Null) {
                Value::Bool(true)
            } else {
                subscription
            };
            c.subscriptions.insert(sh, stored);
            true
        })
        .unwrap_or(false)
    }

    pub fn set_subscription(&self, subscribe_hash: &str, subscription: Value) {
        let sh = subscribe_hash.to_string();
        self.with_current(move |c| {
            if c.handle.connection_failure().is_none() {
                c.subscriptions.insert(sh, subscription);
            }
        });
    }

    pub fn is_subscribed(&self, subscribe_hash: &str) -> bool {
        let sh = subscribe_hash.to_string();
        self.with_current(move |c| c.subscriptions.contains_key(&sh))
            .unwrap_or(false)
    }

    pub fn mock_enable(&self) {
        self.with_current_mut(|c| {
            c.mock = true;
            c.connected = true;
        });
    }
    pub fn mock_inject(&self, msg: Value) {
        self.with_current_mut(move |c| c.incoming.push_back(msg));
    }
    pub fn is_mock(&self) -> bool {
        self.with_current(|c| c.mock).unwrap_or(false)
    }
    pub fn mock_sent_value(&self) -> Value {
        self.with_current(|c| Value::Array(c.mock_sent.clone()))
            .unwrap_or_else(|| Value::Array(vec![]))
    }
    pub fn has_pending_futures(&self) -> bool {
        self.with_current(|c| !c.futures.is_empty())
            .unwrap_or(false)
    }
    pub fn has_queued_messages(&self) -> bool {
        self.with_current(|c| !c.incoming.is_empty())
            .unwrap_or(false)
    }
    pub fn pop_queued_message(&self) -> Option<Value> {
        self.with_current(|c| c.incoming.pop_front()).flatten()
    }
    pub fn mark_ws_test_completed(&self) {
        self.with_current(|c| c.ws_test_completed = true);
    }
    pub fn is_ws_test_completed(&self) -> bool {
        self.with_current(|c| c.ws_test_completed).unwrap_or(true)
    }
    pub fn reject_pending_futures(&self, err: Value) {
        self.with_current(move |c| {
            let hashes: Vec<String> = c.futures.iter().cloned().collect();
            for h in hashes {
                core_flight_settle(c, &h, Err(err.clone()));
                c.rejections.insert(h, err.clone());
            }
            bump(c);
        });
    }

    pub fn is_closed(&self) -> bool {
        self.with_current(|c| c.closed).unwrap_or(true)
    }

    pub fn is_connected(&self) -> bool {
        self.with_current(|c| c.connected).unwrap_or(false)
    }

    pub fn on_pong(&self) {
        self.with_current(|c| c.last_pong_ms = now_ms());
    }

    pub fn reset(&self) {
        self.with_current_mut(|c| {
            c.resolved.clear();
            c.rejections.clear();
            c.subscriptions.clear();
            c.futures.clear();
            c.flights.clear();
        });
    }

    pub fn reset_with_error(&self, error: Value) {
        self.with_current_mut(move |c| {
            let hashes: Vec<String> = c.futures.iter().cloned().collect();
            for h in &hashes {
                if c.resolved.contains_key(h) {
                    continue;
                }
                core_flight_settle(c, h, Err(error.clone()));
                c.rejections.insert(h.clone(), error.clone());
            }
            c.futures.clear();
        });
    }

    pub fn subscriptions_value(&self) -> Value {
        self.with_current(|c| {
            let registry_key = c.handle.registry_key();
            let epoch = Value::Int(c.handle.epoch);
            let mut m = indexmap::IndexMap::new();
            m.insert("__ws_subs_url".to_string(), Value::from(registry_key));
            m.insert("__ws_client_epoch".to_string(), epoch.clone());
            for (h, sub) in c.subscriptions.iter() {
                let tagged = match sub {
                    Value::Dict(d) => {
                        let mut inner = (**d).clone();
                        inner.insert(
                            "__ws_sub_ref".to_string(),
                            Value::Str(format!("{}\u{1}{}", registry_key, h).into()),
                        );
                        inner.insert("__ws_client_epoch".to_string(), epoch.clone());
                        Value::Dict(std::sync::Arc::new(inner))
                    }
                    other => other.clone(),
                };
                m.insert(h.clone(), tagged);
            }
            Value::Map(m)
        })
        .unwrap_or_else(|| Value::Map(indexmap::IndexMap::new()))
    }

    pub fn set_subscription_field(&self, hash: &str, key: &str, val: Value) {
        let h = hash.to_string();
        let k = key.to_string();
        self.with_current(move |c| {
            if c.handle.connection_failure().is_some() {
                return;
            }
            if matches!(c.subscriptions.get(&h), Some(Value::Dict(_))) {
                if let Some(Value::Dict(d)) = c.subscriptions.get_mut(&h) {
                    std::sync::Arc::make_mut(d).insert(k, val);
                }
            } else {
                let mut inner = indexmap::IndexMap::new();
                inner.insert(k, val);
                c.subscriptions
                    .insert(h, Value::Dict(std::sync::Arc::new(inner)));
            }
        });
    }

    pub fn futures_value(&self) -> Value {
        self.with_current(|c| {
            let mut m = indexmap::IndexMap::new();
            for h in c.futures.iter() {
                let mut fh = indexmap::IndexMap::new();
                put_client_url(&mut fh, c.handle.registry_key());
                fh.insert("__ws_client_epoch".to_string(), Value::Int(c.handle.epoch));
                fh.insert("__ws_future_hash".to_string(), Value::Str(h.clone().into()));
                m.insert(h.clone(), Value::Map(fh));
            }
            Value::Map(m)
        })
        .unwrap_or_else(|| Value::Map(indexmap::IndexMap::new()))
    }

    pub(crate) fn to_client_value(&self) -> Value {
        let mut fields = indexmap::IndexMap::new();
        put_client_url(&mut fields, &self.registry_key);
        fields.insert("__ws_client_epoch".to_string(), Value::Int(self.epoch));
        fields.insert("subscriptions".to_string(), self.subscriptions_value());
        fields.insert("futures".to_string(), self.futures_value());
        Value::Map(fields)
    }
}

/// Get the existing client for `url`, or `None` if not yet connected.
pub fn get_client(url: &str) -> Option<Arc<ClientState>> {
    let u = url.to_string();
    client_op(move |s| {
        s.clients
            .get(&u)
            .filter(|c| !c.closed)
            .map(|c| c.handle.clone())
    })
}

fn get_client_for_epoch(key: &str, epoch: i64) -> Option<Arc<ClientState>> {
    let key = key.to_owned();
    client_op(move |s| {
        let c = s.clients.get(&key)?;
        (c.handle.epoch == epoch).then(|| c.handle.clone())
    })
}

fn ensure_slot(url: &str) -> Arc<ClientState> {
    ensure_slot_for_exchange(url, None)
}

fn ensure_slot_for_exchange(url: &str, raw_scope: Option<&RawWsHook>) -> Arc<ClientState> {
    let registry_key = match raw_scope {
        Some(scope) => scope.scoped_key(url),
        None => url.to_owned(),
    };
    let queue_capacity = raw_scope.and_then(|scope| scope.queue_limit);
    ensure_slot_for_key(registry_key, queue_capacity)
}

fn ensure_slot_for_key(key: String, queue_capacity: Option<NonZeroUsize>) -> Arc<ClientState> {
    use std::sync::atomic::{AtomicI64, Ordering};
    static NEXT_EPOCH: AtomicI64 = AtomicI64::new(1);
    client_op(move |s| {
        if let Some(c) = s.clients.get(&key) {
            // The next watch must observe a terminal failure before redialing.
            if !c.closed || c.failure_pending {
                return c.handle.clone();
            }
        }
        let capacity = queue_capacity
            .map_or(DEFAULT_QUEUE_CAPACITY, NonZeroUsize::get)
            .min(tokio::sync::Semaphore::MAX_PERMITS);
        let (out_tx, out_rx) = mpsc::channel(capacity);
        let (gen_tx, gen_rx) = watch::channel(0u64);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let handle = Arc::new(ClientState {
            url: registry_url(&key).to_owned(),
            registry_key: key.clone(),
            epoch: NEXT_EPOCH.fetch_add(1, Ordering::Relaxed),
            failure: OnceLock::new(),
            gen_rx,
            shutdown: shutdown_rx,
        });
        s.clients.insert(
            key,
            ClientCore {
                handle: handle.clone(),
                outgoing: out_tx,
                pending_rx: Some(out_rx),
                connecting: false,
                incoming: VecDeque::new(),
                resolved: HashMap::new(),
                rejections: HashMap::new(),
                subscriptions: HashMap::new(),
                futures: HashSet::new(),
                flights: HashMap::new(),
                connected: false,
                closed: false,
                failure_pending: false,
                last_pong_ms: now_ms(),
                mock: false,
                mock_sent: Vec::new(),
                ws_test_completed: false,
                gen_tx,
                shutdown,
            },
        );
        handle
    })
}

/// Remove (and thereby disconnect) the client for `url`.
pub fn drop_client(url: &str) {
    let u = url.to_string();
    client_op(move |s| {
        if let Some(c) = s.clients.get_mut(&u) {
            c.failure_pending = false;
            c.futures.clear();
            c.close();
        }
    });
}

// ── Static-WS-test mock transport (url-keyed façade over ClientState) ────────

pub fn mock_setup(url: &str) {
    let c = ensure_slot(url);
    c.with_current_mut(|core| {
        core.resolved.clear();
        core.rejections.clear();
        core.subscriptions.clear();
        core.futures.clear();
        core.flights.clear();
        core.mock = true;
        core.connected = true;
        core.mock_sent.clear();
        core.incoming.clear();
        core.ws_test_completed = false;
    });
}
pub fn mock_inject(url: &str, msg: Value) {
    if let Some(c) = get_client(url) {
        c.mock_inject(msg);
    }
}
pub fn mock_sent_messages(url: &str) -> Value {
    match get_client(url) {
        Some(c) => c.mock_sent_value(),
        None => Value::Array(vec![]),
    }
}
pub fn mock_has_pending_futures(url: &str) -> bool {
    get_client(url)
        .map(|c| c.has_pending_futures())
        .unwrap_or(false)
}
pub fn mock_has_queued_messages(url: &str) -> bool {
    get_client(url)
        .map(|c| c.has_queued_messages())
        .unwrap_or(false)
}
pub fn mock_pop_message(url: &str) -> Option<Value> {
    get_client(url).and_then(|c| c.pop_queued_message())
}
pub fn mock_mark_completed(url: &str) {
    if let Some(c) = get_client(url) {
        c.mark_ws_test_completed();
    }
}
pub fn mock_is_completed(url: &str) -> bool {
    get_client(url)
        .map(|c| c.is_ws_test_completed())
        .unwrap_or(true)
}
pub fn mock_reject_futures(url: &str) {
    if let Some(c) = get_client(url) {
        c.reject_pending_futures(Value::Str(
            "[ExchangeError] static ws test: the injected messages did not resolve the watch future"
                .to_string()
                .into(),
        ));
    }
}
