//! [INPUT]: 依赖连接注册表、解码前回调分发与 WsSendHook
//! [OUTPUT]: 管理实例级收发 Hook、私有连接清理与连接键编解码
//! [POS]: ws_client 的 Hook 与私有连接作用域子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio_tungstenite::tungstenite::Message;

use super::transport::dispatch_data;
use super::{client_op, ensure_slot_for_exchange, ClientCore, ClientState};
use crate::raw_payload::emit_raw_response;
use crate::{RawResponseHook, RawResponseKind, Value, WsSendHook};

// 私有连接共用一个作用域 ID。watch 通道让已有连接观察到 Hook 的替换或清除。
// 作用域销毁时唤醒接收任务和 Flight 等待者，再移除私有连接。
pub(crate) struct RawWsHook {
    id: u64,
    sender: watch::Sender<Option<RawResponseHook>>,
    send_hook: watch::Sender<Option<WsSendHook>>,
    pub(super) queue_limit: Option<NonZeroUsize>,
}

impl RawWsHook {
    fn new() -> Self {
        static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);
        let (sender, _) = watch::channel(None);
        let (send_hook, _) = watch::channel(None);
        Self {
            id: NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed),
            sender,
            send_hook,
            queue_limit: None,
        }
    }

    pub(crate) fn set(scope: &mut Option<Self>, hook: Option<RawResponseHook>) {
        if hook.is_some() {
            scope.get_or_insert_with(Self::new);
        }
        if let Some(scope) = scope {
            scope.sender.send_replace(hook);
        }
    }

    pub(crate) fn set_send_hook(scope: &mut Option<Self>, hook: Option<WsSendHook>) {
        if hook.is_some() {
            scope.get_or_insert_with(Self::new);
        }
        if let Some(scope) = scope {
            scope.send_hook.send_replace(hook);
        }
    }

    pub(super) fn subscribe_send_hook(&self) -> watch::Receiver<Option<WsSendHook>> {
        self.send_hook.subscribe()
    }

    pub(crate) fn set_queue_limit(scope: &mut Option<Self>, limit: Option<NonZeroUsize>) {
        if limit.is_some() {
            scope.get_or_insert_with(Self::new);
        }
        if let Some(scope) = scope {
            scope.queue_limit = limit;
        }
    }

    pub(super) fn scoped_key(&self, url: &str) -> String {
        format!("{}\0{url}", self.id)
    }

    pub(super) fn frame_queue(
        &self,
        state: Arc<ClientState>,
        capacity: usize,
        decompress_binary: bool,
    ) -> mpsc::Sender<Message> {
        // Allow a burst through the frame that would overflow the decoded queue
        // so the hook can still capture that frame before projection fails.
        let (sender, mut receiver) = mpsc::channel((capacity + 1).min(Semaphore::MAX_PERMITS));
        let hook = self.sender.subscribe();
        let mut shutdown = state.shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|closed| *closed) => {}
                _ = async {
                    while let Some(message) = receiver.recv().await {
                        let Some(message) = observe_raw(&hook, &state.shutdown, message).await else {
                            state.fail("[NetworkError] websocket raw response hook panicked");
                            break;
                        };
                        if !dispatch_data(&state, message, decompress_binary) {
                            break;
                        }
                    }
                } => {}
            }
            state.with_current(ClientCore::close);
        });
        sender
    }
}

impl Drop for RawWsHook {
    fn drop(&mut self) {
        self.sender.send_replace(None);
        let prefix = format!("{}\0", self.id);
        client_op(move |store| {
            for (key, core) in store.clients.iter_mut() {
                if key.starts_with(&prefix) {
                    core.futures.clear();
                    core.close();
                }
            }
            store.clients.retain(|key, _| !key.starts_with(&prefix));
        });
        self.send_hook.send_replace(None);
    }
}

async fn observe_raw(
    hook: &watch::Receiver<Option<RawResponseHook>>,
    shutdown: &watch::Receiver<bool>,
    message: Message,
) -> Option<Message> {
    let callback = hook.borrow().clone();
    let Some(callback) = callback else {
        return Some(message);
    };
    let shutdown = shutdown.clone();
    // A slow synchronous hook must leave the reader free to detect overflow.
    tokio::task::spawn_blocking(move || {
        let closed = *shutdown.borrow();
        if !closed {
            let (kind, bytes) = match &message {
                Message::Text(text) => (RawResponseKind::WebSocketText, text.as_bytes()),
                Message::Binary(bytes) => (RawResponseKind::WebSocketBinary, bytes.as_slice()),
                _ => return message,
            };
            emit_raw_response(&callback, kind, bytes);
        }
        message
    })
    .await
    .ok()
}

// handle 的 `url` 保留交易所 URL，`__ws_client_key` 只用于路由私有连接。
pub(crate) fn registry_url(key: &str) -> &str {
    key.split_once('\0').map_or(key, |(_, url)| url)
}

pub(crate) fn put_client_url(fields: &mut indexmap::IndexMap<String, Value>, key: &str) {
    let url = registry_url(key);
    fields.insert("url".to_string(), Value::from(url));
    if key != url {
        fields.insert("__ws_client_key".to_string(), Value::from(key));
    }
}

pub(crate) fn client_key_of(client: &Value) -> Option<String> {
    client
        .as_map()
        .and_then(client_key_from_fields)
        .map(str::to_owned)
}

pub(crate) fn client_key_from_fields(fields: &indexmap::IndexMap<String, Value>) -> Option<&str> {
    fields
        .get("__ws_client_key")
        .and_then(Value::as_str)
        .or_else(|| fields.get("url").and_then(Value::as_str))
}

/// Build the client-handle `Value` passed to `handle_message`.
pub fn client_value(url: &str) -> Value {
    client_value_for_exchange(url, None)
}

pub(crate) fn client_value_for_exchange(url: &str, raw_scope: Option<&RawWsHook>) -> Value {
    ensure_slot_for_exchange(url, raw_scope).to_client_value()
}
