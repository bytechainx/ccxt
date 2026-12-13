//! [INPUT]: 依赖 ws_client 的连接注册表与 raw_payload 的解码前回调分发
//! [OUTPUT]: 提供按实例隔离的 RawWsHook 生命周期、连接键编解码与回调触发
//! [POS]: ws_client 的 raw hook 与私有连接隔离管理子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::watch;

use super::{bump, client_op, ensure_slot_for_exchange};
use crate::raw_payload::emit_raw_response;
use crate::{RawResponseHook, RawResponseKind, Value};

// 启用采集的实例拥有私有连接。watch 通道允许在连接上替换或清除回调，
// sender 释放时先结算等待中的 Flight，再唤醒接收任务并移除私有连接。
pub(crate) struct RawWsHook {
    id: u64,
    sender: watch::Sender<Option<RawResponseHook>>,
    pub(super) queue_limit: Option<NonZeroUsize>,
}

impl RawWsHook {
    fn new() -> Self {
        static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);
        let (sender, _) = watch::channel(None);
        Self {
            id: NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed),
            sender,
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

    pub(super) fn subscribe(&self) -> watch::Receiver<Option<RawResponseHook>> {
        self.sender.subscribe()
    }
}

impl Drop for RawWsHook {
    fn drop(&mut self) {
        self.sender.send_replace(None);
        let prefix = format!("{}\0", self.id);
        client_op(move |store| {
            for (key, core) in store.clients.iter_mut() {
                if key.starts_with(&prefix) {
                    core.closed = true;
                    core.connected = false;
                    for slot in core.flights.values_mut() {
                        slot.open = false;
                    }
                    core.futures.clear();
                    bump(core);
                }
            }
            store.clients.retain(|key, _| !key.starts_with(&prefix));
        });
    }
}

pub(crate) fn observe_raw(
    hook: Option<&watch::Receiver<Option<RawResponseHook>>>,
    kind: RawResponseKind,
    bytes: &[u8],
) {
    let current = hook.and_then(|receiver| receiver.borrow().clone());
    if let Some(callback) = current {
        emit_raw_response(&callback, kind, bytes);
    }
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
