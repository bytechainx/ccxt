//! [INPUT]: 依赖 ccxt-common 的手写与生成运行时模块
//! [OUTPUT]: 导出 Exchange、发送准入 Hook、原始 HTTP/WS 传输与响应回调及公用类型
//! [POS]: ccxt-common crate 入口
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

// CCXT Core – engine runtime library root
//
// Encapsulates the hand-written engine (runtime, Value, HTTP, crypto, Precise,
// OrderRouter, and WS primitives).

#![allow(non_snake_case, dead_code, unused_variables, unused_imports)]
#![allow(clippy::style, clippy::complexity, clippy::perf)]
#![allow(async_fn_in_trait)]

// Keep the crypto API adapters scoped to the two modules that use them.
extern crate self as k256;
extern crate self as rsa;
mod crypto_compat;
pub(crate) mod datetime_compat;
pub(crate) use crypto_compat::{ecdsa, pkcs1v15};
pub(crate) use rand_core;
pub(crate) use rsa_backend::{
    pkcs1, pkcs8, signature, Pkcs1v15Encrypt, PrivateKey as RsaPrivateKey,
};

pub mod error;
pub mod exchange;
pub mod params;
pub mod precise;
pub mod raw_payload;
pub mod runtime;
pub mod types;
pub mod value;

pub mod exchange_errors;
pub mod exchange_stubs;
pub mod order_router;
pub mod order_router_selftest;

pub mod exchange_generated;
pub mod prediction_exchange;
pub mod prediction_exchange_generated;

pub mod pro;

// ── top-level re-exports ──────────────────────────────────────────────────────

pub use error::{CaughtError, ExchangeError};
pub use exchange::{
    Exchange, ExchangeRuntime, ExchangeVisitor, RawHttpClient, RawHttpClientConfig, RawHttpRequest,
    RawHttpResponse, RestSendHook, TypedExchange, WsSendHook,
};
pub use order_router::{OrderRouter, RouterResult, RouterVenue};
pub use params::{Config, Params};
pub use pro::ws_client::{RawWsFrame, RawWsStream};
pub use raw_payload::{LosslessJson, RawJsonError, RawPayload, RawResponseHook, RawResponseKind};
pub use value::{get_value, safe_bool, safe_integer, safe_number, safe_string, set_value, Value};

/// Convenience Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, ExchangeError>;
