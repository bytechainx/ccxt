//! [INPUT]: 依赖 ccxt-common 引擎运行时与 rust/ccxt-base/src/exchanges/coinbase*.rs 生成源码
//! [OUTPUT]: 提供 Coinbase 家族（coinbase/coinbaseexchange/coinbaseinternational）的独立编译单元
//! [POS]: rust/venues/coinbase 独立场所 crate 根，供 ccxt-base 可选重导出并隔离编译与缓存
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![allow(non_snake_case, dead_code, unused_variables, unused_imports)]
#![allow(clippy::style, clippy::complexity, clippy::perf)]
#![allow(async_fn_in_trait)]

pub use ccxt_common::*;
pub use ccxt_common::{
    error,
    exchange,
    exchange_errors,
    exchange_generated,
    exchange_stubs,
    order_router,
    order_router_selftest,
    params,
    precise,
    prediction_exchange,
    prediction_exchange_generated,
    pro,
    runtime,
    types,
    value,
};

pub mod exchanges;
