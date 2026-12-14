//! [INPUT]: 依赖 ccxt-base 的运行时和原始载荷接口，以及转译生成的 `pro` 交易所模块
//! [OUTPUT]: 导出 Pro 交易所、原始载荷接口与 Binance 无损行情解析接口
//! [POS]: ccxt-pro 的手写 crate 根模块，为转译模块提供 `crate::<module>` 路径
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

pub use ccxt_base::exchange_generated::ExchangeBase;
pub use ccxt_base::{
    error, exchange, exchange_errors, exchange_generated, exchange_stubs, exchanges, params,
    precise, runtime, types, value,
};
pub use ccxt_base::{
    get_value, safe_bool, safe_integer, safe_number, safe_string, set_value, Config, Exchange,
    ExchangeError, ExchangeVisitor, Params, Result, TypedExchange, Value,
};
// `load_markets` is hand-written runtime, so it lives on this sibling trait
pub use ccxt_base::exchange::ExchangeRuntime;
pub use ccxt_base::{
    raw_payload, LosslessJson, RawJsonError, RawPayload, RawResponseHook, RawResponseKind,
    RestSendHook, WsSendHook,
};

#[cfg(feature = "binance")]
pub use ccxt_base::binance_lossless::{
    self, BinanceLossless, BinanceLosslessResponse, BinanceMarketData,
};

pub mod pro;
pub use pro::*;

#[cfg(feature = "binance")]
impl BinanceLossless for crate::pro::binance::Binance {}

#[cfg(feature = "binanceusdm")]
impl BinanceLossless for crate::pro::binanceusdm::Binanceusdm {}

#[cfg(feature = "binancecoinm")]
impl BinanceLossless for crate::pro::binancecoinm::Binancecoinm {}
