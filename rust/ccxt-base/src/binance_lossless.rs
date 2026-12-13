//! [INPUT]: 依赖 Binance Core 的行情解析器与 ccxt-common 的原始载荷视图
//! [OUTPUT]: 提供统一行情投影、完整 info 与原始字节
//! [POS]: Binance Spot、USDⓈ-M 与 COIN-M 的 Rust 伴生解析入口
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::exchange_generated::ExchangeBase;
use crate::types::Market;
use crate::{LosslessJson, RawPayload, Value};

/// Binance REST 行情响应类型。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BinanceMarketData {
    Trades,
    Klines,
    BookTicker,
    Ticker24h,
    DepthSnapshot,
    MarkPrice,
    FundingRate,
    OpenInterest,
}

/// 同一份 Binance 响应的统一投影与原始载荷。
#[derive(Debug)]
pub struct BinanceLosslessResponse<'a> {
    /// 现有 CCXT 统一投影。价格、数量等字段沿用 `f64` 类型。
    pub normalized: Value,
    /// 完整响应 JSON。使用 `pointer()` 和 `decimal_lexeme()` 读取权威数值。
    pub info: LosslessJson<'a>,
    /// 完整响应体，含根值外的空白。
    pub raw: RawPayload<'a>,
}

/// Binance 三个 REST Core 共用的伴生解析接口。
pub trait BinanceLossless: ExchangeBase {
    /// 对已确认成功的行情响应生成统一投影，并附带完整原始响应。
    /// `symbol` 为深度快照的统一标的。列表响应逐项解析并保持顺序。
    fn parse_market_data_lossless<'a>(
        &self,
        kind: BinanceMarketData,
        raw: RawPayload<'a>,
        market: Option<&Market>,
        symbol: Option<&str>,
    ) -> serde_json::Result<BinanceLosslessResponse<'a>> {
        let info = raw.json()?;
        let decoded = serde_json::from_str::<serde_json::Value>(info.lexeme())?;
        let parse = |entry| match kind {
            BinanceMarketData::Trades => ExchangeBase::parse_trade(self, entry, market),
            BinanceMarketData::Klines => ExchangeBase::parse_ohlcv(self, entry, market),
            BinanceMarketData::BookTicker | BinanceMarketData::Ticker24h => {
                ExchangeBase::parse_ticker(self, entry, market)
            }
            BinanceMarketData::DepthSnapshot => {
                ExchangeBase::parse_order_book(self, entry, Value::from(symbol), &[])
            }
            BinanceMarketData::MarkPrice => ExchangeBase::parse_funding_rate(self, entry, market),
            BinanceMarketData::FundingRate => {
                ExchangeBase::parse_funding_rate_history(self, entry, market)
            }
            BinanceMarketData::OpenInterest => {
                ExchangeBase::parse_open_interest(self, entry, market)
            }
        };
        let normalized = match decoded {
            serde_json::Value::Array(entries) if kind != BinanceMarketData::DepthSnapshot => {
                Value::array(
                    entries
                        .into_iter()
                        .map(|entry| parse(Value::from(entry)))
                        .collect(),
                )
            }
            entry => parse(Value::from(entry)),
        };
        Ok(BinanceLosslessResponse {
            normalized,
            info,
            raw,
        })
    }
}

impl BinanceLossless for crate::exchanges::binance::Binance {}

#[cfg(feature = "binanceusdm")]
impl BinanceLossless for crate::exchanges::binanceusdm::Binanceusdm {}

#[cfg(feature = "binancecoinm")]
impl BinanceLossless for crate::exchanges::binancecoinm::Binancecoinm {}
