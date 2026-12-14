//! [INPUT]: 依赖 Binance Core 的行情解析器与 ccxt-common 的原始载荷视图
//! [OUTPUT]: 提供含聚合成交的统一行情投影、原始 JSON 词素与载荷 SHA-256 摘要
//! [POS]: Binance Spot、USDⓈ-M 与 COIN-M 的 Rust REST 与 Pro Core 伴生解析入口
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::exchange_generated::ExchangeBase;
use crate::types::Market;
use crate::{LosslessJson, RawJsonError, RawPayload, Value};
use std::fmt::Write;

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
    /// 聚合成交列表。
    AggTrades,
}

/// 同一份 Binance 响应的统一投影与原始载荷。
#[derive(Debug)]
pub struct BinanceLosslessResponse<'a> {
    /// 现有 CCXT 统一投影。价格、数量等字段沿用 `f64` 类型。
    pub normalized: Value,
    /// 完整响应 JSON。
    pub info: LosslessJson<'a>,
    /// 完整响应体，含根值外的空白。
    pub raw: RawPayload<'a>,
}

impl<'a> BinanceLosslessResponse<'a> {
    /// 读取 JSON Pointer 对应的原始词素，保留字符串引号与转义。
    pub fn raw_lexeme(&self, pointer: &str) -> Option<&'a str> {
        self.info.pointer(pointer).map(|v| v.lexeme())
    }

    /// 读取 JSON Pointer 对应的数值或十进制字符串，保留精度和拼写。
    pub fn decimal_lexeme(&self, pointer: &str) -> Option<std::borrow::Cow<'a, str>> {
        self.info.pointer(pointer).and_then(|v| v.decimal_lexeme())
    }

    /// 返回完整载荷的 SHA-256 摘要，以 64 个小写十六进制字符表示。
    pub fn sha256_hex(&self) -> String {
        let mut hex = String::with_capacity(64);
        for byte in self.raw.sha256() {
            write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
        }
        hex
    }
}

/// Binance REST 与 Pro Core 共用的伴生解析接口。
pub trait BinanceLossless: ExchangeBase {
    /// 对已确认成功的行情响应生成统一投影，并附带完整原始响应。
    /// `symbol` 为深度快照的统一标的。列表响应逐项解析并保持顺序。
    fn parse_market_data_lossless<'a>(
        &self,
        kind: BinanceMarketData,
        raw: RawPayload<'a>,
        market: Option<&Market>,
        symbol: Option<&str>,
    ) -> std::result::Result<BinanceLosslessResponse<'a>, RawJsonError> {
        let info = raw.json()?;
        let decoded = info.to_value()?;
        let parse = |entry| match kind {
            BinanceMarketData::Trades | BinanceMarketData::AggTrades => {
                ExchangeBase::parse_trade(self, entry, market)
            }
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
            Value::Arr(entries) if kind != BinanceMarketData::DepthSnapshot => {
                Value::array(entries.iter().cloned().map(parse).collect())
            }
            entry => parse(entry),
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
