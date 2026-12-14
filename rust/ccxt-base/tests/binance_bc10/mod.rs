//! [INPUT]: 依赖 tests/binance_bc10/data 下的 29 份合成夹具与 3 份归档 testnet 正文
//! [OUTPUT]: 提供 ReplayCase、Fixture 夹具表、SHA-256 校验基线与 44 项精度探针定义
//! [POS]: binance_bc10_lossless_parity 集成测试的夹具数据子模块
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use ccxt_base::binance_lossless::BinanceMarketData;

pub struct Fixture {
    pub name: &'static str,
    pub sha256: &'static str,
    pub bytes: &'static [u8],
}

#[derive(Clone, Copy)]
pub enum Venue {
    Spot,
    UsdM,
    CoinM,
}

// 源 JSON 指针、归一化记录内指针、源字面量、既有归一化数值。
pub type Probe = (&'static str, &'static str, &'static str, &'static str);

pub struct ReplayCase {
    pub fixture: Fixture,
    pub venue: Venue,
    pub kind: BinanceMarketData,
    pub symbol: &'static str,
    pub timestamp: Option<i64>,
    pub probes: &'static [Probe],
}

impl ReplayCase {
    pub fn request_path(&self) -> String {
        if let Some((_, archive_host_and_path)) = self.fixture.name.split_once("://") {
            let (_, path) = archive_host_and_path.split_once('/').unwrap();
            return format!("/{path}");
        }
        let prefix = match self.venue {
            Venue::Spot => "/api/v3",
            Venue::UsdM => "/fapi/v1",
            Venue::CoinM => "/dapi/v1",
        };
        let endpoint = match self.kind {
            BinanceMarketData::Trades => "trades",
            BinanceMarketData::AggTrades => "aggTrades",
            BinanceMarketData::Klines => "klines",
            BinanceMarketData::BookTicker => "ticker/bookTicker",
            BinanceMarketData::Ticker24h => "ticker/24hr",
            BinanceMarketData::DepthSnapshot => "depth",
            BinanceMarketData::MarkPrice => "premiumIndex",
            BinanceMarketData::FundingRate => "fundingRate",
            BinanceMarketData::OpenInterest => "openInterest",
        };
        format!("{prefix}/{endpoint}")
    }
}

// ADR-0016 证据包 fixtures-sha256.json 固定合成夹具的原始字节和 SHA-256。
// 2026-12-12 的 observations.json 固定字段字面量与既有归一化值。
pub const MVA_CASES: &[ReplayCase] = &[
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_trades.json",
            sha256: "586939b76a22b2953d4b3a635fccdb045573153ba653b03e8479e6ec6df500bb",
            bytes: include_bytes!("data/spot_BTCUSDT_trades.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Trades,
        symbol: "BTC/USDT",
        timestamp: Some(1_733_356_800_123),
        probes: &[
            (
                "/0/price",
                "/price",
                "96534.123456789012345678",
                "96534.123456789",
            ),
            (
                "/0/qty",
                "/amount",
                "0.000000000000000001",
                "0.000000000000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_trades.json",
            sha256: "784c34ba788eda2c690a06b05ceb87eb89151aff49115e453c6653a9501fc274",
            bytes: include_bytes!("data/usdm_ETHUSDT_trades.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Trades,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_801_456),
        probes: &[
            (
                "/0/price",
                "/price",
                "3654.987654321098765432",
                "3654.987654321099",
            ),
            ("/0/qty", "/amount", "12.345000000000000001", "12.345"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_trades.json",
            sha256: "2e82db8892740d1bfbc532a9e06182750ce677ea730e0fbc089cc766b31cf29c",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_trades.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Trades,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_802_789),
        probes: &[
            ("/0/price", "/price", "96534.500000000000000001", "96534.5"),
            ("/0/qty", "/amount", "100", "100"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_trades.json",
            sha256: "13db5eb7c36decef1cefc8f9db2f55916e96ba33817d60224a7eea19593b5fc9",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_trades.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Trades,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_803_100),
        probes: &[
            ("/0/price", "/price", "3655.125000000000000009", "3655.125"),
            ("/0/qty", "/amount", "25", "25"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_klines.json",
            sha256: "b4ddd15201e5705745fa0e10a3fb5b76a87b0ab38e7cb6c885fb2d9944899f43",
            bytes: include_bytes!("data/spot_BTCUSDT_klines.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "96534.123456789012345678", "96534.123456789"),
            ("/0/5", "/5", "22.190000000000000003", "22.19"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_klines.json",
            sha256: "9913ddc4b92354c4988cd0cef086d8972ef132e6788cf352a90ccad2d498d1b2",
            bytes: include_bytes!("data/usdm_ETHUSDT_klines.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Klines,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "3655.125000000000000009", "3655.125"),
            ("/0/5", "/5", "1205.500000000000000001", "1205.5"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_klines.json",
            sha256: "919e519ecc9709b992f4a14cb74b9428e97af599a9a5e4abbc78fbbda5c7668e",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_klines.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "96534.500000000000000001", "96534.5"),
            ("/0/5", "/5", "1500", "1500"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_klines.json",
            sha256: "9da4627efade83c3a83372422649913d7364b318ab4ae326420f448e68ff79a4",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_klines.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::Klines,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_800_000),
        probes: &[
            ("/0/4", "/4", "3655.125000000000000009", "3655.125"),
            ("/0/5", "/5", "600", "600"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_bookTicker.json",
            sha256: "639a6be3e69999638a7b666681f1c72679df2497ff312bc23a3148fd69de266a",
            bytes: include_bytes!("data/spot_BTCUSDT_bookTicker.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::BookTicker,
        symbol: "BTC/USDT",
        timestamp: None,
        probes: &[
            ("/bidPrice", "/bid", "96534.100000000000000001", "96534.1"),
            ("/askPrice", "/ask", "96534.200000000000000003", "96534.2"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_bookTicker.json",
            sha256: "d30121ca7194f4ec24b3c1c18bd676d37b2d434da45d186b71cdc31d387492db",
            bytes: include_bytes!("data/usdm_ETHUSDT_bookTicker.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::BookTicker,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_805_000),
        probes: &[
            ("/bidPrice", "/bid", "3655.000000000000000001", "3655"),
            ("/askPrice", "/ask", "3655.100000000000000003", "3655.1"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_bookTicker.json",
            sha256: "06d902f2ce68857af8cdfca469d037d6bda8230ed8f1b754fd510755205d9c78",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_bookTicker.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::BookTicker,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_805_100),
        probes: &[
            ("/bidPrice", "/bid", "96534.500000000000000001", "96534.5"),
            ("/askPrice", "/ask", "96535.000000000000000002", "96535"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_bookTicker.json",
            sha256: "a224adb165cdb80b0a037a7bf1e604516246b4ce2fd10e1ec7771c6e6aca808a",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_bookTicker.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::BookTicker,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_805_200),
        probes: &[
            ("/bidPrice", "/bid", "3655.100000000000000001", "3655.1"),
            ("/askPrice", "/ask", "3655.200000000000000002", "3655.2"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "spot_BTCUSDT_depth_snapshot.json",
            sha256: "448663d96f8657785e07ed36fd37b23df62e70c2476941df24bdfc186d6d14b6",
            bytes: include_bytes!("data/spot_BTCUSDT_depth_snapshot.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "BTC/USDT",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "96534.100000000000000001",
            "96534.1",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_depth_snapshot.json",
            sha256: "22d5b00a97df70c9bef6c0461670cb0d74ba97e55071c515f88d56fcf34a77bc",
            bytes: include_bytes!("data/usdm_ETHUSDT_depth_snapshot.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "ETH/USDT:USDT",
        timestamp: None,
        probes: &[("/bids/0/0", "/bids/0/0", "3655.000000000000000001", "3655")],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_depth_snapshot.json",
            sha256: "847cfd091f637ad7eaeea7425e6579265454469a63b0a88aed3366852fdf1169",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_depth_snapshot.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "BTC/USD:BTC",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "96534.500000000000000001",
            "96534.5",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_depth_snapshot.json",
            sha256: "377778e3ac652ebab0afbb6131a1922d998783884a021c67467ea81229791d4a",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_depth_snapshot.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::DepthSnapshot,
        symbol: "ETH/USD:ETH",
        timestamp: None,
        probes: &[(
            "/bids/0/0",
            "/bids/0/0",
            "3655.100000000000000001",
            "3655.1",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_markPrice.json",
            sha256: "25a8202cfe7a44734431bee496b3c2d0d02008504946cf8921cacfd855c6a557",
            bytes: include_bytes!("data/usdm_BTCUSDT_markPrice.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_810_000),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "96534.123456789012345678",
                "96534.123456789",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "-0.000123450000000001",
                "-0.000123450000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_markPrice.json",
            sha256: "3a94da389aaa42f90ef81e41251cb41cf866a32f2dfec766901e93db223cdb93",
            bytes: include_bytes!("data/usdm_ETHUSDT_markPrice.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_810_100),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "3655.123456789012345678",
                "3655.1234567890124",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "0.000100000000000001",
                "0.000100000000000001",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_markPrice.json",
            sha256: "66d7d5ac90b281fc305473ce106d103ea26d4a55d92014fce28b5d1b9059e457",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_markPrice.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_810_200),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "96534.500000000000000001",
                "96534.5",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "-0.000050000000000009",
                "-0.000050000000000009",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_markPrice.json",
            sha256: "c1a9b6eb5f1c964cb9471b52fa63f31e6265ecc3f8676da8ca99fbbff9186b0e",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_markPrice.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::MarkPrice,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_810_300),
        probes: &[
            (
                "/markPrice",
                "/markPrice",
                "3655.125000000000000009",
                "3655.125",
            ),
            (
                "/lastFundingRate",
                "/fundingRate",
                "0.000075000000000002",
                "0.000075000000000002",
            ),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_fundingRate.json",
            sha256: "772e932c2ac38f4db0dfa2de7b21ebca2fbbf1ae4924326a6edac657625c0299",
            bytes: include_bytes!("data/usdm_BTCUSDT_fundingRate.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::FundingRate,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "-0.000123450000000001",
            "-0.000123450000000001",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_fundingRate.json",
            sha256: "70f7df90fe6b815064b1f7bf980306db4e8d857f0ffefa04848aac71d616faba",
            bytes: include_bytes!("data/usdm_ETHUSDT_fundingRate.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::FundingRate,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "0.000100000000000001",
            "0.000100000000000001",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_fundingRate.json",
            sha256: "8805d5e10489a668a9e49fba67405b7c4b189ebc39c15612570df759182f0080",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_fundingRate.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::FundingRate,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "-0.000050000000000009",
            "-0.000050000000000009",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_fundingRate.json",
            sha256: "b0795fd97bf5fd9350ab03b9db55d0262df9186554f261cd74146230470b2adc",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_fundingRate.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::FundingRate,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_800_000),
        probes: &[(
            "/0/fundingRate",
            "/fundingRate",
            "0.000075000000000002",
            "0.000075000000000002",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_BTCUSDT_openInterest.json",
            sha256: "b07d214f10e26658428010c5d3b421c7e9e665401391add04aa11c8afb8061d9",
            bytes: include_bytes!("data/usdm_BTCUSDT_openInterest.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_733_356_815_000),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "84521.123456789012345678",
            "84521.123456789",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "usdm_ETHUSDT_openInterest.json",
            sha256: "ad1968f4ed9e650c2a8f60002b58cb19f374072f18a72a11b2092d0a96591b33",
            bytes: include_bytes!("data/usdm_ETHUSDT_openInterest.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "ETH/USDT:USDT",
        timestamp: Some(1_733_356_815_100),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "612345.987654321098765432",
            "612345.9876543211",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_BTCUSD_PERP_openInterest.json",
            sha256: "d8e2f1f892c28f0f2e142c94bcb984defd3c44f593e550debadf7aa2449951ff",
            bytes: include_bytes!("data/coinm_BTCUSD_PERP_openInterest.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "BTC/USD:BTC",
        timestamp: Some(1_733_356_815_200),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "1234567.000000000000000001",
            "1234567",
        )],
    },
    ReplayCase {
        fixture: Fixture {
            name: "coinm_ETHUSD_PERP_openInterest.json",
            sha256: "e256f9a036f25b6c4df72ef4dcb1467072827632936ed98af04ccf2904820739",
            bytes: include_bytes!("data/coinm_ETHUSD_PERP_openInterest.json"),
        },
        venue: Venue::CoinM,
        kind: BinanceMarketData::OpenInterest,
        symbol: "ETH/USD:ETH",
        timestamp: Some(1_733_356_815_300),
        probes: &[(
            "/openInterest",
            "/openInterestAmount",
            "987654.500000000000000003",
            "987654.5",
        )],
    },
];

pub const WS_DEPTH_SEQUENCE: Fixture = Fixture {
    name: "spot_BTCUSDT_depth_diff_sequence.json",
    sha256: "1ac78e9f9ccac31f4409c339ebabb74789d7aa7be57814cb3625aed791828328",
    bytes: include_bytes!("data/spot_BTCUSDT_depth_diff_sequence.json"),
};

// multichannel-capture-20261020.json 的 body 字符串按归档 body_sha256 配对。
pub const ARCHIVED_REST: &[ReplayCase] = &[
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binance.vision/api/v3/klines?interval=1m&limit=1&symbol=BTCUSDT",
            sha256: "9e4a675c6341ddbcd9ae6731feb59a076308ac434907e2af2614b57ac9e7f12a",
            bytes: include_bytes!("data/archived_testnet_1.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Klines,
        symbol: "BTC/USDT",
        timestamp: Some(1_792_459_380_000),
        probes: &[
            ("/0/4", "/4", "81472.83000000", "81472.83"),
            ("/0/5", "/5", "0.00578000", "0.00578"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binance.vision/api/v3/ticker/24hr?symbol=BTCUSDT",
            sha256: "5d5233936870ef97bc3b2cc1d9d847b4e1c6be4a045611a1498e4a1642d1f744",
            bytes: include_bytes!("data/archived_testnet_2.json"),
        },
        venue: Venue::Spot,
        kind: BinanceMarketData::Ticker24h,
        symbol: "BTC/USDT",
        timestamp: Some(1_792_459_404_254),
        probes: &[
            ("/lastPrice", "/last", "81442.51000000", "81442.51"),
            ("/volume", "/baseVolume", "680.26892000", "680.26892"),
        ],
    },
    ReplayCase {
        fixture: Fixture {
            name: "https://testnet.binancefuture.com/fapi/v1/ticker/24hr?symbol=BTCUSDT",
            sha256: "55e84da7711a4e0ad7dd7f71b1b4553f971abb39c9bb973ae46d6c60de047045",
            bytes: include_bytes!("data/archived_testnet_3.json"),
        },
        venue: Venue::UsdM,
        kind: BinanceMarketData::Ticker24h,
        symbol: "BTC/USDT:USDT",
        timestamp: Some(1_792_459_403_795),
        probes: &[
            ("/lastPrice", "/last", "81407.50", "81407.5"),
            ("/volume", "/baseVolume", "554455.2784", "554455.2784"),
        ],
    },
];
