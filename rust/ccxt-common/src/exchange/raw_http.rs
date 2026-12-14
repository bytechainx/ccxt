//! [INPUT]: 依赖 reqwest HTTP 客户端、URL 解析和现有 ExchangeError
//! [OUTPUT]: 提供可审计的 GET 请求、原始响应头和可取消的有界响应体读取
//! [POS]: 供交易所调用方控制请求发送和响应处理的通用 REST 传输层
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, USER_AGENT};
use url::Url;

use crate::error::ExchangeError;

/// 原始 HTTP 客户端配置。
#[derive(Clone)]
pub struct RawHttpClientConfig {
    /// 从开始连接到响应体读取完成的请求超时，默认为 15 秒。
    pub timeout: Duration,
    /// 禁用环境代理。显式配置的 [`Self::proxy`] 仍会生效。
    pub no_proxy: bool,
    /// 显式代理 URL。支持 HTTP、HTTPS 和 reqwest 支持的 SOCKS scheme。
    pub proxy: Option<String>,
    /// 连接出站时绑定的本地 IP 地址。
    pub local_address: Option<IpAddr>,
    /// 默认 `User-Agent`，可由请求头覆盖。
    pub user_agent: Option<String>,
}

impl Default for RawHttpClientConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
            no_proxy: false,
            proxy: None,
            local_address: None,
            user_agent: None,
        }
    }
}

impl fmt::Debug for RawHttpClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawHttpClientConfig")
            .field("timeout", &self.timeout)
            .field("no_proxy", &self.no_proxy)
            .field("proxy", &self.proxy.as_ref().map(|_| "<configured>"))
            .field("local_address", &self.local_address)
            .field("user_agent", &self.user_agent)
            .finish()
    }
}

/// 原始 HTTP 客户端。每次发送禁用自动重定向、重试和内容解压。
#[derive(Clone)]
pub struct RawHttpClient {
    client: reqwest::Client,
    user_agent: Option<HeaderValue>,
}

impl fmt::Debug for RawHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawHttpClient").finish_non_exhaustive()
    }
}

impl RawHttpClient {
    /// 创建使用指定代理、源地址和请求超时的客户端。
    ///
    /// # Errors
    ///
    /// 代理 URL 无效时返回 `InvalidProxySettings`，User-Agent 无效时返回
    /// `BadRequest`，底层客户端初始化失败时返回 `NetworkError`。
    pub fn new(config: RawHttpClientConfig) -> Result<Self, ExchangeError> {
        let mut builder = reqwest::Client::builder()
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            // Match guarded dispatch and avoid Hyper's stale idle connection retry.
            .pool_max_idle_per_host(0)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();
        if config.no_proxy {
            builder = builder.no_proxy();
        }
        if let Some(proxy) = config.proxy {
            // Proxy::all accepts a missing scheme, and its matcher can ignore unsupported schemes.
            let url = Url::parse(&proxy)
                .map_err(|_| ExchangeError::new("InvalidProxySettings", "invalid proxy URL"))?;
            // The matcher drops unparseable authorities, including percent escapes in a SOCKS host.
            let valid_host = match url.host() {
                Some(url::Host::Domain(host)) => host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=".contains(&byte)),
                Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) => true,
                None => false,
            };
            if !valid_host
                || !matches!(
                    url.scheme(),
                    "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h"
                )
            {
                return Err(ExchangeError::new(
                    "InvalidProxySettings",
                    "proxy URL requires a supported scheme and host",
                ));
            }
            let proxy = reqwest::Proxy::all(url)
                .map_err(|_| ExchangeError::new("InvalidProxySettings", "invalid proxy URL"))?;
            builder = builder.proxy(proxy);
        }
        if let Some(addr) = config.local_address {
            builder = builder.local_address(addr);
        }
        let user_agent = config
            .user_agent
            .as_deref()
            .map(HeaderValue::from_str)
            .transpose()
            .map_err(|_| ExchangeError::new("BadRequest", "invalid User-Agent header value"))?;
        Ok(Self {
            client: builder.build()?,
            user_agent,
        })
    }

    /// 构建可审计的 GET 请求，保留重复请求头。传输层在发送时补充协议所需的头。
    ///
    /// # Errors
    ///
    /// URL、请求头名称或请求头值无效时返回 `BadRequest`。
    pub fn build_get(
        &self,
        url: &str,
        headers: &[(&str, &str)],
    ) -> Result<RawHttpRequest, ExchangeError> {
        let url = Url::parse(url).map_err(|error| {
            ExchangeError::new("BadRequest", format!("invalid HTTP URL: {error}"))
        })?;
        if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
            return Err(ExchangeError::new(
                "BadRequest",
                "GET URL requires HTTP or HTTPS and a host",
            ));
        }
        let mut request =
            self.client.get(url).build().map_err(|error| {
                ExchangeError::new("BadRequest", error.without_url().to_string())
            })?;
        let request_headers = request.headers_mut();
        for &(name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| ExchangeError::new("BadRequest", "invalid request header name"))?;
            let value = HeaderValue::from_str(value).map_err(|_| {
                ExchangeError::new(
                    "BadRequest",
                    format!("invalid value for request header {name}"),
                )
            })?;
            request_headers.append(name, value);
        }
        request_headers
            .entry(ACCEPT)
            .or_insert(HeaderValue::from_static("*/*"));
        if let Some(user_agent) = &self.user_agent {
            request_headers
                .entry(USER_AGENT)
                .or_insert_with(|| user_agent.clone());
        }
        Ok(RawHttpRequest(request))
    }

    /// 执行一次请求，收到状态码和响应头后返回。所有 HTTP 状态码均原样交付。
    ///
    /// # Errors
    ///
    /// 未能完成发送或接收响应头时返回 `NetworkError`。
    pub async fn send(&self, request: RawHttpRequest) -> Result<RawHttpResponse, ExchangeError> {
        let response = self
            .client
            .execute(request.0)
            .await
            .map_err(reqwest::Error::without_url)?;
        Ok(RawHttpResponse(response))
    }
}

/// 待发送的 GET 请求，持有已校验的 URL 和请求头。
pub struct RawHttpRequest(reqwest::Request);

impl fmt::Debug for RawHttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawHttpRequest")
            .field("method", &self.method())
            .finish_non_exhaustive()
    }
}

impl RawHttpRequest {
    /// 返回请求方法。
    pub fn method(&self) -> &str {
        self.0.method().as_str()
    }

    /// 返回解析后的请求 URL。
    pub fn url(&self) -> &Url {
        self.0.url()
    }

    /// 返回解析后的 URL 字符串，包含查询参数。
    pub fn as_str(&self) -> &str {
        self.url().as_str()
    }

    /// 返回发送前可审计的请求头，包括配置的默认 User-Agent。
    pub fn headers(&self) -> &HeaderMap {
        self.0.headers()
    }
}

/// 已收到响应头的 HTTP 响应。释放此对象会中止剩余响应体的读取。
pub struct RawHttpResponse(reqwest::Response);

impl fmt::Debug for RawHttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawHttpResponse")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

impl RawHttpResponse {
    /// 返回服务器提供的 HTTP 状态码。
    pub fn status(&self) -> u16 {
        self.0.status().as_u16()
    }

    /// 借用响应头，保留各个重复值以及值的原始字节。
    pub fn headers(&self) -> &HeaderMap {
        self.0.headers()
    }

    /// 复制响应头。名称由 HTTP 库规范化为小写，重复值各占一项。
    pub fn headers_raw(&self) -> Vec<(String, Vec<u8>)> {
        self.headers()
            .iter()
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect()
    }

    /// 按不区分大小写的名称查找第一个值，并将其借用为文本。
    /// 头不存在或第一个值无法转换为文本时返回 `None`。
    pub fn first_header_str(&self, name: &str) -> Option<&str> {
        self.headers().get(name)?.to_str().ok()
    }

    /// 读取下一个响应体数据块，流结束时返回 `Ok(None)`。
    /// 丢弃等待中的 future 可取消本次读取，响应可继续读取或释放。
    ///
    /// # Errors
    ///
    /// 底层响应体读取失败时返回 `NetworkError`。
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, ExchangeError> {
        let chunk = self.0.chunk().await.map_err(reqwest::Error::without_url)?;
        Ok(chunk.map(|bytes| bytes.to_vec()))
    }

    /// 读取尚未消费的响应体字节，最多返回 `max_bytes` 个字节。
    /// 丢弃等待中的 future 会释放该响应。
    ///
    /// # Errors
    ///
    /// 响应体超出上限或无法为读取结果分配内存时返回 `BadResponse`。
    /// 底层响应体读取失败时返回 `NetworkError`。
    pub async fn read_body_limited(mut self, max_bytes: usize) -> Result<Vec<u8>, ExchangeError> {
        if self
            .0
            .content_length()
            .is_some_and(|length| length > max_bytes as u64)
        {
            return Err(body_limit_error(max_bytes));
        }
        let mut body = Vec::new();
        while let Some(chunk) = self.0.chunk().await.map_err(reqwest::Error::without_url)? {
            if chunk.len() > max_bytes - body.len() {
                return Err(body_limit_error(max_bytes));
            }
            body.try_reserve(chunk.len()).map_err(|error| {
                ExchangeError::new(
                    "BadResponse",
                    format!("could not buffer HTTP body: {error}"),
                )
            })?;
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

fn body_limit_error(max_bytes: usize) -> ExchangeError {
    ExchangeError::new(
        "BadResponse",
        format!("HTTP response body exceeds the {max_bytes}-byte limit"),
    )
}
