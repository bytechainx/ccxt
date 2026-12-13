# CCXT Core (Rust)

Core runtime engine for the CCXT Rust library. Encapsulates `Value`, `Exchange`, `Precise`, error hierarchy, crypto primitives, HTTP client, and WebSocket infrastructure.

`RawPayload` 提供 REST 与 WS 共用的原始字节、SHA-256 和 JSON 词素视图。
`ExchangeRuntime::set_raw_response_hook` 在传输入口安装实例级回调。
