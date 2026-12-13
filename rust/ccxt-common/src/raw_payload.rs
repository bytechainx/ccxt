//! [INPUT]: 依赖 serde_json 的 RawValue 和 sha2 的 SHA-256
//! [OUTPUT]: 提供解码前回调、载荷视图与 JSON 词素读取
//! [POS]: REST 与 WS 共用的原始载荷接口
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::{borrow::Cow, collections::HashMap, str::Utf8Error, sync::Arc};

/// 接收的应用层载荷类型。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RawResponseKind {
    /// HTTP 响应体。HTTP Content-Encoding 由传输层解码。
    Rest { status: u16 },
    /// WebSocket 文本消息。
    WebSocketText,
    /// WebSocket 二进制消息，包含应用层压缩时的原始消息体。
    WebSocketBinary,
}

/// 在 JSON 解码前同步调用。载荷仅在调用期间有效，跨调用保存时需复制字节。
pub type RawResponseHook = Arc<dyn for<'a> Fn(RawResponseKind, RawPayload<'a>) + Send + Sync>;

pub(crate) fn emit_raw_response(hook: &RawResponseHook, kind: RawResponseKind, bytes: &[u8]) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        hook(kind, RawPayload::new(bytes));
    }));
}

/// 原始载荷借用视图，保留整个应用层消息的字节。
#[derive(Clone, Copy, Debug)]
pub struct RawPayload<'a>(&'a [u8]);

impl<'a> RawPayload<'a> {
    /// 从传输层或离线归档取得原始字节。
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn bytes(self) -> &'a [u8] {
        self.0
    }

    /// 严格读取 UTF-8，保留无效 UTF-8 的错误信息。
    pub fn as_utf8(self) -> Result<&'a str, Utf8Error> {
        std::str::from_utf8(self.0)
    }

    pub fn sha256(self) -> [u8; 32] {
        Sha256::digest(self.0).into()
    }

    /// 校验 JSON 并借用原文。根值外的空白仍由 `bytes()` 保留。
    pub fn json(self) -> serde_json::Result<LosslessJson<'a>> {
        serde_json::from_slice(self.0).map(LosslessJson)
    }
}

/// JSON 值原文的借用视图。数值保留位数、尾零、指数拼写和负零。
#[derive(Clone, Copy, Debug)]
pub struct LosslessJson<'a>(&'a RawValue);

impl<'a> LosslessJson<'a> {
    /// 返回原始 JSON token，包括字符串引号与转义。
    pub fn lexeme(self) -> &'a str {
        self.0.get()
    }

    /// 按 JSON Pointer 语法读取子值。空指针返回当前值，重复键返回最后一次出现的值。
    pub fn pointer(self, pointer: &str) -> Option<Self> {
        if pointer.is_empty() {
            return Some(self);
        }
        pointer
            .strip_prefix('/')?
            .split('/')
            .try_fold(self, |node, segment| {
                let lexeme = node.lexeme();
                match lexeme.as_bytes().first()? {
                    b'{' => {
                        let mut escapes = segment.split('~');
                        escapes.next();
                        if escapes.any(|part| !part.starts_with(['0', '1'])) {
                            return None;
                        }
                        let fields: HashMap<String, &RawValue> =
                            serde_json::from_str(lexeme).ok()?;
                        let key = segment.replace("~1", "/").replace("~0", "~");
                        fields.get(&key).copied().map(Self)
                    }
                    b'[' => {
                        if segment.is_empty()
                            || (segment.len() > 1 && segment.starts_with('0'))
                            || !segment.bytes().all(|byte| byte.is_ascii_digit())
                        {
                            return None;
                        }
                        let index: usize = segment.parse().ok()?;
                        let elements: Vec<&RawValue> = serde_json::from_str(lexeme).ok()?;
                        elements.get(index).copied().map(Self)
                    }
                    _ => None,
                }
            })
    }

    /// 返回 JSON 数字或符合 JSON 数字语法的字符串内容，保留精度和拼写。
    pub fn decimal_lexeme(self) -> Option<Cow<'a, str>> {
        let lexeme = self.lexeme();
        match lexeme.as_bytes().first()? {
            b'-' | b'0'..=b'9' => Some(Cow::Borrowed(lexeme)),
            b'"' => {
                let contents = &lexeme[1..lexeme.len() - 1];
                let decimal = if contents.contains('\\') {
                    Cow::Owned(serde_json::from_str::<String>(lexeme).ok()?)
                } else {
                    Cow::Borrowed(contents)
                };
                if !matches!(decimal.as_bytes().first(), Some(b'-' | b'0'..=b'9')) {
                    return None;
                }
                let number: &RawValue = serde_json::from_str(&decimal).ok()?;
                (number.get().len() == decimal.len()).then_some(decimal)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RawPayload;

    #[test]
    fn reads_original_number_and_string_tokens() {
        let bytes = br#" {"a/b~":[1.2345678901234567890123456789012345678900E-004,-0,18446744073709551616001,"\u0030.000","false",0,null]} "#;
        let raw = RawPayload::new(bytes);
        let json = raw.json().unwrap();
        assert_eq!(raw.bytes(), bytes);
        assert_eq!(json.lexeme().as_bytes(), &bytes[1..bytes.len() - 1]);
        for (index, expected) in [
            "1.2345678901234567890123456789012345678900E-004",
            "-0",
            "18446744073709551616001",
            "0.000",
        ]
        .into_iter()
        .enumerate()
        {
            let token = json.pointer(&format!("/a~1b~0/{index}")).unwrap();
            assert_eq!(token.decimal_lexeme().as_deref(), Some(expected));
        }
        assert_eq!(
            json.pointer("/a~1b~0/3").unwrap().lexeme(),
            r#""\u0030.000""#
        );
        assert!(json
            .pointer("/a~1b~0/4")
            .unwrap()
            .decimal_lexeme()
            .is_none());
        assert_eq!(
            json.pointer("/a~1b~0/5")
                .unwrap()
                .decimal_lexeme()
                .as_deref(),
            Some("0")
        );
        assert!(json
            .pointer("/a~1b~0/6")
            .unwrap()
            .decimal_lexeme()
            .is_none());
        for invalid in ["/a~1b~0/01", "/a~1b~0/7", "/a~1b~2/0", "/a~1b~/0", "a~1b~0"] {
            assert!(json.pointer(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn rejects_invalid_json_and_invalid_utf8_without_altering_bytes() {
        let raw = RawPayload::new(b"\"\xff\"");
        assert!(raw.as_utf8().is_err());
        assert!(raw.json().is_err());
        assert_eq!(raw.bytes(), b"\"\xff\"");
        assert!(RawPayload::new(b"{\"id\":1} true").json().is_err());
    }
}
