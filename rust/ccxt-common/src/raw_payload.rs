//! [INPUT]: 依赖 reqwest 的 HTTP 头字段值、sha2 的 SHA-256、标准库 UTF-8 校验与既有 serde_json 投影
//! [OUTPUT]: 提供 REST wire 与 JSON 解码前回调、载荷视图、纯 Rust RFC 8259 无损 JSON 词素提取与错误类型
//! [POS]: REST 与 WS 共用的原始载荷接口，零新增生产依赖或全局 serde_json feature 污染
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::Value;
use reqwest::header::HeaderValue;
use sha2::{Digest, Sha256};
use std::{borrow::Cow, fmt, str::Utf8Error, sync::Arc};

const MAX_JSON_DEPTH: usize = 128;

/// 原始载荷 JSON 词素校验或投影失败。
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RawJsonError {
    /// 原始字节不是合法 UTF-8。
    InvalidUtf8(Utf8Error),
    /// 原始文本不符合 RFC 8259 JSON 语法。
    Syntax { offset: usize, message: &'static str },
    /// 嵌套层级超过上限。
    NestingLimitExceeded,
}

impl fmt::Display for RawJsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUtf8(err) => write!(f, "invalid UTF-8 in raw payload: {err}"),
            Self::Syntax { offset, message } => {
                write!(f, "invalid JSON syntax at byte {offset}: {message}")
            }
            Self::NestingLimitExceeded => write!(f, "JSON nesting depth exceeded {MAX_JSON_DEPTH}"),
        }
    }
}

impl std::error::Error for RawJsonError {}

/// 接收的应用层载荷类型。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RawResponseKind {
    /// HTTP 响应体。回调的注册方法决定收据对应解压前还是解压后的正文。
    Rest { status: u16 },
    /// WebSocket 文本消息。
    WebSocketText,
    /// WebSocket 二进制消息，包含应用层压缩时的原始消息体。
    WebSocketBinary,
}

/// 同步接收原始载荷。字节和元数据仅在调用期间有效，跨调用保存时需复制。
/// 回调 panic 会阻断响应。REST 传播 panic，WS 关闭连接并向等待者报告错误。
pub type RawResponseHook = Arc<dyn for<'a> Fn(RawResponseKind, RawPayload<'a>) + Send + Sync>;

pub(crate) fn emit_raw_response(hook: &RawResponseHook, kind: RawResponseKind, bytes: &[u8]) {
    RawPayload::new(bytes).emit(hook, kind);
}

/// 原始载荷借用视图，保留所在接收边界的完整字节。
#[derive(Clone, Copy, Debug)]
pub struct RawPayload<'a> {
    bytes: &'a [u8],
    content_encoding: &'a [HeaderValue],
}

impl<'a> RawPayload<'a> {
    /// 从传输层或离线归档取得原始字节。
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            content_encoding: &[],
        }
    }

    pub(crate) fn rest(bytes: &'a [u8], content_encoding: &'a [HeaderValue]) -> Self {
        Self {
            bytes,
            content_encoding,
        }
    }

    pub(crate) fn emit(self, hook: &RawResponseHook, kind: RawResponseKind) {
        hook(kind, self);
    }

    pub fn bytes(self) -> &'a [u8] {
        self.bytes
    }

    /// 按收到的顺序返回 HTTP `Content-Encoding` 的原始字段值字节。
    /// REST 解压后的收据也保留原值。没有 HTTP 编码元数据时返回空迭代器。
    pub fn content_encoding(self) -> impl Iterator<Item = &'a [u8]> {
        self.content_encoding.iter().map(HeaderValue::as_bytes)
    }

    /// 严格读取 UTF-8，保留无效 UTF-8 的错误信息。
    pub fn as_utf8(self) -> Result<&'a str, Utf8Error> {
        std::str::from_utf8(self.bytes)
    }

    pub fn sha256(self) -> [u8; 32] {
        Sha256::digest(self.bytes).into()
    }

    /// 校验 RFC 8259 JSON 并借用原文切片。
    /// 根值外的空白和可选的起始 UTF-8 BOM 仍由 `bytes()` 保留。
    pub fn json(self) -> Result<LosslessJson<'a>, RawJsonError> {
        let text = self.as_utf8().map_err(RawJsonError::InvalidUtf8)?;
        let bytes = text.as_bytes();
        // 与 REST 投影一样接受单个起始 BOM，同时保留原始字节与错误偏移。
        let mut pos = if bytes.starts_with(b"\xEF\xBB\xBF") {
            3
        } else {
            0
        };
        let (start, end) = parse_value(bytes, &mut pos, 0)?;
        skip_ws(bytes, &mut pos);
        if pos != bytes.len() {
            return Err(RawJsonError::Syntax {
                offset: pos,
                message: "trailing characters after JSON value",
            });
        }
        Ok(LosslessJson(&text[start..end]))
    }
}

/// JSON 值原文的借用视图。数值保留位数、尾零、指数拼写和负零。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LosslessJson<'a>(&'a str);

impl<'a> LosslessJson<'a> {
    /// 返回原始 JSON token，包括字符串引号与转义。
    pub fn lexeme(self) -> &'a str {
        self.0
    }

    /// 按 RFC 6901 JSON Pointer 语法读取子值。空指针返回当前值，重复键返回最后一次出现的值。
    pub fn pointer(self, pointer: &str) -> Option<Self> {
        if pointer.is_empty() {
            return Some(self);
        }
        pointer
            .strip_prefix('/')?
            .split('/')
            .try_fold(self, |node, segment| {
                let text = node.0;
                match text.as_bytes().first()? {
                    b'{' => {
                        let key = unescape_pointer_segment(segment)?;
                        lookup_object_field(text, &key).map(Self)
                    }
                    b'[' => {
                        let index = parse_pointer_index(segment)?;
                        lookup_array_element(text, index).map(Self)
                    }
                    _ => None,
                }
            })
    }

    /// 返回 JSON 数字或符合 RFC 8259 数字语法的字符串内容，保留精度和拼写。
    pub fn decimal_lexeme(self) -> Option<Cow<'a, str>> {
        let lexeme = self.0;
        match lexeme.as_bytes().first()? {
            b'-' | b'0'..=b'9' => Some(Cow::Borrowed(lexeme)),
            b'"' => {
                let decimal = unescape_json_string(lexeme)?;
                is_valid_json_number(&decimal).then_some(decimal)
            }
            _ => None,
        }
    }

    /// 使用现有 `Value::from_json` 投影规则解码为 `Value`（不改变 `-0` 或大整数既有语义）。
    pub fn to_value(self) -> Result<Value, RawJsonError> {
        let decoded: serde_json::Value =
            serde_json::from_str(self.0).map_err(|_| RawJsonError::Syntax {
                offset: 0,
                message: "failed to project JSON into Value",
            })?;
        Ok(Value::from_json(&decoded))
    }
}

fn is_ws(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while matches!(bytes.get(*pos), Some(&b) if is_ws(b)) {
        *pos += 1;
    }
}

fn parse_value(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<(usize, usize), RawJsonError> {
    skip_ws(bytes, pos);
    let start = *pos;
    let Some(&first) = bytes.get(start) else {
        return Err(RawJsonError::Syntax {
            offset: start,
            message: "unexpected end of JSON input",
        });
    };
    match first {
        b'{' => parse_object(bytes, pos, depth)?,
        b'[' => parse_array(bytes, pos, depth)?,
        b'"' => parse_string(bytes, pos)?,
        b'-' | b'0'..=b'9' => parse_number(bytes, pos)?,
        b't' => expect_literal(bytes, pos, b"true")?,
        b'f' => expect_literal(bytes, pos, b"false")?,
        b'n' => expect_literal(bytes, pos, b"null")?,
        _ => {
            return Err(RawJsonError::Syntax {
                offset: start,
                message: "unexpected token",
            });
        }
    }
    Ok((start, *pos))
}

fn expect_literal(bytes: &[u8], pos: &mut usize, literal: &[u8]) -> Result<(), RawJsonError> {
    if bytes.get(*pos..*pos + literal.len()) == Some(literal) {
        *pos += literal.len();
        Ok(())
    } else {
        Err(RawJsonError::Syntax {
            offset: *pos,
            message: "invalid JSON literal",
        })
    }
}

fn parse_object(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<(), RawJsonError> {
    if depth >= MAX_JSON_DEPTH {
        return Err(RawJsonError::NestingLimitExceeded);
    }
    *pos += 1; // '{'
    skip_ws(bytes, pos);
    if bytes.get(*pos) == Some(&b'}') {
        *pos += 1;
        return Ok(());
    }
    loop {
        if bytes.get(*pos) != Some(&b'"') {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "expected string key in object",
            });
        }
        parse_string(bytes, pos)?;
        skip_ws(bytes, pos);
        if bytes.get(*pos) != Some(&b':') {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "expected ':' after object key",
            });
        }
        *pos += 1;
        parse_value(bytes, pos, depth + 1)?;
        skip_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(&b',') => {
                *pos += 1;
                skip_ws(bytes, pos);
            }
            Some(&b'}') => {
                *pos += 1;
                return Ok(());
            }
            _ => {
                return Err(RawJsonError::Syntax {
                    offset: *pos,
                    message: "expected ',' or '}' in object",
                });
            }
        }
    }
}

fn parse_array(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<(), RawJsonError> {
    if depth >= MAX_JSON_DEPTH {
        return Err(RawJsonError::NestingLimitExceeded);
    }
    *pos += 1; // '['
    skip_ws(bytes, pos);
    if bytes.get(*pos) == Some(&b']') {
        *pos += 1;
        return Ok(());
    }
    loop {
        parse_value(bytes, pos, depth + 1)?;
        skip_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(&b',') => {
                *pos += 1;
            }
            Some(&b']') => {
                *pos += 1;
                return Ok(());
            }
            _ => {
                return Err(RawJsonError::Syntax {
                    offset: *pos,
                    message: "expected ',' or ']' in array",
                });
            }
        }
    }
}

fn parse_hex4(bytes: &[u8], pos: &mut usize) -> Result<u16, RawJsonError> {
    let Some(slice) = bytes.get(*pos..*pos + 4) else {
        return Err(RawJsonError::Syntax {
            offset: *pos,
            message: "truncated \\uXXXX escape",
        });
    };
    let mut value = 0u16;
    for (idx, &b) in slice.iter().enumerate() {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u16,
            b'a'..=b'f' => (b - b'a' + 10) as u16,
            b'A'..=b'F' => (b - b'A' + 10) as u16,
            _ => {
                return Err(RawJsonError::Syntax {
                    offset: *pos + idx,
                    message: "invalid hex digit in \\uXXXX escape",
                });
            }
        };
        value = (value << 4) | digit;
    }
    *pos += 4;
    Ok(value)
}

fn parse_string(bytes: &[u8], pos: &mut usize) -> Result<(), RawJsonError> {
    if bytes.get(*pos) != Some(&b'"') {
        return Err(RawJsonError::Syntax {
            offset: *pos,
            message: "expected '\"'",
        });
    }
    *pos += 1;
    loop {
        let Some(&b) = bytes.get(*pos) else {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "unterminated string",
            });
        };
        match b {
            b'"' => {
                *pos += 1;
                return Ok(());
            }
            b'\\' => {
                *pos += 1;
                match bytes.get(*pos) {
                    Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => *pos += 1,
                    Some(&b'u') => {
                        *pos += 1;
                        let code = parse_hex4(bytes, pos)?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if bytes.get(*pos..*pos + 2) != Some(b"\\u") {
                                return Err(RawJsonError::Syntax {
                                    offset: *pos,
                                    message: "lone high surrogate in string",
                                });
                            }
                            *pos += 2;
                            let low = parse_hex4(bytes, pos)?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(RawJsonError::Syntax {
                                    offset: *pos - 4,
                                    message: "invalid low surrogate in string",
                                });
                            }
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(RawJsonError::Syntax {
                                offset: *pos - 4,
                                message: "lone low surrogate in string",
                            });
                        }
                    }
                    _ => {
                        return Err(RawJsonError::Syntax {
                            offset: *pos,
                            message: "invalid escape sequence",
                        });
                    }
                }
            }
            0x00..=0x1F => {
                return Err(RawJsonError::Syntax {
                    offset: *pos,
                    message: "unescaped control character in string",
                });
            }
            _ => *pos += 1,
        }
    }
}

fn parse_number(bytes: &[u8], pos: &mut usize) -> Result<(), RawJsonError> {
    if bytes.get(*pos) == Some(&b'-') {
        *pos += 1;
    }
    match bytes.get(*pos) {
        Some(&b'0') => *pos += 1,
        Some(b'1'..=b'9') => {
            *pos += 1;
            while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
                *pos += 1;
            }
        }
        _ => {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "invalid number",
            });
        }
    }
    if bytes.get(*pos) == Some(&b'.') {
        *pos += 1;
        if !matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "missing fractional digits",
            });
        }
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }
    if matches!(bytes.get(*pos), Some(b'e' | b'E')) {
        *pos += 1;
        if matches!(bytes.get(*pos), Some(b'+' | b'-')) {
            *pos += 1;
        }
        if !matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            return Err(RawJsonError::Syntax {
                offset: *pos,
                message: "missing exponent digits",
            });
        }
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }
    Ok(())
}

fn is_valid_json_number(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut pos = 0;
    parse_number(bytes, &mut pos).is_ok() && pos == bytes.len()
}

fn unescape_pointer_segment(segment: &str) -> Option<Cow<'_, str>> {
    if !segment.contains('~') {
        return Some(Cow::Borrowed(segment));
    }
    let mut escapes = segment.split('~');
    escapes.next();
    if escapes.any(|part| !part.starts_with(['0', '1'])) {
        return None;
    }
    Some(Cow::Owned(segment.replace("~1", "/").replace("~0", "~")))
}

fn parse_pointer_index(segment: &str) -> Option<usize> {
    if segment.is_empty()
        || (segment.len() > 1 && segment.starts_with('0'))
        || !segment.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    segment.parse().ok()
}

fn unescape_json_string(raw_quoted: &str) -> Option<Cow<'_, str>> {
    let inner = raw_quoted.strip_prefix('"')?.strip_suffix('"')?;
    if !inner.contains('\\') {
        return Some(Cow::Borrowed(inner));
    }
    let bytes = inner.as_bytes();
    let mut out = String::with_capacity(inner.len());
    let mut pos = 0;
    let mut chunk_start = 0;
    while pos < bytes.len() {
        if bytes[pos] != b'\\' {
            pos += 1;
            continue;
        }
        out.push_str(&inner[chunk_start..pos]);
        pos += 1;
        match *bytes.get(pos)? {
            b'"' => {
                out.push('"');
                pos += 1;
            }
            b'\\' => {
                out.push('\\');
                pos += 1;
            }
            b'/' => {
                out.push('/');
                pos += 1;
            }
            b'b' => {
                out.push('\u{0008}');
                pos += 1;
            }
            b'f' => {
                out.push('\u{000C}');
                pos += 1;
            }
            b'n' => {
                out.push('\n');
                pos += 1;
            }
            b'r' => {
                out.push('\r');
                pos += 1;
            }
            b't' => {
                out.push('\t');
                pos += 1;
            }
            b'u' => {
                pos += 1;
                let code = parse_hex4(bytes, &mut pos).ok()?;
                let ch = if (0xD800..=0xDBFF).contains(&code) {
                    if bytes.get(pos..pos + 2) != Some(b"\\u") {
                        return None;
                    }
                    pos += 2;
                    let low = parse_hex4(bytes, &mut pos).ok()?;
                    let scalar = 0x10000 + ((((code as u32) - 0xD800) << 10) | ((low as u32) - 0xDC00));
                    char::from_u32(scalar)?
                } else {
                    char::from_u32(code as u32)?
                };
                out.push(ch);
            }
            _ => return None,
        }
        chunk_start = pos;
    }
    out.push_str(&inner[chunk_start..]);
    Some(Cow::Owned(out))
}

fn lookup_object_field<'a>(object_text: &'a str, target_key: &str) -> Option<&'a str> {
    let bytes = object_text.as_bytes();
    let mut pos = 1; // '{'
    skip_ws(bytes, &mut pos);
    if bytes.get(pos) == Some(&b'}') {
        return None;
    }
    let mut found = None;
    loop {
        let key_start = pos;
        parse_string(bytes, &mut pos).ok()?;
        let key_raw = &object_text[key_start..pos];
        skip_ws(bytes, &mut pos);
        if bytes.get(pos) != Some(&b':') {
            return None;
        }
        pos += 1;
        let (val_start, val_end) = parse_value(bytes, &mut pos, 0).ok()?;
        if unescape_json_string(key_raw)?.as_ref() == target_key {
            found = Some(&object_text[val_start..val_end]);
        }
        skip_ws(bytes, &mut pos);
        match bytes.get(pos) {
            Some(&b',') => {
                pos += 1;
                skip_ws(bytes, &mut pos);
            }
            Some(&b'}') => return found,
            _ => return None,
        }
    }
}

fn lookup_array_element<'a>(array_text: &'a str, target_index: usize) -> Option<&'a str> {
    let bytes = array_text.as_bytes();
    let mut pos = 1; // '['
    skip_ws(bytes, &mut pos);
    if bytes.get(pos) == Some(&b']') {
        return None;
    }
    let mut index = 0usize;
    loop {
        let (val_start, val_end) = parse_value(bytes, &mut pos, 0).ok()?;
        if index == target_index {
            return Some(&array_text[val_start..val_end]);
        }
        index += 1;
        skip_ws(bytes, &mut pos);
        match bytes.get(pos) {
            Some(&b',') => pos += 1,
            Some(&b']') => return None,
            _ => return None,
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
    fn duplicate_keys_escaped_keys_and_surrogate_pairs_resolve_accurately() {
        let raw = RawPayload::new(
            br#"{"k":1,"k":2,"\uD83D\uDE00":"99.9900","bad_num":"01","neg_big":-9223372036854775809}"#,
        );
        let json = raw.json().unwrap();
        assert_eq!(json.pointer("/k").unwrap().lexeme(), "2");
        assert_eq!(
            json.pointer("/\u{1F600}")
                .unwrap()
                .decimal_lexeme()
                .as_deref(),
            Some("99.9900")
        );
        assert!(json.pointer("/bad_num").unwrap().decimal_lexeme().is_none());
        assert_eq!(
            json.pointer("/neg_big")
                .unwrap()
                .decimal_lexeme()
                .as_deref(),
            Some("-9223372036854775809")
        );
    }

    #[test]
    fn rejects_invalid_json_and_invalid_utf8_without_altering_bytes() {
        let raw = RawPayload::new(b"\"\xff\"");
        assert!(raw.as_utf8().is_err());
        assert!(raw.json().is_err());
        assert_eq!(raw.bytes(), b"\"\xff\"");
        for malformed in [
            &b"{\"id\":1} true"[..],
            &b"{\"id\":01}"[..],
            &b"{\"id\":1.}"[..],
            &b"{\"id\":1e}"[..],
            &b"\"\\uD800\""[..],
            &b"\"\\uDC00\""[..],
            &b"\"raw\nnewline\""[..],
            &b" \xEF\xBB\xBF{\"bom\":1}"[..],
            &b"\xEF\xBB\xBF\xEF\xBB\xBF{\"bom\":1}"[..],
        ] {
            assert!(RawPayload::new(malformed).json().is_err(), "{malformed:?}");
        }
    }
}
