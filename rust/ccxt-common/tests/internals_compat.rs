//! [INPUT]: 依赖 ccxt-common 公开的 exchange::Internals 结构体
//! [OUTPUT]: 从外部 crate 边界验证 Internals 全公开字段结构体字面量构造兼容性
//! [POS]: 防止私有字段破坏既有 Rust 接口源码兼容性的集成测试
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use ccxt_common::exchange::Internals;

#[test]
fn internals_struct_update_syntax_remains_source_compatible() {
    let internals = Internals {
        last_rest_ts: 1,
        ..Default::default()
    };
    assert_eq!(internals.last_rest_ts, 1);
    assert!(internals.http_client.is_none());
    assert!(internals.http_client_validates_ssl);
}
