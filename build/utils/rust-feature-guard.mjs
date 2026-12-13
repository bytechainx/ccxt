#!/usr/bin/env node
/**
 * [INPUT]: 依赖 node:fs、node:path、node:url；只读扫描 rust/ 下各 Cargo.toml 与 ccxt-base/src/exchanges/mod.rs。
 * [OUTPUT]: 导出 CORE_VENUE_CRATES 与 auditRustFeatureGuards(rootDir)；CLI 退出码 0 通过、1 发现违规。
 * [POS]: build/utils/ 下的 Rust 按需编译与显式 feature 集合静态硬门禁，防止 default=["all"] 或单 crate 退化回流。
 * [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { CORE_VENUE_CRATES } from './rust-registries.mjs';

export { CORE_VENUE_CRATES };

const EMPTY_DEFAULT_MANIFESTS = [
    'rust/ccxt/Cargo.toml',
    'rust/ccxt-base/Cargo.toml',
    'rust/ccxt-pro/Cargo.toml',
    'rust/ccxt-prediction/Cargo.toml',
    ...CORE_VENUE_CRATES.map(c => `${c.dir}/Cargo.toml`),
];

function readSection(tomlText, sectionHeader) {
    const lines = tomlText.split(/\r?\n/);
    let inSection = false;
    const out = [];
    for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed.startsWith('[')) {
            inSection = trimmed === `[${sectionHeader}]`;
            continue;
        }
        if (inSection) out.push(line);
    }
    return out.join('\n');
}

function readTomlArrayField(sectionText, fieldName) {
    const re = new RegExp(`^\\s*${fieldName}\\s*=\\s*\\[([\\s\\S]*?)\\]`, 'm');
    const match = sectionText.match(re);
    if (!match) return null;
    const items = [];
    const strRe = /"([^"]+)"/g;
    let m;
    while ((m = strRe.exec(match[1])) !== null) items.push(m[1]);
    return items;
}

export function auditRustFeatureGuards(rootDir = process.cwd()) {
    const findings = [];
    const read = (rel) => {
        const full = path.join(rootDir, rel);
        if (!fs.existsSync(full)) {
            findings.push(`${rel}: missing required file`);
            return null;
        }
        return fs.readFileSync(full, 'utf8');
    };

    // 1. Every library / split venue crate MUST have `default = []`.
    for (const rel of EMPTY_DEFAULT_MANIFESTS) {
        const text = read(rel);
        if (text === null) continue;
        const features = readSection(text, 'features');
        const def = readTomlArrayField(features, 'default');
        if (def === null) {
            findings.push(`${rel}: missing explicit [features] default = []`);
        } else if (def.length > 0) {
            findings.push(`${rel}: [features] default must be empty ([]), found [${def.join(', ')}]`);
        }
    }

    // 2. Workspace default-members MUST exclude `tests` and include split venue crates.
    const rootToml = read('rust/Cargo.toml');
    if (rootToml !== null) {
        const ws = readSection(rootToml, 'workspace');
        const defaultMembers = readTomlArrayField(ws, 'default-members');
        if (defaultMembers === null) {
            findings.push('rust/Cargo.toml: missing [workspace] default-members excluding "tests"');
        } else {
            if (defaultMembers.includes('tests')) {
                findings.push('rust/Cargo.toml: default-members must not include "tests"');
            }
            for (const c of CORE_VENUE_CRATES) {
                const relMember = c.dir.replace(/^rust\//, '');
                if (!defaultMembers.includes(relMember)) {
                    findings.push(`rust/Cargo.toml: default-members missing split crate "${relMember}"`);
                }
            }
        }
    }

    // 3. `rust/tests/Cargo.toml` MUST use `default-features = false` for ccxt/ccxt-pro/ccxt-prediction.
    const testsToml = read('rust/tests/Cargo.toml');
    if (testsToml !== null) {
        const deps = readSection(testsToml, 'dependencies');
        for (const dep of ['ccxt', 'ccxt-pro', 'ccxt-prediction']) {
            const lineRe = new RegExp(`^\\s*${dep}\\s*=\\s*\\{[^}]*\\}`, 'm');
            const m = deps.match(lineRe);
            if (!m) {
                findings.push(`rust/tests/Cargo.toml: missing dependency "${dep}"`);
            } else if (!/default-features\s*=\s*false/.test(m[0])) {
                findings.push(`rust/tests/Cargo.toml: dependency "${dep}" must set default-features = false`);
            }
        }
    }

    // 4. `ccxt-base` MUST wire every core venue crate as an optional dep and re-export it (never `pub mod`).
    const baseToml = read('rust/ccxt-base/Cargo.toml');
    const baseDeps = baseToml !== null ? readSection(baseToml, 'dependencies') : '';
    const baseFeatures = baseToml !== null ? readSection(baseToml, 'features') : '';
    const baseMod = read('rust/ccxt-base/src/exchanges/mod.rs') ?? '';
    for (const c of CORE_VENUE_CRATES) {
        const depRe = new RegExp(`^\\s*${c.crateName}\\s*=\\s*\\{[^}]*optional\\s*=\\s*true[^}]*\\}`, 'm');
        if (baseToml !== null && !depRe.test(baseDeps)) {
            findings.push(`rust/ccxt-base/Cargo.toml: missing optional dependency "${c.crateName}"`);
        }
        for (const v of c.venues) {
            const featRe = new RegExp(`^\\s*${v}\\s*=\\s*\\[[^\\]]*"${c.crateName}/${v}"`, 'm');
            if (baseToml !== null && !featRe.test(baseFeatures)) {
                findings.push(`rust/ccxt-base/Cargo.toml: feature "${v}" must forward to "${c.crateName}/${v}"`);
            }
            const inlineModRe = new RegExp(`^\\s*pub\\s+mod\\s+${v}\\s*;`, 'm');
            if (inlineModRe.test(baseMod)) {
                findings.push(`rust/ccxt-base/src/exchanges/mod.rs: "${v}" must re-export from ${c.rustName}, not inline "pub mod ${v};"`);
            }
            const reexportRe = new RegExp(`^\\s*pub\\s+use\\s+${c.rustName}::exchanges::${v}\\s*;`, 'm');
            if (baseMod && !reexportRe.test(baseMod)) {
                findings.push(`rust/ccxt-base/src/exchanges/mod.rs: missing "pub use ${c.rustName}::exchanges::${v};"`);
            }
        }
    }

    return findings;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const findings = auditRustFeatureGuards(process.cwd());
    if (findings.length === 0) {
        console.log('rust-feature-guard: PASS (0 findings)');
        process.exit(0);
    }
    for (const f of findings) console.error(`FAIL: ${f}`);
    process.exit(1);
}
