import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { auditRustFeatureGuards } from '../utils/rust-feature-guard.mjs';

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');

test('repository passes rust-feature-guard invariants', () => {
    const findings = auditRustFeatureGuards(REPO_ROOT);
    assert.deepEqual(findings, []);
});

test('rust-feature-guard catches default=["all"], tests in default-members, and inline core venue mod', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-feature-guard-'));
    try {
        const write = (rel, text) => {
            const full = path.join(tmp, rel);
            fs.mkdirSync(path.dirname(full), { recursive: true });
            fs.writeFileSync(full, text, 'utf8');
        };
        write('rust/Cargo.toml', '[workspace]\nmembers = ["ccxt", "tests"]\ndefault-members = ["ccxt", "tests"]\n');
        write('rust/ccxt/Cargo.toml', '[features]\ndefault = ["all"]\n');
        write('rust/ccxt-base/Cargo.toml', '[features]\ndefault = []\nbinance = []\n[dependencies]\n');
        write('rust/ccxt-pro/Cargo.toml', '[features]\ndefault = ["all"]\n');
        write('rust/ccxt-prediction/Cargo.toml', '[features]\ndefault = []\n');
        write('rust/tests/Cargo.toml', '[dependencies]\nccxt = { path = "../ccxt" }\nccxt-pro = { path = "../ccxt-pro", default-features = false }\nccxt-prediction = { path = "../ccxt-prediction", default-features = false }\n');
        write('rust/ccxt-base/src/exchanges/mod.rs', 'pub mod binance;\n');
        for (const family of ['binance', 'okx', 'hyperliquid', 'coinbase']) {
            write(`rust/venues/${family}/Cargo.toml`, '[features]\ndefault = []\n');
        }
        const findings = auditRustFeatureGuards(tmp);
        assert.ok(findings.some(f => f.includes('rust/ccxt/Cargo.toml') && f.includes('default must be empty')));
        assert.ok(findings.some(f => f.includes('rust/ccxt-pro/Cargo.toml') && f.includes('default must be empty')));
        assert.ok(findings.some(f => f.includes('rust/Cargo.toml') && f.includes('must not include "tests"')));
        assert.ok(findings.some(f => f.includes('rust/tests/Cargo.toml') && f.includes('default-features = false')));
        assert.ok(findings.some(f => f.includes('rust/ccxt-base/src/exchanges/mod.rs') && f.includes('pub mod binance')));
    } finally {
        fs.rmSync(tmp, { recursive: true, force: true });
    }
});
