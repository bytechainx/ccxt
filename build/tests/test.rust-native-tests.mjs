import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { needsRustNativeTests } from '../utils/rust-native-tests.mjs';

test('runtime, generator, shared base and dependency changes select native tests', () => {
    for (const file of [
        'rust/ccxt-common/src/exchange.rs', 'rust/ccxt-common/src/value.rs',
        'rust/ccxt-base/src/exchange.rs', 'rust/ccxt-base/src/value.rs',
        'rust/ccxt-base/tests/regression.rs', 'rust/ccxt-base/Cargo.toml',
        'rust/ccxt-common/Cargo.toml', 'rust/venues/binance/Cargo.toml',
        'rust/venues/okx/src/lib.rs',
        'rust/Cargo.toml', 'rust/Cargo.lock', 'ts/src/base/ws/Cache.ts',
        'build/rustTranspiler.ts',
        'build/rustFutureGenerator.ts', 'build/rust/helpers/new-pass.mjs',
        'build/granular-rust-build.ts', 'build/cache-remove-call.js',
        'package.json', 'package-lock.json', '.gitlab-ci.yml',
        'build/utils/rust-native-tests.mjs', 'build/tests/test.rust-native-tests.mjs',
        'build/utils/rust-feature-guard.mjs', 'build/utils/rust-registries.mjs',
        'build/utils/rust-ci-scope.mjs', 'build/utils/ti-rust.sh',
    ]) assert.equal(needsRustNativeTests([file]), true, file);
});

test('Pro tests and the Pro manifest select native tests', () => {
    assert.equal(needsRustNativeTests(['rust/ccxt-pro/tests/binance_d7_negatives_ws.rs']), true);
    assert.equal(needsRustNativeTests(['rust/ccxt-pro/Cargo.toml']), true);
});

test('gitlab pipeline runs native rust checks, clippy and regression tests', () => {
    const pipeline = fs.readFileSync(new URL('../../.gitlab-ci.yml', import.meta.url), 'utf8');
    const selectorsJob = pipeline.split(/^ci-selectors-and-guards:\s*\n/m)[1]?.split(/\n[a-z0-9_-]+:\s*\n/)[0];
    assert.ok(selectorsJob, 'ci-selectors-and-guards job must exist');
    assert.match(selectorsJob, /node --test build\/tests\/test\.pre-push\.mjs build\/tests\/test\.rust-native-tests\.mjs/);
    assert.match(selectorsJob, /node --test build\/tests\/test\.rust-feature-guard\.mjs build\/tests\/test\.rust-ci-scope\.mjs/);
    assert.match(selectorsJob, /node build\/utils\/rust-feature-guard\.mjs/);

    const rustVerifyJob = pipeline.split(/^rust-verify:\s*\n/m)[1]?.split(/\n[a-z0-9_-]+:\s*\n/)[0];
    assert.ok(rustVerifyJob, 'rust-verify job must exist');
    assert.match(rustVerifyJob, /^\s+stage:\s*test\b/m);
    assert.match(rustVerifyJob, /cargo fetch --manifest-path rust\/Cargo\.toml --locked/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt-common\/Cargo\.toml/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt-base\/Cargo\.toml --no-default-features/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt\/Cargo\.toml --no-default-features/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt-pro\/Cargo\.toml --no-default-features/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt-prediction\/Cargo\.toml --no-default-features/);
    assert.match(rustVerifyJob, /cargo clippy --locked --manifest-path rust\/ccxt-common\/Cargo\.toml -- -D warnings/);
    assert.match(rustVerifyJob, /cargo clippy --locked --manifest-path rust\/ccxt-base\/Cargo\.toml --no-default-features --features engine,binance,binanceusdm,binancecoinm -- -D warnings/);
    assert.match(rustVerifyJob, /cargo clippy --locked --manifest-path rust\/ccxt-pro\/Cargo\.toml --no-default-features --features binance,binanceusdm,binancecoinm -- -D warnings/);
    assert.match(rustVerifyJob, /cargo test --locked --jobs 4 --manifest-path rust\/ccxt-common\/Cargo\.toml/);
    assert.match(rustVerifyJob, /cargo test --locked --jobs 4 --manifest-path rust\/ccxt-base\/Cargo\.toml --no-default-features --features engine,binance,binanceusdm,binancecoinm/);
    assert.match(rustVerifyJob, /cargo test --locked --jobs 4 --manifest-path rust\/ccxt-pro\/Cargo\.toml --no-default-features --features binance,binanceusdm,binancecoinm --test binance_raw_ws --test binance_d7_negatives_ws/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt\/Cargo\.toml --no-default-features --features core-venues/);
    assert.match(rustVerifyJob, /cargo check --locked --manifest-path rust\/ccxt-pro\/Cargo\.toml --no-default-features --features core-venues/);
});

test('ordinary exchange, generated venue and documentation changes stay scoped', () => {
    assert.equal(needsRustNativeTests([]), false);
    assert.equal(needsRustNativeTests([
        'ts/src/bingx.ts', 'ts/src/pro/bingx.ts',
        'ts/src/test/static/ws/bingx.json', 'rust/ccxt-pro/src/pro/bingx.rs',
        'rust/ccxt-base/README.md', 'build/javaTranspiler.ts',
    ]), false);
});

test('a mixed PR still selects native tests', () => {
    assert.equal(needsRustNativeTests(['ts/src/bingx.ts', 'rust/ccxt-base/src/value.rs']), true);
});

test('the CLI includes deleted runtime files in the comparison', () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-rust-native-'));
    try {
        const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };
        const git = (...args) => execFileSync('git', ['-c', 'core.hooksPath=/dev/null', ...args], { cwd: root, env, stdio: 'pipe' });
        git('init');
        git('config', 'user.name', 'CI Test');
        git('config', 'user.email', 'ci@example.invalid');
        fs.mkdirSync(path.join(root, 'rust/ccxt-base/src'), { recursive: true });
        const file = path.join(root, 'rust/ccxt-base/src/old.rs');
        fs.writeFileSync(file, '// old\n');
        git('add', '.');
        git('commit', '-m', 'baseline');
        const script = fileURLToPath(new URL('../utils/rust-native-tests.mjs', import.meta.url));
        // Missing history must fail, not silently report that tests can be skipped.
        assert.throws(() => execFileSync(process.execPath, [script], { cwd: root, env, stdio: 'pipe' }));
        fs.unlinkSync(file);
        git('add', '-u');
        git('commit', '-m', 'remove runtime file');
        assert.equal(execFileSync(process.execPath, [script], { cwd: root, env, encoding: 'utf8' }), 'enabled=true\n');
    } finally {
        fs.rmSync(root, { recursive: true, force: true });
    }
});
