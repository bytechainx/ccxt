// [INPUT]: 依赖 Rust 原生测试选择器、Git 与 GitLab CI 配置
// [OUTPUT]: 校验触发范围、Selector 归档及原生测试、Clippy 的 CI 命令
// [POS]: build/tests 中的 Rust 原生 CI 回归测试
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { needsRustNativeTests } from '../utils/rust-native-tests.mjs';

test('runtime, generator, shared base and dependency changes select native tests', () => {
    for (const file of [
        'rust/unknown.rs', 'rust/tests/exchange/new_test.rs',
        'rust/ccxt-common/src/exchange.rs', 'rust/ccxt-common/src/value.rs',
        'rust/ccxt-base/src/exchange.rs', 'rust/ccxt-base/src/value.rs',
        'rust/ccxt-base/tests/regression.rs', 'rust/ccxt-base/Cargo.toml',
        'rust/ccxt-common/Cargo.toml', 'rust/venues/binance/Cargo.toml',
        'rust/venues/okx/src/lib.rs', 'rust/venues-pro/binance/src/lib.rs',
        'rust/ccxt-pro/src/lib.rs', 'rust/ccxt-pro/Cargo.toml', 'rust/ccxt-pro/src/pro/bingx.rs',
        'rust/ccxt-pro/tests/binance_raw_ws.rs', 'rust/ccxt-pro/tests/binance_d7_negatives_ws.rs',
        'rust/ccxt-pro/tests/binance_d7_ws_extended.rs',
        'rust/ccxt/src/lib.rs', 'rust/ccxt-prediction/src/lib.rs',
        'rust/Cargo.toml', 'rust/Cargo.lock', 'ts/src/base/ws/Cache.ts', 'ts/src/test/base/fixtures/orderRouter.json',
        'build/rustTranspiler.ts',
        'build/rustFutureGenerator.ts', 'build/rust/helpers/new-pass.mjs',
        'build/granular-rust-build.ts', 'build/cache-remove-call.js',
        'package.json', 'package-lock.json', '.gitlab-ci.yml',
        'build/utils/rust-native-tests.mjs', 'build/tests/test.rust-native-tests.mjs',
        'build/utils/rust-feature-guard.mjs', 'build/utils/rust-registries.mjs',
        'build/utils/rust-ci-scope.mjs', 'build/utils/ti-rust.sh',
        'build/utils/ccxt-ci-coverage-report.mjs', 'build/tests/test.ccxt-ci-coverage-report.mjs',
    ]) assert.equal(needsRustNativeTests([file]), true, file);
});

test('new Rust and CI helpers in build/utils select native tests', () => {
    for (const file of [
        'build/utils/ccxt-ci-expected-coverage.json', 'build/utils/new-rust-tool.mjs',
        'build/utils/ci/helpers/prepare.mjs', 'build/utils/validate-ci.sh',
    ]) assert.equal(needsRustNativeTests([file]), true, file);
});

const pipeline = fs.readFileSync(new URL('../../.gitlab-ci.yml', import.meta.url), 'utf8');
const job = name => pipeline.match(new RegExp(`^${name}:\\s*\\n((?:[ \\t].*\\n|\\n)*)`, 'm'))?.[1];

test('selector jobs validate the read-only archive independently of checkout permissions', () => {
    const selectorsJob = job('ci-selectors-and-guards');
    assert.ok(selectorsJob, 'ci-selectors-and-guards job must exist');
    assert.match(selectorsJob, /^    GIT_CHECKOUT: "false"$/m);
    assert.match(selectorsJob, /git ls-tree -r --name-only "\$CI_COMMIT_SHA" -- \.github\/workflows/);
    const archive = selectorsJob.replace(/[ \t]*\\\n[ \t]*/g, ' ')
        .match(/^      git archive "\$CI_COMMIT_SHA" -- (.+) \| tar -x -C "\$WORK_TMP\/repo"$/m);
    assert.ok(archive, 'selector archive must use the commit SHA and explicit paths');
    assert.deepEqual(archive[1].split(/\s+/), [
        '.gitlab-ci.yml',
        '.git-templates/hooks/pre-push',
        'build',
        'package.json',
        'rust/Cargo.toml',
        "'rust/*/Cargo.toml'",
        'rust/ccxt-base/src/exchanges/mod.rs',
    ]);
    assert.match(selectorsJob, /git archive "\$CI_COMMIT_SHA"[\s\S]*chmod -R a-w "\$WORK_TMP\/repo"[\s\S]*as_selector find \./);
    assert.match(selectorsJob, /node --test build\/tests\/test\.pre-push\.mjs build\/tests\/test\.rust-native-tests\.mjs build\/tests\/test\.ccxt-ci-coverage-report\.mjs/);
    assert.match(selectorsJob, /node --test build\/tests\/test\.rust-feature-guard\.mjs build\/tests\/test\.rust-ci-scope\.mjs/);
    assert.match(selectorsJob, /node build\/utils\/rust-feature-guard\.mjs/);
});

test('gitlab pipeline runs native rust checks, clippy and regression tests', () => {
    const rustVerifyJob = job('rust-verify');
    assert.ok(rustVerifyJob, 'rust-verify job must exist');
    assert.match(rustVerifyJob, /^\s+stage:\s*test\b/m);
    assert.match(rustVerifyJob, /cargo fetch --locked --manifest-path rust\/Cargo\.toml/);
    assert.match(rustVerifyJob, /cargo_offline fmt --manifest-path rust\/Cargo\.toml --all -- --check/);
    assert.match(rustVerifyJob, /cargo_offline check --locked --manifest-path rust\/ccxt-common\/Cargo\.toml/);
    assert.match(rustVerifyJob, /for pkg in ccxt-base ccxt ccxt-pro ccxt-prediction; do/);
    assert.match(rustVerifyJob, /cargo_offline check --locked --manifest-path "rust\/\$pkg\/Cargo\.toml" --no-default-features/);
    assert.match(rustVerifyJob, /common=\(--locked --manifest-path rust\/ccxt-common\/Cargo\.toml\)/);
    assert.match(rustVerifyJob, /base=\(--locked --manifest-path rust\/ccxt-base\/Cargo\.toml --no-default-features --features "engine,\$binance_features"\)/);
    assert.match(rustVerifyJob, /pro=\(--locked --manifest-path rust\/ccxt-pro\/Cargo\.toml --no-default-features --features "\$binance_features"\)/);
    assert.match(rustVerifyJob, /cargo_offline clippy "\$\{common\[@\]\}" -- -D warnings/);
    assert.match(rustVerifyJob, /cargo_offline clippy "\$\{base\[@\]\}" -- -D warnings/);
    assert.match(rustVerifyJob, /cargo_offline clippy "\$\{pro\[@\]\}" -- -D warnings/);
    assert.match(rustVerifyJob, /nextest_suite ccxt-common "\$\{common\[@\]\}"/);
    assert.match(rustVerifyJob, /nextest_suite ccxt-base "\$\{base\[@\]\}"/);
    assert.match(rustVerifyJob, /nextest_suite ccxt-pro "\$\{pro\[@\]\}" --test binance_raw_ws --test binance_d7_negatives_ws --test binance_d7_ws_extended\b/);
    assert.match(rustVerifyJob, /doctests ccxt-common "\$\{common\[@\]\}"/);
    assert.match(rustVerifyJob, /doctests ccxt-base "\$\{base\[@\]\}"/);
    assert.match(rustVerifyJob, /for pkg in ccxt ccxt-pro; do/);
    assert.match(rustVerifyJob, /cargo_offline check --locked --manifest-path "rust\/\$pkg\/Cargo\.toml" --no-default-features --features core-venues/);
    assert.match(rustVerifyJob, /sccache-host-broker\.mjs --bridge/);
    assert.match(rustVerifyJob, /as_rust nobody nogroup true node --input-type=module[\s\S]*method: "HEAD"[\s\S]*\[200, 404\]/);
    assert.match(rustVerifyJob, /SCCACHE_REGION="\$\{SCCACHE_REGION:-us-east-1\}"/);
    assert.match(rustVerifyJob, /cleanup_rust_verify\(\)[\s\S]*sccache --stop-server[\s\S]*trap cleanup_rust_verify EXIT/);
    assert.match(rustVerifyJob, /cargo fetch --locked[\s\S]*cp -R "\$WORK_TMP\/cargo\/registry\/cache\/\." "\$cache_dir\/"[\s\S]*chown -R nobody:nogroup/);
    assert.match(rustVerifyJob, /git ls-tree -rz --name-only "\$CI_COMMIT_SHA"/);
    assert.match(rustVerifyJob, /find "\$WORK_TMP\/repo" -name \.cargo -print -quit/);
    assert.match(rustVerifyJob, /umask 022[\s\S]*install -d -o root -g daemon -m 0750 "\$WORK_TMP\/evidence"[\s\S]*install -d -o daemon -g daemon -m 0700 "\$WORK_TMP\/report"/);
    assert.match(rustVerifyJob, /chgrp daemon "\$WORK_TMP\/evidence\/"\*[\s\S]*chmod 0640 "\$WORK_TMP\/evidence\/"\*/);
    assert.match(rustVerifyJob, /rust\/venues\/\*\/src\/exchanges\/\*\*[\s\S]*rust\/ccxt\/src\/lib\.rs[\s\S]*rust\/tests\/exchange\/\*\*/);
    assert.match(rustVerifyJob, /CCXT_RUSTFMT_ALL_ENFORCED[\s\S]*cargo_format_mode=workspace_all[\s\S]*cargo_format_mode=changed_handwritten_ratchet/);
    assert.match(rustVerifyJob, /rustfmt --edition 2021 --config-path[^\n]*\n\s*--config skip_children=true --check/);

    for (const [file, variable] of [['ccxt-ci-coverage-report.mjs', 'report_script'], ['ccxt-ci-expected-coverage.json', 'baseline']]) {
        const contents = fs.readFileSync(new URL(`../utils/${file}`, import.meta.url));
        const [pinnedHash] = rustVerifyJob.split('\n').find(line => line.endsWith(`  $${variable}`)).trim().split(/\s+/);
        assert.equal(pinnedHash, createHash('sha256').update(contents).digest('hex'));
    }
    assert.match(rustVerifyJob, /WORK_TMP=\/tmp\/ccxt-rust-verify\n\s*mkdir -m 0755 -- "\$WORK_TMP" \|\| exit 1/);
    assert.match(rustVerifyJob, /artifacts:\n\s+when: always[\s\S]*- ccxt-ci-evidence\.json/);
});

test('Nightly only runs on trusted protected schedules and reuses Rust isolation', () => {
    const nightly = job('nightly-all-venues-and-transpiler');
    assert.ok(nightly);
    assert.match(nightly, /^\s+tags: \[ci-ccxt-trusted\]$/m);
    assert.match(nightly, /rules:\n\s+- if: '\$GIT_GOV_MIRROR_SYNC == "true"'\n\s+when: never\n\s+- if: '\$CI_PIPELINE_SOURCE == "schedule" && \$CI_TRUST_LEVEL == "trusted" && \$CI_COMMIT_REF_PROTECTED == "true"'\n\s+when: on_success\n\s+- when: never\n\s+cache:/);
    assert.match(nightly, /^\s+- \*ccxt-rust-prepare$/m);
    assert.match(nightly, /ccxt_tests\/all-venues,ccxt-base\/engine/);
    assert.match(nightly, /cargo_offline build "\$\{all_venues\[@\]\}" --bin ti-rust[\s\S]*--offline-fixtures/);
    assert.match(nightly, /build\/tests\/transpiler\.test\.ts/);
    assert.match(nightly, /artifacts:\n\s+when: always[\s\S]*- ccxt-nightly-coverage\.json/);
});

test('audit checks a fresh offline snapshot and job changes use aligned baselines', () => {
    const mcpJob = job('mcp-test');
    const rustAuditJob = job('rust-audit');
    const ruleLines = (jobScript, field) => jobScript.match(new RegExp(`^\\s*-?\\s*${field}: .+$`, 'gm'));
    assert.deepEqual(ruleLines(rustAuditJob, 'if'), ruleLines(mcpJob, 'if'));
    assert.deepEqual(ruleLines(rustAuditJob, 'compare_to'), ["        compare_to: '$GIT_GOV_BASE_SHA'"]);
    assert.deepEqual(ruleLines(rustAuditJob, 'compare_to'), ruleLines(mcpJob, 'compare_to'));
    const fallback = "    - if: '$CI_PIPELINE_SOURCE =~ /^(push|merge_request_event|api|trigger)$/ && ($GIT_GOV_BASE_SHA == null || $GIT_GOV_BASE_SHA !~ /^[0-9a-f]{40}$/ || $GIT_GOV_BASE_SHA == \"0000000000000000000000000000000000000000\")'";
    for (const selectedJob of [mcpJob, rustAuditJob]) {
        assert.ok(selectedJob.match(/^  rules:\n([\s\S]*?)^  script:/m)?.[1].endsWith(`${fallback}\n`));
    }
    assert.doesNotMatch(rustAuditJob + mcpJob, /CI_COMMIT_BEFORE_SHA|CI_DEFAULT_BRANCH/);
    assert.match(rustAuditJob, /GIT_STRATEGY: clone\n\s+GIT_DEPTH: "2"\n\s+GIT_FETCH_EXTRA_FLAGS: --no-tags/);
    assert.match(mcpJob, /platform: linux\/amd64[\s\S]*prefix: "\$\{CI_TRUST_LEVEL\}-mcp-npm-v2-linux-x64-\$\{CI_PROJECT_PATH_SLUG\}"/);
    assert.match(rustAuditJob, /paths:\s*- "rust\/Cargo\.lock"\s*- "rust\/\*\*\/Cargo\.toml"\s*- "\.gitlab-ci\.yml"/);
    assert.match(rustAuditJob, /setpriv --reuid=nobody[^\n]*--bounding-set=-all[^\n]*\n\s*env -i/);
    assert.match(rustAuditJob, /as_audit \/usr\/local\/libexec\/sync-rustsec-advisory-db\.sh[\s\S]*--check-freshness --mirror-root \/var\/cache\/ci-rustsec --max-age-hours 24\)" \|\| exit 1/);
    assert.equal(rustAuditJob.match(/cargo audit[^\n]*/g)?.join('\n'), 'cargo audit --file "$lockfile" --no-fetch --db "$db_snapshot"');
    assert.match(mcpJob, /npm ci --ignore-scripts[\s\S]*cp -R "\$WORK_TMP\/npm-cache\/\." "\$cache_dir\/"[\s\S]*npm run build/);
    assert.doesNotMatch(job('subrepo-evidence-gate') ?? '', /^\s+needs:/m);
});

test('ordinary TypeScript exchange and documentation changes stay scoped', () => {
    assert.equal(needsRustNativeTests([]), false);
    assert.equal(needsRustNativeTests([
        'ts/src/bingx.ts', 'ts/src/pro/bingx.ts', 'ts/src/test/static/ws/bingx.json',
        'rust/ccxt-base/README.md', 'rust/ccxt-pro/src/README.md',
        'rust/ccxt/CONTRIBUTING.md', 'rust/ccxt-prediction/README.md',
        'rust/venues/okx/README.md', 'rust/venues-pro/binance/README.md',
        'build/javaTranspiler.ts',
    ]), false);
});

test('a mixed PR still selects native tests', () => {
    assert.equal(needsRustNativeTests(['ts/src/bingx.ts', 'rust/ccxt-base/src/value.rs']), true);
});

test('the CLI includes deleted runtime files and accepts an explicit base..head comparison', () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-rust-native-'));
    try {
        const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', CI_COMMIT_BEFORE_SHA: '' };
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
        const runWithEnv = (overrides, ...args) => execFileSync(process.execPath, [script, ...args], {
            cwd: root, env: { ...env, ...overrides }, encoding: 'utf8', stdio: 'pipe',
        });
        const run = (...args) => runWithEnv({}, ...args);
        assert.throws(() => run());
        assert.equal(runWithEnv({ CI_COMMIT_BEFORE_SHA: '0'.repeat(40) }), 'enabled=true\n');
        const baseline = git('rev-parse', 'HEAD').toString().trim();
        fs.unlinkSync(file);
        git('add', '-u');
        git('commit', '-m', 'remove runtime file');
        assert.equal(run(), 'enabled=true\n');
        const removed = git('rev-parse', 'HEAD').toString().trim();
        fs.writeFileSync(path.join(root, 'README.md'), 'docs only\n');
        git('add', '.');
        git('commit', '-m', 'docs');
        assert.equal(run(), 'enabled=false\n');
        assert.equal(run(`${baseline}..${removed}`), 'enabled=true\n');
        assert.equal(run(`${baseline}..HEAD`), 'enabled=true\n');
        assert.throws(() => run(`${baseline}...HEAD`));
        assert.throws(() => run('missing..HEAD'));
        const docs = git('rev-parse', 'HEAD').toString().trim();
        git('switch', '--detach', removed);
        git('commit', '--allow-empty', '-m', 'divergent history');
        const divergent = git('rev-parse', 'HEAD').toString().trim();
        assert.equal(run(`${divergent}..${docs}`), 'enabled=true\n');
        assert.equal(runWithEnv({ CI_COMMIT_BEFORE_SHA: divergent }, `${removed}..${docs}`), 'enabled=true\n');
        assert.equal(runWithEnv({ CI_COMMIT_BEFORE_SHA: '1'.repeat(40) }, `${removed}..${docs}`), 'enabled=true\n');

        git('switch', '--detach', docs);
        fs.symlinkSync('README.md', path.join(root, 'linked.md'));
        git('add', 'linked.md');
        git('commit', '-m', 'add symlink');
        const symlink = git('rev-parse', 'HEAD').toString().trim();
        assert.equal(run(), 'enabled=true\n');
        git('rm', 'linked.md');
        git('commit', '-m', 'remove symlink');
        assert.equal(run(`${symlink}..HEAD`), 'enabled=true\n');
        git('update-index', '--add', '--cacheinfo', `160000,${baseline},docs-link`);
        git('commit', '-m', 'add gitlink');
        assert.equal(run(), 'enabled=true\n');
        git('update-index', '--force-remove', 'docs-link');
        git('commit', '-m', 'remove gitlink');
        assert.equal(run(), 'enabled=true\n');
    } finally {
        fs.rmSync(root, { recursive: true, force: true });
    }
});
