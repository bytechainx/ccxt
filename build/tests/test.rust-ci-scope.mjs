import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { resolveRustCiScope } from '../utils/rust-ci-scope.mjs';

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const FULL_MATRIX = {
    CCXT_RUST_FULL_MATRIX: 'true',
    CCXT_RUST_BASE_FEATURES: 'transpiled-base',
    CCXT_RUST_REST_FEATURES: 'all',
    CCXT_RUST_PRO_FEATURES: 'all',
    CCXT_RUST_PREDICTION_FEATURES: 'all',
    CCXT_RUST_TEST_FEATURES: 'all-venues',
};

const scope = (options = {}) => resolveRustCiScope({
    rootDir: REPO_ROOT,
    defaultBranch: 'master',
    ciCommitBranch: '',
    ciPipelineSource: '',
    githubRef: '',
    githubEventName: '',
    commitMessage: '',
    importantModified: false,
    restFiles: '',
    wsFiles: '',
    predictionFiles: '',
    ...options,
});

const REST_ONLY = {
    CCXT_RUST_FULL_MATRIX: 'false',
    CCXT_RUST_BASE_FEATURES: 'engine,binance,binancecoinm,binanceus,binanceusdm',
    CCXT_RUST_REST_FEATURES: 'binance,binancecoinm,binanceus,binanceusdm',
    CCXT_RUST_PRO_FEATURES: '',
    CCXT_RUST_PREDICTION_FEATURES: '',
    CCXT_RUST_TEST_FEATURES: 'binance,binancecoinm,binanceus,binanceusdm',
};

const MIXED = {
    CCXT_RUST_FULL_MATRIX: 'false',
    CCXT_RUST_BASE_FEATURES: 'engine,binance,binancecoinm,binanceus,binanceusdm,myokx,okx,okxus,prediction-polymarket',
    CCXT_RUST_REST_FEATURES: 'binance,binancecoinm,binanceus,binanceusdm,myokx,okx,okxus',
    CCXT_RUST_PRO_FEATURES: 'binance,binancecoinm,binanceus,binanceusdm',
    CCXT_RUST_PREDICTION_FEATURES: 'polymarket',
    CCXT_RUST_TEST_FEATURES: 'binance,binancecoinm,binanceus,binanceusdm,myokx,okx,okxus,prediction-polymarket',
};

test('configured main/master, manual/scheduled pipelines, and trigger commits select the full matrix', () => {
    for (const options of [
        { ciCommitBranch: 'main', defaultBranch: 'main' },
        { ciCommitBranch: 'master', defaultBranch: 'master' },
        { ciCommitBranch: 'main', defaultBranch: '' },
        { githubRef: 'refs/heads/master', defaultBranch: '' },
        { ciPipelineSource: 'web' },
        { ciPipelineSource: 'schedule' },
        { ciPipelineSource: 'merge_request_event', commitMessage: 'chore: TRIGGER_BUILD' },
        { ciPipelineSource: 'push', commitMessage: 'FULL_RUST_MATRIX' },
        { githubRef: 'refs/heads/master' },
        { githubEventName: 'workflow_dispatch' },
    ]) assert.deepEqual(scope({ changedFiles: ['ts/src/binance.ts'], ...options }), FULL_MATRIX);
    assert.deepEqual(scope({ ciCommitBranch: 'master', defaultBranch: 'main', changedFiles: ['ts/src/binance.ts'] }), REST_ONLY);
});

test('REST-only changes emit no Pro features through either input', () => {
    assert.deepEqual(scope({ changedFiles: ['ts/src/binance.ts'] }), REST_ONLY);
    assert.deepEqual(scope({ restFiles: 'binance' }), REST_ONLY);
    const inherited = scope({ changedFiles: ['ts/src/hitbtc.ts'] });
    assert.equal(inherited.CCXT_RUST_REST_FEATURES, 'bequant,fmfwio,hitbtc');
    assert.equal(inherited.CCXT_RUST_TEST_FEATURES, 'bequant,fmfwio,hitbtc');
    assert.equal(inherited.CCXT_RUST_PRO_FEATURES, '');
    assert.equal(scope({ changedFiles: ['ts/src/binanceus.ts'] }).CCXT_RUST_REST_FEATURES, 'binanceus');
});

test('scoped TS and generated Rust classify REST, Pro, and prediction independently', () => {
    for (const source of ['push', 'merge_request_event', 'api', 'trigger']) {
        assert.deepEqual(scope({
            ciPipelineSource: source,
            changedFiles: [
                'ts/src/test/static/request/binance.json',
                'rust/ccxt-base/src/exchanges/okx_api.rs',
                'rust/ccxt-pro/src/pro/binance.rs',
                'rust/ccxt-base/src/prediction/polymarket_api.rs',
                'ts/src/pro/binance.ts',
                'ts/src/pro/prediction/polymarket.ts',
                'ts/src/test/static/response/prediction/polymarket.json',
            ],
        }), MIXED);
    }
    assert.deepEqual(scope({ restFiles: 'binance okx', wsFiles: 'binance', predictionFiles: 'polymarket' }), MIXED);
});

test('split venue paths cover their full REST or Pro families', () => {
    const res = scope({ changedFiles: ['rust/venues/okx/Cargo.toml', 'rust/venues-pro/binance/src/lib.rs'] });
    assert.equal(res.CCXT_RUST_FULL_MATRIX, 'false');
    assert.equal(res.CCXT_RUST_REST_FEATURES, 'myokx,okx,okxus');
    assert.equal(res.CCXT_RUST_PRO_FEATURES, 'binance,binancecoinm,binanceus,binanceusdm');
    assert.equal(res.CCXT_RUST_BASE_FEATURES, 'engine,binance,binancecoinm,binanceus,binanceusdm,myokx,okx,okxus');
    assert.equal(res.CCXT_RUST_TEST_FEATURES, 'binance,binancecoinm,binanceus,binanceusdm,myokx,okx,okxus');
});

test('shared paths, unknown inputs, and no reliable scope recommend all checks', () => {
    for (const options of [
        {},
        { changedFiles: [] },
        { changedFiles: 'ts/src/binance.ts' },
        { changedFiles: ['README.md'] },
        { changedFiles: ['ts/src/base/Exchange.ts'] },
        { changedFiles: ['ts/src/binance.ts', 'rust/unclassified/source.rs'] },
        { changedFiles: ['rust/venues/binance/../unknown.rs'] },
        { changedFiles: ['ts/src/not_a_venue.ts'] },
        { changedFiles: ['ts/src/default.ts'] },
        { changedFiles: ['ts/src/binance.ts'], restFiles: 'nonexistent_exchange' },
        { changedFiles: ['ts/src/binance.ts'], ciPipelineSource: 'unknown' },
        { changedFiles: ['ts/src/binance.ts'], importantModified: true },
        { changedFiles: ['ts/src/binance.ts'], rootDir: path.join(REPO_ROOT, 'build/tests') },
    ]) assert.deepEqual(scope(options), FULL_MATRIX);
});

test('GitLab CLI prefers the governance and MR baselines, then the default branch merge-base', t => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-rust-scope-'));
    t.after(() => fs.rmSync(root, { recursive: true, force: true }));
    const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };
    const git = (...args) => execFileSync('git', ['-c', 'core.hooksPath=/dev/null', ...args], { cwd: root, env, encoding: 'utf8', stdio: 'pipe' }).trim();
    const commit = label => {
        git('add', '.');
        git('-c', 'user.name=CI Test', '-c', 'user.email=ci@example.invalid', 'commit', '-m', label);
        return git('rev-parse', 'HEAD');
    };
    git('init', '--initial-branch=main');
    for (const crate of ['ccxt', 'ccxt-base', 'ccxt-pro', 'ccxt-prediction', 'tests']) {
        const dir = path.join('rust', crate);
        fs.mkdirSync(path.join(root, dir), { recursive: true });
        fs.copyFileSync(path.join(REPO_ROOT, dir, 'Cargo.toml'), path.join(root, dir, 'Cargo.toml'));
    }
    const base = commit('baseline');
    git('switch', '-c', 'candidate');
    fs.mkdirSync(path.join(root, 'ts/src'), { recursive: true });
    fs.writeFileSync(path.join(root, 'ts/src/binance.ts'), '// venue\n');
    const beforePush = commit('touch venue');
    fs.writeFileSync(path.join(root, 'ts/src/hitbtc.ts'), '// second venue\n');
    const candidate = commit('touch second venue');
    git('switch', 'main');
    fs.writeFileSync(path.join(root, 'README.md'), 'unrelated default branch advancement\n');
    const main = commit('touch unrelated file');
    git('update-ref', 'refs/remotes/origin/main', main);
    const script = fileURLToPath(new URL('../utils/rust-ci-scope.mjs', import.meta.url));
    const cli = (source, overrides = {}) => Object.fromEntries(execFileSync(process.execPath, [script], {
        cwd: root,
        encoding: 'utf8',
        env: {
            ...env, CI_PIPELINE_SOURCE: source, CI_DEFAULT_BRANCH: 'main', CI_COMMIT_BRANCH: 'candidate',
            CI_COMMIT_SHA: candidate, CI_MERGE_REQUEST_DIFF_BASE_SHA: '', GIT_GOV_BASE_SHA: '',
            CI_COMMIT_BEFORE_SHA: beforePush, rest_files: '', ws_files: '', prediction_files: '',
            important_modified: 'false', GITHUB_REF: '', GITHUB_EVENT_NAME: '', CI_COMMIT_MESSAGE: '', ...overrides,
        },
    }).trimEnd().split('\n').map(line => line.split('=')));
    const allAffected = 'bequant,binance,binancecoinm,binanceus,binanceusdm,fmfwio,hitbtc';
    assert.equal(cli('merge_request_event', { CI_MERGE_REQUEST_DIFF_BASE_SHA: base }).CCXT_RUST_REST_FEATURES, allAffected);
    assert.equal(cli('merge_request_event', {
        GIT_GOV_BASE_SHA: beforePush, CI_MERGE_REQUEST_DIFF_BASE_SHA: base,
    }).CCXT_RUST_REST_FEATURES, 'bequant,fmfwio,hitbtc');
    assert.equal(cli('push', { GIT_GOV_BASE_SHA: beforePush }).CCXT_RUST_REST_FEATURES, 'bequant,fmfwio,hitbtc');
    for (const source of ['push', 'merge_request_event', 'api', 'trigger']) {
        assert.deepEqual(cli(source, { GIT_GOV_BASE_SHA: beforePush, CI_COMMIT_BEFORE_SHA: '0'.repeat(40) }), FULL_MATRIX);
    }
    assert.deepEqual(cli('push', { GIT_GOV_BASE_SHA: base, CI_COMMIT_BEFORE_SHA: main }), FULL_MATRIX);
    assert.deepEqual(cli('push', { GIT_GOV_BASE_SHA: base, CI_COMMIT_BEFORE_SHA: '1'.repeat(40) }), FULL_MATRIX);
    assert.deepEqual(cli('push', { GIT_GOV_BASE_SHA: main }), FULL_MATRIX);
    for (const source of ['push', 'api', 'trigger']) {
        assert.equal(cli(source).CCXT_RUST_REST_FEATURES, allAffected);
    }
    assert.equal(cli('push', { CI_DEFAULT_BRANCH: '' }).CCXT_RUST_REST_FEATURES, allAffected);
    assert.deepEqual(cli('merge_request_event', { CI_MERGE_REQUEST_DIFF_BASE_SHA: '1'.repeat(40) }), FULL_MATRIX);
    assert.deepEqual(cli('push', { CI_DEFAULT_BRANCH: 'missing' }), FULL_MATRIX);
    assert.deepEqual(cli('push', { CI_COMMIT_BRANCH: 'main' }), FULL_MATRIX);
    assert.deepEqual(cli('push', { CI_DEFAULT_BRANCH: '', CI_COMMIT_BRANCH: 'master' }), FULL_MATRIX);
    git('update-ref', '-d', 'refs/remotes/origin/main');
    git('branch', '-m', 'master');
    assert.equal(cli('push', { CI_DEFAULT_BRANCH: '' }).CCXT_RUST_REST_FEATURES, allAffected);

    git('switch', 'candidate');
    fs.symlinkSync('binance.ts', path.join(root, 'ts/src/okx.ts'));
    const symlink = commit('add venue symlink');
    fs.unlinkSync(path.join(root, 'ts/src/okx.ts'));
    fs.writeFileSync(path.join(root, 'ts/src/okx.ts'), '// regular venue\n');
    const regular = commit('replace venue symlink with regular file');
    git('update-index', '--add', '--cacheinfo', `160000,${base},ts/src/okx.ts`);
    const gitlink = git('-c', 'user.name=CI Test', '-c', 'user.email=ci@example.invalid',
        'commit-tree', git('write-tree'), '-p', regular, '-m', 'replace regular venue with gitlink');
    for (const [from, to] of [[candidate, symlink], [symlink, regular], [regular, gitlink]]) {
        assert.deepEqual(cli('push', { GIT_GOV_BASE_SHA: from, CI_COMMIT_SHA: to }), FULL_MATRIX);
    }
});
