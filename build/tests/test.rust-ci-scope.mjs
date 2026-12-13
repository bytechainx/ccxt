import assert from 'node:assert/strict';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { resolveRustCiScope } from '../utils/rust-ci-scope.mjs';

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');

test('master, gitlab web/schedule, and trigger commit select full matrix', () => {
    for (const opts of [
        { ciCommitBranch: 'master', importantModified: true },
        { ciPipelineSource: 'web', importantModified: false },
        { ciPipelineSource: 'schedule', importantModified: false },
        { ciPipelineSource: 'merge_request_event', commitMessage: 'chore: TRIGGER_BUILD', importantModified: false },
        { githubRef: 'refs/heads/master', importantModified: true },
        { githubEventName: 'workflow_dispatch', importantModified: false },
    ]) {
        const res = resolveRustCiScope({ rootDir: REPO_ROOT, ...opts });
        assert.equal(res.CCXT_RUST_FULL_MATRIX, 'true');
        assert.equal(res.CCXT_RUST_BASE_FEATURES, 'transpiled-base');
        assert.equal(res.CCXT_RUST_PRO_FEATURES, 'all');
        assert.equal(res.CCXT_RUST_TEST_FEATURES, 'all-venues');
    }
});

test('GitLab MR with important_modified stays on split core-venues instead of 105-venue full matrix', () => {
    const res = resolveRustCiScope({
        rootDir: REPO_ROOT,
        ciCommitBranch: 'feat/c2-venue-split',
        ciPipelineSource: 'merge_request_event',
        importantModified: true,
    });
    assert.equal(res.CCXT_RUST_FULL_MATRIX, 'false');
    assert.equal(res.CCXT_RUST_BASE_FEATURES, 'engine,core-venues');
    assert.equal(res.CCXT_RUST_PRO_FEATURES, 'core-venues');
    assert.equal(res.CCXT_RUST_TEST_FEATURES, 'core-venues');
});

test('scoped MR compiles only touched venues and filters unknown tokens', () => {
    const res = resolveRustCiScope({
        rootDir: REPO_ROOT,
        ciCommitBranch: 'feat/binance-fix',
        ciPipelineSource: 'merge_request_event',
        importantModified: false,
        restFiles: 'binance okx nonexistent_exchange',
        wsFiles: 'binance',
        predictionFiles: 'polymarket',
    });
    assert.equal(res.CCXT_RUST_FULL_MATRIX, 'false');
    assert.equal(res.CCXT_RUST_BASE_FEATURES, 'engine,binance,okx,prediction-polymarket');
    assert.equal(res.CCXT_RUST_PRO_FEATURES, 'binance');
    assert.equal(res.CCXT_RUST_TEST_FEATURES, 'binance,okx,prediction-polymarket');
});

test('scoped MR with empty modified list falls back to core-venues', () => {
    const res = resolveRustCiScope({
        rootDir: REPO_ROOT,
        ciCommitBranch: 'feat/docs',
        ciPipelineSource: 'merge_request_event',
        importantModified: false,
    });
    assert.equal(res.CCXT_RUST_FULL_MATRIX, 'false');
    assert.equal(res.CCXT_RUST_BASE_FEATURES, 'engine,core-venues');
    assert.equal(res.CCXT_RUST_PRO_FEATURES, 'core-venues');
    assert.equal(res.CCXT_RUST_TEST_FEATURES, 'core-venues');
});
