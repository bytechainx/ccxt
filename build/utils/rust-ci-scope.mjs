#!/usr/bin/env node
/**
 * [INPUT]: 依赖 node:fs、node:path、node:url 与 GitLab CI 环境变量（CI_COMMIT_BRANCH/CI_PIPELINE_SOURCE/CI_COMMIT_MESSAGE/important_modified/rest_files/ws_files/prediction_files）。
 * [OUTPUT]: 导出 resolveRustCiScope(opts) 并在 CLI 模式输出 KEY=VALUE。
 * [POS]: build/utils/ 下的 Rust CI 特性作用域解析器，确保 MR/特性分支仅编译核心或受影响场所集合，全量矩阵收口至 master / 手动与定时触发。
 * [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

function readDefinedFeatures(manifestPath) {
    if (!fs.existsSync(manifestPath)) return new Set();
    const lines = fs.readFileSync(manifestPath, 'utf8').split(/\r?\n/);
    let inFeatures = false;
    const set = new Set();
    for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed.startsWith('[')) {
            inFeatures = trimmed === '[features]';
            continue;
        }
        if (!inFeatures || !trimmed || trimmed.startsWith('#')) continue;
        const m = trimmed.match(/^([A-Za-z0-9_-]+)\s*=/);
        if (m) set.add(m[1]);
    }
    return set;
}

function splitTokens(raw) {
    return String(raw ?? '').trim().split(/\s+/).filter(Boolean);
}

export function resolveRustCiScope({
    rootDir = process.cwd(),
    ciCommitBranch = process.env.CI_COMMIT_BRANCH ?? '',
    ciPipelineSource = process.env.CI_PIPELINE_SOURCE ?? '',
    githubRef = process.env.GITHUB_REF ?? '',
    githubEventName = process.env.GITHUB_EVENT_NAME ?? '',
    commitMessage = process.env.CI_COMMIT_MESSAGE ?? process.env.HEAD_COMMIT_MESSAGE ?? '',
    importantModified = process.env.important_modified === 'true',
    restFiles = process.env.rest_files ?? '',
    wsFiles = process.env.ws_files ?? '',
    predictionFiles = process.env.prediction_files ?? '',
} = {}) {
    const fullMatrix =
        ciCommitBranch === 'master' ||
        ciPipelineSource === 'web' ||
        ciPipelineSource === 'schedule' ||
        githubRef === 'refs/heads/master' ||
        githubEventName === 'workflow_dispatch' ||
        commitMessage.includes('TRIGGER_BUILD') ||
        commitMessage.includes('FULL_RUST_MATRIX');

    if (fullMatrix) {
        return {
            CCXT_RUST_FULL_MATRIX: 'true',
            CCXT_RUST_BASE_FEATURES: 'transpiled-base',
            CCXT_RUST_PRO_FEATURES: 'all',
            CCXT_RUST_TEST_FEATURES: 'all-venues',
        };
    }

    if (importantModified) {
        return {
            CCXT_RUST_FULL_MATRIX: 'false',
            CCXT_RUST_BASE_FEATURES: 'engine,core-venues',
            CCXT_RUST_PRO_FEATURES: 'core-venues',
            CCXT_RUST_TEST_FEATURES: 'core-venues',
        };
    }

    const baseDefined = readDefinedFeatures(path.join(rootDir, 'rust/ccxt-base/Cargo.toml'));
    const proDefined = readDefinedFeatures(path.join(rootDir, 'rust/ccxt-pro/Cargo.toml'));
    const testDefined = readDefinedFeatures(path.join(rootDir, 'rust/tests/Cargo.toml'));

    const restTokens = splitTokens(restFiles);
    const wsTokens = splitTokens(wsFiles);
    const predTokens = splitTokens(predictionFiles);

    const baseVenues = [...new Set([
        ...restTokens.filter(id => baseDefined.has(id)),
        ...wsTokens.filter(id => baseDefined.has(id)),
        ...predTokens.map(id => `prediction-${id}`).filter(f => baseDefined.has(f)),
    ])].sort();

    const proVenues = [...new Set(wsTokens.filter(id => proDefined.has(id)))].sort();

    const testVenues = [...new Set([
        ...restTokens.filter(id => testDefined.has(id)),
        ...wsTokens.filter(id => testDefined.has(id)),
        ...predTokens.map(id => `prediction-${id}`).filter(f => testDefined.has(f)),
    ])].sort();

    return {
        CCXT_RUST_FULL_MATRIX: 'false',
        CCXT_RUST_BASE_FEATURES: baseVenues.length > 0 ? `engine,${baseVenues.join(',')}` : 'engine,core-venues',
        CCXT_RUST_PRO_FEATURES: proVenues.length > 0 ? proVenues.join(',') : 'core-venues',
        CCXT_RUST_TEST_FEATURES: testVenues.length > 0 ? testVenues.join(',') : 'core-venues',
    };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const scope = resolveRustCiScope();
    for (const [k, v] of Object.entries(scope)) {
        process.stdout.write(`${k}=${v}\n`);
    }
}
