#!/usr/bin/env node
/**
 * [INPUT]: GitLab refs and commit SHAs, changed paths or legacy exchange lists, and Rust Cargo manifests.
 * [OUTPUT]: resolveRustCiScope(opts) and CLI KEY=VALUE feature recommendations.
 * [POS]: Rust feature scope advice. Required checks are decided by the protected pipeline.
 * [PROTOCOL]: Update this header when the contract changes, then check CLAUDE.md.
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { changedPathsInRange } from './rust-native-tests.mjs';
import { CORE_VENUE_CRATE_BY_ID, rustFeatureName } from './rust-registries.mjs';

const FULL_MATRIX = {
    CCXT_RUST_FULL_MATRIX: 'true',
    CCXT_RUST_BASE_FEATURES: 'transpiled-base',
    CCXT_RUST_REST_FEATURES: 'all',
    CCXT_RUST_PRO_FEATURES: 'all',
    CCXT_RUST_PREDICTION_FEATURES: 'all',
    CCXT_RUST_TEST_FEATURES: 'all-venues',
};

const SCOPED_GITLAB_SOURCES = new Set(['push', 'merge_request_event', 'api', 'trigger']);
const NON_VENUE_FEATURES = /^(?:default|all(?:-.+)?|engine|core-venues|transpiled-.+|exchange-tests)$/;
const VENUE_PATHS = [
    ['rest', /^ts\/src\/([a-z0-9_-]+)\.ts$/],
    ['pro', /^ts\/src\/pro\/([a-z0-9_-]+)\.ts$/],
    ['prediction', /^ts\/src\/(?:pro\/)?prediction\/([a-z0-9_-]+)\.ts$/],
    ['rest', /^ts\/src\/test\/static\/(?:request|response)\/([a-z0-9_-]+)\.json$/],
    ['pro', /^ts\/src\/test\/static\/ws\/([a-z0-9_-]+)\.json$/],
    ['prediction', /^ts\/src\/test\/static\/(?:request|response|ws)\/prediction\/([a-z0-9_-]+)\.json$/],
    ['rest', /^rust\/ccxt-base\/src\/exchanges\/([a-z0-9_-]+?)(?:_api)?\.rs$/],
    ['pro', /^rust\/ccxt-pro\/src\/pro\/([a-z0-9_-]+?)(?:_api)?\.rs$/],
    ['prediction', /^rust\/ccxt-base\/src\/prediction\/([a-z0-9_-]+?)(?:_api)?\.rs$/],
];

function readFeatures(rootDir, crate) {
    const manifest = fs.readFileSync(path.join(rootDir, 'rust', crate, 'Cargo.toml'), 'utf8');
    const section = manifest.split(/^\s*\[features\][ \t]*\r?$/m)[1]?.split(/^\s*\[/m)[0];
    if (!section) throw new Error(`Missing [features] in ${crate}/Cargo.toml`);
    const source = section.replace(/#[^\n]*/g, '');
    const entries = [...source.matchAll(/^[ \t]*([a-z0-9_-]+)[ \t]*=[ \t]*\[([^\]]*)\]/gm)];
    if (entries.length !== [...source.matchAll(/^[ \t]*[^\s=]+[ \t]*=/gm)].length) {
        throw new Error(`Unsupported feature declaration in ${crate}/Cargo.toml`);
    }
    return new Map(entries.map(([, name, dependencies]) => [name,
        [...dependencies.matchAll(/["']([a-z0-9_-]+)["']/g)].map(([, feature]) => feature),
    ]));
}

function expandDependentVenues(venues, features) {
    const dependents = new Map();
    for (const [venue, dependencies] of features) {
        if (NON_VENUE_FEATURES.test(venue)) continue;
        for (const parent of dependencies) {
            if (!dependents.has(parent)) dependents.set(parent, []);
            dependents.get(parent).push(venue);
        }
    }
    // Set iteration also visits the newly added descendants and terminates on cycles.
    for (const venue of venues) {
        for (const child of dependents.get(venue) ?? []) venues.add(child);
    }
}

function defaultBranches(configured) {
    return configured ? [configured] : ['main', 'master'];
}

function splitTokens(raw) {
    return raw.trim().split(/\s+/).filter(Boolean);
}

function classifyPath(file, venues) {
    if (typeof file !== 'string' || file.split('/').some(part => !part || part === '.' || part === '..')) return false;
    const splitCrate = /^rust\/venues(-pro)?\/([a-z0-9_-]+)\/.+$/u.exec(file);
    if (splitCrate) {
        const [, pro, id] = splitCrate;
        const family = CORE_VENUE_CRATE_BY_ID.get(id)?.venues ?? [id];
        family.forEach(venue => venues[pro ? 'pro' : 'rest'].add(venue));
        return true;
    }
    for (const [layer, pattern] of VENUE_PATHS) {
        const match = pattern.exec(file);
        if (match) {
            venues[layer].add(match[1]);
            return true;
        }
    }
    return false;
}

export function resolveRustCiScope({
    rootDir = process.cwd(),
    defaultBranch = process.env.CI_DEFAULT_BRANCH,
    ciCommitBranch = process.env.CI_COMMIT_BRANCH ?? '',
    ciPipelineSource = process.env.CI_PIPELINE_SOURCE ?? '',
    githubRef = process.env.GITHUB_REF ?? '',
    githubEventName = process.env.GITHUB_EVENT_NAME ?? '',
    commitMessage = process.env.CI_COMMIT_MESSAGE ?? process.env.HEAD_COMMIT_MESSAGE ?? '',
    importantModified = process.env.important_modified === 'true',
    changedFiles,
    restFiles = process.env.rest_files ?? '',
    wsFiles = process.env.ws_files ?? '',
    predictionFiles = process.env.prediction_files ?? '',
} = {}) {
    try {
        if (defaultBranches(defaultBranch).some(branch => ciCommitBranch === branch || githubRef === `refs/heads/${branch}`) ||
            (ciPipelineSource && !SCOPED_GITLAB_SOURCES.has(ciPipelineSource)) ||
            githubEventName === 'workflow_dispatch' || /TRIGGER_BUILD|FULL_RUST_MATRIX/.test(commitMessage) || importantModified) {
            return { ...FULL_MATRIX };
        }

        const venues = {
            rest: new Set(splitTokens(restFiles)),
            pro: new Set(splitTokens(wsFiles)),
            prediction: new Set(splitTokens(predictionFiles)),
        };
        if (changedFiles !== undefined && (!Array.isArray(changedFiles) ||
            !changedFiles.every(file => classifyPath(file, venues)))) {
            return { ...FULL_MATRIX };
        }

        const baseDefined = readFeatures(rootDir, 'ccxt-base');
        const proDefined = readFeatures(rootDir, 'ccxt-pro');
        const predictionDefined = readFeatures(rootDir, 'ccxt-prediction');
        expandDependentVenues(venues.rest, baseDefined);
        expandDependentVenues(venues.pro, proDefined);
        expandDependentVenues(venues.prediction, predictionDefined);

        const rest = [...venues.rest].sort();
        const pro = [...venues.pro].sort();
        const prediction = [...venues.prediction].sort();
        const test = [...new Set([...rest, ...pro, ...prediction.map(id => rustFeatureName(id, true))])].sort();
        if (!test.length || test.some(id => NON_VENUE_FEATURES.test(id))) return { ...FULL_MATRIX };

        const testDefined = readFeatures(rootDir, 'tests');
        const restDefined = readFeatures(rootDir, 'ccxt');
        if (!baseDefined.has('engine') || test.some(id => !baseDefined.has(id) || !testDefined.has(id)) ||
            rest.some(id => !restDefined.has(id)) || pro.some(id => !proDefined.has(id)) ||
            prediction.some(id => !predictionDefined.has(id))) {
            return { ...FULL_MATRIX };
        }

        return {
            CCXT_RUST_FULL_MATRIX: 'false',
            CCXT_RUST_BASE_FEATURES: ['engine', ...test].join(','),
            CCXT_RUST_REST_FEATURES: rest.join(','),
            CCXT_RUST_PRO_FEATURES: pro.join(','),
            CCXT_RUST_PREDICTION_FEATURES: prediction.join(','),
            CCXT_RUST_TEST_FEATURES: test.join(','),
        };
    } catch {
        return { ...FULL_MATRIX };
    }
}

function resolveCliScope(env) {
    const { CI_PIPELINE_SOURCE: source, CI_COMMIT_SHA: head, CI_DEFAULT_BRANCH: defaultBranch, CI_COMMIT_BRANCH: branch } = env;
    if (!SCOPED_GITLAB_SOURCES.has(source)) return resolveRustCiScope();
    const isCommitSha = sha => /^[a-f0-9]{40}$/.test(sha) && !/^0+$/.test(sha);
    if (!isCommitSha(head) || defaultBranches(defaultBranch).includes(branch)) return { ...FULL_MATRIX };
    try {
        let base = env.GIT_GOV_BASE_SHA || env.CI_MERGE_REQUEST_DIFF_BASE_SHA;
        if (!base && source !== 'merge_request_event' && branch) {
            const git = (...args) => execFileSync('git', args, {
                env: { ...env, GIT_NO_REPLACE_OBJECTS: '1' },
                encoding: 'utf8',
                stdio: ['ignore', 'pipe', 'pipe'],
            }).trim();
            // Advice can only use available history. A shallow or missing baseline requests all checks.
            const refs = defaultBranches(defaultBranch).flatMap(name => [`refs/remotes/origin/${name}`, `refs/heads/${name}`]);
            const defaultRef = refs.find(ref => {
                try {
                    git('show-ref', '--verify', '--quiet', ref);
                    return true;
                } catch {
                    return false;
                }
            });
            if (defaultRef) base = git('merge-base', defaultRef, head);
        }
        if (!isCommitSha(base)) return { ...FULL_MATRIX };
        return resolveRustCiScope({
            changedFiles: changedPathsInRange(`${base}..${head}`, process.cwd(), env.CI_COMMIT_BEFORE_SHA || undefined),
        });
    } catch {
        return { ...FULL_MATRIX };
    }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    for (const [key, value] of Object.entries(resolveCliScope(process.env))) {
        process.stdout.write(`${key}=${value}\n`);
    }
}
