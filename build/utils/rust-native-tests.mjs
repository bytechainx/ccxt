import { execFileSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';

export function needsRustNativeTests(paths) {
    return paths.some(path =>
        (path.startsWith('rust/') && !path.endsWith('.md')) ||
        path.startsWith('ts/src/base/') ||
        path.startsWith('build/rust') ||
        // Rust helpers outside the build/rust* family must be listed here.
        [
            'ts/src/test/base/fixtures/orderRouter.json',
            'build/granular-rust-build.ts', 'build/cache-remove-call.js',
            'package.json', 'package-lock.json',
            '.gitlab-ci.yml',
            'build/utils/rust-native-tests.mjs',
            'build/tests/test.rust-native-tests.mjs',
            'build/utils/rust-feature-guard.mjs',
            'build/tests/test.rust-feature-guard.mjs',
            'build/utils/rust-registries.mjs',
            'build/utils/rust-ci-scope.mjs',
            'build/tests/test.rust-ci-scope.mjs',
            'build/utils/ccxt-ci-coverage-report.mjs',
            'build/tests/test.ccxt-ci-coverage-report.mjs',
            'build/utils/ti-rust.sh',
        ].includes(path)
    );
}

// A null comparison requests the full matrix when Git cannot prove a safe scope.
export function changedPathsInRange(range, cwd = process.cwd(), beforeSha) {
    if (beforeSha !== undefined && (!/^[a-f0-9]{40}$/.test(beforeSha) || /^0+$/.test(beforeSha))) return null;
    const endpoints = typeof range === 'string' ? range.split('..') : [];
    if (endpoints.length !== 2 || endpoints.some(ref => !ref || /^[.-]|\s/.test(ref))) {
        throw new Error('Expected a Git comparison in base..head form');
    }
    const gitOptions = {
        cwd,
        env: { ...process.env, GIT_NO_REPLACE_OBJECTS: '1' },
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'pipe'],
    };
    const commits = endpoints.map(ref => execFileSync(
        'git', ['rev-parse', '--verify', '--end-of-options', `${ref}^{commit}`], gitOptions,
    ).trim());
    const [base, head] = commits;
    try {
        for (const ancestor of new Set([base, beforeSha || base])) {
            execFileSync('git', ['merge-base', '--is-ancestor', ancestor, head], gitOptions);
        }
    } catch {
        return null;
    }
    const records = execFileSync(
        'git', ['diff', '--no-ext-diff', '--ignore-submodules=none', '--no-renames', '--raw', '-z', base, head, '--'],
        gitOptions,
    ).split('\0');
    const paths = [];
    for (let i = 0; i < records.length - 1; i += 2) {
        const modes = /^:(\d{6}) (\d{6}) /.exec(records[i]);
        if (!modes || !records[i + 1] || modes.includes('120000') || modes.includes('160000')) return null;
        paths.push(records[i + 1]);
    }
    return paths;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const [range = 'HEAD^1..HEAD', ...extra] = process.argv.slice(2);
    if (extra.length) throw new Error('Expected at most one base..head argument');
    // An unavailable comparison must fail CI before an enabled=false decision can be emitted.
    const paths = changedPathsInRange(range, process.cwd(), process.env.CI_COMMIT_BEFORE_SHA || undefined);
    console.log(`enabled=${paths === null || needsRustNativeTests(paths)}`);
}
