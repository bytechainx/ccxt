import { execFileSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';

export function needsRustNativeTests(paths) {
    return paths.some(path =>
        (path.startsWith('rust/ccxt-base/') && !path.endsWith('.md')) ||
        (path.startsWith('rust/ccxt-common/') && !path.endsWith('.md')) ||
        (path.startsWith('rust/venues/') && !path.endsWith('.md')) ||
        path.startsWith('rust/ccxt-pro/tests/') ||
        path.startsWith('ts/src/base/') ||
        path.startsWith('build/rust') ||
        // Rust helpers outside the build/rust* family must be listed here.
        [
            'rust/Cargo.toml', 'rust/Cargo.lock',
            'rust/ccxt/Cargo.toml', 'rust/ccxt-pro/Cargo.toml',
            'rust/ccxt-prediction/Cargo.toml', 'rust/tests/Cargo.toml',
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
            'build/utils/ti-rust.sh',
        ].includes(path)
    );
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    // checkout fetch-depth: 2 includes the PR merge commit and its base parent.
    // Do not suppress git errors: an unavailable comparison must fail CI.
    const paths = execFileSync('git', ['diff', '--name-only', '-z', 'HEAD^1', 'HEAD'], { encoding: 'utf8' }).split('\0').filter(Boolean);
    console.log(`enabled=${needsRustNativeTests(paths)}`);
}
