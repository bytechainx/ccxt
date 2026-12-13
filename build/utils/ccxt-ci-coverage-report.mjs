import assert from 'node:assert/strict';
import { readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const requiredBinaries = {
    'ccxt-common': ['ccxt_common', 'datetime_compat', 'internals_compat', 'signing_compat'],
    'ccxt-base': ['ccxt_base', 'binance_bc10_lossless_parity', 'binance_raw_rest'],
    'ccxt-pro': ['binance_raw_ws'],
};
const replays = new Set (['binance_bc10_lossless_parity', 'binance_raw_rest']);
const orderRouterTest = 'order_router_selftest::tests::order_router_matches_the_shared_fixture';
const requiredWsVenues = { spot: 'binance', usdm: 'binanceusdm', coinm: 'binancecoinm' };
const effectiveChecks = ['cargo_check', 'cargo_format', 'cargo_clippy', 'cargo_test', 'cargo_doc', 'replay_validation'];

function nextestVenue (target, testId) {
    if (target === 'binance_raw_ws') {
        const market = /^binance_(spot|usdm|coinm)_/.exec (testId)?.[1];
        return requiredWsVenues[market] ?? 'shared';
    }
    return replays.has (target) ? 'binance' : 'shared';
}

function readNextest (read, pkg, expected, actual) {
    const binaries = Object.values (JSON.parse (read (`${pkg}.list.json`))['rust-suites']);
    const names = new Map ();
    for (const binary of binaries) {
        if (binary.status !== 'listed') continue;
        assert.equal (binary['package-name'], pkg);
        const target = binary['binary-name'];
        const suite = binary['binary-id'];
        const testIds = Object.entries (binary.testcases)
            .filter (([, test]) => test.kind === 'test' && !test.ignored && test['filter-match'].status === 'matches')
            .map (([testId]) => testId);
        if (requiredBinaries[pkg].includes (target)) {
            assert.ok (testIds.length, `Required suite ${suite} has no runnable tests`);
        }
        if (pkg === 'ccxt-common' && target === 'ccxt_common') {
            assert.ok (testIds.includes (orderRouterTest), `Required Order Router fixture test is missing: ${orderRouterTest}`);
        }
        for (const test_id of testIds) expected.push ({ suite, venue: nextestVenue (target, test_id), test_id });
        names.set (`${pkg}::${target}`, { suite, target });
    }
    for (const target of requiredBinaries[pkg]) {
        assert.ok (names.has (`${pkg}::${target}`), `Missing required suite ${pkg}::${target}`);
    }
    const passedByTarget = new Map ();
    for (const line of read (`${pkg}.run.jsonl`).trim ().split ('\n')) {
        const event = JSON.parse (line);
        if (event.type !== 'test' || event.event !== 'ok') continue;
        const delimiter = event.name.indexOf ('$');
        const binary = names.get (event.name.slice (0, delimiter));
        assert.ok (delimiter > 0 && binary, `Unexpected nextest test ${event.name}`);
        const { suite, target } = binary;
        const test_id = event.name.slice (delimiter + 1);
        const row = { suite, venue: nextestVenue (target, test_id), test_id };
        actual.push (row);
        if (!passedByTarget.has (target)) passedByTarget.set (target, []);
        passedByTarget.get (target).push (row);
    }
    if (pkg === 'ccxt-common') {
        assert.ok (passedByTarget.get ('ccxt_common')?.some (row => row.test_id === orderRouterTest),
            `Required Order Router fixture test did not pass: ${orderRouterTest}`);
    }
    if (pkg === 'ccxt-pro') {
        for (const venue of Object.values (requiredWsVenues)) {
            assert.ok (passedByTarget.get ('binance_raw_ws')?.some (row => row.venue === venue),
                `Required venue ${venue} has no passed tests in ${pkg}::binance_raw_ws`);
        }
    }
}

function readDoctests (read, pkg, expected, actual) {
    const list = (kind) => {
        const text = read (`${pkg}.doc.${kind}`);
        const ids = [...text.matchAll (/^(.+): test$/gm)].map ((match) => match[1]);
        const total = text.match (/^(\d+) tests?, \d+ benchmarks?$/m);
        assert.ok (total && Number (total[1]) === ids.length, `Invalid doctest listing for ${pkg} (${kind})`);
        return ids;
    };
    const ignored = new Set (list ('ignored'));
    const tuple = (test_id) => ({ suite: `${pkg}::doctest`, venue: 'shared', test_id });
    expected.push (...list ('list').filter ((id) => !ignored.has (id)).map (tuple));
    const output = read (`${pkg}.doc.run`);
    assert.match (output, /^test result: ok\./m, `Missing doctest result for ${pkg}`);
    for (const [, id] of output.matchAll (/^test (.+) \.\.\. ok$/gm)) actual.push (tuple (id));
}

const outcomeByEvent = { ok: 'passed', failed: 'failed', ignored: 'skipped', timeout: 'failed' };

function readNightlyRust (read) {
    const listing = read ('all-venues.list.json');
    if (!listing) return [];
    const binaries = new Map (Object.values (JSON.parse (listing)['rust-suites'])
        .filter ((binary) => binary.status === 'listed')
        .map ((binary) => [`${binary['package-name']}::${binary['binary-name']}`, binary]));
    const row = (binary, test_id, status) => ({
        suite: binary['binary-id'], venue: nextestVenue (binary['binary-name'], test_id), test_id, status,
    });
    const actual = new Map ();
    for (const line of (read ('all-venues.run.jsonl') ?? '').split ('\n').filter (Boolean)) {
        const event = JSON.parse (line);
        if (event.type !== 'test' || !Object.hasOwn (outcomeByEvent, event.event)) continue;
        const delimiter = event.name.indexOf ('$');
        const binary = binaries.get (event.name.slice (0, delimiter));
        const testId = event.name.slice (delimiter + 1);
        assert.ok (delimiter > 0 && binary, `Unexpected nextest test ${event.name}`);
        assert.ok (!actual.has (event.name), `Duplicate nextest result ${event.name}`);
        actual.set (event.name, row (binary, testId, outcomeByEvent[event.event]));
    }
    for (const [namePrefix, binary] of binaries) {
        for (const [testId, test] of Object.entries (binary.testcases)) {
            const name = `${namePrefix}$${testId}`;
            // nextest can filter ignored tests before emitting any libtest event for them.
            if (test.kind === 'test' && test.ignored && !actual.has (name)) {
                actual.set (name, row (binary, testId, 'skipped'));
            }
        }
    }
    return [...actual.values ()];
}

// Node's test runner imports this reporter without running the CLI below.
export default async function* transpilerReporter (events) {
    for await (const { type, data } of events) {
        if (type !== 'test:pass' && type !== 'test:fail') continue;
        if (data.details.type === 'suite') continue;
        const status = (data.skip || data.todo) ? 'skipped' : (type === 'test:pass') ? 'passed' : 'failed';
        if (status === 'failed') console.error (`${data.name}: ${data.details.error?.message?.split ('\n')[0] ?? 'Test failed'}`);
        yield JSON.stringify ({ suite: 'transpiler.test.ts', venue: 'shared', test_id: data.name, status }) + '\n';
    }
}

function ordered (rows) {
    return [...rows.keys ()].sort ().map ((key) => rows.get (key));
}

function writeReport (outputFile, report) {
    writeFileSync (`${outputFile}.tmp`, JSON.stringify (report, null, 2) + '\n', { flag: 'wx' });
    renameSync (`${outputFile}.tmp`, outputFile);
}

function runNightly (read, outputFile, ids, baselinePath, rustExit, transpilerExit) {
    assert.ok (baselinePath && /^\d+$/.test (rustExit ?? '') && /^\d+$/.test (transpilerExit ?? ''),
        'Nightly requires a baseline and both runner exit codes');
    const baseline = readBaseline (baselinePath);
    const expected = index (baseline.nightly.map (([suite, venue, test_id, status]) => {
        assert.ok (status === 'passed' || status === 'skipped', `Invalid expected status for ${suite}/${test_id}`);
        return { suite, venue, test_id, status };
    }), 'expected');
    const rust = readNightlyRust (read);
    const transpiler = (read ('transpiler.run.jsonl') ?? '').split ('\n').filter (Boolean).map ((line) => JSON.parse (line));
    const actual = index ([...rust, ...transpiler], 'actual');
    const missing = ordered (expected).filter (row => !actual.has (testKey (row)));
    const unexpected = ordered (actual).filter (row => !expected.has (testKey (row)));
    const mismatched = ordered (actual).filter (row => {
        const required = expected.get (testKey (row));
        return required && required.status !== row.status;
    });
    const passed = Number (rustExit) === 0 && Number (transpilerExit) === 0 && rust.some (row => row.status === 'passed')
        && transpiler.some (row => row.status === 'passed') && !(missing.length || unexpected.length || mismatched.length);
    writeReport (outputFile, {
        schema_version: 'ccxt-nightly-coverage/v1', ...ids, baseline_sha: baseline.baseline_sha,
        status: passed ? 'PASS' : 'FAIL',
        exit_codes: { all_venues: Number (rustExit), transpiler: Number (transpilerExit) },
        coverage_summary: {
            expected_count: expected.size, actual_count: actual.size,
            expected: ordered (expected), actual: ordered (actual), missing, unexpected, mismatched,
        },
    });
    if (!passed) {
        console.error (`Nightly coverage mismatch or runner failure (missing=${missing.length}, unexpected=${unexpected.length}, status=${mismatched.length}, Rust=${rustExit}, transpiler=${transpilerExit})`);
        process.exitCode = 1;
    }
}

function readBaseline (file) {
    const baseline = JSON.parse (readFileSync (file, 'utf8'));
    assert.match (baseline.baseline_sha, /^[0-9a-f]{40}$/, 'Invalid coverage baseline SHA');
    return baseline;
}

function testKey (row) {
    return JSON.stringify ([row.suite, row.venue, row.test_id]);
}

function index (rows, label) {
    const indexed = new Map ();
    for (const row of rows) {
        assert.ok ([row.suite, row.venue, row.test_id].every ((field) => typeof field === 'string' && field.length > 0),
            `Invalid ${label} test identity`);
        const key = testKey (row);
        assert.ok (!indexed.has (key), `Duplicate ${label} test ${key}`);
        indexed.set (key, row);
    }
    return indexed;
}

function jobId (name) {
    const value = process.env[name] ?? '';
    assert.match (value, /^[1-9][0-9]*$/, `Invalid ${name}`);
    const id = Number (value);
    assert.ok (Number.isSafeInteger (id), `Invalid ${name}`);
    return id;
}

function main ([evidenceDir, outputFile, cargo_format_mode, baselinePath, rustExit, transpilerExit]) {
    assert.ok (evidenceDir && outputFile,
        'Usage: ccxt-ci-coverage-report.mjs <evidence-dir> <report.json> <cargo-format-mode|nightly> [baseline] [rust-exit] [transpiler-exit]');
    const candidate_sha = process.env.CI_COMMIT_SHA ?? '';
    assert.match (candidate_sha, /^[0-9a-f]{40}$/, 'Invalid CI_COMMIT_SHA');
    const ids = { candidate_sha, pipeline_id: jobId ('CI_PIPELINE_ID'), job_id: jobId ('CI_JOB_ID') };
    const read = (file) => readFileSync (join (evidenceDir, file), 'utf8');
    if (cargo_format_mode === 'nightly') {
        const readOptional = (file) => {
            try {
                return read (file);
            } catch (error) {
                if (error.code !== 'ENOENT') throw error;
                return undefined;
            }
        };
        return runNightly (readOptional, outputFile, ids, baselinePath, rustExit, transpilerExit);
    }
    assert.ok (['changed_handwritten_ratchet', 'workspace_all'].includes (cargo_format_mode),
        'Invalid cargo format mode');
    const expectedRows = [];
    const actualRows = [];
    for (const pkg of Object.keys (requiredBinaries)) readNextest (read, pkg, expectedRows, actualRows);
    for (const pkg of ['ccxt-common', 'ccxt-base']) readDoctests (read, pkg, expectedRows, actualRows);
    const expected = index (expectedRows, 'expected');
    const actual = index (actualRows, 'actual');
    const missing = [...expected.keys ()].filter ((key) => !actual.has (key));
    const unexpected = [...actual.keys ()].filter ((key) => !expected.has (key));
    assert.deepEqual ({ missing, unexpected }, { missing: [], unexpected: [] }, 'Rust test coverage mismatch');
    if (baselinePath) {
        const baseline = readBaseline (baselinePath);
        // Source line numbers can move when the documentation above a doctest changes.
        const stableKey = row => testKey (row.suite.endsWith ('::doctest')
            ? { ...row, test_id: row.test_id.replace (/ \(line \d+\)$/, '') }
            : row);
        const required = baseline.rust_verify.map (([suite, venue, test_id]) => testKey ({ suite, venue, test_id }));
        assert.deepEqual (ordered (actual).map (stableKey).sort (), required.sort (), 'Protected Rust coverage mismatch');
    }
    const report = {
        schema_version: 'ccxt-ci-evidence/v1',
        ...ids,
        status: 'PASS',
        effective_checks: effectiveChecks,
        cargo_format_mode,
        coverage_summary: {
            expected_count: expected.size,
            actual_count: actual.size,
            expected: ordered (expected).map (row => ({ ...row, status: 'passed' })),
            actual: ordered (actual).map (row => ({ ...row, status: 'passed' })),
        },
    };
    writeReport (outputFile, report);
}

if (process.argv[1] && resolve (process.argv[1]) === fileURLToPath (import.meta.url)) {
    try {
        main (process.argv.slice (2));
    } catch (error) {
        console.error (error);
        process.exitCode = 1;
    }
}
