import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync, renameSync, writeFileSync } from 'node:fs';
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

const outcomeByEvent = { ok: 'passed', failed: 'failed', ignored: 'skipped', timeout: 'failed' };

function recover (errors, context, operation) {
    try {
        return operation ();
    } catch (error) {
        errors.push (`${context}: ${error.message}`);
        return undefined;
    }
}

function readNextest (read, name, pkg, errors, parseErrors) {
    const listFile = `${name}.list.json`;
    const runFile = `${name}.run.jsonl`;
    const listing = read (listFile);
    const run = read (runFile);
    if (!listing || !run) errors.push (`Missing nextest evidence for ${name}`);
    const binaries = new Map ();
    const expected = [];
    const suites = listing && recover (parseErrors, listFile, () => Object.values (JSON.parse (listing)['rust-suites']));
    for (const binary of suites || []) {
        recover (parseErrors, listFile, () => {
            if (binary.status !== 'listed') return;
            const target = binary['binary-name'];
            const packageName = binary['package-name'];
            if (pkg) assert.equal (packageName, pkg);
            const key = `${packageName}::${target}`;
            assert.ok (!binaries.has (key), `Duplicate nextest binary ${key}`);
            binaries.set (key, binary);
            for (const [testId, test] of Object.entries (binary.testcases)) {
                recover (parseErrors, `${listFile} (${key}$${testId})`, () => {
                    if (test.kind !== 'test') return;
                    if (test.ignored || test['filter-match'].status === 'matches') {
                        expected.push (nextestRow (binary, testId, test.ignored ? 'skipped' : 'passed'));
                    }
                });
            }
        });
    }
    const actual = [];
    const reported = new Set ();
    for (const event of jsonLines (run, runFile, parseErrors)) {
        const row = recover (parseErrors, runFile, () => {
            assert.ok (typeof event.type === 'string' && typeof event.event === 'string', 'Invalid nextest event');
            if (event.type !== 'test' || !Object.hasOwn (outcomeByEvent, event.event)) return undefined;
            const delimiter = event.name.indexOf ('$');
            const binary = binaries.get (event.name.slice (0, delimiter));
            assert.ok (delimiter > 0 && binary, `Unexpected nextest test ${event.name}`);
            return nextestRow (binary, event.name.slice (delimiter + 1), outcomeByEvent[event.event]);
        });
        if (row) {
            actual.push (row);
            reported.add (testKey (row));
        }
    }
    if (run) {
        // nextest can filter ignored tests before emitting a libtest event for them.
        for (const row of expected) {
            if (row.status === 'skipped' && !reported.has (testKey (row))) actual.push (row);
        }
    }
    for (const target of requiredBinaries[pkg] ?? []) {
        const binary = binaries.get (`${pkg}::${target}`);
        if (!binary || !expected.some (row => row.suite === binary['binary-id'] && row.status === 'passed')) {
            errors.push (`Required suite ${pkg}::${target} has no runnable tests`);
        }
    }
    if (pkg === 'ccxt-common' && !expected.some (row => row.suite === binaries.get ('ccxt-common::ccxt_common')?.['binary-id']
        && row.test_id === orderRouterTest && row.status === 'passed')) {
        errors.push (`Required Order Router fixture test is missing: ${orderRouterTest}`);
    }
    if (pkg === 'ccxt-pro') {
        for (const venue of Object.values (requiredWsVenues)) {
            if (!expected.some (row => row.suite === `${pkg}::binance_raw_ws` && row.venue === venue && row.status === 'passed')) {
                errors.push (`Required venue ${venue} has no runnable tests in ${pkg}::binance_raw_ws`);
            }
        }
    }
    return { expected, actual };
}

function nextestRow (binary, test_id, status) {
    return { suite: binary['binary-id'], venue: nextestVenue (binary['binary-name'], test_id), test_id, status };
}

function readDoctests (read, pkg, errors, parseErrors) {
    const list = (kind) => {
        const text = read (`${pkg}.doc.${kind}`);
        if (!text) {
            errors.push (`Missing doctest listing for ${pkg} (${kind})`);
            return [];
        }
        const ids = [...text.matchAll (/^(.+): test$/gm)].map ((match) => match[1]);
        const total = text.match (/^(\d+) tests?, \d+ benchmarks?$/m);
        if (!total || Number (total[1]) !== ids.length) {
            parseErrors.push (`Invalid doctest listing for ${pkg} (${kind})`);
        }
        if (kind === 'ignored' && new Set (ids).size !== ids.length) {
            parseErrors.push (`Duplicate ignored doctest identity in ${pkg}`);
        }
        return ids;
    };
    const ignored = new Set (list ('ignored'));
    const tuple = (test_id, status) => ({ suite: `${pkg}::doctest`, venue: 'shared', test_id, status });
    const expected = list ('list').map (id => tuple (id, ignored.has (id) ? 'skipped' : 'passed'));
    const output = read (`${pkg}.doc.run`) ?? '';
    const statuses = { ok: 'passed', ignored: 'skipped', FAILED: 'failed' };
    const actual = [...output.matchAll (/^test (.+) \.\.\. (ok|FAILED|ignored)(?:, .*)?$/gm)]
        .map (([, id, outcome]) => tuple (id, statuses[outcome]));
    const [summary, duplicate] = output.match (/^test result:.*$/gm) ?? [];
    const result = summary?.match (/^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored(?:; \d+ measured; \d+ filtered out; finished in \d+(?:\.\d+)?s)?$/);
    if (!summary) {
        errors.push (`Missing doctest result for ${pkg}`);
    } else if (!result || duplicate) {
        parseErrors.push (`Invalid doctest result for ${pkg}`);
    } else {
        const [, status, passed, failed, ignoredCount] = result;
        if (status === 'FAILED') parseErrors.push (`Doctest result for ${pkg} reported FAILED`);
        const counts = { passed: 0, failed: 0, skipped: 0 };
        for (const row of actual) counts[row.status]++;
        if (Number (passed) !== counts.passed || Number (failed) !== counts.failed || Number (ignoredCount) !== counts.skipped) {
            parseErrors.push (`Doctest result counts for ${pkg} do not match records: `
                + `summary ${passed} passed, ${failed} failed, ${ignoredCount} ignored; `
                + `parsed ${counts.passed} passed, ${counts.failed} failed, ${counts.skipped} ignored`);
        }
    }
    return { expected, actual };
}

function* jsonLines (text, file, parseErrors) {
    const lines = (text ?? '').split ('\n');
    for (const [index, line] of lines.entries ()) {
        if (!line.trim ()) continue;
        const record = recover (parseErrors, `${file}:${index + 1}`, () => {
            const value = JSON.parse (line);
            assert.ok (value && typeof value === 'object' && !Array.isArray (value), 'Expected a JSON object');
            return value;
        });
        if (record) yield record;
    }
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

function reconcile (expected, actual) {
    const missing = ordered (expected).filter (row => !actual.has (testKey (row)));
    const unexpected = ordered (actual).filter (row => !expected.has (testKey (row)));
    const mismatched = ordered (actual).filter (row => {
        const required = expected.get (testKey (row));
        return required && required.status !== row.status;
    });
    return {
        expected_count: expected.size, actual_count: actual.size,
        expected: ordered (expected), actual: ordered (actual), missing, unexpected, mismatched,
    };
}

function hasMismatch ({ missing, unexpected, mismatched }) {
    return Boolean (missing.length || unexpected.length || mismatched.length);
}

function* expectedRows (entries, parseErrors) {
    for (const [index, entry] of entries.entries ()) {
        const row = recover (parseErrors, `Coverage baseline row ${index + 1}`, () => {
            assert.ok (Array.isArray (entry), 'Expected a test tuple');
            const [suite, venue, test_id, status = 'passed'] = entry;
            assert.ok (status === 'passed' || status === 'skipped', `Invalid expected status for ${suite}/${test_id}`);
            return { suite, venue, test_id, status };
        });
        if (row) yield row;
    }
}

function exitCode (value) {
    assert.match (value ?? '', /^\d+$/, 'Missing or invalid runner exit code');
    const code = Number (value);
    assert.ok (code <= 255, 'Invalid runner exit code');
    return code;
}

function runFixtures (binary, fixtureRoot) {
    let firstFailure = 0;
    for (const kind of ['request', 'response']) {
        for (const prediction of [false, true]) {
            const directory = prediction ? `${kind}/prediction` : kind;
            const suite = `ti-rust::${directory}`;
            const fixtures = readdirSync (join (fixtureRoot, directory)).filter (file => file.endsWith ('.json')).sort ();
            for (const file of fixtures) {
                const venue = file.slice (0, -5);
                assert.match (venue, /^[a-z0-9]+$/, `Invalid fixture venue ${venue}`);
                const test_id = `${directory}/${file}`;
                const fixture = JSON.parse (readFileSync (join (fixtureRoot, test_id), 'utf8'));
                const cases = Object.values (fixture.methods).flat ();
                const runnable = cases.some (test => !test.disabled && !test.disabledRS);
                let status = 'skipped';
                if (!fixture.disabledRS && runnable) {
                    const args = [venue, `--${kind}`, ...(prediction ? ['--prediction'] : [])];
                    const result = spawnSync (binary, args, { encoding: 'utf8', timeout: 60_000 });
                    // A missing fixture can return zero without printing the static test summary.
                    const summary = `[INFO][RUST][TEST_SUCCESS] ${cases.length} static ${kind} tests passed.`;
                    status = result.status === 0 && result.stdout.split (/\r?\n/).includes (summary) ? 'passed' : 'failed';
                    if (status === 'failed') {
                        firstFailure ||= result.status || 1;
                        console.error (`${test_id}: ${result.error?.message ?? result.signal ?? 'static fixture failed'}`);
                        console.error (result.stdout, result.stderr);
                    }
                }
                console.log (JSON.stringify ({ suite, venue, test_id, status }));
            }
        }
    }
    process.exitCode = firstFailure;
}

function readNightly (read, errors, parseErrors) {
    const rust = readNextest (read, 'all-venues', undefined, errors, parseErrors).actual;
    const fixtures = [...jsonLines (read ('fixtures.run.jsonl'), 'fixtures.run.jsonl', parseErrors)];
    const transpiler = [...jsonLines (read ('transpiler.run.jsonl'), 'transpiler.run.jsonl', parseErrors)];
    if (!rust.some (row => row.status === 'passed')) errors.push ('No passing all-venues nextest tests');
    if (!fixtures.some (row => row.status === 'passed' && row.venue !== 'shared')) errors.push ('No passing venue fixture tests');
    if (!transpiler.some (row => row.status === 'passed')) errors.push ('No passing transpiler tests');
    return [...rust, ...fixtures, ...transpiler];
}

function publish (outputFile, report, coverage_summary, errors, parseErrors, stage) {
    const runnerExit = Object.values (report.exit_codes).find (code => code !== 0) ?? 0;
    if (hasMismatch (coverage_summary)) {
        const { missing, unexpected, mismatched } = coverage_summary;
        errors.push (`Test coverage mismatch (missing=${missing.length}, unexpected=${unexpected.length}, status=${mismatched.length})`);
    }
    const allErrors = errors.concat (parseErrors);
    const exit_code = runnerExit || (allErrors.length ? 1 : 0);
    const failure = exit_code ? { failure_stage: stage, exit_code, parse_errors: parseErrors } : {};
    process.exitCode = exit_code;
    writeReport (outputFile, { ...report, status: exit_code ? 'FAIL' : 'PASS', coverage_summary, errors: allErrors, ...failure });
    for (const error of allErrors) console.error (error);
}

function readBaseline (file, field, parseErrors) {
    const baseline = recover (parseErrors, 'Coverage baseline', () => {
        assert.ok (file, 'Missing coverage baseline');
        const value = JSON.parse (readFileSync (file, 'utf8'));
        assert.ok (value && typeof value === 'object' && !Array.isArray (value), 'Expected a JSON object');
        return value;
    });
    if (!baseline) return {};
    const baseline_sha = recover (parseErrors, 'Coverage baseline', () => {
        assert.match (baseline.baseline_sha, /^[0-9a-f]{40}$/, 'Invalid coverage baseline SHA');
        return baseline.baseline_sha;
    });
    if (!Array.isArray (baseline[field])) {
        parseErrors.push (`Missing or invalid coverage baseline list ${field}`);
        return { baseline_sha };
    }
    return { baseline_sha, expected: index (expectedRows (baseline[field], parseErrors), 'expected', parseErrors) };
}

function testKey (row) {
    return JSON.stringify ([row.suite, row.venue, row.test_id]);
}

function index (rows, label, parseErrors) {
    const indexed = new Map ();
    for (const row of rows) {
        recover (parseErrors, 'Coverage reconciliation', () => {
            assert.ok ([row.suite, row.venue, row.test_id].every ((field) => typeof field === 'string' && field.length > 0),
                `Invalid ${label} test identity`);
            assert.ok (['passed', 'skipped', 'failed'].includes (row.status), `Invalid ${label} status for ${testKey (row)}`);
            const key = testKey (row);
            assert.ok (!indexed.has (key), `Duplicate ${label} test ${key}`);
            indexed.set (key, row);
        });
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

function main ([evidenceDir, outputFile, cargo_format_mode, baselinePath, ...runnerArgs]) {
    assert.ok (outputFile, 'Usage: ccxt-ci-coverage-report.mjs <evidence-dir> <report.json> <cargo-format-mode|nightly> '
        + '[baseline] [rust-exit [transpiler-exit fixtures-exit] | --emit-stage-failure <stage> --exit-code <code>]');
    const errors = [];
    const parseErrors = [];
    const candidate_sha = recover (parseErrors, 'CI identity', () => {
        const sha = process.env.CI_COMMIT_SHA ?? '';
        assert.match (sha, /^[0-9a-f]{40}$/, 'Invalid CI_COMMIT_SHA');
        return sha;
    });
    const ids = {
        candidate_sha,
        pipeline_id: recover (parseErrors, 'CI identity', () => jobId ('CI_PIPELINE_ID')),
        job_id: recover (parseErrors, 'CI identity', () => jobId ('CI_JOB_ID')),
    };
    if (!evidenceDir) parseErrors.push ('Missing evidence directory');
    const read = (file) => recover (parseErrors, file, () => {
        if (!evidenceDir) return undefined;
        try {
            return readFileSync (join (evidenceDir, file), 'utf8');
        } catch (error) {
            if (error.code !== 'ENOENT') throw error;
            return undefined;
        }
    });
    const nightly = cargo_format_mode === 'nightly';
    if (!nightly && !['changed_handwritten_ratchet', 'workspace_all'].includes (cargo_format_mode)) {
        parseErrors.push ('Invalid cargo format mode');
    }
    const stageFailure = runnerArgs[0] === '--emit-stage-failure';
    const baseline = (baselinePath || nightly || stageFailure)
        ? readBaseline (baselinePath, nightly ? 'nightly' : 'rust_verify', parseErrors) : {};
    const report = nightly ? { schema_version: 'ccxt-nightly-coverage/v1', ...ids } : {
        schema_version: 'ccxt-ci-evidence/v1', ...ids, effective_checks: effectiveChecks, cargo_format_mode,
    };
    if (baseline.baseline_sha) report.baseline_sha = baseline.baseline_sha;

    let stage = 'coverage';
    let expected = baseline.expected;
    let actual = [];
    if (stageFailure) {
        const [, failedStage, flag, value] = runnerArgs;
        const code = recover (parseErrors, 'Stage failure', () => {
            assert.ok (runnerArgs.length === 4 && /^[a-z][a-z0-9_-]*$/.test (failedStage) && flag === '--exit-code',
                'Expected --emit-stage-failure <stage> --exit-code <code>');
            const rc = exitCode (value);
            assert.ok (rc !== 0, 'Stage failure exit code must be nonzero');
            return rc;
        });
        if (code) {
            stage = failedStage;
            report.exit_codes = { [stage]: code };
            errors.push (`Stage ${stage} failed with exit code ${code}`);
        } else {
            report.exit_codes = {};
        }
    } else {
        const [rustExit, transpilerExit, fixturesExit] = runnerArgs;
        const runnerCode = (name, value) => recover (parseErrors, name, () => exitCode (value)) ?? 0;
        if (nightly) {
            report.exit_codes = {
                all_venues: runnerCode ('all_venues', rustExit),
                fixtures: runnerCode ('fixtures', fixturesExit),
                transpiler: runnerCode ('transpiler', transpilerExit),
            };
            actual = readNightly (read, errors, parseErrors);
        } else {
            report.exit_codes = { rust: runnerCode ('rust', rustExit ?? '0') };
            const evidence = [
                ...Object.keys (requiredBinaries).map (pkg => readNextest (read, pkg, pkg, errors, parseErrors)),
                ...['ccxt-common', 'ccxt-base'].map (pkg => readDoctests (read, pkg, errors, parseErrors)),
            ];
            const listed = index (evidence.flatMap (entry => entry.expected), 'listed', parseErrors);
            if (expected && hasMismatch (reconcile (expected, listed))) errors.push ('Protected Rust coverage mismatch');
            expected ??= listed;
            actual = evidence.flatMap (entry => entry.actual);
        }
    }
    const summary = reconcile (expected ?? new Map (), index (actual, 'actual', parseErrors));
    publish (outputFile, report, summary, errors, parseErrors, stage);
}

if (process.argv[1] && resolve (process.argv[1]) === fileURLToPath (import.meta.url)) {
    try {
        const args = process.argv.slice (2);
        if (args[0] === '--offline-fixtures') runFixtures (...args.slice (1));
        else main (args);
    } catch (error) {
        console.error (error);
        process.exitCode ||= 1;
    }
}
