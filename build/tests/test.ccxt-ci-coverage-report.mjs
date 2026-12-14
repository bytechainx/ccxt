import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('../utils/ccxt-ci-coverage-report.mjs', import.meta.url));
const candidate = 'a'.repeat(40);
const mode = 'changed_handwritten_ratchet';
const orderRouterTest = 'order_router_selftest::tests::order_router_matches_the_shared_fixture';
const wsTests = [
    'binance_spot_watch_ticker_captures_raw_message',
    'binance_usdm_watch_ticker_captures_raw_message',
    'binance_coinm_watch_ticker_captures_raw_message',
];

function fixture(t) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-ci-coverage-'));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    const packages = {
        'ccxt-common': ['ccxt_common', 'datetime_compat', 'internals_compat', 'signing_compat'],
        'ccxt-base': ['ccxt_base', 'binance_bc10_lossless_parity', 'binance_raw_rest'],
        'ccxt-pro': ['binance_raw_ws'],
    };
    const write = (filename, data) => fs.writeFileSync(path.join(dir, filename), data);
    for (const [pkg, targets] of Object.entries(packages)) {
        const suites = {};
        const testCase = { kind: 'test', ignored: false, 'filter-match': { status: 'matches' } };
        const events = [];
        for (const target of targets) {
            const id = `${pkg}::${target}`;
            const tests = ['checks::baseline'];
            if (target === 'ccxt_common') tests.push(orderRouterTest, 'checks::ignored');
            if (target === 'binance_raw_ws') tests.push(...wsTests);
            suites[id] = {
                status: 'listed', 'package-name': pkg, 'binary-name': target, 'binary-id': id,
                testcases: Object.fromEntries(tests.map(name => [name, name === 'checks::ignored'
                    ? { ...testCase, ignored: true, 'filter-match': { status: 'mismatch', reason: 'ignored' } }
                    : testCase])),
            };
            for (const name of tests.filter(name => name !== 'checks::ignored')) {
                events.push(JSON.stringify({ type: 'test', event: 'ok', name: `${id}$${name}` }));
            }
        }
        write(`${pkg}.list.json`, JSON.stringify({ 'rust-suites': suites }));
        write(`${pkg}.run.jsonl`, events.join('\n') + '\n');
    }
    write('ccxt-common.doc.list', 'src/lib.rs - demo (line 42): test\nsrc/lib.rs - ignored (line 99): test\n\n2 tests, 0 benchmarks\n');
    write('ccxt-common.doc.ignored', 'src/lib.rs - ignored (line 99): test\n\n1 test, 0 benchmarks\n');
    write('ccxt-common.doc.run', 'running 2 tests\ntest src/lib.rs - demo (line 42) ... ok\ntest src/lib.rs - ignored (line 99) ... ignored\n\ntest result: ok. 1 passed; 0 failed; 1 ignored\n');
    write('ccxt-base.doc.list', '0 tests, 0 benchmarks\n');
    write('ccxt-base.doc.ignored', '0 tests, 0 benchmarks\n');
    write('ccxt-base.doc.run', 'running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n');
    const run = (formatMode = mode, ...args) => {
        const output = path.join(dir, 'report.json');
        fs.rmSync(output, { force: true });
        const result = spawnSync(process.execPath, [script, dir, output, formatMode, ...args], {
            env: { ...process.env, CI_COMMIT_SHA: candidate, CI_PIPELINE_ID: '123', CI_JOB_ID: '456' },
            encoding: 'utf8',
        });
        assert.ifError(result.error);
        const report = fs.existsSync(output) ? JSON.parse(fs.readFileSync(output, 'utf8')) : undefined;
        assert.equal(fs.existsSync(`${output}.tmp`), false);
        return { ...result, report };
    };
    const read = filename => fs.readFileSync(path.join(dir, filename), 'utf8');
    return { read, write, run, dir };
}

const replayLog = 'ccxt-pro.run.jsonl';

for (const [label, transform, discrepancy] of [
    ['missing test', text => text.replace(/^.*\n/, ''), 'missing'],
    ['same-count replacement', text => text.replace('checks::baseline', 'checks::elsewhere'), 'unexpected'],
    ['unplanned skip', text => text.replace('"event":"ok"', '"event":"ignored"'), 'mismatched'],
]) {
    test(`records ${label} in a failed report`, t => {
        const { read, write, run } = fixture(t);
        write(replayLog, transform(read(replayLog)));
        const { status, stderr, report } = run();
        assert.equal(status, 1, stderr);
        assert.match(stderr, /coverage mismatch/);
        assert.equal(report.status, 'FAIL');
        assert.equal(report.coverage_summary[discrepancy].length, 1);
    });
}

test('reports duplicate test identities and retains the unique results', t => {
    const { read, write, run } = fixture(t);
    write(replayLog, read(replayLog).repeat(2));
    const { status, stderr, report } = run();
    assert.equal(status, 1, stderr);
    assert.match(stderr, /Duplicate actual test .*binance_raw_ws/);
    assert.equal(report.status, 'FAIL');
    assert.equal(report.failure_stage, 'coverage');
    assert.equal(report.exit_code, 1);
    assert.ok(report.parse_errors.some(error => /Duplicate actual test .*binance_raw_ws/.test(error)));
    const { expected, actual } = report.coverage_summary;
    assert.equal(actual.length, 15);
    assert.deepEqual(actual, expected);
});

test('recovers nextest records around a corrupt line and before a truncated line', t => {
    const { read, write, run } = fixture(t);
    const [first, ...rest] = read(replayLog).trimEnd().split('\n');
    write(replayLog, [first, 'broken json', ...rest, '{"type":"test"'].join('\n'));
    const { status, stderr, report } = run(mode, '', '101');
    assert.equal(status, 101, stderr);
    assert.equal(report.status, 'FAIL');
    assert.equal(report.failure_stage, 'coverage');
    assert.equal(report.exit_code, 101);
    assert.equal(report.parse_errors.length, 2);
    assert.match(report.parse_errors[0], /ccxt-pro\.run\.jsonl:2:/);
    assert.match(report.parse_errors[1], /ccxt-pro\.run\.jsonl:6:/);
    assert.equal(report.coverage_summary.actual_count, 15);
    assert.deepEqual(report.coverage_summary.actual, report.coverage_summary.expected);
});

test('requires the exact runnable Order Router fixture test in the common unit suite', t => {
    const { read, write, run } = fixture(t);
    for (const file of ['ccxt-common.list.json', 'ccxt-common.run.jsonl']) {
        write(file, read(file).replaceAll(orderRouterTest, `other_module::${orderRouterTest.split('::').at(-1)}`));
    }
    const result = run();
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Required Order Router fixture test is missing/);
    assert.equal(result.report.status, 'FAIL');
});

test('records nextest and doctest failures and keeps the runner exit code', t => {
    const { read, write, run } = fixture(t);
    const file = 'ccxt-common.run.jsonl';
    write(file, read(file).split('\n').map(line => line.includes(orderRouterTest) ? line.replace('"ok"', '"failed"') : line).join('\n'));
    const docs = 'ccxt-common.doc.run';
    write(docs, read(docs).replace('... ok', '... FAILED').replace('result: ok. 1 passed; 0 failed', 'result: FAILED. 0 passed; 1 failed'));
    const { status, report } = run(mode, '', '100');
    assert.equal(status, 100);
    assert.equal(report.status, 'FAIL');
    assert.deepEqual(report.exit_codes, { rust: 100 });
    const { actual, mismatched } = report.coverage_summary;
    assert.deepEqual(mismatched.map(row => [row.test_id, row.status]), [
        [orderRouterTest, 'failed'], ['src/lib.rs - demo (line 42)', 'failed'],
    ]);
    assert.equal(actual.filter(row => row.status === 'skipped').length, 2);
});

test('preserves other suite results when test compilation produces no evidence', t => {
    const { write, run } = fixture(t);
    write('ccxt-pro.list.json', '');
    write('ccxt-pro.run.jsonl', '');
    const { status, stderr, report } = run(mode, '', '101');
    assert.equal(status, 101);
    assert.match(stderr, /Missing nextest evidence for ccxt-pro/);
    assert.equal(report.status, 'FAIL');
    assert.ok(report.coverage_summary.actual.some(row => row.test_id === orderRouterTest));
});

for (const [testId, venue] of wsTests.map((name, index) => [name, ['binance', 'binanceusdm', 'binancecoinm'][index]])) {
    test(`rejects missing required venue ${venue} when list and run agree`, t => {
        const { read, write, run } = fixture(t);
        const listFile = 'ccxt-pro.list.json';
        const list = JSON.parse(read(listFile));
        delete list['rust-suites']['ccxt-pro::binance_raw_ws'].testcases[testId];
        write(listFile, JSON.stringify(list));
        write(replayLog, read(replayLog).split('\n').filter(line => !line.includes(testId)).join('\n'));
        const result = run();
        assert.equal(result.status, 1, result.stderr);
        assert.ok(result.stderr.includes(`Required venue ${venue} has no runnable tests`), result.stderr);
        assert.equal(result.report.status, 'FAIL');
    });
}

test('records passed and ignored nextest tests and doctests in both format modes', t => {
    const { run } = fixture(t);
    for (const formatMode of [mode, 'workspace_all']) {
        const { status, stderr, report } = run(formatMode);
        assert.equal(status, 0, stderr);
        assert.equal(report.candidate_sha, candidate);
        assert.equal(report.pipeline_id, 123);
        assert.equal(report.job_id, 456);
        assert.equal(report.status, 'PASS');
        assert.equal(report.cargo_format_mode, formatMode);
        const { expected_count, actual_count, expected, actual } = report.coverage_summary;
        assert.equal(expected_count, 15);
        assert.equal(actual_count, 15);
        assert.deepEqual(actual, expected);
        assert.deepEqual(actual.filter(row => row.suite.endsWith('::doctest')), [{
            suite: 'ccxt-common::doctest', venue: 'shared', test_id: 'src/lib.rs - demo (line 42)', status: 'passed',
        }, {
            suite: 'ccxt-common::doctest', venue: 'shared', test_id: 'src/lib.rs - ignored (line 99)', status: 'skipped',
        }]);
        assert.ok(actual.some(row => row.test_id === 'checks::ignored' && row.status === 'skipped'));
        assert.deepEqual(actual.filter(row => row.suite === 'ccxt-pro::binance_raw_ws').map(row => row.venue).sort(),
            ['binance', 'binancecoinm', 'binanceusdm', 'shared']);
        assert.ok(actual.some(row => row.test_id === orderRouterTest && row.venue === 'shared'));
    }
    const invalid = run('');
    assert.equal(invalid.status, 1);
    assert.match(invalid.stderr, /Invalid cargo format mode/);
    assert.equal(invalid.report.status, 'FAIL');
    assert.equal(invalid.report.failure_stage, 'coverage');
    assert.equal(invalid.report.coverage_summary.actual_count, 15);
});

test('reports inconsistent doctest listings with recovered discovery and execution records', t => {
    const { read, write, run } = fixture(t);
    const file = 'ccxt-common.doc.list';
    write(file, read(file).replace('2 tests', '3 tests'));
    const { status, stderr, report } = run();
    assert.equal(status, 1, stderr);
    assert.match(stderr, /Invalid doctest listing for ccxt-common \(list\)/);
    assert.equal(report.status, 'FAIL');
    assert.equal(report.failure_stage, 'coverage');
    assert.equal(report.exit_code, 1);
    assert.deepEqual(report.parse_errors, ['Invalid doctest listing for ccxt-common (list)']);
    assert.equal(report.coverage_summary.actual_count, 15);
    assert.deepEqual(report.coverage_summary.actual, report.coverage_summary.expected);
});

for (const [label, summary, diagnostics] of [
    ['inconsistent ok counts', 'ok. 9 passed; 0 failed; 1 ignored', [/counts for ccxt-common do not match/]],
    ['FAILED status with matching counts', 'FAILED. 1 passed; 0 failed; 1 ignored', [/ccxt-common reported FAILED/]],
    ['FAILED status with inconsistent counts', 'FAILED. 1 passed; 1 failed; 1 ignored', [
        /ccxt-common reported FAILED/, /counts for ccxt-common do not match/,
    ]],
    ['missing ignored count', 'ok. 1 passed; 0 failed', [/Invalid doctest result for ccxt-common/]],
    ['duplicate summaries', 'ok. 1 passed; 0 failed; 1 ignored\ntest result: ok. 1 passed; 0 failed; 1 ignored', [
        /Invalid doctest result for ccxt-common/,
    ]],
]) {
    test(`fails doctest coverage for ${label} and keeps the execution records`, t => {
        const { read, write, run } = fixture(t);
        const file = 'ccxt-common.doc.run';
        write(file, read(file).replace(/^test result: .*$/m, `test result: ${summary}`));
        const { status, stderr, report } = run();
        assert.equal(status, 1, stderr);
        assert.equal(report.status, 'FAIL');
        assert.equal(report.failure_stage, 'coverage');
        assert.equal(report.exit_code, 1);
        assert.equal(report.parse_errors.length, diagnostics.length);
        for (const [index, diagnostic] of diagnostics.entries()) assert.match(report.parse_errors[index], diagnostic);
        assert.equal(report.coverage_summary.actual_count, 15);
        assert.deepEqual(report.coverage_summary.actual, report.coverage_summary.expected);
    });
}

test('emits a candidate-bound report for a clippy failure before any tests run', t => {
    const { dir, write, run } = fixture(t);
    const expected = { suite: 'ccxt-common::ccxt_common', venue: 'shared', test_id: orderRouterTest, status: 'passed' };
    const nightly = { suite: 'ti-rust::request', venue: 'binance', test_id: 'request/binance.json', status: 'passed' };
    const baselineSha = 'b'.repeat(40);
    write('baseline.json', JSON.stringify({ baseline_sha: baselineSha,
        rust_verify: [Object.values(expected)], nightly: [Object.values(nightly)],
    }));
    for (const [formatMode, schema, expectedRow] of [
        [mode, 'ccxt-ci-evidence/v1', expected],
        ['nightly', 'ccxt-nightly-coverage/v1', nightly],
    ]) {
        const { status, stderr, report } = run(formatMode, path.join(dir, 'baseline.json'),
            '--emit-stage-failure', 'clippy', '--exit-code', '101');
        assert.equal(status, 101, stderr);
        assert.equal(report.status, 'FAIL');
        assert.equal(report.failure_stage, 'clippy');
        assert.equal(report.exit_code, 101);
        assert.equal(report.schema_version, schema);
        assert.equal(report.candidate_sha, candidate);
        assert.equal(report.pipeline_id, 123);
        assert.equal(report.job_id, 456);
        assert.equal(report.baseline_sha, baselineSha);
        assert.match(report.errors.join('\n'), /clippy.*101/);
        assert.deepEqual(report.coverage_summary.expected, [expectedRow]);
        assert.deepEqual(report.coverage_summary.actual, []);
        assert.deepEqual(report.coverage_summary.missing, [expectedRow]);
    }
});

test('GitLab rust-verify EXIT trap publishes a report and preserves pre-test failures', async t => {
    const ci = fs.readFileSync(new URL('../../.gitlab-ci.yml', import.meta.url), 'utf8');
    const trap = ci.match(/^ {6}publish_coverage_report\(\) \{[\s\S]*?^ {6}trap cleanup_rust_verify EXIT$/m);
    const stages = ci.match(/^ {6}CURRENT_STAGE=fmt$[\s\S]*?(?=^ {6}CURRENT_STAGE=test$)/m);
    assert.ok(trap, 'Expected the rust-verify EXIT trap and report publisher');
    assert.ok(stages, 'Expected the rust-verify pre-test stages');
    const baseline = fileURLToPath(new URL('../utils/ccxt-ci-expected-coverage.json', import.meta.url));

    for (const [stage, exitCode] of [['fmt', 23], ['check', 37], ['clippy', 101], ['doc', 42]]) {
        await t.test(stage, t => {
            const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ccxt-rust-verify-trap-'));
            t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
            const result = spawnSync('bash', ['-c', `
set -eo pipefail
WORK_TMP="$PWD/work"
report_file="$WORK_TMP/report/ccxt-ci-evidence.json"
report_artifact="$PWD/ccxt-ci-evidence.json"
report_script="$1"
baseline="$2"
failed_stage="$3"
stage_exit_code="$4"
cargo_format_mode=workspace_all
CURRENT_STAGE=prepare
report_enabled=true
SCCACHE_ENV=()
BRIDGE_PID=""
mkdir -p "$WORK_TMP"/{repo,report,evidence}
as_rust() { shift 3; "$@"; }
cargo_offline() {
    if [ "$1" = "$failed_stage" ]; then return "$stage_exit_code"; fi
}
${trap[0]}
${stages[0]}
`, 'rust-verify', script, baseline, stage, String(exitCode)], {
                cwd: dir,
                env: { ...process.env, CI_COMMIT_SHA: candidate, CI_PIPELINE_ID: '123', CI_JOB_ID: '456' },
                encoding: 'utf8',
            });
            assert.ifError(result.error);
            assert.equal(result.status, exitCode, result.stderr);
            const report = JSON.parse(fs.readFileSync(path.join(dir, 'ccxt-ci-evidence.json'), 'utf8'));
            assert.equal(report.status, 'FAIL');
            assert.equal(report.failure_stage, stage);
            assert.equal(report.exit_code, exitCode);
            assert.deepEqual(report.exit_codes, { [stage]: exitCode });
            assert.equal(report.candidate_sha, candidate);
            assert.deepEqual(report.parse_errors, []);
            assert.equal(fs.existsSync(path.join(dir, 'work')), false);
        });
    }
});

test('protected PR baseline rejects a replacement that appears in both discovery and execution', t => {
    const { dir, read, write, run } = fixture(t);
    const { report } = run();
    const rust_verify = report.coverage_summary.actual.map(({ suite, venue, test_id, status }) => [
        suite, venue, test_id, status,
    ]);
    write('baseline.json', JSON.stringify({ baseline_sha: candidate, rust_verify }));
    const baseline = path.join(dir, 'baseline.json');
    assert.equal(run(mode, baseline).status, 0);
    for (const file of ['ccxt-pro.list.json', replayLog]) {
        write(file, read(file).replace('checks::baseline', 'checks::replacement'));
    }
    const result = run(mode, baseline);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Protected Rust coverage mismatch/);
});

test('Nightly reports failed, skipped, missing, and unexpected test identities', t => {
    const { dir, read, write, run } = fixture(t);
    write('all-venues.list.json', read('ccxt-pro.list.json'));
    write('all-venues.run.jsonl', read(replayLog));
    const transpiler = { suite: 'transpiler.test.ts', venue: 'shared', test_id: 'typed endpoint', status: 'passed' };
    const offline = { suite: 'ti-rust::request', venue: 'binance', test_id: 'request/binance.json', status: 'passed' };
    const skipped = { suite: 'ti-rust::response', venue: 'grvt', test_id: 'response/grvt.json', status: 'skipped' };
    write('transpiler.run.jsonl', JSON.stringify(transpiler) + '\n');
    write('fixtures.run.jsonl', [offline, skipped].map(row => JSON.stringify(row)).join('\n'));
    const nightly = [
        ...wsTests.map((name, index) => ['ccxt-pro::binance_raw_ws', ['binance', 'binanceusdm', 'binancecoinm'][index], name, 'passed']),
        ['ccxt-pro::binance_raw_ws', 'shared', 'checks::baseline', 'passed'],
        ...[offline, skipped, transpiler].map(({ suite, venue, test_id, status }) => [suite, venue, test_id, status]),
    ];
    write('baseline.json', JSON.stringify({ baseline_sha: candidate, nightly }));
    const baseline = path.join(dir, 'baseline.json');
    assert.equal(run('nightly', baseline, '0', '0', '0').report.status, 'PASS');
    write('all-venues.run.jsonl', read(replayLog)
        .replace(`"event":"ok","name":"ccxt-pro::binance_raw_ws$${wsTests[0]}`, `"event":"ignored","name":"ccxt-pro::binance_raw_ws$${wsTests[0]}`)
        .replace('checks::baseline', 'checks::replacement'));
    write('fixtures.run.jsonl', [skipped, { ...offline, status: 'failed' }].map(row => JSON.stringify(row)).join('\n'));
    write('transpiler.run.jsonl', JSON.stringify({ ...transpiler, status: 'failed' }) + '\n');
    const { status, report } = run('nightly', baseline, '0', '1', '37');
    assert.equal(status, 37);
    assert.equal(report.status, 'FAIL');
    assert.deepEqual(report.exit_codes, { all_venues: 0, fixtures: 37, transpiler: 1 });
    assert.equal(report.coverage_summary.actual_count, report.coverage_summary.expected_count);
    assert.deepEqual(report.coverage_summary.missing.map(row => row.test_id), ['checks::baseline']);
    assert.deepEqual(report.coverage_summary.unexpected.map(row => row.test_id), ['checks::replacement']);
    assert.deepEqual(report.coverage_summary.mismatched.map(row => row.status), ['skipped', 'failed', 'failed']);
});

test('fixture execution requires a real offline CLI summary and preserves the first failure', t => {
    const { dir, write } = fixture(t);
    for (const kind of ['request', 'response']) fs.mkdirSync(path.join(dir, kind, 'prediction'), { recursive: true });
    const cases = { methods: { fetchTicker: [{}] } };
    write('request/binance.json', JSON.stringify(cases));
    write('request/prediction/kalshi.json', JSON.stringify(cases));
    write('response/grvt.json', JSON.stringify({ ...cases, disabledRS: true }));
    write('response/okx.json', JSON.stringify(cases));
    write('response/prediction/opinion.json', JSON.stringify({ methods: {} }));
    const bin = path.join(dir, 'ti-rust');
    write('ti-rust', `#!/bin/sh
case "$*" in
    'binance --request') printf '%s\\n' '[INFO][RUST][TEST_SUCCESS] 1 static request tests passed.' ;;
    'kalshi --request --prediction') exit 23 ;;
    'okx --response') exit 0 ;;
    *) exit 99 ;;
esac
`);
    fs.chmodSync(bin, 0o755);
    const result = spawnSync(process.execPath, [script, '--offline-fixtures', bin, dir], { encoding: 'utf8' });
    assert.ifError(result.error);
    assert.equal(result.status, 23, result.stderr);
    const rows = result.stdout.trim().split('\n').map(JSON.parse);
    assert.deepEqual(rows.map(({ venue, status }) => [venue, status]), [
        ['binance', 'passed'], ['kalshi', 'failed'], ['grvt', 'skipped'], ['okx', 'failed'], ['opinion', 'skipped'],
    ]);
});
