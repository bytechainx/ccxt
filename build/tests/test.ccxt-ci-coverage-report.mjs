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
            if (target === 'ccxt_common') tests.push(orderRouterTest);
            if (target === 'binance_raw_ws') tests.push(...wsTests);
            suites[id] = {
                status: 'listed', 'package-name': pkg, 'binary-name': target, 'binary-id': id,
                testcases: Object.fromEntries(tests.map(name => [name, testCase])),
            };
            for (const name of tests) events.push(JSON.stringify({ type: 'test', event: 'ok', name: `${id}$${name}` }));
        }
        write(`${pkg}.list.json`, JSON.stringify({ 'rust-suites': suites }));
        write(`${pkg}.run.jsonl`, events.join('\n') + '\n');
    }
    write('ccxt-common.doc.list', 'src/lib.rs - demo (line 42): test\nsrc/lib.rs - ignored (line 99): test\n\n2 tests, 0 benchmarks\n');
    write('ccxt-common.doc.ignored', 'src/lib.rs - ignored (line 99): test\n\n1 test, 0 benchmarks\n');
    write('ccxt-common.doc.run', 'running 2 tests\ntest src/lib.rs - demo (line 42) ... ok\ntest src/lib.rs - ignored (line 99) ... ignored\n\ntest result: ok. 1 passed; 0 failed; 1 ignored\n');
    write('ccxt-base.doc.list', '0 tests, 0 benchmarks\n');
    write('ccxt-base.doc.ignored', '0 tests, 0 benchmarks\n');
    write('ccxt-base.doc.run', 'running 0 tests\n\ntest result: ok. 0 passed; 0 failed\n');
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

for (const [label, change, error] of [
    ['missing test', text => text.replace('"event":"ok"', '"event":"ignored"'), /coverage mismatch/],
    ['same-count replacement', text => text.replace('checks::baseline', 'checks::elsewhere'), /coverage mismatch/],
    ['duplicate test', text => text + text, /Duplicate actual test/],
]) {
    test(`rejects ${label} without writing a report`, t => {
        const { read, write, run } = fixture(t);
        write(replayLog, change(read(replayLog)));
        const result = run();
        assert.equal(result.status, 1, result.stderr);
        assert.match(result.stderr, error);
        assert.equal(result.report, undefined);
    });
}

test('requires the exact runnable Order Router fixture test in the common unit suite', t => {
    const { read, write, run } = fixture(t);
    for (const file of ['ccxt-common.list.json', 'ccxt-common.run.jsonl']) {
        write(file, read(file).replaceAll(orderRouterTest, `other_module::${orderRouterTest.split('::').at(-1)}`));
    }
    const result = run();
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Required Order Router fixture test is missing/);
    assert.equal(result.report, undefined);
});

test('requires the listed Order Router fixture test to pass', t => {
    const { read, write, run } = fixture(t);
    const file = 'ccxt-common.run.jsonl';
    write(file, read(file).split('\n').map(line => line.includes(orderRouterTest) ? line.replace('"ok"', '"failed"') : line).join('\n'));
    const result = run();
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Required Order Router fixture test did not pass/);
    assert.equal(result.report, undefined);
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
        assert.ok(result.stderr.includes(`Required venue ${venue} has no passed tests`), result.stderr);
        assert.equal(result.report, undefined);
    });
}

test('records matched test identities, runnable doctests and both supported format modes', t => {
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
        assert.equal(expected_count, 13);
        assert.equal(actual_count, 13);
        assert.deepEqual(actual, expected);
        assert.deepEqual(actual.filter(row => row.suite.endsWith('::doctest')), [{
            suite: 'ccxt-common::doctest', venue: 'shared', test_id: 'src/lib.rs - demo (line 42)', status: 'passed',
        }]);
        assert.deepEqual(actual.filter(row => row.suite === 'ccxt-pro::binance_raw_ws').map(row => row.venue).sort(),
            ['binance', 'binancecoinm', 'binanceusdm', 'shared']);
        assert.ok(actual.some(row => row.test_id === orderRouterTest && row.venue === 'shared'));
    }
    const invalid = run('');
    assert.equal(invalid.status, 1);
    assert.match(invalid.stderr, /Invalid cargo format mode/);
    assert.equal(invalid.report, undefined);
});

test('rejects inconsistent doctest listings without writing a report', t => {
    const { read, write, run } = fixture(t);
    const file = 'ccxt-common.doc.list';
    write(file, read(file).replace('2 tests', '3 tests'));
    const result = run();
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Invalid doctest listing/);
    assert.equal(result.report, undefined);
});

test('protected PR baseline rejects a replacement that appears in both discovery and execution', t => {
    const { dir, read, write, run } = fixture(t);
    const { report } = run();
    const rust_verify = report.coverage_summary.actual.map(({ suite, venue, test_id }) => [
        suite, venue, test_id.replace(/ \(line \d+\)$/, ''),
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
    write('transpiler.run.jsonl', JSON.stringify(transpiler) + '\n');
    const nightly = [
        ...wsTests.map((name, index) => ['ccxt-pro::binance_raw_ws', ['binance', 'binanceusdm', 'binancecoinm'][index], name, 'passed']),
        ['ccxt-pro::binance_raw_ws', 'shared', 'checks::baseline', 'passed'],
        [transpiler.suite, transpiler.venue, transpiler.test_id, transpiler.status],
    ];
    write('baseline.json', JSON.stringify({ baseline_sha: candidate, nightly }));
    const baseline = path.join(dir, 'baseline.json');
    assert.equal(run('nightly', baseline, '0', '0').report.status, 'PASS');
    write('all-venues.run.jsonl', read(replayLog)
        .replace(`"event":"ok","name":"ccxt-pro::binance_raw_ws$${wsTests[0]}`, `"event":"ignored","name":"ccxt-pro::binance_raw_ws$${wsTests[0]}`)
        .replace('checks::baseline', 'checks::replacement'));
    write('transpiler.run.jsonl', JSON.stringify({ ...transpiler, status: 'failed' }) + '\n');
    const { status, report } = run('nightly', baseline, '0', '1');
    assert.equal(status, 1);
    assert.equal(report.status, 'FAIL');
    assert.equal(report.coverage_summary.actual_count, report.coverage_summary.expected_count);
    assert.deepEqual(report.coverage_summary.missing.map(row => row.test_id), ['checks::baseline']);
    assert.deepEqual(report.coverage_summary.unexpected.map(row => row.test_id), ['checks::replacement']);
    assert.deepEqual(report.coverage_summary.mismatched.map(row => row.status), ['skipped', 'failed']);
});
