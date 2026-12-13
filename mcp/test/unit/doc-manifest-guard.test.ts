import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

for (const fixture of [ 'missing', 'empty', 'undocumented exchange', 'documented' ]) {
    test (`doc manifest from ${fixture} Exchange.ts`, (t) => {
        const repo = fs.mkdtempSync (path.join (os.tmpdir (), 'ccxt-doc-manifest-'));
        t.after (() => fs.rmSync (repo, { recursive: true, force: true }));
        const scripts = path.join (repo, 'mcp', 'scripts');
        const base = path.join (repo, 'ts', 'src', 'base');
        fs.mkdirSync (scripts, { recursive: true });
        fs.mkdirSync (base, { recursive: true });
        const script = path.join (scripts, 'build-doc-manifest.mjs');
        fs.copyFileSync (new URL ('../../scripts/build-doc-manifest.mjs', import.meta.url), script);
        if (fixture !== 'missing') {
            const source = (fixture !== 'empty') ? `class Exchange {
    /**
     * @description fetch server time
     */
    async fetchTime () {}
}` : 'class Exchange {}';
            fs.writeFileSync (path.join (base, 'Exchange.ts'), source);
        }
        if (fixture === 'documented' || fixture === 'undocumented exchange') {
            const source = (fixture === 'documented') ? `class kraken {
    /**
     * @description fetch an account balance
     */
    async fetchBalance () {}
}` : 'class kraken {}';
            fs.writeFileSync (path.join (base, '..', 'kraken.ts'), source);
        }
        const result = spawnSync (process.execPath, [script], { cwd: path.join (repo, 'mcp'), encoding: 'utf8' });
        assert.ifError (result.error);
        const output = path.join (repo, 'mcp', 'js', 'data', 'method-docs.json');
        if (fixture === 'documented') {
            assert.equal (result.status, 0, result.stderr);
            const manifest = JSON.parse (fs.readFileSync (output, 'utf8'));
            assert.equal (manifest.base.fetchTime.description, 'fetch server time');
            assert.equal (manifest.exchanges.kraken.fetchBalance.description, 'fetch an account balance');
        } else {
            assert.equal (result.status, 1, result.stderr);
            const error = {
                'missing': /missing ts\/src\/base\/Exchange\.ts/,
                'empty': /empty base manifest/,
                'undocumented exchange': /empty exchange manifest/,
            }[fixture];
            assert.match (result.stderr, error);
            assert.equal (fs.existsSync (output), false);
        }
    });
}
