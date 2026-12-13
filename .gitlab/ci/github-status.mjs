#!/usr/bin/env node
// Run from a trusted controller. Candidate code runs exclusively in GitLab jobs.
import { execFileSync } from 'node:child_process';

const github = 'repos/bytechainx/ccxt';
const project = 'projects/61';
const host = 'git.xhyperium.com';
const [controlRef, controlSha, selected] = process.argv.slice(2);
const shaPattern = /^[0-9a-f]{40}$/;
if (!/^[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(controlRef ?? '') || !shaPattern.test(controlSha ?? '')) {
    throw new Error('Usage: github-status.mjs <GitLab control branch> <trusted 40-character config SHA>');
}
if (selected && !/^(main|[1-9][0-9]*)$/.test(selected)) throw new Error('Select main or a numeric PR');
function read(command, args, input) {
    return JSON.parse(execFileSync(command, args, { encoding: 'utf8', input, maxBuffer: 16 * 1024 * 1024, timeout: 60_000 }));
}
const gh = (path, ...args) => read('gh', ['api', `${github}/${path}`, ...args]);
function gl(path, body) {
    const args = ['api', '--hostname', host, `${project}/${path}`];
    if (body) args.push('-X', 'POST', '-H', 'Content-Type: application/json', '--input', '-');
    return read('glab', args, body && JSON.stringify(body));
}
function report(candidate, pipeline, state) {
    const context = candidate.number ? `gitlab/ccxt/${candidate.base}` : 'gitlab/ccxt-push';
    const url = pipeline.web_url;
    const old = gh(`commits/${candidate.head}/status`).statuses.find(status => status.context === context);
    if (old?.state === state && old.target_url === url) return;
    gh(`statuses/${candidate.head}`, '-f', `state=${state}`, '-f', `context=${context}`, '-f', `target_url=${url}`,
        '-f', `description=GitLab pipeline ${pipeline.id} (${candidate.sha.slice(0, 12)})`);
}
function reconcile(candidate) {
    if (!shaPattern.test(candidate.head) || !shaPattern.test(candidate.sha)) throw new Error('Invalid source SHA');
    const name = `ccxt ${candidate.ref} ${candidate.sha}`;
    const search = new URLSearchParams({ ref: controlRef, sha: controlSha, name, source: 'api', per_page: '1' });
    const [existing] = gl(`pipelines?${search}`);
    const { id } = existing ?? gl('pipeline', { ref: controlRef, inputs: {
        source_ref: candidate.ref, source_sha: candidate.sha, base_branch: candidate.base,
    } });
    // Creation may return before GitLab assigns the workflow name. Retry a missing name only.
    let pipeline = gl(`pipelines/${id}`);
    for (let attempt = 0; !pipeline.name && attempt < 3; attempt++) {
        execFileSync('sleep', ['1']);
        pipeline = gl(`pipelines/${id}`);
    }
    if (pipeline.sha !== controlSha || pipeline.ref !== controlRef || pipeline.name !== name) {
        throw new Error(`GitLab pipeline ${pipeline.id} did not match the requested control and source revisions`);
    }
    // The head can stay the same while a new base commit invalidates its earlier merge test.
    if (candidate.number) {
        const current = gh(`pulls/${candidate.number}`);
        if (current.state !== 'open' || current.head.sha !== candidate.head || current.merge_commit_sha !== candidate.sha) return;
    }
    let state = 'pending';
    if (pipeline.status === 'success') {
        const jobs = gl(`pipelines/${pipeline.id}/jobs?per_page=100`);
        const required = ['ci-selectors', 'mcp', ...['js', 'python', 'php', 'cs', 'java', 'go-app', 'rust'].map(lang => `language: [${lang}]`)];
        state = required.every(name => jobs.some(job => job.name === name && job.status === 'success')) ? 'success' : 'error';
    } else if (pipeline.status === 'failed') state = 'failure';
    else if (['canceled', 'skipped'].includes(pipeline.status)) state = 'error';
    report(candidate, pipeline, state);
    console.log(`${candidate.ref} ${candidate.head.slice(0, 12)} -> ${pipeline.web_url} (${state})`);
}
const branch = gl(`repository/branches/${encodeURIComponent(controlRef)}`);
if (branch.commit.id !== controlSha) throw new Error('Control branch changed. Verify and pin its new revision before dispatch.');
const main = gh('branches/main').commit.sha;
const candidates = [{ ref: 'refs/heads/main', head: main, sha: main, base: 'main' }];
const pulls = gh('pulls?state=open&per_page=100', '--paginate', '--slurp').flat();
for (const pull of pulls) {
    if (selected && selected !== String(pull.number)) continue;
    // Internal runners accept code on the fork's own branches. External submissions need maintainer review first.
    if (pull.head.repo?.full_name !== 'bytechainx/ccxt') {
        console.log(`PR #${pull.number}: awaiting a maintainer-owned branch`);
        continue;
    }
    const detail = gh(`pulls/${pull.number}`);
    if (detail.mergeable !== true || !detail.merge_commit_sha) {
        console.log(`PR #${pull.number}: merge commit unavailable (${detail.mergeable_state})`);
        continue;
    }
    candidates.push({ ref: `refs/pull/${pull.number}/merge`, number: pull.number, head: detail.head.sha,
        sha: detail.merge_commit_sha, base: detail.base.ref });
}
for (const candidate of candidates) {
    if (selected && selected !== String(candidate.number ?? 'main')) continue;
    try { reconcile(candidate); }
    catch (error) { console.error(`${candidate.ref}: ${error.message}`); process.exitCode = 1; }
}
