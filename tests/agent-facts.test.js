import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { tmpDir } from './remote-harness.js';
import { presentTools, toolsOnPath } from '../src/agent/claims.js';
import { evaluate, invalidate, parseRequirement, parseVersion, playwrightCacheDir, execProbe } from '../src/agent/facts.js';

/** BRAIN-2074: the requirement grammar's runner-side facts, through injected exec, clock and filesystem seams. */

const exe = (dir, name) => fs.writeFileSync(path.join(dir, name), '#!/bin/sh\n', { mode: 0o755 });

function rig({ tools = [], versions = {}, repoOk = true, now = 1_000_000 } = {}) {
  const bin = tmpDir('facts-bin');
  for (const t of tools) exe(bin, t);
  const calls = [];
  const clock = { at: now };
  const exec = (file, args, opts) => {
    calls.push({ file, args, opts });
    if (file === 'git') return repoOk ? { status: 0, stdout: 'abc\tHEAD\n', stderr: '' } : { status: 128, stdout: '', stderr: 'Permission denied (publickey).\n' };
    return versions[file] === undefined ? { status: 1, stdout: '', stderr: '' } : { status: 0, stdout: versions[file], stderr: '' };
  };
  const stateDir = tmpDir('facts-state');
  const home = tmpDir('facts-home');
  const run = (reqs, extra = {}) => evaluate(reqs, { stateDir, envPath: bin, exec, now: () => clock.at, home, env: {}, platform: 'linux', arch: 'x64', gitEnv: () => ({ GIT_DIR: undefined, PATH: '/x' }), ...extra });
  return { run, calls, clock, stateDir, home, bin, exec };
}

test('a bare name is satisfied exactly when it is an executable on PATH, and never spawns', () => {
  const r = rig({ tools: ['rg'] });
  assert.deepEqual(r.run(['rg', 'absent-tool']), { satisfied: ['rg'], unmet: { 'absent-tool': 'absent-tool not on PATH' } });
  assert.equal(r.calls.length, 0);
});

test('tool:<exe> alone is the PATH check; tool:<exe>>=<v> reads the version, normalising 16 to 16.0.0', () => {
  const r = rig({ tools: ['node', 'initdb'], versions: { node: 'v22.3.1\n', initdb: 'initdb (PostgreSQL) 16.2\n' } });
  assert.deepEqual(r.run(['tool:node', 'tool:nope']).satisfied, ['tool:node']);
  assert.equal(r.calls.length, 0);
  assert.deepEqual(r.run(['tool:node>=22', 'tool:node>=22.3.1', 'tool:node>=22.3.2', 'tool:initdb>=16', 'tool:initdb>=16.3', 'tool:initdb>=17'], { budget: 10 }).satisfied.sort(), ['tool:initdb>=16', 'tool:node>=22', 'tool:node>=22.3.1']);
  assert.match(r.run(['tool:node>=23']).unmet['tool:node>=23'], /node 22\.3\.1 is below 23\.0\.0/);
  assert.deepEqual(parseVersion('16'), [16, 0, 0]);
});

test('a tool with no readable version, or not on PATH, is unmet; the version argv comes from the trusted table', () => {
  const r = rig({ tools: ['mystery', 'go'], versions: { mystery: 'no digits here', go: 'go version go1.24.1 linux/amd64' } });
  const out = r.run(['tool:mystery>=1', 'tool:ghost>=1', 'tool:go>=1.24']);
  assert.deepEqual(out.satisfied, ['tool:go>=1.24']);
  assert.match(out.unmet['tool:mystery>=1'], /reports no version/);
  assert.match(out.unmet['tool:ghost>=1'], /not on PATH/);
  assert.deepEqual(r.calls.find((c) => c.file === 'go').args, ['version']);
  assert.deepEqual(r.calls.find((c) => c.file === 'mystery').args, ['--version']);
});

test('os: and arch: compare with the host, and an unknown value is malformed', () => {
  const r = rig();
  assert.deepEqual(r.run(['os:linux', 'os:darwin', 'arch:x64', 'arch:arm64', 'os:plan9']).satisfied, ['os:linux', 'arch:x64']);
  assert.equal(r.run(['os:darwin']).unmet['os:darwin'], 'os is linux');
  assert.match(r.run(['os:plan9']).unmet['os:plan9'], /not a requirement/);
});

test('browser: is satisfied by that browser in the Playwright cache of the runner user', () => {
  const r = rig();
  const cache = playwrightCacheDir({ env: {}, home: r.home, platform: 'linux' });
  assert.equal(cache, path.join(r.home, '.cache', 'ms-playwright'));
  assert.match(r.run(['browser:chromium']).unmet['browser:chromium'], /no Playwright cache/);
  fs.mkdirSync(path.join(cache, 'chromium-1181'), { recursive: true });
  fs.mkdirSync(path.join(cache, 'ffmpeg-1011'), { recursive: true });
  assert.deepEqual(r.run(['browser:chromium', 'browser:webkit']).satisfied, ['browser:chromium']);
  assert.equal(playwrightCacheDir({ env: { PLAYWRIGHT_BROWSERS_PATH: '/pw' }, home: '/h', platform: 'darwin' }), '/pw');
  assert.equal(playwrightCacheDir({ env: {}, home: '/h', platform: 'darwin' }), '/h/Library/Caches/ms-playwright');
});

test('repo-read: runs git ls-remote through the github-<repo, _ as -> alias with BatchMode, a timeout and a scrubbed env', () => {
  const r = rig();
  assert.deepEqual(r.run(['repo-read:agent_brain', 'repo-read:popovlabs/other']).satisfied, ['repo-read:agent_brain', 'repo-read:popovlabs/other']);
  const call = r.calls.find((c) => c.args.some((a) => a.includes('agent-brain')));
  assert.equal(call.file, 'git');
  assert.deepEqual(call.args, ['ls-remote', '--exit-code', 'git@github-agent-brain:andrewpopov/agent_brain.git', 'HEAD']);
  assert.match(call.opts.env.GIT_SSH_COMMAND, /BatchMode=yes/);
  assert.equal(call.opts.env.GIT_TERMINAL_PROMPT, '0');
  assert.ok(call.opts.timeoutMs > 0);
  assert.ok(r.calls.some((c) => c.args.includes('git@github-other:popovlabs/other.git')));
});

test('a failed repo-read is unmet with git\'s reason', () => {
  const r = rig({ repoOk: false });
  assert.match(r.run(['repo-read:savoro']).unmet['repo-read:savoro'], /github-savoro failed: Permission denied/);
});

test('answers are cached in facts.json: tool 10 minutes, repo-read 30 when ok and 5 when failed', () => {
  const r = rig({ tools: ['node'], versions: { node: '22.0.0' } });
  r.run(['tool:node>=22', 'repo-read:a']);
  assert.equal(r.calls.length, 2);
  assert.deepEqual(Object.keys(JSON.parse(fs.readFileSync(path.join(r.stateDir, 'facts.json'), 'utf8'))).sort(), ['repo-read:a', 'tool:node>=22']);
  r.clock.at += 9 * 60_000;
  r.run(['tool:node>=22', 'repo-read:a']);
  assert.equal(r.calls.length, 2, 'both still fresh');
  r.clock.at += 2 * 60_000;
  r.run(['tool:node>=22', 'repo-read:a']);
  assert.equal(r.calls.length, 3, 'only the tool (10 min) expired; repo-read (30 min) held');
  r.clock.at += 20 * 60_000;
  r.run(['repo-read:a']);
  assert.equal(r.calls.length, 4);

  const bad = rig({ repoOk: false });
  bad.run(['repo-read:a']);
  bad.clock.at += 4 * 60_000;
  bad.run(['repo-read:a']);
  assert.equal(bad.calls.length, 1, 'the negative answer holds 4 minutes');
  bad.clock.at += 2 * 60_000;
  bad.run(['repo-read:a']);
  assert.equal(bad.calls.length, 2, 'and is retried after 5');
});

test('a second process reads the first one\'s cache (persisted under the state dir)', () => {
  const r = rig();
  r.run(['repo-read:a']);
  const again = r.run(['repo-read:a'], { exec: () => assert.fail('must not probe') });
  assert.deepEqual(again.satisfied, ['repo-read:a']);
});

test('invalidate marks a cached positive as unmet until the failure TTL passes, then it is probed again', () => {
  const r = rig();
  assert.deepEqual(r.run(['repo-read:a']).satisfied, ['repo-read:a']);
  assert.equal(invalidate('repo-read:a', { stateDir: r.stateDir, now: () => r.clock.at }), true);
  assert.match(r.run(['repo-read:a']).unmet['repo-read:a'], /failed in use/);
  assert.equal(r.calls.length, 1, 'served from the negative cache');
  r.clock.at += 5 * 60_000 + 1;
  assert.deepEqual(r.run(['repo-read:a']).satisfied, ['repo-read:a']);
  assert.equal(r.calls.length, 2);
  assert.equal(invalidate('os:linux', { stateDir: r.stateDir }), false, 'nothing cached for a fact that is not probed');
  assert.equal(invalidate('garbage!', { stateDir: r.stateDir }), false);
});

test('a malformed requirement, a non-string and a throwing probe are individual negatives, never a failed call', () => {
  const r = rig({ tools: ['rg'], versions: {} });
  const exec = (file) => { if (file === 'git') throw new Error('spawn exploded'); return { status: 0, stdout: '9', stderr: '' }; };
  const out = r.run(['rg', 'tool:', 'repo-read:', 'repo-read:../x', 42, null, 'a b', 'x'.repeat(500), 'repo-read:boom', 'os:linux'], { exec });
  assert.deepEqual(out.satisfied, ['rg', 'os:linux']);
  assert.match(out.unmet['repo-read:boom'], /probe failed: spawn exploded/);
  for (const bad of ['tool:', 'repo-read:', 'repo-read:../x', '42', 'null', 'a b']) assert.match(out.unmet[bad], /not a requirement/, bad);
  assert.equal(evaluate('not an array', { stateDir: r.stateDir }).satisfied.length, 0);
  assert.equal(parseRequirement('tool:rg>=1.2.3.4'), null);
});

test('a corrupt or unwritable cache costs a re-probe, not the call', () => {
  const r = rig();
  fs.writeFileSync(path.join(r.stateDir, 'facts.json'), '{not json');
  assert.deepEqual(r.run(['repo-read:a']).satisfied, ['repo-read:a']);
  fs.rmSync(path.join(r.stateDir, 'facts.json'));
  fs.mkdirSync(path.join(r.stateDir, 'facts.json'));
  assert.deepEqual(r.run(['repo-read:a']).satisfied, ['repo-read:a']);
});

test('the probe budget bounds uncached probes per call and rotates, so later requirements are not starved', () => {
  const r = rig();
  const reqs = ['repo-read:a', 'repo-read:b', 'repo-read:c', 'repo-read:d', 'repo-read:e'];
  const first = r.run(reqs, { budget: 2 });
  assert.equal(r.calls.length, 2);
  assert.deepEqual(first.satisfied, ['repo-read:a', 'repo-read:b']);
  assert.match(first.unmet['repo-read:e'], /not probed yet/);
  r.run(reqs, { budget: 2 });
  r.run(reqs, { budget: 2 });
  assert.equal(r.calls.length, 5, 'three calls reached all five, each uncached requirement probed once');
  assert.equal(r.run(reqs, { budget: 2 }).satisfied.length, 5);
  assert.equal(r.calls.length, 5);
  r.clock.at += 31 * 60_000;
  r.run(reqs, { budget: 2 });
  assert.equal(r.calls.length, 7, 'after expiry the budget still holds');
  assert.equal(r.run(reqs, { budget: 2 }).satisfied.length, 5, 'an over-budget expired answer is served stale rather than flapping');
  const defaulted = rig();
  defaulted.run(Array.from({ length: 10 }, (_, i) => `repo-read:r${i}`));
  assert.equal(defaulted.calls.length, 4, 'the default budget is 4');
});

test('probes are fixed argv without a shell: a hostile-looking name never reaches one, and the default exec sets shell false and caps output', () => {
  const r = rig({ tools: ['node'], versions: { node: '1' } });
  for (const bad of ['tool:node;rm -rf x>=1', 'repo-read:a;b', 'repo-read:$(x)', 'tool:$(id)>=1', 'tool:../node>=1']) assert.equal(parseRequirement(bad), null, bad);
  r.run(['tool:node>=1']);
  assert.ok(r.calls.every((c) => Array.isArray(c.args) && c.args.every((a) => typeof a === 'string')));
  const out = execProbe(process.execPath, ['-e', 'process.stdout.write("x".repeat(100000))'], { timeoutMs: 5000, env: process.env, maxBytes: 1000 });
  assert.ok(out.error, 'output over the cap is an error, not a hang');
  const echo = execProbe(process.execPath, ['-e', 'process.stdout.write(process.argv[1])', '$(echo hi);ls'], { timeoutMs: 5000, env: process.env });
  assert.equal(echo.stdout, '$(echo hi);ls', 'argv reaches the program verbatim');
  assert.ok(execProbe(process.execPath, ['-e', 'setTimeout(()=>{},10000)'], { timeoutMs: 100, env: process.env }).error, 'a hung probe is killed at its timeout');
});

test('presentTools answers bare names exactly as the PATH check did and adds the grammar requirements that hold', async () => {
  const bin = tmpDir('facts-present-bin');
  exe(bin, 'rg');
  const needed = ['rg', 'jq', 'os:linux', 'os:darwin', 'tool:rg', 'repo-read:x'];
  const ld = { neededTools: async () => needed };
  const bareOnly = await presentTools({ ld: { neededTools: async () => ['rg', 'jq'] }, envPath: bin });
  assert.deepEqual(bareOnly, toolsOnPath(['rg', 'jq'], bin));
  const stateDir = tmpDir('facts-present-state');
  const withGrammar = await presentTools({ ld, envPath: bin, facts: (reqs, opts) => evaluate(reqs, { ...opts, stateDir, platform: 'linux', exec: () => ({ status: 128, stdout: '', stderr: 'denied' }), gitEnv: () => ({}) }) });
  assert.deepEqual(withGrammar, ['rg', 'os:linux', 'tool:rg']);
});
