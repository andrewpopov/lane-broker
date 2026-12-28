import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { setup as remoteSetup } from './remote-harness.js';
import { paths } from '../src/state.js';
import { relayedSettlement } from '../src/reasons.js';
import { RunDeadline } from '../src/run-deadline.js';

/** BRAIN-940: the executing supervisor ends a run past its deadline (exit 124, reason deadline_exceeded). The env seam shortens it below the public minimum. */

const node = (body) => ['node', '-e', body];
const HANGS = node(`process.stdout.write('suite one ok\\n\\u001b[32msuite two running\\u001b[0m\\n\\n'); setInterval(() => {}, 1000);`);

function setup({ deadlineMs, global = {} }) {
  const { base, home, state, env } = freshEnv({ LANE_BROKER_TEST_CANCEL_GRACE_MS: '4000', LANE_BROKER_TEST_DEADLINE_MS: String(deadlineMs) });
  writeGlobalConfig(home, { version: 1, capacity: 1, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, ...global });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  return { env, state, repoDir };
}

const run = (s, argv) => laneRun(['run', '--repo', 'r', '--lane', 'default', '--', ...argv], { env: s.env, cwd: s.repoDir });
const historyOf = (state) => fs.readFileSync(paths(state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));

test('a run past its deadline is killed, settles 124 deadline_exceeded and names its last output', async () => {
  const s = setup({ deadlineMs: 3000 });
  const result = await run(s, HANGS);
  assert.equal(result.code, 124, result.stderr);
  assert.match(result.stderr, /lane run: still running after 3s — killed \(run deadline\); last output: suite two running/);
  const [row] = historyOf(s.state);
  assert.deepEqual([row.exit, row.reason, row.deadlineMs, row.deadlineSource, row.lastOutput, row.stopProven], [124, 'deadline_exceeded', 3000, 'global', 'suite two running', true]);
});

test('a run within its deadline is untouched', async () => {
  const s = setup({ deadlineMs: 30_000 });
  const result = await run(s, node(`process.stdout.write('done\\n')`));
  assert.equal(result.code, 0, result.stderr);
  const [row] = historyOf(s.state);
  assert.deepEqual([row.reason, row.lastOutput], [undefined, undefined]);
});

test('time spent queued does not count against the deadline', async () => {
  const s = setup({ deadlineMs: 4000 });
  const rows = await Promise.all([1, 2].map(() => run(s, node(`setTimeout(() => {}, 2500)`)))).then(() => historyOf(s.state));
  assert.deepEqual(rows.map((r) => r.exit), [0, 0]);
  assert.ok(Math.max(...rows.map((r) => r.waitedMs)) >= 1500, 'one run really waited behind the other');
});

test('audit mode never kills', async () => {
  const s = setup({ deadlineMs: 500, global: { deadlineEnforcement: 'audit' } });
  const result = await run(s, node(`setTimeout(() => {}, 2000)`));
  assert.equal(result.code, 0, result.stderr);
});

test('a cancel that lands while the deadline kill is under way does not rewrite it', async () => {
  const s = setup({ deadlineMs: 2000 });
  const term = path.join(s.repoDir, 'got-term');
  const running = run(s, node(`process.on('SIGTERM', () => { require('fs').writeFileSync(${JSON.stringify(term)}, ''); setTimeout(() => process.exit(0), 2000); }); setInterval(() => {}, 1000);`));
  while (!fs.existsSync(term)) await new Promise((resolve) => { setTimeout(resolve, 50); });
  const [lease] = fs.readdirSync(paths(s.state).leases).filter((name) => name.endsWith('.json'));
  await laneRun(['cancel', path.basename(lease, '.json')], { env: s.env, cwd: s.repoDir });
  assert.equal((await running).code, 124);
  const [row] = historyOf(s.state);
  assert.deepEqual([row.exit, row.reason, row.cancelled], [124, 'deadline_exceeded', undefined]);
});

test('lastOutput is the newest non-empty line of either stream, cut to 300 characters, and relays with the reason', async () => {
  const deadline = new RunDeadline({ ms: 60_000, source: 'lane', enforce: true });
  deadline.noteOutput('stdout', Buffer.from('older\n'));
  deadline.noteOutput('stderr', Buffer.from(`${'x'.repeat(298)}\0${'😀'.repeat(9)}\r\n\n`));
  await new Promise((resolve) => deadline.arm(0, resolve));
  const { fields } = deadline.settlement();
  assert.deepEqual(fields, { deadlineMs: 60_000, deadlineSource: 'lane', lastOutput: `${'x'.repeat(298)} 😀` });
  assert.deepEqual(relayedSettlement({ kind: 'completed', reason: 'deadline_exceeded', ...fields }), { reason: 'deadline_exceeded', ...fields });
});

test('remote: the runner kills, and the submitter\'s history row carries the reason with its own deadline source', async () => {
  const { env, state, repoDir } = remoteSetup();
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, deadlineMs: 600_000 } } });
  const result = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', ...HANGS], { env: { ...env, LANE_BROKER_TEST_DEADLINE_MS: '3000' }, cwd: repoDir });
  assert.equal(result.code, 124, result.stderr);
  assert.match(result.stderr + result.stdout, /still running after 3s — killed \(run deadline\); last output: suite two running/);
  const [row] = historyOf(state);
  assert.deepEqual([row.executor, row.reason, row.deadlineMs, row.deadlineSource, row.lastOutput], ['remote', 'deadline_exceeded', 3000, 'lane', 'suite two running']);
});
