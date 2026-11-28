import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun, gitFixture, waitFor } from './helpers.js';
import { readLease, isGroupAlive } from '../src/lease.js';
import { paths } from '../src/state.js';

/** BRAIN-940 R1 audit: the run deadline is anchored at spawn, an overrun is stamped and logged, and nothing is killed. */

const DEADLINE_MS = 1000;
const OVERRUN_SLEEP_S = 2.5;

function setup() {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  fs.writeFileSync(path.join(repoDir, 'tracked.txt'), 'one\n');
  gitFixture(['init', '-q'], repoDir);
  gitFixture(['add', '-A'], repoDir);
  gitFixture(['commit', '-q', '-m', 'init'], repoDir);
  const counter = path.join(base, 'counter');
  const rows = () => (fs.existsSync(paths(state).history) ? fs.readFileSync(paths(state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)) : []);
  const runs = () => (fs.existsSync(counter) ? fs.readFileSync(counter, 'utf8').split('\n').filter(Boolean).length : 0);
  const lane = (sleepS, deadlineMs, extra = []) =>
    laneRun(['run', '--repo', 'r', '--lane', 'default', ...extra, '--', 'sh', '-c', `echo x >> "$0"; sleep ${sleepS}`, counter], {
      env: { ...env, LANE_BROKER_TEST_DEADLINE_MS: String(deadlineMs) }, cwd: repoDir,
    });
  const settled = (n) => waitFor(() => rows().filter((r) => !r.cachedFrom).length >= n);
  return { base, state, env, repoDir, counter, rows, runs, lane, settled };
}

test('an overrun lane exits 0 and stays alive past its deadline; the lease, result and history row carry the stamp, and the would-kill is logged', async () => {
  const t = setup();
  const running = t.lane(OVERRUN_SLEEP_S, DEADLINE_MS, ['--detach']);
  assert.equal((await running).code, 0);
  const id = (await running).stderr.match(/detached (\S+?);/)?.[1];
  const lease = await waitFor(() => readLease(t.state, id)?.childPgid ? readLease(t.state, id) : null);
  assert.equal(lease.deadlineMode, 'audit');
  assert.ok(Number.isFinite(lease.spawnedAt) && lease.spawnedAt >= lease.startedAt, 'the anchor is the spawn, not the ticket start');
  assert.equal(lease.deadlineAt - lease.spawnedAt, DEADLINE_MS);
  assert.equal(lease.deadlineOverrun, undefined, 'nothing stamped before expiry');
  const stamped = await waitFor(() => readLease(t.state, id)?.deadlineOverrun ? readLease(t.state, id) : null);
  assert.equal(stamped.deadlineOverrun.deadlineMs, DEADLINE_MS);
  assert.ok(stamped.deadlineOverrun.at >= lease.deadlineAt, 'stamped at or after the deadline');
  assert.equal(isGroupAlive(lease.childPgid), true, 'audit kills nothing');
  assert.equal((await laneRun(['wait', id], { env: t.env, cwd: t.repoDir })).code, 0, 'the overrun lane still exits 0');

  const result = JSON.parse(fs.readFileSync(path.join(paths(t.state).results, `${id}.json`), 'utf8'));
  const [row] = t.rows();
  for (const record of [result, row]) {
    assert.equal(record.exit, 0);
    assert.equal(record.reason, undefined);
    assert.deepEqual(record.deadlineOverrun, stamped.deadlineOverrun);
    assert.deepEqual(record.deadline, { ms: DEADLINE_MS, source: 'global', mode: 'audit' });
    assert.equal(record.spawnedAt, lease.spawnedAt);
    assert.equal(record.runMs, record.endedAt - record.spawnedAt);
    assert.ok(record.runMs >= OVERRUN_SLEEP_S * 1000 - 200, `runMs ${record.runMs} is the whole run`);
  }
  assert.match(fs.readFileSync(paths(t.state).admissionLog, 'utf8'), new RegExp(`would-kill id=${id} reason=deadline_exceeded deadlineMs=${DEADLINE_MS} mode=audit`));
});

test('a run inside its deadline carries spawnedAt and runMs but no overrun stamp, and no would-kill is logged', async () => {
  const t = setup();
  const res = await t.lane(0.2, 30_000);
  assert.equal(res.code, 0, res.stderr);
  await t.settled(1);
  const [row] = t.rows();
  assert.equal(row.deadlineOverrun, undefined);
  assert.equal(row.runMs, row.endedAt - row.spawnedAt, 'a local row gets runMs from the spawn');
  assert.ok(row.spawnedAt >= row.startedAt && row.runMs < row.endedAt - row.startedAt + 1);
  assert.deepEqual(row.deadline, { ms: 30_000, source: 'global', mode: 'audit' });
  assert.equal(fs.existsSync(paths(t.state).admissionLog) && /would-kill/.test(fs.readFileSync(paths(t.state).admissionLog, 'utf8')), false);
});

test('an overrun pass is never served from the result cache; the next run executes, and a clean pass after it is served', async () => {
  const t = setup();
  assert.equal((await t.lane(OVERRUN_SLEEP_S, DEADLINE_MS)).code, 0);
  await t.settled(1);
  assert.ok(t.rows()[0].deadlineOverrun, 'the first run overran');
  assert.equal(t.runs(), 1);

  assert.equal((await t.lane(0.2, 30_000)).code, 0);
  assert.equal(t.runs(), 2, 'the overrun pass was not reused: the command ran again');
  await t.settled(2);
  const clean = await t.lane(0.2, 30_000);
  assert.match(clean.stderr, /cached pass from/, 'a clean pass is still served, so the refusal is specific to the overrun');
  assert.equal(t.runs(), 2);
});
