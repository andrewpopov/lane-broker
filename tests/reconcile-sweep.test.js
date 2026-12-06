import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { laneRun, writeGlobalConfig, waitFor, sleep, freshEnv, scaledMs, GENEROUS_PROBE_DEADLINE_MS } from './helpers.js';
import { tmpDir, setup, resultOf } from './remote-harness.js';
import { readAttempt } from '../src/attempts.js';
import { paths, atomicWriteJson, ensureStateDirs, bootId, kernelBootId, tombstonePath } from '../src/state.js';
import { processStartTime } from '../src/process-liveness.js';
import { isTransientReconcileError, sweepOrphans } from '../src/reconcile-sweep.js';
import { recordPings } from '../src/runner-unreachable.js';
import { selectRunner } from '../src/remote-client.js';
import { loadGlobalConfig, ConfigError, DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { envelopeFile } from '../src/pull-envelope.js';
import { assertCanaryFails } from './helpers/mutant-module.js';

/**
 * BRAIN-515 step 4: the background sweep that settles ORPHANED-REMOTE attempts without a `lane cancel`. Same fake-ssh transport as
 * tests/remote-reconcile.test.js; orphans are seeded (a dead-supervisor attempt plus the runner's own ticket dir) so each runner
 * answer is exact.
 */

const DEAD_SUPERVISOR = { pid: 2 ** 22 + 7, startTime: null, bootId: 'dead' };
const MANIFEST = 'm'.repeat(64);
const NO_STATUS_SPAWN = { LANE_BROKER_TEST_NO_STATUS_RECONCILE: '1' };

function context() {
  const ctx = setup();
  const globalCfg = { ...DEFAULT_GLOBAL_CONFIG, ...JSON.parse(fs.readFileSync(path.join(ctx.home, 'config.json'), 'utf8')) };
  return { ...ctx, globalCfg };
}

/** A second runner behind a different fake-ssh destination, in the client's own global config. */
function addRunner(ctx, name, ssh) {
  const root = tmpDir(`sweep-runner-${name}`);
  ctx.globalCfg = { ...ctx.globalCfg, runners: [...ctx.globalCfg.runners, { name, ssh, shell: 'sh -c', root }] };
  writeGlobalConfig(ctx.home, ctx.globalCfg);
  return root;
}

const sweep = (ctx, extra = {}) => sweepOrphans(ctx.state, { globalCfg: ctx.globalCfg, env: ctx.env, deadlineMs: 20_000, ...extra });

/** A dead-supervisor bound remote attempt on `runner`, and (optionally) the runner's own record for it. */
function seedOrphan(ctx, { id = crypto.randomUUID(), runner = 'skybox', runnerRoot = ctx.runnerRoot, record, attempt = {} } = {}) {
  ensureStateDirs(ctx.state);
  atomicWriteJson(path.join(paths(ctx.state).attempts, `${id}.json`), {
    id,
    generation: 0,
    executor: 'remote',
    phase: 'running',
    runner,
    startedAt: Date.now() - 60_000,
    supervisor: DEAD_SUPERVISOR,
    binding: { protocol: 1, generation: 0, manifestHash: MANIFEST, runner },
    ...attempt,
  });
  if (record) {
    const dir = path.join(runnerRoot, 'tickets', id);
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, 'result.json'), JSON.stringify({ protocol: 1, ticketId: id, generation: 0, manifestHash: MANIFEST, ...record }));
  }
  return id;
}

const completed = (exit) => ({ kind: 'completed', exit, signal: null, reason: null, runMs: 10, observedCpu: { peak: 0.5, mean: 0.25, samples: 2 }, deps: { outcome: 'hit', ms: 7 } });

const statusRemote = async (ctx) => JSON.parse((await laneRun(['status', '--json'], { env: { ...ctx.env, ...NO_STATUS_SPAWN }, cwd: ctx.repoDir })).stdout).remote;

/** An `ssh` that logs each call's destination, then delegates to the harness's fake transport. */
function loggingSsh(ctx) {
  const real = path.join(ctx.env.PATH.split(path.delimiter)[0], 'ssh');
  const log = path.join(tmpDir('sweep-ssh-log'), 'calls.log');
  const bin = path.join(path.dirname(log), 'ssh');
  fs.writeFileSync(
    bin,
    `#!/usr/bin/env node
const { spawnSync } = require('child_process');
const a = process.argv.slice(2);
require('fs').appendFileSync(${JSON.stringify(log)}, a[a.length - 2] + '\\n');
const r = spawnSync(${JSON.stringify(real)}, a, { stdio: 'inherit' });
process.exit(r.status == null ? 1 : r.status);
`,
  );
  fs.chmodSync(bin, 0o755);
  return { bin, callsTo: (dest) => (fs.existsSync(log) ? fs.readFileSync(log, 'utf8').split('\n').filter((d) => d === dest).length : 0) };
}

test('two orphans on a reachable runner: one finished (exit 3, bound), one gone -> adopted 3 and lost 75; status lists neither', async () => {
  const ctx = context();
  const finished = seedOrphan(ctx, { record: completed(3), attempt: { startedAt: Date.now() - 120_000 } });
  const gone = seedOrphan(ctx);
  assert.equal((await statusRemote(ctx)).filter((r) => r.orphaned).length, 2);

  const out = await sweep(ctx);
  assert.equal(out.ran, true);
  assert.deepEqual(
    out.results.map(({ id, runner, state, exit }) => ({ id, runner, state, exit })),
    [
      { id: finished, runner: 'skybox', state: 'adopted', exit: 3 },
      { id: gone, runner: 'skybox', state: 'lost', exit: 75 },
    ],
    'oldest first',
  );
  assert.equal(resultOf(ctx.state, finished).exit, 3);
  assert.equal(resultOf(ctx.state, gone).reason, 'runner-lost');
  assert.deepEqual(await statusRemote(ctx), []);
});

test('runner A down, runner B up: only A\'s first attempt is asked (no ssh for the rest); B\'s are settled', async () => {
  const ctx = context();
  const aRoot = addRunner(ctx, 'a', 'down');
  const a1 = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot, record: completed(0), attempt: { startedAt: Date.now() - 300_000 } });
  const b1 = seedOrphan(ctx, { record: completed(4), attempt: { startedAt: Date.now() - 200_000 } });
  const a2 = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot, record: completed(0), attempt: { startedAt: Date.now() - 100_000 } });
  const b2 = seedOrphan(ctx);
  const ssh = loggingSsh(ctx);

  const out = await sweep(ctx, { sshBin: ssh.bin });
  assert.equal(ssh.callsTo('down'), 1, 'runner a is asked once, then skipped for the rest of the sweep');
  const stateOf = Object.fromEntries(out.results.map((r) => [r.id, r.state]));
  assert.deepEqual(stateOf, { [a1]: 'unreachable', [b1]: 'adopted', [a2]: 'skipped-runner-down', [b2]: 'lost' });
  assert.ok(readAttempt(ctx.state, a1) && readAttempt(ctx.state, a2), 'a\'s attempts are kept');
  const persisted = JSON.parse(fs.readFileSync(paths(ctx.state).sweepLast, 'utf8'));
  assert.equal(persisted.ok, false);
  assert.deepEqual(persisted.errors.map(({ id, reason }) => ({ id, reason })), [
    { id: a1, reason: 'unreachable' },
    { id: a2, reason: 'runner down' },
  ]);
  assert.equal(resultOf(ctx.state, b1).exit, 4);
  assert.equal(resultOf(ctx.state, b2).exit, 75);
});

/** An `ssh` that logs each call's subcommand, answers like the fake runner, but fails every `remote-cancel` (exit 255). */
function cancelFailingSsh(ctx) {
  const real = path.join(ctx.env.PATH.split(path.delimiter)[0], 'ssh');
  const log = path.join(tmpDir('sweep-cancel-log'), 'calls.log');
  const bin = path.join(path.dirname(log), 'ssh');
  fs.writeFileSync(
    bin,
    `#!/usr/bin/env node
const { spawnSync } = require('child_process');
const a = process.argv.slice(2);
const sub = (/remote-(probe|exec|result|cancel|withdraw)/.exec(a[a.length - 1]) || [])[1];
require('fs').appendFileSync(${JSON.stringify(log)}, sub + '\\n');
if (sub === 'cancel') process.exit(255);
const r = spawnSync(${JSON.stringify(real)}, a, { stdio: 'inherit' });
process.exit(r.status == null ? 1 : r.status);
`,
  );
  fs.chmodSync(bin, 0o755);
  return { bin, calls: () => (fs.existsSync(log) ? fs.readFileSync(log, 'utf8').split('\n').filter(Boolean) : []) };
}

test('a runner that answers gone but cannot confirm the cancel is treated as down: its first attempt is unreachable, the rest skip with no further ssh', async () => {
  const ctx = context();
  const first = seedOrphan(ctx, { attempt: { startedAt: Date.now() - 300_000 } });
  const second = seedOrphan(ctx, { attempt: { startedAt: Date.now() - 200_000 } });
  const third = seedOrphan(ctx, { attempt: { startedAt: Date.now() - 100_000 } });
  const ssh = cancelFailingSsh(ctx);

  const out = await sweep(ctx, { sshBin: ssh.bin });
  assert.deepEqual(
    out.results.map(({ id, state }) => ({ id, state })),
    [
      { id: first, state: 'unreachable' },
      { id: second, state: 'skipped-runner-down' },
      { id: third, state: 'skipped-runner-down' },
    ],
  );
  assert.match(out.results[0].reason, /remote cancel not confirmed/);
  assert.deepEqual(ssh.calls(), ['result', 'cancel'], 'one result fetch and one cancel for the whole runner, nothing for the other two');
  for (const id of [first, second, third]) {
    assert.ok(readAttempt(ctx.state, id), 'every attempt is kept');
    assert.equal(resultOf(ctx.state, id), null);
  }
});

test('TPWR-674: a heartbeat-vouched runner whose oldest orphan cannot be settled does not hide a newer finished one (submitter died, result.json waiting on the runner)', async () => {
  const ctx = context();
  const stuck = seedOrphan(ctx, { attempt: { startedAt: Date.now() - 300_000 } });
  const finished = seedOrphan(ctx, { record: completed(1), attempt: { startedAt: Date.now() - 100_000 } });
  await recordPings(ctx.state, [{ name: 'skybox', ok: true }], Date.now());
  const ssh = cancelFailingSsh(ctx);

  const out = await sweep(ctx, { sshBin: ssh.bin });
  assert.deepEqual(
    out.results.map(({ id, state, exit }) => ({ id, state, exit })),
    [
      { id: stuck, state: 'unreachable', exit: undefined },
      { id: finished, state: 'adopted', exit: 1 },
    ],
  );
  assert.ok(readAttempt(ctx.state, stuck), 'the stuck attempt is kept');
  assert.equal(resultOf(ctx.state, finished).exit, 1);
  assert.equal(historyRows(ctx, finished).length, 1, 'history recorded');
});

test('claim: concurrent in-process sweeps run exactly one; a second call within 5 min is recently swept; force bypasses', async () => {
  const ctx = context();
  const outs = await Promise.all([sweep(ctx), sweep(ctx), sweep(ctx)]);
  assert.equal(outs.filter((o) => o.ran).length, 1);
  assert.deepEqual(outs.filter((o) => !o.ran), [{ ran: false, reason: 'recently swept' }, { ran: false, reason: 'recently swept' }]);
  assert.deepEqual(await sweep(ctx), { ran: false, reason: 'recently swept' });
  assert.equal((await sweep(ctx, { force: true })).ran, true);
  assert.equal((await sweep(ctx, { now: Date.now() + 6 * 60_000 })).ran, true, 'due again after 5 minutes');
});

test('sweep result persists thrown attempt errors and preserves firstSeenAt; success advances only on a clean sweep', async () => {
  const ctx = context();
  const id = seedOrphan(ctx);
  const fails = async () => { throw new Error('reconcile exploded'); };
  const t0 = Date.now();
  await sweep(ctx, { now: t0, reconcileAttempt: fails });
  const failed = JSON.parse(fs.readFileSync(paths(ctx.state).sweepLast, 'utf8'));
  assert.equal(failed.ok, false);
  assert.deepEqual(failed.errors[0], { id, state: 'error', reason: 'reconcile exploded', transient: false, firstSeenAt: new Date(t0).toISOString() });
  assert.equal(fs.existsSync(paths(ctx.state).reconcileLastSuccess), false);
  await sweep(ctx, { now: t0 + 1000, force: true, reconcileAttempt: fails });
  const repeated = JSON.parse(fs.readFileSync(paths(ctx.state).sweepLast, 'utf8'));
  assert.equal(repeated.errors[0].firstSeenAt, failed.errors[0].firstSeenAt);
  assert.equal(fs.existsSync(paths(ctx.state).reconcileLastSuccess), false);
  fs.rmSync(path.join(paths(ctx.state).attempts, `${id}.json`));
  await sweep(ctx, { now: t0 + 2000, force: true });
  assert.equal(fs.readFileSync(paths(ctx.state).reconcileLastSuccess, 'utf8'), new Date(t0 + 2000).toISOString());
});

test('a thrown reconcile for one attempt does not prevent the next attempt settling', async () => {
  const ctx = context();
  const a = seedOrphan(ctx);
  const b = seedOrphan(ctx);
  const out = await sweep(ctx, {
    reconcileAttempt: async (_root, id) => {
      if (id === a) throw new Error('attempt A failed');
      fs.rmSync(path.join(paths(ctx.state).attempts, `${id}.json`));
      return { settled: true, state: 'adopted', exit: 0 };
    },
  });
  assert.equal(out.ran, true);
  const byId = Object.fromEntries(out.results.map(({ id, state }) => [id, state]));
  assert.deepEqual(byId, { [a]: 'error', [b]: 'adopted' });
  assert.deepEqual(out.errors.map(({ id }) => id), [a]);
});

test('only aged pre-dispatch pull orphans settle prepare-interrupted', async () => {
  const ctx = context();
  const now = Date.now();
  const prepare = { transport: 'pull', phase: 'probe', pull: { stage: 'PREPARING' } };
  const aged = seedOrphan(ctx, { id: crypto.randomUUID().toUpperCase(), attempt: { ...prepare, startedAt: now - HOUR } });
  fs.mkdirSync(path.dirname(envelopeFile(ctx.state, aged)), { recursive: true });
  fs.writeFileSync(envelopeFile(ctx.state, aged), '{}');
  const withoutEnvelope = seedOrphan(ctx, { attempt: { transport: 'pull', startedAt: null, createdAt: now - HOUR } });
  const fresh = seedOrphan(ctx, { attempt: { ...prepare, startedAt: now - 29 * 60_000 } });
  const sent = seedOrphan(ctx, { runner: null, attempt: {
    transport: 'pull', startedAt: now - HOUR, pull: { stage: 'ENQUEUING', enqueue: { attempts: [{ n: 1 }] } },
  } });
  const withoutEnqueue = seedOrphan(ctx, { runner: null, attempt: {
    transport: 'pull', startedAt: now - HOUR, pull: { stage: 'QUEUED' },
  } });
  fs.mkdirSync(path.dirname(envelopeFile(ctx.state, withoutEnqueue)), { recursive: true });
  fs.writeFileSync(envelopeFile(ctx.state, withoutEnqueue), '{}');
  const asked = [];
  const out = await sweep(ctx, {
    now,
    reconcileAttempt: async (_root, id) => {
      asked.push(id);
      return { settled: false, state: 'running' };
    },
  });
  assert.equal(out.ran, true, out.reason);
  assert.deepEqual(new Set(asked), new Set([sent, withoutEnqueue]));
  for (const id of [aged, withoutEnvelope]) {
    assert.equal(readAttempt(ctx.state, id), null);
    assert.equal(resultOf(ctx.state, id).reason, 'prepare-interrupted');
    assert.deepEqual(historyRows(ctx, id).map(({ exit, reason }) => ({ exit, reason })), [{ exit: 75, reason: 'prepare-interrupted' }]);
  }
  assert.ok(readAttempt(ctx.state, fresh));
  assert.equal(resultOf(ctx.state, fresh), null);
  assert.ok(readAttempt(ctx.state, sent));
  assert.ok(readAttempt(ctx.state, withoutEnqueue));
  assert.equal(resultOf(ctx.state, withoutEnqueue), null);
});

test('reconcile gives up only on non-transient errors older than 24 hours', async () => {
  const ctx = context();
  const now = Date.now();
  const terminal = seedOrphan(ctx);
  const recent = seedOrphan(ctx);
  const unreachable = seedOrphan(ctx);
  const skipped = seedOrphan(ctx);
  const running = seedOrphan(ctx);
  const firstSeen = (hours) => new Date(now - hours * HOUR).toISOString();
  atomicWriteJson(paths(ctx.state).sweepLast, { errors: [terminal, recent, unreachable, skipped, running].map((id) => ({
    id, state: 'error', reason: 'earlier sweep error', transient: false, firstSeenAt: firstSeen(id === recent ? 23 : 25),
  })) });

  const out = await sweep(ctx, {
    now,
    reconcileAttempt: async (_root, id) => {
      if (id === unreachable) return { settled: false, state: 'unreachable', reason: 'queue unreachable' };
      if (id === skipped) return { settled: false, state: 'skipped-runner-down' };
      if (id === running) return { settled: false, state: 'running' };
      if (id === recent) return { settled: false, state: 'ambiguous', reason: 'invalid binding' };
      throw new Error('reconcile failed permanently');
    },
  });
  assert.equal(out.ran, true, out.reason);
  assert.equal(resultOf(ctx.state, terminal).reason, 'reconcile-gave-up');
  assert.deepEqual(historyRows(ctx, terminal).map(({ exit, reason }) => ({ exit, reason })), [{ exit: 75, reason: 'reconcile-gave-up' }]);
  assert.deepEqual(new Set(out.errors.map(({ id }) => id)), new Set([recent, unreachable, skipped, running]));
  for (const id of [recent, unreachable, skipped, running]) {
    assert.ok(readAttempt(ctx.state, id));
    assert.equal(resultOf(ctx.state, id), null);
  }
});

test('reconcile resets the give-up clock when a runner outage turns into a non-transient error', async () => {
  const ctx = context();
  const id = seedOrphan(ctx);
  const t0 = Date.now();
  const down = await sweep(ctx, {
    now: t0,
    reconcileAttempt: async () => ({ settled: false, state: 'skipped-runner-down' }),
  });
  assert.deepEqual(down.errors[0], {
    id, state: 'skipped-runner-down', reason: 'runner down', transient: true, firstSeenAt: new Date(t0).toISOString(),
  });
  const now = t0 + 25 * HOUR;
  const failed = await sweep(ctx, {
    now,
    reconcileAttempt: async () => { throw new Error('invalid binding'); },
  });
  assert.equal(resultOf(ctx.state, id), null, 'the first non-transient error must leave the attempt unsettled');
  assert.deepEqual(failed.errors[0], {
    id, state: 'error', reason: 'invalid binding', transient: false, firstSeenAt: new Date(now).toISOString(),
  });
});

test('reconcile error classification recognizes runner outages and skipped-down runners', () => {
  for (const outcome of [
    { state: 'unreachable', reason: 'no usable answer' },
    { state: 'skipped-runner-down' },
    { state: 'error', transport: true },
    { state: 'error', reason: 'runner down' },
    { reason: 'unreachable' },
  ]) assert.equal(isTransientReconcileError(outcome), true);
  assert.equal(isTransientReconcileError({ state: 'error', reason: 'invalid envelope' }), false);
  assert.equal(isTransientReconcileError({ state: 'ambiguous', reason: 'invalid binding' }), false);
});

test('sweep persistence failure does not discard completed reconciliation results', async () => {
  const ctx = context();
  const id = seedOrphan(ctx);
  const out = await sweep(ctx, {
    persistSweepWriter: () => { throw new Error('state path unwritable'); },
    reconcileAttempt: async () => {
      fs.rmSync(path.join(paths(ctx.state).attempts, `${id}.json`));
      return { settled: true, state: 'adopted', exit: 0 };
    },
  });
  assert.equal(out.ran, true);
  assert.deepEqual(out.results, [{ id, runner: 'skybox', state: 'adopted', exit: 0 }]);
  assert.deepEqual(out.errors, []);
});

test('claim: concurrent sweeps in separate processes, all held at the claim, run exactly one', async () => {
  const ctx = context();
  const hold = tmpDir('sweep-claim-hold');
  const env = { ...ctx.env, LANE_BROKER_TEST_PAUSE_IN_RECONCILE_CLAIM: hold };
  const runs = [1, 2, 3].map(() => laneRun(['reconcile', '--json'], { env, cwd: ctx.repoDir }));
  await waitFor(() => fs.readdirSync(hold).some((n) => n.startsWith('ready-')), { timeoutMs: 15_000 });
  await sleep(1500); // everything that can reach the claim has: with the lock only one is inside, without it all are
  fs.writeFileSync(path.join(hold, 'go'), '');
  const outs = (await Promise.all(runs)).map((r) => {
    assert.equal(r.code, 0, r.stderr);
    return JSON.parse(r.stdout);
  });
  assert.equal(outs.filter((o) => o.ran).length, 1, JSON.stringify(outs));
  assert.deepEqual([...new Set(outs.filter((o) => !o.ran).map((o) => o.reason))], ['recently swept']);
});

test('a live-supervisor attempt and a moving attempt are not touched', async () => {
  const ctx = context();
  const live = seedOrphan(ctx, { record: completed(3), attempt: { supervisor: { pid: process.pid, startTime: processStartTime(process.pid), bootId: bootId() } } });
  const moving = seedOrphan(ctx, { record: completed(3), attempt: { moving: { from: 'skybox', to: 'other', phase: 'dispatching', at: Date.now() } } });
  const out = await sweep(ctx);
  assert.deepEqual(out, { ran: true, results: [], errors: [] });
  for (const id of [live, moving]) {
    assert.ok(readAttempt(ctx.state, id));
    assert.equal(resultOf(ctx.state, id), null);
  }
});

test('an unreadable config does not claim', async () => {
  const ctx = context();
  assert.deepEqual(await sweep(ctx, { globalCfg: null }), { ran: false, reason: 'config unreadable' });
  assert.equal(fs.existsSync(paths(ctx.state).reconcileLastRun), false);
  assert.equal((await sweep(ctx)).ran, true);
});

test('lane reconcile --json prints the results; a second run within 5 min prints the swept-recently line; --now bypasses', async () => {
  const ctx = context();
  const id = seedOrphan(ctx, { record: completed(3) });
  const run = (args) => laneRun(['reconcile', ...args], { env: ctx.env, cwd: ctx.repoDir });

  const first = await run(['--json']);
  assert.equal(first.code, 0, first.stderr);
  const parsed = JSON.parse(first.stdout);
  assert.equal(parsed.ran, true);
  assert.deepEqual(parsed.results, [{ id, runner: 'skybox', state: 'adopted', exit: 3 }]);

  const again = await run([]);
  assert.equal(again.code, 0);
  assert.equal(again.stdout, 'lane reconcile: swept recently; use --now\n');

  const id2 = seedOrphan(ctx);
  const forced = await run(['--now']);
  assert.equal(forced.code, 0);
  assert.equal(forced.stdout, `${id2} skybox lost exit 75\n`);
});

test('lane status with an orphan spawns a detached sweep that settles it, and returns without waiting for the runner', async () => {
  const ctx = context();
  ctx.globalCfg = { ...ctx.globalCfg, runners: ctx.globalCfg.runners.map((r) => ({ ...r, ssh: 'held-result' })) }; // the runner answers only once the gate exists
  writeGlobalConfig(ctx.home, ctx.globalCfg);
  const id = seedOrphan(ctx, { record: completed(3) });
  const gate = path.join(ctx.home, 'result-gate');
  const env = { ...ctx.env, LANE_FAKE_RESULT_GATE: gate };

  const running = laneRun(['status'], { env, cwd: ctx.repoDir });
  const out = await Promise.race([running, sleep(scaledMs(60_000)).then(() => null)]);
  if (out === null) fs.writeFileSync(gate, 'go');
  assert.ok(out, 'status returned while the runner had not answered: it must not wait for the sweep');
  assert.equal(out.code, 0, out.stderr);
  assert.match(out.stdout, new RegExp(`${id}.*\\[ORPHANED-REMOTE\\] — age .*\\(lane cancel ${id}\\)`));
  assert.equal(resultOf(ctx.state, id), null, 'status itself settled nothing');

  fs.writeFileSync(gate, 'go');
  await waitFor(() => resultOf(ctx.state, id) !== null, { timeoutMs: 25_000, intervalMs: 100 }).catch(() => assert.fail('the sweep status started never settled the orphan once the runner answered, so status waited for it (until it gave up)'));
  assert.equal(resultOf(ctx.state, id).exit, 3);
  assert.equal(resultOf(ctx.state, id).reconciled, true);
});

test('lane status --json spawns the sweep too; the test-only env disables it', async () => {
  const off = context();
  const offId = seedOrphan(off, { record: completed(3) });
  assert.equal((await laneRun(['status', '--json'], { env: { ...off.env, ...NO_STATUS_SPAWN }, cwd: off.repoDir })).code, 0);
  await sleep(2500);
  assert.equal(resultOf(off.state, offId), null, 'LANE_BROKER_TEST_NO_STATUS_RECONCILE=1 must keep status from forking a sweep');

  const on = context();
  const onId = seedOrphan(on, { record: completed(3) });
  assert.equal((await laneRun(['status', '--json'], { env: on.env, cwd: on.repoDir })).code, 0);
  await waitFor(() => resultOf(on.state, onId) !== null, { timeoutMs: 15_000, intervalMs: 100 });
  assert.equal(resultOf(on.state, onId).exit, 3);
});

test('lane status without an orphan (or with only an interrupted move) spawns no sweep', async () => {
  const ctx = context();
  seedOrphan(ctx, { record: completed(3), attempt: { moving: { from: 'skybox', to: 'other', phase: 'dispatching', at: Date.now() } } });
  const out = await laneRun(['status'], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(out.code, 0, out.stderr);
  await sleep(2000);
  assert.equal(fs.existsSync(paths(ctx.state).reconcileLastRun), false, 'no sweep claimed');
});

// ---- BRAIN-759: a withdrawing move is an orphan the sweep and `lane status` act on ----

const strandedWithdraw = (ctx) => {
  const destRoot = addRunner(ctx, 'dest', 'normal');
  const id = seedOrphan(ctx, { record: { kind: 'unfinished', reason: 'withdrawn' }, attempt: { supervisor: { ...DEAD_SUPERVISOR, bootId: bootId(), kernelBootId: kernelBootId() }, moving: { from: 'skybox', to: 'dest', phase: 'withdrawing', at: 1234 } } });
  return { id, destRoot };
};

test('sweep: a withdrawing-move orphan alone is admitted and settled lost runner-never-started, destination tombstoned', async () => {
  const ctx = context();
  const { id, destRoot } = strandedWithdraw(ctx);
  const out = await sweep(ctx);
  assert.deepEqual(out.results.map(({ id: rid, runner, state, exit }) => ({ id: rid, runner, state, exit })), [{ id, runner: 'skybox', state: 'lost', exit: 75 }]);
  assert.equal(resultOf(ctx.state, id).reason, 'runner-never-started');
  assert.ok(fs.existsSync(tombstonePath(destRoot, id)));
});

test('sweep: a dispatching-move orphan is still not admitted', async () => {
  const ctx = context();
  addRunner(ctx, 'dest', 'normal');
  const id = seedOrphan(ctx, { record: { kind: 'unfinished', reason: 'withdrawn' }, attempt: { moving: { from: 'skybox', to: 'dest', phase: 'dispatching', at: 1234 } } });
  assert.deepEqual(await sweep(ctx), { ran: true, results: [], errors: [] });
  assert.ok(readAttempt(ctx.state, id));
});

test('lane status spawns a sweep for a withdrawing-move orphan, which settles it', async () => {
  const ctx = context();
  const { id } = strandedWithdraw(ctx);
  assert.equal((await laneRun(['status', '--json'], { env: ctx.env, cwd: ctx.repoDir })).code, 0);
  await waitFor(() => resultOf(ctx.state, id) !== null, { timeoutMs: 15_000, intervalMs: 100 });
  assert.equal(resultOf(ctx.state, id).reason, 'runner-never-started');
});

// ---- BRAIN-594: a runner that stays down must not hold its orphans forever ----

const HOUR = 3_600_000;
const unreachableAt = (ctx) => JSON.parse(fs.readFileSync(paths(ctx.state).runnerUnreachable, 'utf8'));
const historyRows = (ctx, id) => fs.readFileSync(paths(ctx.state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)).filter((r) => r.id === id);

test('offline flag: the attempt settles at once as runner-offline with a history row, without one ssh call, and a later runner result is ignored', async () => {
  const ctx = context();
  ctx.globalCfg.runners[0].offline = true;
  const id = seedOrphan(ctx, { record: completed(0) }); // the runner holds a finished result for it
  const ssh = loggingSsh(ctx);

  const out = await sweep(ctx, { sshBin: ssh.bin });
  assert.deepEqual(out.results.map(({ state, exit }) => ({ state, exit })), [{ state: 'lost', exit: 75 }]);
  assert.equal(resultOf(ctx.state, id).reason, 'runner-offline');
  assert.equal(resultOf(ctx.state, id).exit, 75);
  assert.equal(readAttempt(ctx.state, id), null);
  assert.equal(historyRows(ctx, id).length, 1);
  assert.equal(historyRows(ctx, id)[0].exit, 75);
  assert.equal(ssh.callsTo('normal'), 0, 'the offline runner is never contacted');

  ctx.globalCfg.runners[0].offline = false; // back online: its old result for the settled attempt still changes nothing
  await sweep(ctx, { force: true });
  assert.equal(resultOf(ctx.state, id).exit, 75);
  assert.equal(historyRows(ctx, id).length, 1);
});

test('offline flag: `lane cancel` settles the orphan as runner-offline (not cancelled) and `lane wait` returns 75 with the reason on stderr', async () => {
  const ctx = context();
  ctx.globalCfg.runners[0].offline = true;
  writeGlobalConfig(ctx.home, ctx.globalCfg);
  const id = seedOrphan(ctx);
  const cancelled = await laneRun(['cancel', id], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(cancelled.code, 0, cancelled.stderr);
  assert.equal(resultOf(ctx.state, id).reason, 'runner-offline');
  assert.equal(resultOf(ctx.state, id).exit, 75);
  assert.equal(readAttempt(ctx.state, id), null);
  const waited = await laneRun(['wait', id], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(waited.code, 75);
  assert.match(waited.stderr, /settled as lost \(runner-offline/);
});

test('`lane wait` on an orphan of an offline runner settles it inline and returns 75', async () => {
  const ctx = context();
  ctx.globalCfg.runners[0].offline = true;
  writeGlobalConfig(ctx.home, ctx.globalCfg);
  const id = seedOrphan(ctx);
  const waited = await laneRun(['wait', id], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(waited.code, 75, waited.stderr);
  assert.match(waited.stderr, /runner-offline/);
});

test('placement never chooses an offline runner and does not probe it', async () => {
  const ctx = context();
  const ssh = loggingSsh(ctx);
  const runners = [{ ...ctx.globalCfg.runners[0], offline: true }];
  const picked = await selectRunner(runners, { sshBin: ssh.bin, env: ctx.env, deadlineMs: GENEROUS_PROBE_DEADLINE_MS });
  assert.equal(picked.runner, null);
  assert.deepEqual(picked.skipped, [{ name: 'skybox', reason: 'marked offline' }]);
  assert.equal(ssh.callsTo('normal'), 0);
});

test('config: runners[].offline must be a boolean; runnerLostAfterMs defaults to 2 h, accepts 0, rejects negatives and non-integers', () => {
  const { home } = freshEnv();
  const load = (patch, runner = {}) => {
    writeGlobalConfig(home, { version: 1, runners: [{ name: 'a', ssh: 'a', ...runner }], ...patch });
    const prev = process.env.LANE_BROKER_HOME;
    process.env.LANE_BROKER_HOME = home;
    try {
      return loadGlobalConfig();
    } finally {
      process.env.LANE_BROKER_HOME = prev;
    }
  };
  assert.equal(load({}, { offline: true }).runners[0].offline, true);
  for (const bad of ['yes', 1, null]) assert.throws(() => load({}, { offline: bad }), ConfigError, String(bad));
  assert.equal(load({}).runnerLostAfterMs, 2 * HOUR);
  assert.equal(load({ runnerLostAfterMs: 0 }).runnerLostAfterMs, 0);
  for (const bad of [-1, 1.5, '7200000']) assert.throws(() => load({ runnerLostAfterMs: bad }), ConfigError, String(bad));
});

test('down past runnerLostAfterMs: every attempt on the runner settles as runner-lost (injected clock); the first failure only starts the clock', async () => {
  const ctx = context();
  const aRoot = addRunner(ctx, 'a', 'down');
  const t0 = Date.now();
  const a1 = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot, attempt: { startedAt: t0 - 300_000 } });
  const a2 = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot, attempt: { startedAt: t0 - 200_000 } });

  const first = await sweep(ctx, { now: t0 });
  assert.deepEqual(first.results.map((r) => r.state), ['unreachable', 'skipped-runner-down']);
  assert.deepEqual(unreachableAt(ctx), { a: t0 }, 'the first failed fetch starts the clock');

  const later = await sweep(ctx, { now: t0 + 2 * HOUR + 60_000, force: true });
  assert.deepEqual(later.results.map(({ state, exit }) => ({ state, exit })), [{ state: 'lost', exit: 75 }, { state: 'lost', exit: 75 }]);
  for (const id of [a1, a2]) {
    assert.equal(resultOf(ctx.state, id).reason, 'runner-lost');
    assert.equal(readAttempt(ctx.state, id), null);
    assert.equal(historyRows(ctx, id).length, 1);
  }
  assert.equal(unreachableAt(ctx).a, t0, 'the streak is not restarted by settling');
});

test('down for less than runnerLostAfterMs: the attempt is untouched and the clock keeps its first time', async () => {
  const ctx = context();
  const aRoot = addRunner(ctx, 'a', 'down');
  const t0 = Date.now();
  const id = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot });
  await sweep(ctx, { now: t0 });
  const out = await sweep(ctx, { now: t0 + 2 * HOUR - 60_000, force: true });
  assert.deepEqual(out.results.map((r) => r.state), ['unreachable']);
  assert.ok(readAttempt(ctx.state, id));
  assert.equal(resultOf(ctx.state, id), null);
  assert.deepEqual(unreachableAt(ctx), { a: t0 });
});

test('a runner that answers running keeps its attempt even past the bound, and the answer clears the clock', async () => {
  const ctx = context();
  const aRoot = addRunner(ctx, 'a', 'stuck-running');
  const now = Date.now();
  const id = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot });
  atomicWriteJson(paths(ctx.state).runnerUnreachable, { a: now - 5 * HOUR, other: now - HOUR });
  const out = await sweep(ctx, { now });
  assert.deepEqual(out.results.map((r) => r.state), ['running']);
  assert.ok(readAttempt(ctx.state, id));
  assert.equal(resultOf(ctx.state, id), null);
  assert.deepEqual(unreachableAt(ctx), { other: now - HOUR }, 'only that runner\'s clock is cleared');
});

test('a successful answer resets firstUnreachableAt: down, then up (adopted), then down again starts a fresh clock', async () => {
  const ctx = context();
  const aRoot = addRunner(ctx, 'a', 'down');
  const t0 = Date.now();
  seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot });
  await sweep(ctx, { now: t0 });
  assert.deepEqual(unreachableAt(ctx), { a: t0 });

  ctx.globalCfg.runners = ctx.globalCfg.runners.map((r) => (r.name === 'a' ? { ...r, ssh: 'normal' } : r));
  const done = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot, record: completed(0), attempt: { startedAt: t0 - 400_000 } });
  await sweep(ctx, { now: t0 + HOUR, force: true });
  assert.equal(resultOf(ctx.state, done).exit, 0);
  assert.deepEqual(unreachableAt(ctx), {}, 'answering clears it');

  ctx.globalCfg.runners = ctx.globalCfg.runners.map((r) => (r.name === 'a' ? { ...r, ssh: 'down' } : r));
  const stranded = seedOrphan(ctx, { runner: 'a', runnerRoot: aRoot });
  const out = await sweep(ctx, { now: t0 + 3 * HOUR, force: true });
  assert.deepEqual(out.results.map(({ id, state }) => ({ id, state })), [{ id: stranded, state: 'unreachable' }], 'not lost: the old clock was cleared');
  assert.deepEqual(unreachableAt(ctx), { a: t0 + 3 * HOUR });
});

const PUSH_ORPHAN = '00000000-0000-4000-8000-0000000000a1';
const BAD_MARKER = '00000000-0000-4000-8000-0000000000b2';

test('a crash-time owed cancel is included in sweep errors when its remote attempt is still unsettled', async () => {
  const ctx = context();
  const id = seedOrphan(ctx, { attempt: { transport: 'pull', pull: { stage: 'QUEUED', enqueue: { seenRowAt: new Date().toISOString() } } } });
  const { writeOwedCancel } = await import('../src/pull-envelope.js');
  fs.mkdirSync(path.dirname(envelopeFile(ctx.state, id)), { recursive: true });
  writeOwedCancel(ctx.state, id, { generation: 0, at: Date.now() });
  const now = Date.now();
  const out = await sweep(ctx, {
    now,
    reconcileAttempt: async () => ({ settled: false, state: 'ambiguous', reason: 'invalid binding' }),
    pullContext: () => ({ queue: { cancel: async () => { throw new Error('cancel refused'); } } }),
  });
  assert.deepEqual(out.results.map(({ id, state }) => ({ id, state })), [{ id, state: 'ambiguous' }, { id, state: 'failed' }]);
  const persisted = JSON.parse(fs.readFileSync(paths(ctx.state).sweepLast, 'utf8'));
  assert.deepEqual(persisted.errors.map(({ id, reason }) => ({ id, reason })), [
    { id, reason: 'invalid binding' },
    { id, reason: 'cancel refused' },
  ]);
});

async function badMarkerScenario(load) {
  const { sweepOrphans: sweepFrom } = await load('reconcile-sweep.js');
  const { createAttempt, updateAttempt } = await import('../src/attempts.js');
  const { writeOwedCancel, owedCancelIds } = await import('../src/pull-envelope.js');
  const { state } = freshEnv();
  ensureStateDirs(state);
  const attempt = await createAttempt(state, PUSH_ORPHAN);
  await updateAttempt(state, PUSH_ORPHAN, attempt.generation, { executor: 'local', supervisor: DEAD_SUPERVISOR });
  fs.mkdirSync(path.join(paths(state).pull, BAD_MARKER), { recursive: true });
  writeOwedCancel(state, BAD_MARKER, { generation: 0, at: Date.now() });
  const swept = await sweepFrom(state, { globalCfg: { ...DEFAULT_GLOBAL_CONFIG, runners: [] }, force: true });
  assert.equal(swept.ran, true, swept.reason);
  const byId = Object.fromEntries(swept.results.map((r) => [r.id, r]));
  assert.equal(byId[BAD_MARKER]?.state, 'failed', 'the marker that cannot be delivered is reported by name');
  assert.equal(byId[PUSH_ORPHAN]?.state, 'lost', 'the push recovery after it still ran in the same sweep');
  assert.deepEqual(owedCancelIds(state), [BAD_MARKER], 'and the marker is kept for when the pull side is back');
}

test('a pull cancel marker that can never be delivered (no pull config) never stops the push recovery that follows it in the same sweep', async () => {
  await badMarkerScenario((file) => import(`../src/${file}`));
  await assertCanaryFails('pull-recover.js', ["      results.push({ id, state: isTransientError(err) ? 'unreachable' : 'failed', reason: err.message });", '      throw err;'], badMarkerScenario);
});

async function badMarkerBesideRemoteOrphan(load) {
  const ctx = context();
  const orphan = seedOrphan(ctx, { record: completed(3) });
  const { writeOwedCancel, owedCancelIds } = await import('../src/pull-envelope.js');
  fs.mkdirSync(path.join(paths(ctx.state).pull, BAD_MARKER), { recursive: true });
  writeOwedCancel(ctx.state, BAD_MARKER, { generation: 0, at: Date.now() });
  const { sweepOrphans: sweepFrom } = await load('reconcile-sweep.js');
  const swept = await sweepFrom(ctx.state, { globalCfg: ctx.globalCfg, env: ctx.env, deadlineMs: 20_000, force: true });
  assert.equal(swept.ran, true, swept.reason);
  const byId = Object.fromEntries(swept.results.map((r) => [r.id, r]));
  assert.deepEqual([byId[orphan]?.state, byId[orphan]?.exit], ['adopted', 3], 'the remote push orphan still recovers in the same sweep');
  assert.equal(resultOf(ctx.state, orphan).exit, 3);
  assert.equal(byId[BAD_MARKER]?.state, 'failed', 'and the marker is reported by name');
  assert.deepEqual(owedCancelIds(ctx.state), [BAD_MARKER]);
}

test('markers are swept after the remote orphans: an undeliverable pull marker is reported by name and leaves the remote orphan adoption and result untouched', async () => {
  await badMarkerBesideRemoteOrphan((file) => import(`../src/${file}`));
  await assertCanaryFails('pull-recover.js', ["      results.push({ id, state: isTransientError(err) ? 'unreachable' : 'failed', reason: err.message });", '      throw err;'], badMarkerBesideRemoteOrphan);
});
