import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, waitFor, sleep, laneRun } from './helpers.js';
import { tmpDir, setup, recordingCmd, linesOf, hasLease, holdLaneLocally, detach, waitResult, readCapturedHeader } from './remote-harness.js';
import { enqueue, listQueue, withdrawQueued, restoreQueued } from '../src/scheduler.js';
import { readAttempt } from '../src/attempts.js';
import { DEFAULT_GLOBAL_CONFIG, loadGlobalConfig, ConfigError } from '../src/config.js';
import { paths, atomicWriteJson } from '../src/state.js';
import { detectResourceCapacity } from '../src/resources.js';
import { fenceLegacyQueue } from '../src/migrate.js';

/**
 * A ticket stranded in the local queue rebinds to a runner that is itself queued (after `remoteRebindMinLocalWaitMs` of local
 * residency), withdrawing exactly like an idle-runner rebind; a runner it was ever dispatched to is never revisited (the rebalance side is in remote-rebalance.test.js).
 */

// ---- scheduler: the local-residency clock ----

const cfg = { ...DEFAULT_GLOBAL_CONFIG, capacity: 4, schedulerMode: 'shadow' };
const ticketOf = (id, key = `r:${id}`) => ({ id, key, weight: 1, resources: {}, conflicts: [], supervisorPid: process.pid, supervisorStart: null });
const queuedIds = (state) => listQueue(state).map((t) => t.id);

test('localSince is stamped on enqueue and reset by a restore, which keeps seq, createdAt and the priority origin', async () => {
  const { state } = freshEnv();
  const record = await enqueue(state, { ...ticketOf('a'), createdAt: 1000 });
  assert.ok(Math.abs(record.localSince - Date.now()) < 5000, 'stamped at enqueue, not taken from createdAt');
  await sleep(30);
  const taken = await withdrawQueued(state, 'a');
  await sleep(30);
  await restoreQueued(state, taken);
  const restored = listQueue(state)[0];
  assert.ok(restored.localSince > record.localSince, 'the residency clock restarts');
  assert.equal(restored.seq, record.seq);
  assert.equal(restored.createdAt, 1000);
  assert.equal(restored.prioOriginAt, record.prioOriginAt);
});

test('remoteRebindMinLocalWaitMs defaults to 120000, accepts 0, rejects negative and non-integers', () => {
  const load = (extra) => {
    const { home } = freshEnv();
    writeGlobalConfig(home, { version: 1, capacity: 2, loadClose: 15, loadOpen: 11, loadOpenSamples: 3, sampleMs: 5000, ...extra });
    const prev = process.env.LANE_BROKER_HOME;
    process.env.LANE_BROKER_HOME = home;
    try {
      return loadGlobalConfig();
    } finally {
      process.env.LANE_BROKER_HOME = prev;
    }
  };
  assert.equal(load({}).remoteRebindMinLocalWaitMs, 120_000);
  assert.equal(load({ remoteRebindMinLocalWaitMs: 0 }).remoteRebindMinLocalWaitMs, 0);
  for (const bad of [-1, 1.5, '1000']) assert.throws(() => load({ remoteRebindMinLocalWaitMs: bad }), ConfigError);
});

// ---- end to end over the fake-ssh transport ----

/**
 * The fake runner's probe is overridden through a control file: the queue length it reports (the real fake shares the client's own
 * queue, which would always read as busy) and, optionally, a hold that parks the probe until a file appears.
 */
function queuedRunnerCtx({ runners = 1, remoteQueueTimeoutMs, config = {} } = {}) {
  const ctx = setup({ ssh: 'normal', remoteQueueTimeoutMs });
  // BRAIN-548: the lane-holding job leaves a local history row, which would make the default speed-aware policy judge these moves; this file tests the rebind mechanics
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, remotePolicy: 'remote-first' } } });
  const binDir = ctx.env.PATH.split(path.delimiter)[0];
  const control = path.join(tmpDir('queued-control'), 'mode.json');
  const execLog = path.join(tmpDir('queued-exec'), 'exec.log');
  fs.writeFileSync(control, JSON.stringify({ queued: 0 }));
  fs.renameSync(path.join(binDir, 'ssh'), path.join(binDir, 'ssh-real'));
  fs.writeFileSync(
    path.join(binDir, 'ssh'),
    `#!/usr/bin/env node
const fs = require('fs');
const { spawn, spawnSync } = require('child_process');
const mode = JSON.parse(fs.readFileSync(${JSON.stringify(control)}, 'utf8'));
const real = ${JSON.stringify(path.join(binDir, 'ssh-real'))};
const argv = process.argv.slice(2);
const command = argv[argv.length - 1] || '';
if (command.includes('remote-exec')) fs.appendFileSync(${JSON.stringify(execLog)}, command + '\\n');
if (command.includes('remote-probe')) {
  if (mode.hold) {
    fs.writeFileSync(mode.hold.ready, '');
    const spin = () => (fs.existsSync(mode.hold.go) ? finish() : setTimeout(spin, 30));
    var finish = () => answer();
    spin();
  } else answer();
  function answer() {
    const res = spawnSync(real, argv, { encoding: 'utf8' });
    const p = JSON.parse(res.stdout.trim());
    p.queued = mode.queued;
    p.running = 0;
    p.headroom = { cpuCores: mode.cpuCores ?? (mode.queued > 0 ? 0 : 64), memoryBytes: 1e12 };
    if (mode.paused === false) p.paused = false;
    process.stdout.write(JSON.stringify(p) + '\\n');
    process.exit(res.status == null ? 1 : res.status);
  }
} else {
  const child = spawn(real, argv, { stdio: 'inherit' });
  child.on('close', (code) => process.exit(code == null ? 1 : code));
}
`,
  );
  fs.chmodSync(path.join(binDir, 'ssh'), 0o755);
  const globalPath = path.join(ctx.home, 'config.json');
  const base = JSON.parse(fs.readFileSync(globalPath, 'utf8'));
  const extraRunners = Array.from({ length: runners - 1 }, (_, i) => ({ ...base.runners[0], name: `runner${i + 2}`, root: tmpDir('queued-extra-root') }));
  const write = (patch) => fs.writeFileSync(globalPath, JSON.stringify({ ...JSON.parse(fs.readFileSync(globalPath, 'utf8')), ...patch }));
  write({ remoteRebindIntervalMs: 300, runners: [...base.runners, ...extraRunners], ...config });
  return {
    ...ctx,
    runnerRoots: [ctx.runnerRoot, ...extraRunners.map((r) => r.root)],
    setConfig: write,
    setMode: (mode) => fs.writeFileSync(control, JSON.stringify(mode)),
    admissionLog: () => fs.readFileSync(paths(ctx.state).admissionLog, 'utf8'),
    execCommands: () => (fs.existsSync(execLog) ? fs.readFileSync(execLog, 'utf8').split('\n').filter(Boolean) : []),
  };
}

/** A ticket parked in the local queue because the only runner reports a queue and `maxRemoteQueue` was 0 when it was submitted. */
async function strandedTicket(ctx, ran) {
  ctx.setConfig({ maxRemoteQueue: 0 });
  ctx.setMode({ queued: 1 });
  const hold = await holdLaneLocally(ctx);
  const id = await detach(ctx, recordingCmd(ran));
  await waitFor(() => queuedIds(ctx.state).includes(id), { timeoutMs: 30_000 });
  return { hold, id };
}

test('queued-runner rebind: a ticket stuck locally past remoteRebindMinLocalWaitMs moves to a runner queued exactly maxRemoteQueue deep, and runs once there', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 2500 } });
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const { hold, id } = await strandedTicket(ctx, ran);
  const stranded = Date.now();
  ctx.setConfig({ maxRemoteQueue: 1 }); // queued 1 == the cap: allowed
  await sleep(1200);
  assert.deepEqual(queuedIds(ctx.state), [id], 'under the minimum local wait nothing moves');
  assert.doesNotMatch(ctx.admissionLog(), /remote-rebind/);
  const result = await waitResult(ctx, id);
  assert.ok(Date.now() - stranded >= 2000, 'not before the minimum local wait');
  assert.equal(result.executor, 'remote');
  assert.deepEqual(linesOf(ran), ['remote'], 'the command ran once, on the runner');
  assert.match(ctx.admissionLog(), new RegExp(`remote-rebind: ${id}: seq \\d+ -> skybox`));
  assert.deepEqual(readAttempt(ctx.state, id)?.dispatchedRunners ?? ['gone'], ['gone'], 'the attempt ended with the ticket');
  hold.release();
  await hold.done;
});

test('queued-runner rebind: never past maxRemoteQueue, and remoteRebindMinLocalWaitMs 0 disables the path', { timeout: 120_000 }, async () => {
  for (const config of [{ remoteRebindMinLocalWaitMs: 300, maxRemoteQueue: 0 }, { remoteRebindMinLocalWaitMs: 0, maxRemoteQueue: 2 }]) {
    const ctx = queuedRunnerCtx();
    const ran = path.join(tmpDir('queued-ran'), 'ran');
    const { hold, id } = await strandedTicket(ctx, ran);
    ctx.setConfig(config);
    await sleep(2500);
    assert.deepEqual(queuedIds(ctx.state), [id], JSON.stringify(config));
    assert.doesNotMatch(ctx.admissionLog(), /remote-rebind/);
    hold.release();
    await hold.done;
    assert.equal((await waitResult(ctx, id)).executor, 'local');
    assert.deepEqual(linesOf(ran), ['local']);
  }
});

test('queued-runner rebind: an idle runner still takes the ticket at once, whatever the local wait', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 600_000 } });
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const { hold, id } = await strandedTicket(ctx, ran);
  ctx.setMode({ queued: 0 });
  const result = await waitResult(ctx, id);
  assert.equal(result.executor, 'remote');
  assert.deepEqual(linesOf(ran), ['remote']);
  hold.release();
  await hold.done;
});

test('queued-runner rebind: withdraws like an idle-runner rebind, even when the lane frees during the probe; the ticket runs once, on the runner', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 300 } });
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const { hold, id } = await strandedTicket(ctx, ran);
  const dir = tmpDir('queued-hold');
  const ready = path.join(dir, 'ready');
  const go = path.join(dir, 'go');
  ctx.setMode({ queued: 1, hold: { ready, go } });
  ctx.setConfig({ maxRemoteQueue: 2 });
  await waitFor(() => fs.existsSync(ready), { timeoutMs: 60_000 });
  hold.release(); // the lane frees while the ticket's supervisor is inside the probe
  await hold.done;
  await waitFor(() => !hasLease(ctx.state), { timeoutMs: 30_000 });
  fs.writeFileSync(go, '');
  const result = await waitResult(ctx, id);
  assert.equal(result.executor, 'remote');
  assert.deepEqual(linesOf(ran), ['remote'], 'ran once, on the runner');
  assert.match(ctx.admissionLog(), new RegExp(`remote-rebind: ${id}: seq \\d+ -> `));
  assert.equal(ctx.execCommands().length, 1);
});

test('a runner that timed out the ticket is never revisited: A then B each time out, neither is dispatched twice, and the command runs once, locally', { timeout: 180_000 }, async () => {
  const ctx = queuedRunnerCtx({ runners: 2, remoteQueueTimeoutMs: 300 });
  fs.mkdirSync(ctx.runnerState, { recursive: true });
  fs.writeFileSync(path.join(ctx.runnerState, 'PAUSE'), 'the runner never starts anything');
  const hold = await holdLaneLocally(ctx);
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const id = await detach(ctx, recordingCmd(ran));
  await waitFor(() => (readAttempt(ctx.state, id)?.dispatchedRunners ?? []).length === 2, { timeoutMs: 90_000 });
  await waitFor(() => queuedIds(ctx.state).includes(id) && ctx.admissionLog().includes('stays in the local queue'), { timeoutMs: 60_000 });
  await sleep(2500); // many rebind intervals: nothing is left to try
  assert.deepEqual(readAttempt(ctx.state, id).dispatchedRunners, ['skybox', 'runner2']);
  const execs = ctx.execCommands();
  assert.equal(execs.length, 2, `two dispatches in total:\n${execs.join('\n')}`);
  assert.ok(ctx.runnerRoots.every((root) => execs.filter((c) => c.includes(root)).length === 1), 'one dispatch per runner');
  assert.deepEqual(linesOf(ran), []);
  hold.release();
  await hold.done;
  assert.equal((await waitResult(ctx, id)).executor, 'local');
  assert.deepEqual(linesOf(ran), ['local'], 'the command executed exactly once overall');
});

test('BRAIN-509: a localRefused ticket never falls back to the local queue, so the queued path has nothing to move', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 300, maxRemoteQueue: 2 } });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, localRefused: true } } });
  ctx.setMode({ queued: 1 });
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const id = await detach(ctx, recordingCmd(ran));
  const result = await waitResult(ctx, id);
  assert.equal(result.executor, 'remote');
  assert.deepEqual(linesOf(ran), ['remote']);
  assert.doesNotMatch(ctx.admissionLog(), /remote-rebind/);
});

test('BRAIN-518: a locally queued ticket re-tiered with lane priority sends the NEW tier in its rebind dispatch header', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 300 } });
  // `lane priority` needs the v2 scheduler
  atomicWriteJson(paths(ctx.state).schedFence, { version: 2, migratedAt: Date.now() });
  atomicWriteJson(paths(ctx.state).fairness, { version: 2, tickets: {} });
  fenceLegacyQueue(ctx.state, 'test');
  const binDir = ctx.env.PATH.split(path.delimiter)[0];
  const captureFile = path.join(tmpDir('rebind-header'), 'exec-header.json');
  const wrapperDir = tmpDir('rebind-header-ssh');
  fs.writeFileSync(
    path.join(wrapperDir, 'ssh'),
    `#!/usr/bin/env node
const fs = require('fs');
const { spawn } = require('child_process');
const argv = process.argv.slice(2);
const cmd = argv[argv.length - 1] || '';
(async () => {
  const chunks = [];
  if (cmd.includes('remote-exec')) for await (const c of process.stdin) chunks.push(c);
  const buf = Buffer.concat(chunks);
  if (cmd.includes('remote-exec')) fs.writeFileSync(${JSON.stringify(captureFile)}, buf);
  const child = spawn(${JSON.stringify(path.join(binDir, 'ssh'))}, argv, { stdio: [cmd.includes('remote-exec') ? 'pipe' : 'inherit', 'inherit', 'inherit'] });
  if (cmd.includes('remote-exec')) child.stdin.end(buf);
  child.on('close', (code) => process.exit(code == null ? 1 : code));
})();
`,
  );
  fs.chmodSync(path.join(wrapperDir, 'ssh'), 0o755);
  ctx.env = { ...ctx.env, PATH: `${wrapperDir}${path.delimiter}${ctx.env.PATH}` };

  const ran = path.join(tmpDir('queued-ran'), 'ran');
  ctx.setConfig({ maxRemoteQueue: 0 });
  ctx.setMode({ queued: 1 });
  const hold = await holdLaneLocally(ctx);
  const id = await detach(ctx, recordingCmd(ran), { extra: ['--priority', 'low'] });
  await waitFor(() => queuedIds(ctx.state).includes(id), { timeoutMs: 30_000 });
  try {
    const retier = await laneRun(['priority', id, 'high'], { env: ctx.env });
    assert.equal(retier.code, 0, retier.stderr);
    ctx.setConfig({ maxRemoteQueue: 1 });
    const result = await waitResult(ctx, id);
    assert.equal(result.executor, 'remote');
    assert.equal(readCapturedHeader(captureFile).priorityRequested, 'high', 'the header carries the re-tiered tier, not the one the supervisor cached at submit');
  } finally {
    hold.release();
    await hold.done;
  }
});

test('BRAIN-746: blocked local rebind queues on zero-headroom empty runner exactly once', { timeout: 120_000 }, async () => {
  const ctx = queuedRunnerCtx({ config: { remoteRebindMinLocalWaitMs: 600_000, maxRemoteQueue: 2 } });
  const ran = path.join(tmpDir('queued-ran'), 'ran');
  const { cpuCores, hostCpuCores } = detectResourceCapacity();
  const runnerPause = path.join(ctx.runnerState, 'PAUSE');
  fs.mkdirSync(ctx.runnerState, { recursive: true });
  fs.writeFileSync(runnerPause, 'hold runner admission');
  ctx.setMode({ queued: 0, cpuCores: 0, paused: false }); // saturated, empty queue
  const hold = await holdLaneLocally(ctx);
  const id = await detach(ctx, recordingCmd(ran));
  await waitFor(() => queuedIds(ctx.state).includes(id), { timeoutMs: 30_000 });
  await sleep(1200);
  assert.deepEqual(queuedIds(ctx.state), [id], 'without external CPU evidence the ticket stays local');
  assert.equal(ctx.execCommands().length, 0);
  fs.writeFileSync(paths(ctx.state).cpuSample, JSON.stringify({ lastValid: { at: Date.now(), hostBusyCores: hostCpuCores, cores: hostCpuCores, capCores: cpuCores } }));
  fs.writeFileSync(paths(ctx.state).cpuGate, JSON.stringify({ closed: true, consecutiveUnder: 0 }));
  try {
    await waitFor(() => ctx.execCommands().length === 1, { timeoutMs: 60_000 });
    assert.deepEqual(queuedIds(ctx.state), [], 'the runner owns the ticket now');
    assert.deepEqual(linesOf(ran), [], 'nothing executed while the runner holds admission');
    assert.match(ctx.admissionLog(), new RegExp(`remote-rebind: ${id}: local blocked`));
    fs.rmSync(runnerPause);
    const result = await waitResult(ctx, id);
    assert.equal(result.executor, 'remote');
    assert.deepEqual(linesOf(ran), ['remote'], 'executed exactly once, on the runner');
    assert.equal(ctx.execCommands().length, 1);
  } finally {
    hold.release();
    await hold.done;
  }
});
