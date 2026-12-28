// PKG-601: a pull claim that local admission keeps refusing for memory goes back to the shared queue, once, through the finish the queue requeues.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { makeTmpDir } from './helpers/tmp.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import { sleep } from './helpers.js';

const RELEASE_MS = 300_000;
const LANE_ID = randomUUID();

async function stalledDriver(load, { denied = () => 'memory', answer = { cancelConfirmed: true }, tickMs = 5 } = {}) {
  const { ExecutionDriver } = await load('agent/execution.js');
  const { ensureAgentDirs, ExecutionTable, newExecutionRecord } = await load('agent/store.js');
  const { DenialStreak, RESOURCE_DENIAL_RELEASE_MS } = await load('agent/admission-stall.js');
  const { executionIdOf } = await load('state.js');
  assert.equal(RESOURCE_DENIAL_RELEASE_MS, RELEASE_MS, 'the release window is 60 admission polls of 5 s');
  const remoteRoot = makeTmpDir('agent-memory-stall-');
  ensureAgentDirs(remoteRoot);
  const table = new ExecutionTable(remoteRoot);
  const id = randomUUID();
  const execId = executionIdOf(id, 1);
  const claim = { id, epoch: 1, token: randomUUID(), repo_key: 'r', lane: 'default', lane_key: 'r:default', binding: { generation: 1, protocol: 2, manifestHash: 'h' }, header: { memoryBytes: 2 ** 31 }, snapshot: { blobs: [] } };
  table.put({ ...newExecutionRecord(claim), subphase: 'RUNNING', pid: process.pid, pidStart: null });
  fs.mkdirSync(path.join(remoteRoot, 'tickets', execId), { recursive: true });
  fs.writeFileSync(path.join(remoteRoot, 'tickets', execId, 'remote-id'), LANE_ID);
  const clock = { at: 1_000_000 };
  const cancels = [];
  const ld = { registered: { host: 'h' }, heartbeat: async () => ({ fenced: false, cancel: false }), finish: async () => ({ fenced: false, state: 'queued' }), release: async () => ({}) };
  const driver = new ExecutionDriver({
    core: { ld, table }, remoteRoot, config: {}, s3: null, now: () => clock.at, timing: { tickMs, heartbeatMs: 3_600_000, guardMs: 3_600_000 },
    resourceDenied: () => denied(clock), denials: new DenialStreak(), cancelExecution: async (...args) => { cancels.push(args); return answer; },
  });
  driver.adopt(execId);
  const outcome = () => table.get(execId);
  return { driver, clock, cancels, outcome, close: () => driver.close() };
}

async function settle(run, advanceMs) {
  run.clock.at += advanceMs;
  await sleep(150);
}

async function releaseScenario(load, stalledOn = 'memory') {
  const run = await stalledDriver(load, { denied: () => stalledOn });
  try {
    await settle(run, 0);
    assert.equal(run.outcome().subphase, 'RUNNING', 'denied for no time yet: still held');
    await settle(run, RELEASE_MS - 1);
    assert.equal(run.outcome().subphase, 'RUNNING', 'one millisecond short of the window: still held');
    await settle(run, 1);
    const { subphase, outbox } = run.outcome();
    assert.deepEqual([subphase, outbox?.kind, outbox?.result.kind, outbox?.result.reason, outbox?.result.neverStarted], ['OUTBOX', 'finish', 'unfinished', 'admission-memory-stalled', true]);
    assert.equal(outbox.result.stalledOn, stalledOn, 'the result names what it stalled on');
    assert.equal(run.cancels.length, 1, 'the local queue entry is cancelled exactly once');
    assert.equal(run.cancels[0][1].onlyQueued, true, 'and only if the queue check under the broker lock still finds it queued');
  } finally {
    await run.close();
  }
}

test('a claim denied for memory across the whole window is finished as requeueable, once', () => releaseScenario(realSrc));

test('a claim denied for CPU across the whole window is returned with the same reason, naming cpu', () => releaseScenario(realSrc, 'cpu'));

test('canary: with the streak never reaching the window, the release scenario fails', () => assertCanaryFails('agent/admission-stall.js',
  ['return now - this.#since.get(execId) >= this.releaseMs;', 'return false;'], releaseScenario, null, /admission-memory-stalled|OUTBOX/));

async function keptScenario(load) {
  const interrupted = await stalledDriver(load, { denied: (clock) => (clock.at === 1_000_000 + RELEASE_MS - 5 ? null : 'memory') });
  const leased = await stalledDriver(load, { answer: { notQueued: true, cancelConfirmed: false } });
  const unconfirmed = await stalledDriver(load, { answer: { cancelConfirmed: false } });
  try {
    for (const run of [interrupted, leased, unconfirmed]) {
      await settle(run, 0);
      await settle(run, RELEASE_MS - 5);
      await settle(run, 5);
      await settle(run, RELEASE_MS);
    }
    assert.equal(interrupted.outcome().subphase === 'OUTBOX', true, 'a streak broken once starts over, then completes in the next full window');
    assert.equal(leased.outcome().subphase, 'RUNNING', 'a ticket the local broker leased is never returned');
    assert.equal(leased.outcome().subphase === 'RUNNING' && leased.cancels.every((c) => c[1].onlyQueued), true, 'a leased ticket is never cancelled');
    assert.equal(unconfirmed.outcome().subphase, 'RUNNING', 'a cancel that does not confirm releases nothing');
  } finally {
    await Promise.all([interrupted.close(), leased.close(), unconfirmed.close()]);
  }
}

test('a broken streak starts over, a leased ticket and an unconfirmed cancel are never returned', () => keptScenario(realSrc));

test('canary: asking for the queue check is what keeps a leased ticket', () => assertCanaryFails('agent/execution.js',
  ['{ root: this.remoteRoot, onlyQueued: true }', '{ root: this.remoteRoot }'], releaseScenario, null, /queue check/));

async function cancelUnderLock(load) {
  const { cancelRemoteExecution } = await load('remote-runner.js');
  const { writeLease, LEASE_STATE } = await load('lease.js');
  const { bootId, ensureStateDirs, executionIdOf, paths } = await load('state.js');
  const state = makeTmpDir('agent-memory-cancel-state-');
  const remoteRoot = makeTmpDir('agent-memory-cancel-root-');
  const saved = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  try {
    const exec = (leased) => {
      const execId = executionIdOf(randomUUID(), 1);
      const laneId = randomUUID();
      fs.mkdirSync(path.join(remoteRoot, 'tickets', execId), { recursive: true });
      fs.writeFileSync(path.join(remoteRoot, 'tickets', execId, 'remote-id'), laneId);
      if (leased) writeLease(ensureStateDirs().root, { id: laneId, key: `r:${laneId}`, bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 1, state: LEASE_STATE.RUNNING, resources: { cpuCores: 1, memoryBytes: 1 } });
      return execId;
    };
    const leasedExec = exec(true);
    const answer = await cancelRemoteExecution(leasedExec, { root: remoteRoot, onlyQueued: true });
    assert.equal(answer.notQueued, true, 'a leased ticket is reported not queued');
    assert.equal(fs.existsSync(path.join(remoteRoot, 'tickets', leasedExec, 'cancelled')), false, 'and no lease check cancel marker lands on it');
    const ranExec = exec(false);
    const ran = await cancelRemoteExecution(ranExec, { root: remoteRoot, onlyQueued: true });
    assert.deepEqual([ran.notQueued, ran.cancelConfirmed], [true, false], 'a lane that ran and released its lease is not confirmed cancelled');
    const queuedExec = exec(false);
    const laneId = fs.readFileSync(path.join(remoteRoot, 'tickets', queuedExec, 'remote-id'), 'utf8');
    fs.writeFileSync(path.join(paths(ensureStateDirs().root).queue, `000000000001-${laneId}.json`), JSON.stringify({ id: laneId, seq: 1 }));
    const queued = await cancelRemoteExecution(queuedExec, { root: remoteRoot, onlyQueued: true });
    assert.deepEqual([queued.notQueued, queued.cancelConfirmed], [undefined, true], 'a queued ticket is cancelled and confirmed');
    assert.equal(fs.existsSync(path.join(remoteRoot, 'tickets', queuedExec, 'cancelled')), true);
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = saved;
  }
}

test('a ticket admitted before the cancel takes the broker lock, or one that already ran, is left alone', () => cancelUnderLock(realSrc));

test('canary: without the place read under the lock, a leased ticket is cancelled', () => assertCanaryFails('remote-runner.js',
  ['      if (notQueued) return;\n', ''], cancelUnderLock, null, /cancel marker/));

test('resourceDeniedNow follows the lines the real admission writer stores, for memory and CPU denials and only those', async () => {
  const { resourceDeniedNow } = await realSrc('agent/admission-stall.js');
  const { logAdmissionDecision } = await realSrc('admission.js');
  const root = makeTmpDir('agent-memory-denied-');
  const base = { mode: 'active', currentDecision: 'start', currentReason: 'ok', admit: false, reason: 'ok' };
  const cases = [
    ['phase-1 memory-headroom', { reason: 'memory-headroom' }, 'memory'],
    ['phase-1 memory-reservations', { reason: 'memory-reservations' }, 'memory'],
    ['current-rule memory-critical with phase 1 admitting', { currentDecision: 'deny', currentReason: 'memory-critical', admit: true }, 'memory'],
    ['current-rule memory-pressure with phase 1 admitting', { currentDecision: 'deny', currentReason: 'memory-pressure', admit: true }, 'memory'],
    ['joint cpu and memory', { reason: 'projected-over-budget', memoryReason: 'memory-headroom' }, 'memory'],
    ['cpu only', { reason: 'projected-over-budget', cpuReason: 'projected-over-budget', memoryReason: 'ok' }, 'cpu'],
    ['cooldown', { reason: 'cooldown', cpuReason: 'cooldown', memoryReason: 'ok' }, null],
    ['admitted', { admit: true }, null],
  ];
  const NOW = 5_000_000;
  for (const [name, fields, expected] of cases) {
    const candidateId = randomUUID();
    logAdmissionDecision(root, { ...base, ...fields, candidateId }, NOW);
    assert.equal(resourceDeniedNow(candidateId, { root, now: NOW + 119_000 }), expected, name);
    if (expected) assert.equal(resourceDeniedNow(candidateId, { root, now: NOW + 121_000 }), null, `${name}: a stale entry is no denial`);
  }
});

test('canary: a decision log that stores only phase-1 denials loses the current-rule memory gates', () => assertCanaryFails('admission.js',
  ['if (!fields.admit || memoryDenial(fields))', 'if (!fields.admit)'], async (load) => {
    const { resourceDeniedNow } = await load('agent/admission-stall.js');
    const { logAdmissionDecision } = await load('admission.js');
    const root = makeTmpDir('agent-memory-denied-canary-');
    logAdmissionDecision(root, { mode: 'active', candidateId: LANE_ID, currentDecision: 'deny', currentReason: 'memory-critical', admit: true, reason: 'ok' }, 1000);
    assert.equal(resourceDeniedNow(LANE_ID, { root, now: 2000 }), 'memory', 'memory-critical is a memory denial');
  }, null, /memory-critical/));
