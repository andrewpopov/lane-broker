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

async function stalledDriver(load, { denied = () => true, held = () => new Set(), confirmed = true, tickMs = 5 } = {}) {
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
    memoryDenied: () => denied(clock), heldLanes: held, denials: new DenialStreak(), cancelExecution: async (...args) => { cancels.push(args); return { cancelConfirmed: confirmed }; },
  });
  driver.adopt(execId);
  const outcome = () => table.get(execId);
  return { driver, clock, cancels, outcome, close: () => driver.close() };
}

async function settle(run, advanceMs) {
  run.clock.at += advanceMs;
  await sleep(150);
}

async function releaseScenario(load) {
  const run = await stalledDriver(load);
  try {
    await settle(run, 0);
    assert.equal(run.outcome().subphase, 'RUNNING', 'denied for no time yet: still held');
    await settle(run, RELEASE_MS - 1);
    assert.equal(run.outcome().subphase, 'RUNNING', 'one millisecond short of the window: still held');
    await settle(run, 1);
    const { subphase, outbox } = run.outcome();
    assert.deepEqual([subphase, outbox?.kind, outbox?.result.kind, outbox?.result.reason, outbox?.result.neverStarted], ['OUTBOX', 'finish', 'unfinished', 'supervisor-died-while-queued', true]);
    assert.equal(run.cancels.length, 1, 'the local queue entry is cancelled exactly once');
  } finally {
    await run.close();
  }
}

test('a claim denied for memory across the whole window is finished as requeueable, once', () => releaseScenario(realSrc));

test('canary: with the streak never reaching the window, the release scenario fails', () => assertCanaryFails('agent/admission-stall.js',
  ['return now - this.#since.get(execId) >= this.releaseMs;', 'return false;'], releaseScenario, null, /supervisor-died-while-queued|OUTBOX/));

async function keptScenario(load) {
  const interrupted = await stalledDriver(load, { denied: (clock) => clock.at !== 1_000_000 + RELEASE_MS - 5 });
  const leased = await stalledDriver(load, { held: () => new Set([LANE_ID]) });
  const unconfirmed = await stalledDriver(load, { confirmed: false });
  try {
    for (const run of [interrupted, leased, unconfirmed]) {
      await settle(run, 0);
      await settle(run, RELEASE_MS - 5);
      await settle(run, 5);
      await settle(run, RELEASE_MS);
    }
    assert.equal(interrupted.outcome().subphase === 'OUTBOX', true, 'a streak broken once starts over, then completes in the next full window');
    assert.equal(leased.outcome().subphase, 'RUNNING', 'a ticket the local broker leased is never returned');
    assert.equal(leased.cancels.length, 0, 'a leased ticket is never cancelled');
    assert.equal(unconfirmed.outcome().subphase, 'RUNNING', 'a cancel that does not confirm releases nothing');
  } finally {
    await Promise.all([interrupted.close(), leased.close(), unconfirmed.close()]);
  }
}

test('a broken streak starts over, a leased ticket and an unconfirmed cancel are never returned', () => keptScenario(realSrc));

test('canary: without the lease check a leased ticket is returned', () => assertCanaryFails('agent/execution.js',
  ['const unleased = laneId !== null && !this.heldLanes().has(laneId);', 'const unleased = laneId !== null;'], keptScenario, null, /never (returned|cancelled)/));

test('memoryDeniedNow reads a fresh memory denial of that ticket only', async () => {
  const { memoryDeniedNow } = await realSrc('agent/admission-stall.js');
  const { paths } = await realSrc('state.js');
  const root = makeTmpDir('agent-memory-denied-');
  const other = randomUUID();
  const signature = (reason) => `start:ok|deny:${reason}`;
  fs.writeFileSync(paths(root).admissionLast, JSON.stringify({ [LANE_ID]: { signature: signature('memory-headroom'), at: 1000 }, [other]: { signature: signature('cpu-budget'), at: 1000 } }));
  assert.equal(memoryDeniedNow(LANE_ID, { root, now: 1000 + 119_000 }), true);
  assert.equal(memoryDeniedNow(LANE_ID, { root, now: 1000 + 121_000 }), false, 'a stale entry is no denial');
  assert.equal(memoryDeniedNow(other, { root, now: 2000 }), false, 'a cpu denial is not a memory one');
  assert.equal(memoryDeniedNow(randomUUID(), { root, now: 2000 }), false);
});
