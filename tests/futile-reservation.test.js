import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { freshEnv, writeGlobalConfig } from './helpers.js';
import { enqueue, tryStart, listQueue, readResourceSkipState } from '../src/scheduler.js';
import { collectStatus, renderStatusText } from '../src/status.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { starvationHorizonMs } from '../src/priority.js';
import { writeLease, removeLease, LEASE_STATE } from '../src/lease.js';
import { bootId, paths, atomicWriteJson } from '../src/state.js';
import { resolveScheduler, fairnessStore, effectiveView } from '../src/fairness.js';
import { fenceLegacyQueue } from '../src/migrate.js';

/**
 * BRAIN-418: a head whose reservation is futile (it would still be denied with every lane lease drained, because
 * external load or memory alone rule it out) holds no reservation and spends no skip budget.
 * Fixture machine as in resource-backfill.test.js: 10 cores, reserve 1 -> CPU budget 9.
 */

const GIB = 1024 ** 3;

const cfg = {
  ...DEFAULT_GLOBAL_CONFIG,
  schedulerMode: 'active',
  capacity: 10,
  maxLaneWeight: 5, // BRAIN-452: weights up to half the capacity
  loadClose: 1000,
  loadOpen: 900,
  loadOpenSamples: 1,
  cpuAdmissionPercent: 100,
  cpuReserveCores: 1,
  admissionCooldownMs: 0,
  resourceSkipLimit: 3,
  resourceIdleOvershootCores: 0,
};

const sampler = (hostBusyCores) => () => ({ hostBusyCores, cores: 10, stale: false, sampledAt: Date.now() });
const memory = (overrides = {}) => () => ({ availableBytes: 64 * GIB, totalBytes: 64 * GIB, macPressure: 'normal', source: 'test', ...overrides });
const poll = (state, t, { ext, mem = memory(), cfg: c = cfg }) => tryStart(state, t, c, undefined, sampler(ext), undefined, mem);
const readLog = (state) => fs.readFileSync(paths(state).admissionLog, 'utf8');

function ticket(id, overrides = {}) {
  return { id, key: `r:${id}`, weight: 1, cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null', ...overrides };
}

async function statusText(home, state) {
  writeGlobalConfig(home, { version: 1, capacity: 10, resourceSkipLimit: 3, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1 });
  const prev = { h: process.env.LANE_BROKER_HOME, s: process.env.LANE_BROKER_STATE };
  process.env.LANE_BROKER_HOME = home;
  process.env.LANE_BROKER_STATE = state;
  try {
    return renderStatusText(await collectStatus());
  } finally {
    process.env.LANE_BROKER_HOME = prev.h;
    process.env.LANE_BROKER_STATE = prev.s;
  }
}

function holdLease(state, id, weight, extra = {}) {
  writeLease(state, { ...extra, id, key: `held:${id}`, bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight, state: LEASE_STATE.RUNNING });
}

test('futile: the head cannot fit even on a drained broker, so a ticket behind it is admitted without spending the skip budget', async () => {
  const { home, state } = freshEnv();
  const head = ticket('head', { weight: 4 });
  await enqueue(state, head);
  const denied = await poll(state, head, { ext: 7 }); // 7 + 4 = 11 > 9 even with no lane running
  assert.equal(denied.reason, 'cpu-admission');
  assert.equal(readResourceSkipState(state).futile, 'cpu');

  for (let i = 0; i < 5; i += 1) {
    const small = ticket(`s${i}`);
    await enqueue(state, small);
    const result = await poll(state, small, { ext: 7 }); // 7 + 1 = 8 <= 9
    assert.equal(result.started, true, `backfill ${i} past a futile head is never refused, even past resourceSkipLimit`);
    removeLease(state, small.id);
  }
  const record = readResourceSkipState(state);
  assert.deepEqual({ count: record.count, reserved: record.reserved }, { count: 0, reserved: false }, 'the skip budget is untouched');
  assert.equal(record.headId, 'head', 'the head keeps its place');
  assert.match(readLog(state), /candidate=s0 .*reservation=futile futileCause=cpu headCpu=4\.00/);

  const status = await statusText(home, state);
  assert.match(status, /resource-blocked: head head .*\(futile: head-of-line ticket \(4\.00 cores\) larger than remaining capacity \(2\.00 cores\); backfilling\)/);
  assert.doesNotMatch(status, /RESERVED/);
});

test('BRAIN-1510: 7 external of 9 budget with a blocked 8-core head admits a 1-core ticket and names the head-of-line cause', async () => {
  const { home, state } = freshEnv();
  const head = ticket('head', { weight: 1, resources: { cpuCores: 8 } });
  await enqueue(state, head);
  const denied = await poll(state, head, { ext: 7 }); // 7 + 8 > 9 even drained, but 7 alone is under the 9 budget
  assert.equal(denied.reason, 'cpu-admission');
  const record = readResourceSkipState(state);
  assert.equal(record.futile, 'cpu');
  assert.equal(record.headCpu, 8);

  const small = ticket('small');
  await enqueue(state, small);
  const result = await poll(state, small, { ext: 7 }); // 7 + 1 = 8 <= 9
  assert.equal(result.started, true, `a ticket that fits backfills past the futile head, got ${result.reason}`);
  removeLease(state, small.id);

  const status = await statusText(home, state);
  assert.match(status, /\(futile: head-of-line ticket \(8\.00 cores\) larger than remaining capacity \(2\.00 cores\); backfilling\)/);
  assert.doesNotMatch(status, /external load alone exceeds budget/);
});

test('BRAIN-1510: external load over the budget is named as such, and nothing fits behind it', async () => {
  const { home, state } = freshEnv();
  const openGate = { ...cfg, cpuClosePercent: 100, cpuOpenPercent: 99 }; // default 90% close would shut the gate at 9.5/10 cores before the projection is judged
  const head = ticket('head', { weight: 4 });
  await enqueue(state, head);
  const denied = await poll(state, head, { ext: 9.5, cfg: openGate }); // 9.5 > 9 with nothing running
  assert.equal(denied.reason, 'cpu-admission');
  assert.equal(denied.cpuReason, 'projected-over-budget');
  assert.equal(readResourceSkipState(state).futile, 'cpu');

  const small = ticket('small');
  await enqueue(state, small);
  const refused = await poll(state, small, { ext: 9.5, cfg: openGate }); // 9.5 + 1 > 9: nothing fits behind the futile head, so no candidate is selected
  assert.equal(refused.started, false);
  assert.equal(refused.reason, 'not-head');

  const status = await statusText(home, state);
  assert.match(status, /\(futile: external load alone exceeds budget; backfilling\)/);
});

test('not futile: lane load is what blocks the head, so the reservation holds once the skip budget is exhausted', async () => {
  const { home, state } = freshEnv();
  const head = ticket('head', { weight: 4 });
  const small = ticket('small');
  await enqueue(state, head);
  await enqueue(state, small);
  holdLease(state, 'busy', 6); // 2 + 6 + 4 > 9, but 2 + 4 fits once the lane drains
  const denied = await poll(state, head, { ext: 2 });
  assert.equal(denied.reason, 'cpu-admission');
  assert.equal(readResourceSkipState(state).futile, undefined, 'draining the lanes would let it start');

  atomicWriteJson(paths(state).resourceSkipState, { ...readResourceSkipState(state), count: 3, reserved: true });
  const refused = await poll(state, small, { ext: 2 });
  assert.equal(refused.started, false);
  assert.equal(refused.reason, 'not-head', 'the reservation holds');
  assert.match(await statusText(home, state), /RESERVED/);
});

test('memory-futile: CPU fits but memory cannot fit even with zero lane reservations', async () => {
  const { home, state } = freshEnv();
  const head = ticket('head', { weight: 1, resources: { cpuCores: 1, memoryBytes: 8 * GIB } });
  const small = ticket('small');
  await enqueue(state, head);
  await enqueue(state, small);
  const mem = memory({ availableBytes: 6 * GIB }); // 6 - 8 < the 2 GiB reserve
  const denied = await poll(state, head, { ext: 1, mem });
  assert.equal(denied.reason, 'memory-admission');
  assert.equal(readResourceSkipState(state).futile, 'memory');
  assert.equal((await poll(state, small, { ext: 1, mem })).started, true, 'a 1 GiB ticket fits and backfills');
  assert.match(readLog(state), /reservation=futile futileCause=memory/);
  assert.match(await statusText(home, state), /\(futile: memory alone rules the head out even with every lane drained; backfilling\)/);
});

test('when external load drops the head starts, ahead of tickets that queued after it', async () => {
  const { state } = freshEnv();
  const head = ticket('head', { weight: 4 });
  const first = ticket('first');
  const later = ticket('later');
  await enqueue(state, head);
  await poll(state, head, { ext: 7 });
  await enqueue(state, first);
  assert.equal((await poll(state, first, { ext: 7 })).started, true);
  await enqueue(state, later);

  assert.equal((await poll(state, head, { ext: 2 })).started, true, 'the head starts as soon as external load allows');
  assert.equal(readResourceSkipState(state), null);
  const queueIds = fs.readdirSync(paths(state).queue).filter((f) => f.includes('later') || f.includes('head'));
  assert.ok(queueIds.every((f) => !f.includes('head')), 'head left the queue');
  assert.ok(queueIds.some((f) => f.includes('later')), 'the later ticket is still waiting behind it');
});

// Codex review of BRAIN-418: futility must mean "denied even if every lane lease drained", by the live predicates.
const observed = (cores, memoryBytes) => ({ observedCpuCores: cores, observedAt: Date.now(), observedMemoryBytes: memoryBytes });

test('P1 memory: RAM the running lanes occupy is handed back before judging, so a head that fits once they drain is not futile', async () => {
  const { state } = freshEnv();
  const head = ticket('head', { weight: 1, resources: { cpuCores: 1, memoryBytes: 8 * GIB } });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 3 * GIB));
  holdLease(state, 'lane-b', 1, observed(0.1, 3 * GIB));
  const denied = await poll(state, head, { ext: 0.2, mem: memory({ availableBytes: 6 * GIB }) }); // 6 + 6 - 8 >= 2 reserve once drained
  assert.equal(denied.reason, 'memory-admission');
  assert.equal(readResourceSkipState(state)?.futile, undefined);
});

test('P1 idle exemption: a head the exemption would start on a drained broker is not futile', async () => {
  const { state } = freshEnv();
  const head = ticket('head', { weight: 5 }); // BRAIN-452: 5 is the heaviest weight capacity 10 allows
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1));
  // external 5 + head 5 = 10 > 9 but within the 1-core overshoot the idle exemption grants
  const denied = await poll(state, head, { ext: 5.1, cfg: { ...cfg, resourceIdleOvershootCores: 1 } });
  assert.equal(denied.cpuReason, 'projected-over-budget');
  assert.equal(readResourceSkipState(state).futile, undefined);
});

test('P2 attribution: a lane with no fresh CPU observation is indistinguishable from external load, so no futility', async () => {
  const { state } = freshEnv();
  const head = ticket('head', { weight: 4 });
  await enqueue(state, head);
  holdLease(state, 'unobserved', 1);
  const denied = await poll(state, head, { ext: 7 }); // 7 "external" + 4 > 9, but part of the 7 may be the lane
  assert.equal(denied.cpuReason, 'projected-over-budget');
  assert.equal(readResourceSkipState(state).futile, undefined);
});

test('P2 v2: a futile head drops its persisted reservation so the next dormant owner is promoted', async () => {
  const { state } = freshEnv();
  atomicWriteJson(paths(state).schedFence, { version: 2, migratedAt: Date.now() });
  fenceLegacyQueue(state, 'test');
  const rec = (seq) => ({ reason: 'resource', skipsCharged: 3, reserved: true, reservationSeq: seq, inScope: true, behindConflict: false, deniedAt: Date.now(), budget: 9, externalBusy: 7 });
  atomicWriteJson(paths(state).fairness, { version: 2, tickets: { a: { resource: rec(10) }, b: { resource: rec(11) } } });
  const a = ticket('a', { weight: 4 });
  await enqueue(state, a);
  await enqueue(state, ticket('b', { weight: 4 }));
  const owner = () => {
    const sched = resolveScheduler(state, { log: false });
    return effectiveView(listQueue(state), Date.now(), cfg, fairnessStore(state, sched.tickets)).ownerId;
  };
  assert.equal(owner(), 'a');
  await poll(state, a, { ext: 7 }); // futile: 7 + 4 > 9 with nothing running
  const stored = JSON.parse(fs.readFileSync(paths(state).fairness, 'utf8')).tickets.a.resource;
  assert.equal(stored.reserved, false);
  assert.equal(stored.reservationSeq, undefined);
  assert.equal(owner(), 'b', 'B\'s dormant reservation becomes the active one');
});

test('P1 expiry: a futile verdict not recomputed (cooldown) stops excusing backfill, so skips count again and the head starts', async () => {
  const realNow = Date.now;
  let t = 1_700_000_000_000;
  Date.now = () => t;
  try {
    const { state } = freshEnv();
    const head = ticket('head', { weight: 4 });
    await enqueue(state, head);
    await poll(state, head, { ext: 7 });
    assert.equal(readResourceSkipState(state).futile, 'cpu');

    // fresh verdict: backfill is free
    const first = ticket('s0');
    await enqueue(state, first);
    assert.equal((await poll(state, first, { ext: 7 })).started, true);
    removeLease(state, 's0');
    assert.equal(readResourceSkipState(state).count, 0);

    // external load drops, but the head only ever polls inside cooldown, so the verdict is never recomputed
    t += 3 * cfg.sampleMs; // older than 2 x the sample interval
    for (let i = 1; i <= 3; i += 1) {
      const s = ticket(`s${i}`);
      await enqueue(state, s);
      assert.equal((await poll(state, s, { ext: 7 })).started, true, `backfill ${i} fits the allowance`);
      removeLease(state, s.id);
    }
    assert.deepEqual({ count: readResourceSkipState(state).count, reserved: readResourceSkipState(state).reserved }, { count: 3, reserved: true }, 'skips count again and the reservation latches');
    const extra = ticket('extra');
    await enqueue(state, extra);
    assert.equal((await poll(state, extra, { ext: 0 })).reason, 'not-head', 'the reservation holds against further backfill');
    assert.equal((await poll(state, head, { ext: 0 })).started, true, 'the head starts');
  } finally {
    Date.now = realNow;
  }
});

// BRAIN-578: an express candidate past a protected head (waited > expressHeadMaxWaitMs) is charged the head's claim,
// unless the head is futile (nothing the lanes do could start it).
async function protectedHeadWithExpressHistory(state) {
  const head = ticket('head', { weight: 4, lane: 'default', prioOriginAt: Date.now() - 20 * 60_000 });
  await enqueue(state, head);
  const rows = Array.from({ length: 5 }, (_, i) => ({ id: `q-${i}`, repo: 'r', lane: 'quick', startedAt: 1000 + i, endedAt: 1000 + i + 10_000, runMs: 10_000, exit: 0 }));
  fs.appendFileSync(paths(state).history, rows.map((r) => `${JSON.stringify(r)}\n`).join(''));
  const candidate = ticket('cand', { repoId: 'r', lane: 'quick' });
  await enqueue(state, candidate);
  return { head, candidate };
}

test('BRAIN-578 futile protected head: an express candidate that fits without the head claim is admitted', async () => {
  const { state } = freshEnv();
  const { head, candidate } = await protectedHeadWithExpressHistory(state);
  await poll(state, head, { ext: 7 }); // 7 + 4 = 11 > 9 with no lane running: futile
  assert.equal(readResourceSkipState(state).futile, 'cpu');
  const result = await poll(state, candidate, { ext: 7 }); // 7 + 1 = 8 <= 9, but 7 + 4 + 1 = 12 with the head charged
  assert.equal(result.started, true);
  assert.match(readLog(state), /event=express-admit candidateId=cand/);
});

test('BRAIN-578 non-futile protected head: an express candidate still reserves the head claim', async () => {
  const { state } = freshEnv();
  const { head, candidate } = await protectedHeadWithExpressHistory(state);
  holdLease(state, 'busy', 3); // 3 + 3 + 4 = 10 > 9: the head waits on the running lane, but 3 + 4 = 7 <= 9 once it drains, so not futile
  const headResult = await poll(state, head, { ext: 3 });
  assert.equal(headResult.started, false);
  assert.equal(readResourceSkipState(state)?.futile, undefined);
  const result = await poll(state, candidate, { ext: 3 }); // 3 + 3 + 1 = 7 fits alone; 3 + 3 + 4 + 1 = 11 > 9 with the head charged
  assert.equal(result.started, false);
  assert.doesNotMatch(readLog(state), /event=express-admit candidateId=cand/);
});

// BRAIN-805: a futile verdict stops excusing backfill once the head has waited past the starvation horizon, while lanes are held.
const agedOrigin = () => Date.now() - starvationHorizonMs(cfg) - 1000;
const lowMemory = memory({ availableBytes: 6 * GIB });
const bigHead = (overrides = {}) => ticket('head', { weight: 1, resources: { cpuCores: 1, memoryBytes: 8 * GIB }, ...overrides });

async function backfillPastHead(state, head, prefix, count) {
  const results = [];
  for (let i = 0; i < count; i += 1) {
    const small = ticket(`${prefix}${i}`);
    await enqueue(state, small);
    await poll(state, head, { ext: 0.2, mem: lowMemory });
    results.push(await poll(state, small, { ext: 0.2, mem: lowMemory }));
    removeLease(state, small.id);
  }
  return results;
}

test('BRAIN-805 aged memory-futile head with lanes held earns its reservation and refuses further backfill', async () => {
  const { state } = freshEnv();
  const head = bigHead({ prioOriginAt: agedOrigin() });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 0.5 * GIB));
  const denied = await poll(state, head, { ext: 0.2, mem: lowMemory });
  assert.equal(denied.reason, 'memory-admission');
  assert.equal(readResourceSkipState(state).futile, undefined, 'no futile verdict once aged with lanes held');

  const started = await backfillPastHead(state, head, 's', cfg.resourceSkipLimit);
  assert.ok(started.every((r) => r.started === true), 'the first resourceSkipLimit backfills start');
  const record = readResourceSkipState(state);
  assert.deepEqual({ count: record.count, reserved: record.reserved }, { count: cfg.resourceSkipLimit, reserved: true });

  const extra = ticket('extra');
  await enqueue(state, extra);
  assert.equal((await poll(state, extra, { ext: 0.2, mem: lowMemory })).reason, 'not-head', 'the earned reservation holds');
  const headLines = readLog(state).split('\n').filter((l) => l.includes('candidate=head ') || l.includes('candidateId=head '));
  assert.ok(headLines.length > 0);
  assert.ok(headLines.every((l) => !l.includes('reservation=futile')), 'the head poll never logs reservation=futile');
});

test('BRAIN-805 guard: a young memory-futile head with lanes held stays futile and backfill is uncounted', async () => {
  const { state } = freshEnv();
  const head = bigHead();
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 0.5 * GIB));
  await poll(state, head, { ext: 0.2, mem: lowMemory });
  assert.equal(readResourceSkipState(state).futile, 'memory');
  const started = await backfillPastHead(state, head, 's', cfg.resourceSkipLimit + 2);
  assert.ok(started.every((r) => r.started === true));
  const record = readResourceSkipState(state);
  assert.deepEqual({ count: record.count, reserved: record.reserved, futile: record.futile }, { count: 0, reserved: false, futile: 'memory' });
});

test('BRAIN-805 drained: an aged head with no lanes held is still judged memory-futile and a small ticket backfills', async () => {
  const { state } = freshEnv();
  const head = bigHead({ prioOriginAt: agedOrigin() });
  const small = ticket('small');
  await enqueue(state, head);
  await enqueue(state, small);
  assert.equal((await poll(state, head, { ext: 0.2, mem: lowMemory })).reason, 'memory-admission');
  assert.equal(readResourceSkipState(state).futile, 'memory');
  assert.equal((await poll(state, small, { ext: 0.2, mem: lowMemory })).started, true);
});

test('BRAIN-805 drained and fits: an aged reserved head starts once the held lane is removed and memory allows', async () => {
  const { state } = freshEnv();
  const head = bigHead({ prioOriginAt: agedOrigin() });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 0.5 * GIB));
  await poll(state, head, { ext: 0.2, mem: lowMemory });
  await backfillPastHead(state, head, 's', cfg.resourceSkipLimit);
  assert.equal(readResourceSkipState(state).reserved, true);
  removeLease(state, 'lane-a');
  assert.equal((await poll(state, head, { ext: 0.2, mem: memory() })).started, true);
});

test('BRAIN-805 v2: the earned reservation gets a reservationSeq and is the active owner', async () => {
  const { state } = freshEnv();
  atomicWriteJson(paths(state).schedFence, { version: 2, migratedAt: Date.now() });
  fenceLegacyQueue(state, 'test');
  atomicWriteJson(paths(state).fairness, { version: 2, tickets: {} });
  const head = bigHead({ prioOriginAt: agedOrigin() });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 0.5 * GIB));
  await poll(state, head, { ext: 0.2, mem: lowMemory });
  await backfillPastHead(state, head, 's', cfg.resourceSkipLimit);
  const sched = resolveScheduler(state, { log: false });
  const stored = sched.tickets.head?.resource;
  assert.equal(stored?.reserved, true, JSON.stringify(sched.tickets));
  assert.ok(Number.isFinite(stored.reservationSeq), 'reservationSeq assigned');
  assert.equal(effectiveView(listQueue(state), Date.now(), cfg, fairnessStore(state, sched.tickets)).ownerId, 'head');
});

test('BRAIN-805 transition: the head poll that crosses the horizon does not log the stale futile verdict', async () => {
  const { state } = freshEnv();
  const head = bigHead({ prioOriginAt: agedOrigin() });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1, 0.5 * GIB));
  const young = { ...cfg, priorityAgeMaxMs: 10 * cfg.priorityAgeMaxMs };
  await poll(state, head, { ext: 0.2, mem: lowMemory, cfg: young });
  assert.equal(readResourceSkipState(state).futile, 'memory', 'under the wider horizon the head is futile');

  fs.writeFileSync(paths(state).admissionLog, '');
  fs.rmSync(paths(state).admissionLast, { force: true }); // an unchanged decision is otherwise not logged again
  await poll(state, head, { ext: 0.2, mem: lowMemory });
  assert.equal(readResourceSkipState(state).futile, undefined, 'past the horizon the denial is ordinary');
  const headLine = readLog(state).split('\n').find((l) => l.includes('candidate=head '));
  assert.ok(headLine, 'the crossing poll writes a decision line');
  assert.doesNotMatch(headLine, /reservation=futile/);
});

// BRAIN-1266: an aged head that external CPU load alone rules out stops holding its reservation; held lanes do not change that.
const agedCpuHead = (overrides = {}) => ticket('head', { weight: 4, prioOriginAt: agedOrigin(), ...overrides });

async function backfillAt(state, head, host, count) {
  const results = [];
  for (let i = 0; i < count; i += 1) {
    const small = ticket(`b${i}`);
    await enqueue(state, small);
    await poll(state, head, { ext: host });
    results.push(await poll(state, small, { ext: host }));
    removeLease(state, small.id);
  }
  return results;
}

test('BRAIN-1266 aged cpu-futile head with an observed lane held releases the reservation, so backfill proceeds past it', async () => {
  const { state } = freshEnv();
  const head = agedCpuHead();
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.5));
  const denied = await poll(state, head, { ext: 7.5 }); // 7 external + 4 > 9 even with lane-a drained
  assert.equal(denied.reason, 'cpu-admission');
  assert.equal(readResourceSkipState(state).futile, 'cpu');
  const started = await backfillAt(state, head, 7.5, cfg.resourceSkipLimit + 3);
  assert.ok(started.every((r) => r.started === true), JSON.stringify(started.map((r) => r.reason)));
  const record = readResourceSkipState(state);
  assert.deepEqual({ count: record.count, reserved: record.reserved, futile: record.futile }, { count: 0, reserved: false, futile: 'cpu' });
});

test('BRAIN-1266 aged head with an unobserved lane held keeps its reservation', async () => {
  const { state } = freshEnv();
  const head = agedCpuHead();
  await enqueue(state, head);
  holdLease(state, 'unobserved', 1);
  await poll(state, head, { ext: 6.5 });
  assert.equal(readResourceSkipState(state).futile, undefined);
  const started = await backfillAt(state, head, 6.5, cfg.resourceSkipLimit);
  assert.ok(started.every((r) => r.started === true), JSON.stringify(started.map((r) => r.reason)));
  assert.equal(readResourceSkipState(state).reserved, true);
  const extra = ticket('extra');
  await enqueue(state, extra);
  assert.equal((await poll(state, extra, { ext: 6.5 })).reason, 'not-head');
});

test('BRAIN-1266 idle overshoot: an aged head within resourceIdleOvershootCores on a drained host is not futile and keeps its reservation', async () => {
  const { state } = freshEnv();
  const idle = { ...cfg, resourceIdleOvershootCores: 1 };
  const head = agedCpuHead({ weight: 5 });
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.1));
  const denied = await poll(state, head, { ext: 5.1, cfg: idle }); // 5 external + 5 = 10 > 9, inside the 1-core overshoot
  assert.equal(denied.cpuReason, 'projected-over-budget');
  assert.equal(readResourceSkipState(state).futile, undefined);
  for (let i = 0; i < cfg.resourceSkipLimit; i += 1) {
    const small = ticket(`i${i}`);
    await enqueue(state, small);
    await poll(state, head, { ext: 5.1, cfg: idle });
    assert.equal((await poll(state, small, { ext: 5.1, cfg: idle })).started, true);
    removeLease(state, small.id);
  }
  assert.equal(readResourceSkipState(state).reserved, true);
});

test('BRAIN-1266 an existing reservation is cleared once the aged head becomes cpu-futile', async () => {
  const { state } = freshEnv();
  const head = agedCpuHead();
  await enqueue(state, head);
  holdLease(state, 'lane-a', 1, observed(0.5));
  atomicWriteJson(paths(state).resourceSkipState, { headId: 'head', count: 3, reserved: true, inScope: true, deniedAt: Date.now(), budget: 9, externalBusy: 2 });
  const small = ticket('small');
  await enqueue(state, small);
  assert.equal((await poll(state, small, { ext: 2.5 })).reason, 'not-head', 'reserved while the head only waits on lanes');
  await poll(state, head, { ext: 7.5 });
  const record = readResourceSkipState(state);
  assert.deepEqual({ count: record.count, reserved: record.reserved, futile: record.futile }, { count: 0, reserved: false, futile: 'cpu' });
  assert.equal((await poll(state, small, { ext: 7.5 })).started, true);
});

test('BRAIN-1266 when external load drops the aged head is no longer futile and earns its reservation again', async () => {
  const { state } = freshEnv();
  const head = agedCpuHead();
  await enqueue(state, head);
  holdLease(state, 'light', 2, observed(0.5));
  await poll(state, head, { ext: 7.5 }); // 7 external + 4 > 9 + overshoot
  assert.equal(readResourceSkipState(state).futile, 'cpu');
  removeLease(state, 'light');
  holdLease(state, 'busy', 2, { ...observed(5), resources: { cpuCores: 5 } });
  await poll(state, head, { ext: 5.5 }); // 0.5 external: fits once busy drains, denied while it runs
  assert.equal(readResourceSkipState(state).futile, undefined);
  const started = await backfillAt(state, head, 5.5, cfg.resourceSkipLimit);
  assert.ok(started.every((r) => r.started === true), JSON.stringify(started.map((r) => r.reason)));
  assert.equal(readResourceSkipState(state).reserved, true);
});
