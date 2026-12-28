// PKG-470: the memory a pull runner offers when it claims must be what its own admission would accept, or it claims tickets it then refuses.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { freshEnv, writeGlobalConfig } from './helpers.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import { loadGlobalConfig } from '../src/config.js';
import { writeLease, LEASE_STATE } from '../src/lease.js';
import { bootId } from '../src/state.js';
import { evaluateMemoryAdmission } from '../src/resources.js';
import { enqueue, dequeueSync } from '../src/scheduler.js';

const CLAIMS = 'agent/claims.js';
const GIB = 2 ** 30;
const MIB = 2 ** 20;
const GLOBAL = { schedulerMode: 'active', capacity: 10, maxLaneWeight: 4, cpuAdmissionPercent: 100, cpuReserveCores: 1 };

const lease = (id, { requested, observed, observedAgeMs = 0, cpuCores = 1 }) => ({
  id, key: `r:${id}`, bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 1,
  state: LEASE_STATE.RUNNING, resources: { cpuCores, memoryBytes: requested },
  ...(observed === undefined ? {} : { observedMemoryBytes: observed, observedAt: Date.now() - observedAgeMs }),
});

async function figuresFor(load, { total, available, reserve, leases, queued = [], cores, during, drainUnreadable }, executions = () => []) {
  const { claimFigures } = await load(CLAIMS);
  const { state, home } = freshEnv();
  const saved = [process.env.LANE_BROKER_HOME, process.env.LANE_BROKER_STATE];
  process.env.LANE_BROKER_HOME = home;
  process.env.LANE_BROKER_STATE = state;
  try {
    writeGlobalConfig(home, { ...GLOBAL, memoryReserveBytes: reserve });
    const held = leases.map((spec, i) => lease(`held${i}`, spec));
    held.forEach((l) => writeLease(state, l));
    for (const [id, memoryBytes, cpuCores = 1] of queued) {
      await enqueue(state, { id, key: `r:${id}`, repoId: id, weight: 1, resources: { cpuCores, memoryBytes }, cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null' });
    }
    const cfg = loadGlobalConfig({ home });
    // `cores` fixes the machine and leaves it idle, so the free CPU is exact: cores less the 1-core reserve and the leases.
    // `during` runs inside the CPU measurement, as a lease or queue change that lands while the figures are read (PKG-716).
    const cpu = cores === undefined ? {} : { host: { cpuCores: cores, memoryBytes: total }, measure: async () => { await during?.(); return { hostBusyCores: 0, cores }; } };
    let reads = 0;
    const memoryReader = () => (drainUnreadable && ++reads > 1 ? null : { totalBytes: total, availableBytes: available, macPressure: null });
    const offered = await claimFigures({ cfg, executions, memoryReader, ...cpu });
    if (drainUnreadable) return { offered };
    assert.notEqual(offered, null, 'headroom could be measured');
    const admits = (candidateBytes) => evaluateMemoryAdmission({
      memoryInfo: { totalBytes: total, availableBytes: available }, heldLeases: held, candidateResources: { cpuCores: 1, memoryBytes: candidateBytes }, cfg,
    });
    return { freeCpu: offered.freeCpu, budgetCpu: offered.budgetCpu, freeMem: offered.freeMem, offered, admits };
  } finally {
    for (const [key, value] of [['LANE_BROKER_HOME', saved[0]], ['LANE_BROKER_STATE', saved[1]]]) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

const MAC_GRANDY = {
  total: 8 * GIB, available: 5 * GIB, reserve: GIB,
  leases: [{ requested: 2 * GIB, observed: GIB / 2 }, { requested: 2 * GIB, observed: GIB / 2 }],
};

async function growthReserveScenario(load) {
  const { freeMem, admits } = await figuresFor(load, MAC_GRANDY);
  const candidate = 2 * GIB;
  assert.equal(admits(candidate).admit, false, 'admission refuses 2 GiB: held leases still have 3 GiB of growth to claim');
  assert.equal(admits(candidate).reason, 'memory-headroom');
  assert.ok(freeMem < candidate, `the claim must not offer ${freeMem} for a ${candidate} ticket admission refuses`);
}

test('a claim does not offer the memory held leases have requested but not yet used', () => growthReserveScenario(realSrc));

test('canary: offering the OS-available memory less the reserve fails the growth-reserve test', () => assertCanaryFails(CLAIMS,
  ['clampMem(admissibleMem - queuedMem - pendingMem)', 'clampMem(headroom.memoryBytes)'], growthReserveScenario));

const FIXTURES = [
  MAC_GRANDY,
  { total: 64 * GIB, available: 40 * GIB, reserve: 2 * GIB, leases: [] },
  { total: 16 * GIB, available: 14 * GIB, reserve: GIB, leases: [{ requested: 6 * GIB, observed: 6 * GIB }, { requested: 6 * GIB, observed: 7 * GIB }] },
  { total: 16 * GIB, available: 15 * GIB, reserve: GIB, leases: [{ requested: 6 * GIB, observed: GIB }, { requested: 6 * GIB, observed: GIB, observedAgeMs: 60_000 }] },
  { total: 32 * GIB, available: 30 * GIB, reserve: 4 * GIB, leases: [{ requested: 12 * GIB }, { requested: 12 * GIB, observed: 2 * GIB }] },
];

async function agreementScenario(load) {
  for (const [i, fixture] of FIXTURES.entries()) {
    const { freeMem, admits } = await figuresFor(load, fixture);
    assert.ok(freeMem > 0, `fixture ${i} leaves room to test`);
    assert.equal(admits(freeMem).admit, true, `fixture ${i}: admission takes exactly what the claim offers`);
    assert.equal(admits(freeMem + MIB).admit, false, `fixture ${i}: admission refuses anything more`);
  }
}

test('what a claim offers is the largest memory the same host admits, over varied leases', () => agreementScenario(realSrc));

test('canary: offering the OS-available memory less the reserve fails the agreement test', () => assertCanaryFails(CLAIMS,
  ['clampMem(admissibleMem - queuedMem - pendingMem)', 'clampMem(headroom.memoryBytes)'], agreementScenario));

async function pendingScenario(load) {
  const fixture = FIXTURES[1];
  const executions = () => [{ weight: 1, memoryBytes: 3 * GIB, laneId: null }, { weight: 1, memoryBytes: 5 * GIB, laneId: 'held0' }];
  const { freeMem } = await figuresFor(load, { ...fixture, leases: [{ requested: GIB, observed: GIB }] }, executions);
  const withLease = (await figuresFor(load, { ...fixture, leases: [{ requested: GIB, observed: GIB }] })).freeMem;
  assert.equal(freeMem, withLease - 3 * GIB, 'the unadmitted execution is charged once; the one whose lane is leased is already counted by its lease');
}

test('a claimed execution not yet admitted is charged against the offered memory once', () => pendingScenario(realSrc));

test('canary: not charging unadmitted executions fails the pending-memory test', () => assertCanaryFails(CLAIMS,
  ['clampMem(admissibleMem - queuedMem - pendingMem)', 'clampMem(admissibleMem - queuedMem)'], pendingScenario));

async function queuedScenario(load) {
  const fixture = FIXTURES[1];
  const base = (await figuresFor(load, fixture)).freeMem;
  const executions = () => [{ weight: 1, memoryBytes: 3 * GIB, laneId: 'q1' }];
  const { freeMem } = await figuresFor(load, { ...fixture, queued: [['q1', 3 * GIB]] }, executions);
  assert.equal(freeMem, base - 3 * GIB, 'a lane queued locally is charged its memory once, by the queue, not again as a pending execution');
}

test('a lane waiting in the local queue is charged against the offered memory once', () => queuedScenario(realSrc));

test('canary: not charging locally queued lanes fails the queued-memory test', () => assertCanaryFails(CLAIMS,
  ['clampMem(admissibleMem - queuedMem - pendingMem)', 'clampMem(admissibleMem - pendingMem)'], queuedScenario));

// PKG-601: the mac-grandy case, an 8 GiB host with 2.6 GiB available and a 1 GiB reserve, where local admission refused the 2 GiB ticket 45 times.
const MAC_GRANDY_STALL = { total: 8 * GIB, available: 2.6 * GIB, reserve: GIB, leases: [] };

async function stalledHostScenario(load) {
  const { freeMem, admits } = await figuresFor(load, MAC_GRANDY_STALL);
  assert.equal(admits(2 * GIB).reason, 'memory-headroom', 'local admission refuses the 2 GiB ticket');
  assert.ok(freeMem < 2 * GIB, `the claim must not offer ${freeMem} for a 2 GiB ticket`);
  assert.equal(admits(freeMem).admit, true, 'and offers exactly what admission takes');
}

test('a 2.6 GiB host with a 1 GiB reserve does not offer memory for a 2 GiB ticket', () => stalledHostScenario(realSrc));

test('canary: offering the OS-available memory less the reserve fails the stalled-host test', () => assertCanaryFails(CLAIMS,
  ['clampMem(admissibleMem - queuedMem - pendingMem)', 'clampMem(headroom.memoryBytes)'], stalledHostScenario));

// PKG-697: a budget of 4 cores fits one 4-core test.
const ONE_TEST = { total: 64 * GIB, available: 40 * GIB, reserve: GIB, leases: [], cores: 5 };
const claimed = (laneId, cpuCores = 4) => () => [{ weight: 1, cpuCores, memoryBytes: GIB, laneId }];

async function pendingCpuScenario(load) {
  assert.equal((await figuresFor(load, ONE_TEST)).freeCpu, 4, 'the idle machine offers its whole budget');
  assert.equal((await figuresFor(load, ONE_TEST, claimed(null))).freeCpu, 0, 'the claimed test not yet admitted holds its 4 cores');
  assert.equal((await figuresFor(load, ONE_TEST, claimed(null, 8))).freeCpu, 0, 'never below 0');
  assert.equal((await figuresFor(load, { ...ONE_TEST, cores: 9 }, claimed(null))).freeCpu, 4, 'with room for two, the second still fits');
}

test('a claimed execution not yet admitted is charged against the offered CPU (PKG-697)', () => pendingCpuScenario(realSrc));

test('canary: not charging unadmitted executions fails the pending-CPU test', () => assertCanaryFails(CLAIMS,
  ['headroom.cpuCores - unleasedCpu', 'headroom.cpuCores'], pendingCpuScenario));

async function countedOnceCpuScenario(load) {
  const roomForTwo = { ...ONE_TEST, cores: 9 };
  const leased = { ...roomForTwo, leases: [{ requested: GIB, observed: GIB, cpuCores: 4 }] };
  assert.equal((await figuresFor(load, leased, claimed('held0'))).freeCpu, 4, 'an execution that is a lease is charged by the lease alone');
  const waiting = { ...roomForTwo, queued: [['q1', GIB, 4]] };
  assert.equal((await figuresFor(load, waiting, claimed('q1'))).freeCpu, 4, "this runner's own execution in the local queue is charged once");
}

test('a claimed execution that is leased or queued locally is charged its CPU once (PKG-697)', () => countedOnceCpuScenario(realSrc));

test('canary: dropping own locally queued executions from the CPU charge fails the counted-once test', () => assertCanaryFails(CLAIMS,
  ['unadmittedExecutions(own, new Set(leases.map((l) => l.id)))', 'unadmittedExecutions(own, known)'], countedOnceCpuScenario));

async function otherQueueScenario(load) {
  const { claimCapacity } = await load(CLAIMS);
  const waiting = { ...ONE_TEST, queued: [['other', GIB, 4]] };
  const { offered } = await figuresFor(load, waiting);
  assert.equal(offered.freeCpu, 4, "a queued lane that is not this runner's claim does not lower the offered CPU");
  assert.equal(claimCapacity(offered, [], { head_reserve: true }).cpu, offered.budgetCpu, 'nor the capacity reported to the queue');
}

test('a local queue row the agent does not own is not charged for CPU (PKG-697)', () => otherQueueScenario(realSrc));

test('canary: charging every local queue row fails the foreign-row test', () => assertCanaryFails(CLAIMS,
  ['headroom.cpuCores - unleasedCpu', 'headroom.cpuCores - unleasedCpu - queued.filter(Boolean).reduce((sum, t) => sum + leaseResources(t, cfg).cpuCores, 0)'], otherQueueScenario));

async function recordScenario(load) {
  const { claimCapacity, liveExecutions } = await load(CLAIMS);
  const record = (subphase, claim) => ({ subphase, execId: 'none', claim: { header: { cpuCores: 4, memoryBytes: GIB }, ...claim } });
  const offer = async (records) => (await figuresFor(load, { ...ONE_TEST, cores: 9 }, () => liveExecutions(records, '/nonexistent'))).offered;
  assert.equal((await offer([record('DONE')])).freeCpu, 8, 'a DONE execution holds nothing');
  assert.equal((await offer([record('FETCHING', { cpuCores: 3 })])).freeCpu, 5, "the queue's grant is charged, not the header's declaration");
  assert.equal((await offer([record('FETCHING', { header: { cpuCores: 4, memoryBytes: GIB, laneClass: 'sim' } })])).freeCpu, 8, 'a sim holds no cores before its lease');
  const records = [record('FETCHING'), record('STARTING'), record('DONE')];
  const full = await offer(records);
  assert.equal(full.freeCpu, 0);
  assert.equal(claimCapacity(full, records, { head_reserve: true }).cpu, full.budgetCpu, 'the held claims come back, up to the budget');
  assert.equal(claimCapacity(await offer(records.slice(0, 1)), records.slice(0, 1), { head_reserve: true }).cpu, full.budgetCpu, 'and are not counted twice');
}

test('an execution without cpuCores gives a finite offer (PKG-697)', async () => {
  const { freeCpu } = await figuresFor(realSrc, ONE_TEST, () => [{ weight: 1, memoryBytes: GIB, laneId: null }]);
  assert.equal(freeCpu, 4);
});

test('the offered CPU counts live claims at their grant and the reservation adds them back (PKG-697)', () => recordScenario(realSrc));

const RESERVING = { head_reserve: true };
const simRecord = (execId, cpuCores, subphase = 'FETCHING') => ({ subphase, execId, claim: { header: { cpuCores, memoryBytes: GIB, laneClass: 'sim' } } });
const testRecord = (execId, cpuCores) => ({ subphase: 'FETCHING', execId, claim: { header: { cpuCores, memoryBytes: GIB } } });

/** A claim root whose record `execId` has started the lane `held<i>`, the id `figuresFor` gives its i-th lease. */
function remoteRootWith(laneIds = {}) {
  const root = makeTmpDir('claim-sim-');
  for (const [execId, laneId] of Object.entries(laneIds)) {
    fs.mkdirSync(path.join(root, 'tickets', execId), { recursive: true });
    fs.writeFileSync(path.join(root, 'tickets', execId, 'remote-id'), `${laneId}\n`);
  }
  return root;
}

// 9 cores less the reserve is a budget of 8; leases the runner does not own keep the capacity below that cap.
const busy = (...cpuCores) => ({ ...ONE_TEST, cores: 9, leases: cpuCores.map((n) => ({ requested: GIB, observed: GIB, cpuCores: n })) });

async function capacityFor(load, host, records, root = remoteRootWith()) {
  const { claimCapacity, liveExecutions } = await load(CLAIMS);
  const { offered } = await figuresFor(load, host, () => liveExecutions(records, root));
  return { freeCpu: offered.freeCpu, cpu: claimCapacity(offered, records, RESERVING, root).cpu };
}

test('capacity leaves out the cores of a simulation with no lease (PKG-697)', async () => {
  assert.deepEqual(await capacityFor(realSrc, busy(4), [simRecord('s', 3)]), { freeCpu: 4, cpu: 4 });
  assert.deepEqual(await capacityFor(realSrc, busy(4), [simRecord('s', 3, 'OUTBOX')]), { freeCpu: 4, cpu: 4 }, 'in any subphase');
});

test('capacity adds back a leased simulation and not the unleased one beside it (PKG-697)', async () => {
  const root = remoteRootWith({ leased: 'held1', waiting: 'not-yet-leased' });
  assert.deepEqual(await capacityFor(realSrc, busy(2, 3), [simRecord('leased', 3), simRecord('waiting', 2)], root), { freeCpu: 3, cpu: 6 });
});

test('capacity still adds back an unleased test, beside an unleased simulation (PKG-697)', async () => {
  assert.deepEqual(await capacityFor(realSrc, busy(4), [testRecord('t', 3), simRecord('s', 2)]), { freeCpu: 1, cpu: 4 });
});

test('a simulation leased while the figures are read is not added back (PKG-697)', async () => {
  const { claimCapacity, liveExecutions } = await realSrc(CLAIMS);
  const records = [simRecord('s', 3)];
  const root = remoteRootWith({ s: 'late' });
  const { offered } = await figuresFor(realSrc, busy(4), () => {
    writeLease(process.env.LANE_BROKER_STATE, lease('late', { requested: GIB, observed: GIB, cpuCores: 3 }));
    return liveExecutions(records, root);
  });
  assert.equal(claimCapacity(offered, records, RESERVING, root).cpu, 4);
});

test('the capacity claimOnce hands to ld.claim leaves out an unleased simulation (PKG-697)', async () => {
  const { claimOnce } = await realSrc(CLAIMS);
  const records = [testRecord('t', 3), simRecord('s', 2)];
  const sent = [];
  const core = { table: { all: () => records, get: () => null, put() {} }, ld: { registered: RESERVING, claim: async (...args) => { sent.push(args); return { status: 'none' }; } } };
  const figures = async ({ executions }) => (await figuresFor(realSrc, busy(4), executions)).offered;
  await claimOnce({ core, remoteRoot: remoteRootWith(), figures, block: () => null, tools: () => [] });
  assert.equal(sent[0][1], 1, 'free CPU');
  assert.equal(sent[0][6].cpu, 4, 'capacity');
});

// PKG-716: a lease may hold a learned figure, lower or higher than its claim declared, so what this runner frees when its claims end is
// worked out from the leases that stay, not from the declarations.
const DRAIN_CFG = { memoryReserveBytes: GIB, defaultMemoryBytesPerWeight: GIB };
const claimLease = (id, spec, learned) => ({ ...lease(id, spec), ...(learned === undefined ? {} : { learnedMemoryBytes: learned }) });

async function drainedPureScenario(load) {
  const { drainedMemoryBytes } = await load(CLAIMS);
  const drained = (heldLeases, availableBytes, { totalBytes = 64 * GIB, queued = [], own = ['c'], cfg = DRAIN_CFG } = {}) =>
    drainedMemoryBytes({ heldLeases, queued, memoryInfo: { totalBytes, availableBytes }, ownLaneIds: new Set(own), cfg });
  const two = ['c1', 'c2'].map((id) => claimLease(id, { requested: 8 * GIB, observed: GIB }, GIB));
  assert.equal(drained(two, 10 * GIB, { totalBytes: 12 * GIB, own: ['c1', 'c2'], cfg: { ...DRAIN_CFG, memoryReserveBytes: 0 } }), 12 * GIB, 'budget 12, two claims declared 8 on leases of 1: 12');
  assert.equal(drained([claimLease('c', { requested: 4 * GIB, observed: 3 * GIB }, GIB)], 13 * GIB), 15 * GIB, 'a lease of 1 seen using 3 frees 3: 16 less the reserve');
  assert.equal(drained([claimLease('c', { requested: 8 * GIB, observed: 3 * GIB })], 13 * GIB), 15 * GIB, 'a lease of 8 seen using 3 frees the same 3');
  assert.equal(drained([claimLease('c', { requested: 4 * GIB, observed: 3 * GIB, observedAgeMs: 60_000 }, GIB)], 13 * GIB), 12 * GIB, 'an old reading frees nothing');
  const queued = [{ id: 'c', weight: 1, resources: { cpuCores: 1, memoryBytes: 2 * GIB } }, { id: 'local', weight: 1, resources: { cpuCores: 1, memoryBytes: 3 * GIB } }, null];
  assert.equal(drained([], 13 * GIB, { queued }), 9 * GIB, "the claim's own queued ticket is not subtracted; a local one is");
}

test('drainedMemoryBytes: the leases that stay, the observed use of those that leave, less the queue that stays', () => drainedPureScenario(realSrc));
test('canary: leaving out the observed memory fails the drained test', () => assertCanaryFails(CLAIMS,
  ['l.observedMemoryBytes : 0), 0);', '0 : 0), 0);'], drainedPureScenario));
test('canary: dropping the 30 s rule fails the drained test', () => assertCanaryFails(CLAIMS,
  ['now - l.observedAt <= 30_000', 'true'], drainedPureScenario));
test('canary: subtracting the whole queue fails the drained test', () => assertCanaryFails(CLAIMS,
  ['queued.filter((t) => t && !ownLaneIds.has(t.id))', 'queued.filter((t) => t)'], drainedPureScenario));

const claimRecord = (subphase, execId) => ({ subphase, execId, claim: { header: { cpuCores: 1, memoryBytes: 4 * GIB } } });
const DRAIN_HOST = { total: 64 * GIB, available: 40 * GIB, reserve: GIB, cores: 9 };

async function drainedRootScenario(load) {
  const { liveExecutions } = await load(CLAIMS);
  // held0 is a local run; held1's claim is DONE, held2's SETTLING (both still lease), held3's RUNNING.
  const root = remoteRootWith({ done: 'held1', settling: 'held2', running: 'held3' });
  const records = [claimRecord('DONE', 'done'), claimRecord('SETTLING', 'settling'), claimRecord('RUNNING', 'running')];
  const leases = [0, 1, 2, 3].map(() => ({ requested: 4 * GIB, observed: GIB }));
  const { offered } = await figuresFor(load, { ...DRAIN_HOST, leases }, () => liveExecutions(records, root));
  // 40 available + the 1 GiB held3 uses, less the growth reserve of the three that stay (3 x 3) and the 1 GiB reserve
  assert.equal(offered.drainedMem, 31 * GIB, 'a local lease, a DONE claim and a SETTLING claim with a lease stay held; only the running claim leaves');
  const queueRoot = remoteRootWith({ fetching: 'q-own' });
  const queuedOffer = (await figuresFor(load, { ...DRAIN_HOST, leases: [], queued: [['q-own', 2 * GIB], ['q-local', 3 * GIB]] }, () => liveExecutions([claimRecord('FETCHING', 'fetching')], queueRoot))).offered;
  assert.equal(queuedOffer.drainedMem, 36 * GIB, "a claim's own queued ticket is not subtracted, a local one is");
}

test('on a real state root, drainedMem keeps every lease but those of running claims, and the queue but their tickets', () => drainedRootScenario(realSrc));
test('canary: taking out every lease fails the real-root drained test', () => assertCanaryFails(CLAIMS,
  ['const leaving = heldLeases.filter((l) => ownLaneIds.has(l.id));', 'const leaving = heldLeases;'], drainedRootScenario));

async function midMeasureScenario(load) {
  // A claim's lease is released while the CPU is measured and its record goes SETTLING: it is counted nowhere, and the available memory has it.
  let released = false;
  const releasing = {
    ...DRAIN_HOST, leases: [{ requested: 4 * GIB, observed: GIB }],
    during: () => { writeLease(process.env.LANE_BROKER_STATE, { ...lease('held0', { requested: 4 * GIB, observed: GIB }), state: LEASE_STATE.DONE }); released = true; },
  };
  const own = () => (released ? [] : [{ weight: 1, cpuCores: 1, memoryBytes: 4 * GIB, laneId: 'held0' }]);
  assert.equal((await figuresFor(load, releasing, own)).offered.drainedMem, 39 * GIB, 'a lease released during the measurement is not added back');
  // A local ticket goes from queued to leased while the CPU is measured: it is charged once, as a lease.
  const leasing = {
    ...DRAIN_HOST, leases: [], queued: [['q-local', 3 * GIB]],
    during: () => { dequeueSync(process.env.LANE_BROKER_STATE, 'q-local'); writeLease(process.env.LANE_BROKER_STATE, lease('q-local', { requested: 3 * GIB })); },
  };
  assert.equal((await figuresFor(load, leasing)).offered.drainedMem, 36 * GIB, 'a ticket leased during the measurement is charged once, as a lease');
}

test('drainedMem is read after the measurement: a lease released and a ticket leased meanwhile are each seen once', () => midMeasureScenario(realSrc));
test('canary: drainedMem from the leases read before the measurement fails the mid-measure test', () => assertCanaryFails(CLAIMS,
  [['const heldNow = listLeases(brokerRoot).filter((l) => HELD_STATES.has(l.state));', 'const heldNow = heldLeases;'], ['queued: listQueue(brokerRoot), memoryInfo', 'queued, memoryInfo']], midMeasureScenario));

async function unreadableDrainScenario(load) {
  const { offered } = await figuresFor(load, { ...DRAIN_HOST, leases: [], drainUnreadable: true });
  assert.equal(offered, null, 'no claim round, so none goes out without its weight figures');
}

test('a failed drained-memory reading skips the claim round', () => unreadableDrainScenario(realSrc));
test('canary: offering without the drained reading fails the skipped-round test', () => assertCanaryFails(CLAIMS,
  ['if (drainedMem === null) return null;', ''], unreadableDrainScenario));
