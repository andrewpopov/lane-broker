// PKG-735: with cpuLearning "on", a settled run is counted at its lane's usual processor use on this machine; its limit and grant stay.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { freshEnv } from './helpers.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { bootId, paths } from '../src/state.js';
import { LEASE_STATE, leaseIdentity, readLease, writeLease } from '../src/lease.js';
import { leaseCpuCores } from '../src/resources.js';
import { resolveExecutionCpuCores } from '../src/cpu-limit.js';

const GIB = 1024 ** 3;
const SCHEDULER = 'scheduler.js';
const ADMISSION = 'admission.js';
const ESTIMATES = 'cpu-estimates.js';

const baseCfg = (over = {}) => ({
  ...DEFAULT_GLOBAL_CONFIG, schedulerMode: 'active', capacity: 10, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1,
  cpuAdmissionPercent: 100, cpuReserveCores: 1, admissionCooldownMs: 0, memoryReserveBytes: 0, queueBypassCap: 0, ...over,
});
const on = (over = {}) => baseCfg({ cpuLearning: 'on', ...over });
const off = (over = {}) => baseCfg({ cpuLearning: 'off', ...over });
const memory = () => ({ totalBytes: 64 * GIB, availableBytes: 64 * GIB, macPressure: 'normal', source: 'test' });

/** A counted run of `lane` in repo `r`: completed, local, granted all it asked, 10 readings, peak 4 and the given mean. */
const counted = (mean, i, over = {}) => ({
  repo: 'r', lane: 'default', executor: 'local', exit: 0, signal: null, startedAt: Date.now() - 400_000 - i * 1000, endedAt: Date.now() - 100_000 - i * 1000,
  runMs: 300_000, observedCpu: { peak: 4, mean, samples: 10 }, resources: { cpuCores: 4 }, cmdFingerprint: 'f', ...over,
});
const runs = (mean, n, over = {}) => Array.from({ length: n }, (_, i) => counted(mean, i, over));

function ticket(id, { lane = 'default', cores = 4, ...over } = {}) {
  return {
    id, key: `r:${lane.replace(/[^A-Za-z0-9_.-]/g, '_')}`, repoId: 'r', lane, weight: 1, resources: { cpuCores: cores, memoryBytes: GIB },
    cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null', ...over,
  };
}

/** Readings `cores` spread over the last minute, the last one the current reading; the lease admitted `ageMs` ago. */
const aged = (lease, cores, now, ageMs = 300_000) => ({
  ...lease, admittedAt: now - ageMs, observedCpuCores: cores.at(-1), observedAt: now,
  observedCpuHistory: cores.map((c, i) => ({ at: now - (cores.length - 1 - i) * 10_000, cores: c })),
});
const heldLease = (id, over = {}) => ({
  id, key: 'r:default', lane: 'default', bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 1,
  state: LEASE_STATE.RUNNING, resources: { cpuCores: 4, memoryBytes: GIB }, class: 'test', ...over,
});

/** A fresh state root holding `rows` as its history, selected as production selects it (LANE_BROKER_STATE), so tryStart's own refresh reads it. */
async function withHistory(rows, body, load = realSrc) {
  const { state } = freshEnv();
  const saved = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  try {
    const write = (all) => fs.writeFileSync(paths(state).history, `${all.map((r) => JSON.stringify(r)).join('\n')}\n`);
    write(rows);
    const { enqueue, tryStart } = await load(SCHEDULER);
    const admission = await load(ADMISSION);
    const estimates = await load(ESTIMATES);
    const sampler = (busy) => () => ({ hostBusyCores: busy, cores: 10, stale: false, sampledAt: Date.now() });
    const start = async (t, cfg, busy = 0) => {
      await enqueue(state, t);
      return tryStart(state, t, cfg, undefined, sampler(busy), undefined, memory);
    };
    // the count of a held lease as admission takes it, after a refresh under `cfg` as tryStart and collectStatus do
    const basis = (lease, cfg, now = Date.now()) => {
      estimates.refreshCpuEstimates(cfg, now);
      const { demand, basis: why } = admission.leaseDemandBasis(lease, now, cfg);
      return { demand, basis: why };
    };
    const age = (id, cores, now = Date.now()) => writeLease(state, aged(readLease(state, id), cores, now));
    const log = () => (fs.existsSync(paths(state).admissionLog) ? fs.readFileSync(paths(state).admissionLog, 'utf8') : '');
    return await body({ state, start, basis, age, log, write, admission, estimates, load });
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = saved;
  }
}

test('leaseIdentity: the key, the plain lane, an ad-hoc lane\'s configLane and the owner', () => {
  const owner = { supervisorPid: 7, supervisorStart: 's', kernelBootId: 'k' };
  const plain = leaseIdentity({ key: 'r:Unit_Tests', lane: 'Unit Tests', ...owner });
  assert.deepEqual({ key: plain.key, lane: plain.lane, configLane: plain.configLane }, { key: 'r:Unit_Tests', lane: 'Unit Tests', configLane: undefined });
  assert.equal('configLane' in plain, false);
  assert.deepEqual([plain.supervisorPid, plain.supervisorStart, plain.kernelBootId, plain.bootId], [7, 's', 'k', bootId()]);
  assert.equal(leaseIdentity({ key: 'r:x', lane: 'x', configLane: 'default', ...owner }).configLane, 'default');
  assert.equal('lane' in leaseIdentity({ key: 'r:x', ...owner }), false, 'a ticket without a lane name writes none');
});

// Test 1: 10 cores, budget 9. The first run holds 4 (usual 2.5, peak 4, window mean 2); a second run of 6 needs the freed cores.
async function besideRun(cfg, load) {
  return withHistory(runs(2.5, 5), async ({ state, start, age, log }) => {
    assert.equal((await start(ticket('a'), cfg)).started, true, 'the first run starts on an idle machine');
    const before = readLease(state, 'a');
    age('a', [4, 0, 2]);
    const second = await start(ticket('b', { lane: 'other', cores: 6 }), cfg, 2);
    return { started: second.started === true, before, after: readLease(state, 'a'), log: log() };
  }, load);
}

const executionCores = (lease, ceiling) => resolveExecutionCpuCores(leaseCpuCores(lease), ceiling);

async function besideScenario(load) {
  const { DEFAULT_GLOBAL_CONFIG: defaults } = await load('config.js');
  assert.equal(defaults.cpuLearning, 'off', 'the default is off');
  const absent = baseCfg();
  delete absent.cpuLearning;
  const byDefault = { ...baseCfg(), cpuLearning: defaults.cpuLearning };
  for (const [name, cfg] of [['by default', byDefault], ['absent', absent], ['off', off()]]) {
    assert.equal((await besideRun(cfg, load)).started, false, `with cpuLearning ${name} the second run waits`);
  }
  const learned = await besideRun(on(), load);
  assert.equal(learned.started, true, 'with cpuLearning on the second run starts beside the first');
  assert.deepEqual(learned.after.resources, learned.before.resources, 'the first lease keeps its resources');
  assert.equal(learned.after.grantedCpuCores, learned.before.grantedCpuCores, 'and its grant');
  assert.equal(leaseCpuCores(learned.after), 4);
  assert.equal(executionCores(learned.after, undefined), 4, 'its execution limit is still its whole grant');
  assert.equal(executionCores(learned.after, 3), 3, 'and an explicit execution ceiling still caps it');
}

test('1: off (and omitted) keeps the second run waiting; on starts it beside the first, whose limit and grant stay', () => besideScenario(realSrc));
test('canary 1: leaving the switch out of peekUsualCpuCores fails test 1', () => assertCanaryFails(ESTIMATES,
  ["if (cfg?.cpuLearning !== 'on' || typeof lease?.key", 'if (typeof lease?.key'], besideScenario));
test('canary 1: a default of "on" fails test 1', () => assertCanaryFails('config.js',
  ["cpuLearning: 'off', // PKG-735", "cpuLearning: 'on', // PKG-735"], besideScenario));

// Test 2: grant 4, peak 4. `default` has a usual 2.5, `idle` a usual 0.5.
async function countScenario(load) {
  await withHistory([...runs(2.5, 5), ...runs(0.5, 5, { lane: 'idle' })], async ({ basis }) => {
    const now = Date.now();
    const lease = (cores, over = {}) => aged(heldLease('a', over), cores, now);
    assert.deepEqual(basis(lease([4, 0]), on(), now), { demand: 2.5, basis: 'learned' }, 'usual 2.5, mean 2: the usual figure');
    assert.equal(basis(lease([4, 3]), on(), now).demand, 3.5, 'mean 3.5: its own mean');
    assert.equal(basis(lease([4, 6]), on(), now).demand, 5, 'mean 5: its own mean, above the grant');
    const idle = lease([0.8, 0], { key: 'r:idle', lane: 'idle' });
    assert.deepEqual(basis(idle, on(), now), { demand: 2, basis: 'learned' }, 'usual 0.5, mean 0.4: half the grant');
    assert.equal(basis(idle, on({ settledDemandFloorFraction: 0.1 }), now).demand, 2, 'half the grant also under a lower floor fraction');
    const young = aged(heldLease('a'), [4, 0], now, 119_000);
    assert.equal(basis(young, on({ settledDemandSettleMs: 0 }), now).basis, 'settled', 'admitted 119 s ago: not learned');
  }, load);
}

test('2: a settled run counts at the usual use, at least half its grant and its own window mean', () => countScenario(realSrc));
test('canary 2: dropping the mean fails test 2', () => assertCanaryFails(ADMISSION,
  ["usual)), mean), basis: 'learned' }", "usual)), 0), basis: 'learned' }"], countScenario));
test('canary 2: capping the mean at the grant fails test 2', () => assertCanaryFails(ADMISSION,
  ["demand: Math.max(Math.min(cold, Math.max(cold * Math.max(0.5, cfg.settledDemandFloorFraction), usual)), mean)",
    "demand: Math.min(cold, Math.max(cold * Math.max(0.5, cfg.settledDemandFloorFraction), usual, mean))"], countScenario));
test('canary 2: the floor fraction alone as minimum fails test 2', () => assertCanaryFails(ADMISSION,
  ['cold * Math.max(0.5, cfg.settledDemandFloorFraction)', 'cold * cfg.settledDemandFloorFraction'], countScenario));
test('canary 2: no LEARNED_SETTLE_MS fails test 2', () => assertCanaryFails(ADMISSION,
  ['now - lease.admittedAt >= LEARNED_SETTLE_MS', 'true'], countScenario));

// Test 3: a sim, an exclusive run and a lane with 4 counted runs keep today's count.
async function keptScenario(load) {
  await withHistory([...runs(2.5, 5), ...runs(2.5, 4, { lane: 'thin' })], async ({ basis }) => {
    const now = Date.now();
    const cases = {
      sim: aged(heldLease('s', { class: 'sim' }), [4, 0], now),
      exclusive: aged(heldLease('x', { exclusive: true }), [4, 0], now),
      thin: aged(heldLease('t', { key: 'r:thin', lane: 'thin' }), [4, 0], now),
    };
    for (const [name, lease] of Object.entries(cases)) {
      assert.deepEqual(basis(lease, on(), now), basis(lease, off(), now), `${name}: the same count and basis as with off`);
    }
  }, load);
}

test('3: sims, exclusive runs and lanes with fewer than 5 counted runs keep today\'s count', () => keptScenario(realSrc));
test('canary 3: no sim condition fails test 3', () => assertCanaryFails(ADMISSION, ["lease.class !== 'sim' && ", ''], keptScenario));
test('canary 3: no exclusive condition fails test 3', () => assertCanaryFails(ADMISSION, ['lease.exclusive !== true && ', ''], keptScenario));
test('canary 3: four runs enough fails test 3', () => assertCanaryFails('right-size.js',
  ['if (recent.length >= RIGHT_SIZE_MIN_RUNS) out.set(key, percentile(', 'if (recent.length >= RIGHT_SIZE_MIN_RUNS - 1) out.set(key, percentile('], keptScenario));

// Test 4: `Unit Tests` and `Unit_Tests` share the key r:Unit_Tests and never a figure.
async function namesScenario(load) {
  const underscore = runs(2.5, 5, { lane: 'Unit_Tests' });
  await withHistory(underscore, async ({ state, start, basis, age, write }) => {
    // one key, so each may run beside the other
    assert.equal((await start(ticket('sp', { lane: 'Unit Tests', maxConcurrent: 2 }), on())).started, true);
    assert.equal((await start(ticket('us', { lane: 'Unit_Tests', cores: 1, maxConcurrent: 2 }), on())).started, true);
    assert.equal((await start(ticket('ah', { lane: 'adhoc x', cores: 1, configLane: 'Unit Tests' }), on())).started, true);
    assert.equal(readLease(state, 'sp').key, readLease(state, 'us').key, 'one key');
    const now = Date.now();
    for (const id of ['sp', 'us', 'ah']) age(id, [4, 0], now);
    const us = { ...readLease(state, 'us'), resources: { cpuCores: 4, memoryBytes: GIB } };
    assert.equal(basis(readLease(state, 'sp'), on(), now).basis, 'settled', 'Unit Tests has no history of its own: not learned');
    assert.deepEqual(basis(us, on(), now), { demand: 2.5, basis: 'learned' }, 'Unit_Tests gets its own figure');
    write([...underscore, ...runs(3, 5, { lane: 'Unit Tests' })]);
    assert.equal(basis(readLease(state, 'sp'), on(), now).demand, 3, 'Unit Tests counts at its own figure');
    assert.equal(basis(us, on(), now).demand, 2.5, 'Unit_Tests still at its own');
    const adhoc = { ...readLease(state, 'ah'), resources: { cpuCores: 4, memoryBytes: GIB } };
    assert.deepEqual(basis(adhoc, on(), now), { demand: 3, basis: 'learned' }, 'an ad-hoc lane uses the lane it inherits');
  }, load);
}

test('4: two lane names with one key never get each other\'s figure; an ad-hoc lane uses its configLane', () => namesScenario(realSrc));
test('canary 4: looking up by the sanitized name fails test 4', () => assertCanaryFails(ESTIMATES,
  ['memoryNeedKey(repoOfKey(lease.key), lease.configLane ?? lease.lane)', 'memoryNeedKey(repoOfKey(lease.key), sanitizeKey(lease.configLane ?? lease.lane))'], namesScenario));
test('canary 4: a lease without its plain lane fails test 4', () => assertCanaryFails('lease.js',
  ["...(typeof ticket.lane === 'string' && ticket.lane ? { lane: ticket.lane } : {}),", ''], namesScenario));
test('canary 4: ignoring configLane fails test 4', () => assertCanaryFails(ESTIMATES,
  ['?.usualCpu?.get(memoryNeedKey(repoOfKey(lease.key), lease.configLane ?? lease.lane))', '?.usualCpu?.get(memoryNeedKey(repoOfKey(lease.key), lease.lane))'], namesScenario));

// Test 6: cpuLearning and historyDemandEnabled are independent.
async function independentScenario(load) {
  await withHistory(runs(2.5, 5), async ({ basis, estimates }) => {
    const now = Date.now();
    const lease = aged(heldLease('a'), [4, 0], now);
    const learning = on({ historyDemandEnabled: false });
    assert.equal(basis(lease, learning, now).basis, 'learned', 'historyDemandEnabled false, cpuLearning on: learned');
    assert.equal(estimates.peekCpuEstimates(learning, now).size, 0, 'and the history estimates stay off');
    assert.equal(estimates.peekMemoryNeeds(learning, now).size, 0, 'and so does learned memory');
  }, load);
  await withHistory(runs(2.5, 5), async ({ basis, estimates }) => {
    const now = Date.now();
    const lease = aged(heldLease('a'), [4, 0], now);
    const estimating = off({ historyDemandEnabled: true });
    assert.equal(basis(lease, estimating, now).basis, 'settled', 'cpuLearning off: nothing learned');
    assert.ok(estimates.peekCpuEstimates(estimating, now).size > 0, 'while the history estimates work');
  }, load);
}

test('6: cpuLearning works with historyDemandEnabled off, and the other way round', () => independentScenario(realSrc));
test('canary 6: the old first line of refreshCpuEstimates fails test 6', () => assertCanaryFails(ESTIMATES,
  ["if (cfg?.historyDemandEnabled !== true && cfg?.cpuLearning !== 'on') return;", 'if (cfg?.historyDemandEnabled !== true) return;'], independentScenario));
test('canary 6: reading usualCpu through usableSnapshot fails test 6', () => assertCanaryFails(ESTIMATES,
  ['return freshSnapshot(cfg, now, root)?.usualCpu', 'return usableSnapshot(cfg, now, root)?.usualCpu'], independentScenario));

// Test 8: the admission log names the basis.
async function logScenario(load) {
  const learned = await besideRun(on(), load);
  assert.match(learned.log, /leaseDemand=a:2\.50\(learned\)/, 'on: the held run is logged learned');
  const settled = await besideRun(off(), load);
  assert.match(settled.log, /leaseDemand=a:4\.00\(settled\)/, 'off: the held run is logged settled');
}

test('8: the admission log marks a learned count (learned), and (settled) with the switch off', () => logScenario(realSrc));
test('canary 8: the learned branch returning settled fails test 8', () => assertCanaryFails(ADMISSION,
  ["mean), basis: 'learned' }", "mean), basis: 'settled' }"], logScenario));

// Test 11: the priority discount stays as today, taken from the learned count.
async function discountScenario(load) {
  await withHistory(runs(2.5, 5), async ({ basis, admission }) => {
    const now = Date.now();
    const cfg = on({ preemptibleNiceMin: 5, preemptibleShare: 0.8 });
    const lease = aged(heldLease('a', { nice: 10, priorityAdmitted: 'low' }), [4, 0], now);
    const { demand } = basis(lease, cfg, now);
    assert.equal(demand, 2.5);
    const charge = admission.leaseCharge(lease, demand, { nice: 0, tier: 'high' }, cfg);
    assert.ok(Math.abs(charge - 0.5) < 1e-9, `a more important candidate is charged 0.5 of it, not ${charge}`);
  }, load);
}

test('11: a more important candidate still gets today\'s discount, from the learned count', () => discountScenario(realSrc));
test('canary 11: the half-grant minimum after the discount fails test 11', () => assertCanaryFails(ADMISSION,
  ['return outranked ? demand * (1 - (cfg.preemptibleShare ?? 0)) : demand;', 'return outranked ? Math.max(demand * (1 - (cfg.preemptibleShare ?? 0)), (leaseCpuCores(lease) ?? 0) / 2) : demand;'], discountScenario));

// Test 12: a stale snapshot, settledDemandEnabled false and a lease naming no lane are not learned; a configLane-only lease is.
async function fallbackScenario(load) {
  await withHistory(runs(2.5, 5), async ({ basis, admission, estimates }) => {
    const now = Date.now();
    const lease = aged(heldLease('a'), [4, 0], now);
    assert.equal(basis(lease, on({ settledDemandEnabled: false }), now).basis, 'cold', 'settledDemandEnabled false: cold');
    const { lane, ...legacy } = lease;
    assert.equal(lane, 'default');
    assert.equal(basis(legacy, on(), now).basis, 'settled', 'a lease naming neither lane nor configLane: as off');
    assert.deepEqual(basis({ ...legacy, configLane: 'default' }, on(), now), { demand: 2.5, basis: 'learned' }, 'an older ad-hoc lease with configLane only learns');
    estimates.refreshCpuEstimates(on(), now);
    const later = now + estimates.SNAPSHOT_MAX_AGE_MS;
    const stale = admission.leaseDemandBasis(aged(heldLease('a'), [4, 0], later), later, on());
    assert.equal(stale.basis, 'settled', `a snapshot ${estimates.SNAPSHOT_MAX_AGE_MS} ms old: as off`);
  }, load);
}

test('12: a stale snapshot, settledDemandEnabled false and a lease without a lane name fall back', () => fallbackScenario(realSrc));
test('canary 12: no freshness rule fails test 12', () => assertCanaryFails(ESTIMATES,
  ['&& now >= snap.at && now - snap.at < SNAPSHOT_MAX_AGE_MS ? snap : null', '? snap : null'], fallbackScenario));
test('canary 12: learning without the settled count fails test 12', () => assertCanaryFails(ADMISSION,
  ['if (cfg?.settledDemandEnabled !== true) return unsettled;', "if (cfg?.settledDemandEnabled !== true && cfg?.cpuLearning !== 'on') return unsettled;"], fallbackScenario));
test('canary 12: looking up by key when the name is missing fails test 12', () => assertCanaryFails(ESTIMATES, [
  ["typeof lease?.key !== 'string' || !(lease.configLane ?? lease.lane)", "typeof lease?.key !== 'string'"],
  ['memoryNeedKey(repoOfKey(lease.key), lease.configLane ?? lease.lane)', 'memoryNeedKey(repoOfKey(lease.key), lease.configLane ?? lease.lane ?? lease.key.slice(lease.key.lastIndexOf(\':\') + 1))'],
], fallbackScenario));
