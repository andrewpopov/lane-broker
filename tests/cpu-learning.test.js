// PKG-735: with cpuLearning "on", a settled run is counted at its lane's usual processor use on this machine; its limit and grant stay.
import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { freshEnv, writeGlobalConfig, waitFor } from './helpers.js';
import os from 'node:os';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { reapSpawned, setupRunner, makeHeader, execRemote, ticketPath } from './helpers/remote-exec-fixture.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { bootId, paths } from '../src/state.js';
import { LEASE_STATE, leaseIdentity, readLease, writeLease } from '../src/lease.js';
import { LEARNED_SETTLE_MS } from '../src/admission.js';
import { runPeakCores } from '../src/cpu-estimates.js';
import { memoryNeedKey, usualCpuCores } from '../src/right-size.js';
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
const reserving = { head_reserve: true };
const memory = () => ({ totalBytes: 64 * GIB, availableBytes: 64 * GIB, macPressure: 'normal', source: 'test' });

/** A counted run of `lane` in repo `r`: completed, local, granted all it asked, 10 readings, peak 4 and the given mean. */
const counted = (mean, i, over = {}) => ({
  repo: 'r', lane: 'default', executor: 'local', exit: 0, signal: null, startedAt: Date.now() - 400_000 - i * 1000, endedAt: Date.now() - 100_000 - i * 1000,
  runMs: 300_000, observedCpu: { peak: 4, mean, samples: 10 }, resources: { cpuCores: 4 }, cmdFingerprint: 'f', ranOn: { transport: 'local' }, ...over,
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
  const peaked = runs(2.5, 5, { observedCgroupMemoryPeakBytes: GIB });
  await withHistory(peaked, async ({ basis, estimates }) => {
    const now = Date.now();
    const lease = aged(heldLease('a'), [4, 0], now);
    const learning = on({ historyDemandEnabled: false });
    assert.equal(basis(lease, learning, now).basis, 'learned', 'historyDemandEnabled false, cpuLearning on: learned');
    assert.equal(estimates.peekCpuEstimates(learning, now).size, 0, 'and the history estimates stay off');
    assert.equal(estimates.peekMemoryNeeds(learning, now).size, 0, 'and so does learned memory');
    assert.equal(estimates.peekMemoryNeeds(on({ historyDemandEnabled: true }), now).size, 1, 'the same snapshot holds a memory figure');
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

// Draining, through the real claimFigures: a 10-core budget, one leased claim of 2 cores, run by this runner as e1.
// `ordinary`: the samples of a second claim, of 4 cores, whose lease names no lane and so is not learned.
async function drainCapacity(load, { lease: over = {}, cores, measure, ageMs, ordinary = null }) {
  return withHistory(runs(2.5, 5), async ({ state }) => {
    const { claimFigures, claimCapacity, liveExecutions } = await load('agent/claims.js');
    const { loadGlobalConfig } = await load('config.js');
    const home = makeTmpDir('drain-home-');
    writeGlobalConfig(home, { schedulerMode: 'active', cpuLearning: 'on', cpuReserveCores: 1, cpuAdmissionPercent: 100, memoryReserveBytes: 0 });
    const savedHome = process.env.LANE_BROKER_HOME;
    process.env.LANE_BROKER_HOME = home;
    try {
      writeLease(state, aged(heldLease('lane-a', { resources: { cpuCores: 2, memoryBytes: GIB }, ...over }), cores, Date.now(), ageMs));
      const remoteRoot = makeTmpDir('drain-remote-');
      fs.mkdirSync(path.join(remoteRoot, 'tickets', 'e1'), { recursive: true });
      fs.writeFileSync(path.join(remoteRoot, 'tickets', 'e1', 'remote-id'), 'lane-a\n');
      const records = [{ subphase: 'RUNNING', execId: 'e1', claim: { cpuCores: over.resources?.cpuCores ?? 2, header: { memoryBytes: GIB } } }];
      if (ordinary !== null) {
        const { lane, ...unnamed } = heldLease('lane-b', { resources: { cpuCores: 4, memoryBytes: GIB } });
        assert.equal(lane, 'default');
        writeLease(state, aged(unnamed, ordinary, Date.now(), ageMs));
        fs.mkdirSync(path.join(remoteRoot, 'tickets', 'e2'));
        fs.writeFileSync(path.join(remoteRoot, 'tickets', 'e2', 'remote-id'), 'lane-b\n');
        records.push({ subphase: 'RUNNING', execId: 'e2', claim: { cpuCores: 4, header: { memoryBytes: GIB } } });
      }
      const offered = await claimFigures({
        cfg: loadGlobalConfig({ home }), host: { cpuCores: 11, hostCpuCores: 11, memoryBytes: 64 * GIB }, measure, memoryReader: memory,
        executions: () => liveExecutions(records, remoteRoot),
      });
      return { free: offered.freeCpu, drained: claimCapacity(offered, records, reserving, remoteRoot).cpu };
    } finally {
      if (savedHome === undefined) delete process.env.LANE_BROKER_HOME;
      else process.env.LANE_BROKER_HOME = savedHome;
    }
  }, load);
}
const reading = (hostBusyCores) => async () => ({ hostBusyCores, cores: 11, procWindow: null });

// 8 external cores and a learned 2-core claim charged its mean of 4: 2 over budget, so only 2 can become free.
async function overBudgetScenario(load) {
  assert.deepEqual(await drainCapacity(load, { cores: [4, 4], measure: reading(12) }), { free: 0, drained: 2 });
}

test('draining adds back to the headroom before its clamp', () => overBudgetScenario(realSrc));
test('canary: adding back to the clamped free figure fails the clamp test', () => assertCanaryFails('agent/claims.js',
  ['offered.signedFreeCpu ?? ', ''], overBudgetScenario));

// 3 external cores, a learned 2-core claim charged 4 and an ordinary 4-core claim charged less than its claim: once both end, 7 of the 10 are free.
async function mixedScenario(load) {
  const { drained } = await drainCapacity(load, { cores: [4, 4], ordinary: [2, 2], measure: reading(9) });
  assert.equal(drained, 7);
}

test('beside a learned lease an ordinary one also gives back what it was charged', () => mixedScenario(realSrc));
test('canary: charging back only the learned leases fails the mixed test', () => assertCanaryFails(ADMISSION,
  ["? charges.map(", "? charges.filter(([, c]) => c.basis === 'learned').map("], mixedScenario));

// The lease crosses LEARNED_SETTLE_MS while the host is measured: the headroom charged it as settled, so draining adds back its claim.
async function oneTimeScenario(load, t) {
  const real = Date.now;
  let later = 0;
  const clock = t.mock.method(Date, 'now', () => real() + later);
  try {
    const got = await drainCapacity(load, { cores: [4, 0], ageMs: LEARNED_SETTLE_MS - 1000, lease: { resources: { cpuCores: 4, memoryBytes: GIB } }, measure: async () => {
      later = 2000;
      return reading(0)();
    } });
    assert.equal(got.drained, 10);
  } finally {
    clock.mock.restore();
  }
}

// Unmeasured: the fallback reserves the claimed 4, so 4 comes back, not the learned 2.5.
async function unmeasuredScenario(load, t) {
  const idle = t.mock.method(os, 'loadavg', () => [0, 0, 0]);
  try {
    assert.deepEqual(await drainCapacity(load, { cores: [4, 0], lease: { resources: { cpuCores: 4, memoryBytes: GIB } }, measure: async () => null }), { free: 6, drained: 10 });
  } finally {
    idle.mock.restore();
  }
}

test('the add-back is judged at the time of the headroom', (t) => oneTimeScenario(realSrc, t));
test('with no measurement the claimed cores come back', (t) => unmeasuredScenario(realSrc, t));

// A pull claim shrunk from 3 to 2 cores, through the real runner: its row keeps the 3 and trains nothing; a full one counts.
afterEach(reapSpawned);
async function pullRow(ctx, claim) {
  const header = makeHeader('process.exit(0)', { cpuCores: 3, minCpuCores: 1 });
  const closed = await execRemote(ctx, header, { extraArgs: ['--epoch', '1', '--claim-cpu-cores', claim] }).closed;
  assert.equal(closed.code, 0, closed.stderr);
  const id = fs.readFileSync(ticketPath(ctx, `${header.ticketId}.e1`, 'remote-id'), 'utf8').trim();
  // the supervisor appends the row just after it publishes the result
  return waitFor(() => fs.existsSync(paths(ctx.state).history) && fs.readFileSync(paths(ctx.state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)).find((r) => r.id === id), { timeoutMs: 30_000 });
}

test('a shrunk pull grant keeps the queue\'s request on its row and is not counted; nor is an older row that cannot say', async () => {
  const ctx = setupRunner();
  const shrunk = await pullRow(ctx, '2');
  const full = await pullRow(ctx, '3');
  assert.deepEqual([shrunk.resources.cpuCores, shrunk.submittedCpuCores, full.submittedCpuCores], [2, 3, 3]);
  assert.equal(runPeakCores({ ...shrunk, observedCpu: { peak: 1 } }), null, 'shrunk');
  assert.equal(runPeakCores({ ...full, observedCpu: { peak: 1 } }), 1, 'granted all the queue asked');
  const pull = { ranOn: { transport: 'pull' } };
  const key = memoryNeedKey('r', 'default');
  assert.equal(runPeakCores(counted(1, 0, pull)), null, 'a pull row without the field is unknown');
  assert.equal(runPeakCores(counted(1, 0, { ...pull, submittedCpuCores: null })), 4, 'a submitter that named no size was not shrunk');
  assert.equal(usualCpuCores(runs(1, 5, { ...pull, submittedCpuCores: 8 })).has(key), false);
  assert.equal(usualCpuCores(runs(1, 5, { ranOn: undefined })).has(key), false, 'a row without ranOn may hide a pull grant');
  assert.equal(usualCpuCores(runs(1, 5)).get(key), 1);
});
