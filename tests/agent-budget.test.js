import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { MAX_USAGE_ROOTS, requestSocket } from '@andrewpopov/bosun/module';
import { createFakeBudget } from '@andrewpopov/bosun/testing/budget';
import { capByGrant, fallbackBudget, openBudgetShadow, rootsReader, standaloneBudget, USAGE_HEARTBEAT_MS } from '../src/agent/budget.js';
import { brokerConfigReader, claimCapacity, claimFigures, clampMem } from '../src/agent/claims.js';
import { renderAgentMetrics } from '../src/agent/metrics.js';
import { CONFIG_OVERLAY_DIR, DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { executionIdOf, readJsonSafe } from '../src/state.js';
import { waitFor, writeGlobalConfig } from './helpers.js';
import { makeStubPg, sqlError } from './helpers/stub-pg.js';
import { makeTmpDir } from './helpers/tmp.js';
import { processStartTime, processStartTimes } from '../src/process-liveness.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';

const GIB = 1024 ** 3;
const HOST = { cpuCores: 8, memoryBytes: 16 * GIB };
const CFG = { ...DEFAULT_GLOBAL_CONFIG, schedulerMode: 'shadow' };
const GRANT = { cpu: { free: 3.5, ceiling: 6.5 }, mem: { free: 8 * GIB, ceiling: 12 * GIB } };
const STANDALONE = standaloneBudget({ cfg: CFG, host: HOST });

function scheduler(start = 1_000_000) {
  let clock = start;
  const timers = new Set();
  return {
    now: () => clock,
    setTimer(ms, fn) { const timer = { due: clock + ms, fn }; timers.add(timer); return timer; },
    clear(timer) { timers.delete(timer); },
    advance(ms) {
      clock += ms;
      for (const timer of [...timers]) if (timer.due <= clock) { timers.delete(timer); timer.fn(); }
    },
  };
}

const bosunIdentities = async (pids) => new Map(pids.filter((pid) => pid !== 99).map((pid) => [pid, `linux:boot-1:${pid * 10}`]));
const ROOTS = { startsOf: bosunIdentities, lstartsOf: async () => new Map(), pidAlive: () => true };

const record = (execId, extra) => ({ execId, subphase: 'RUNNING', claim: { cpuCores: 2, header: { memoryBytes: GIB } }, ...extra });

async function harness(t, { bosun = true, records = () => [] } = {}) {
  const clock = scheduler();
  const socketPath = join(makeTmpDir('lb-budget-', t), 'b.sock');
  const fake = await createFakeBudget({ socketPath, elastic: ['lane'], token: 'tok', timers: clock, budget: GRANT });
  const env = bosun ? { BOSUN_SOCKET: socketPath, BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' } : {};
  const logs = [];
  const puts = [];
  const answers = [];
  const call = (socket, options) => {
    if (options.method !== 'PUT') return requestSocket(socket, options).then((answer) => { answers.push(answer); return answer; });
    puts.push(options);
    return Promise.resolve({ status: 204 });
  };
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => HOST, records, log: (line) => logs.push(line), now: clock.now, env, call, rootOptions: ROOTS });
  t.after(async () => { await shadow.close(); await fake.close(); });
  return { shadow, clock, fake, logs, puts, answers };
}

const series = (text, figure) => text.split('\n').find((line) => line.startsWith(`lane_agent_budget_shadow{figure="${figure}"`));

test('bosun answers: the shadow figures are its grant, source=bosun, and the metric carries both labels', async (t) => {
  const { shadow } = await harness(t);
  await waitFor(() => shadow.shadow().source === 'bosun');
  const sample = shadow.shadow();
  assert.deepEqual(sample.figures, { cpu_free: 3.5, cpu_ceiling: 6.5, mem_free: 8 * GIB, mem_ceiling: 12 * GIB, items: 6 });
  const text = renderAgentMetrics({ now: 0, records: [], claimed: 0, claimAttempts: {}, version: '1', budgetShadow: sample });
  assert.equal(series(text, 'cpu_ceiling'), 'lane_agent_budget_shadow{figure="cpu_ceiling",source="bosun"} 6.5');
  assert.equal(series(text, 'items'), 'lane_agent_budget_shadow{figure="items",source="bosun"} 6');
});

test('bosun absent: standalone figures from the config keys, source=standalone, nothing sent, and claimFigures is what it always was', async (t) => {
  const { shadow, puts } = await harness(t, { bosun: false, records: () => [record('a', { pid: 10, pidStart: 'x' })] });
  await shadow.heartbeat();
  assert.deepEqual(puts, []);
  const sample = shadow.shadow();
  assert.equal(sample.source, 'standalone');
  assert.deepEqual(sample.figures, { cpu_free: STANDALONE.cpu.free, cpu_ceiling: STANDALONE.cpu.ceiling, mem_free: STANDALONE.mem.free, mem_ceiling: STANDALONE.mem.ceiling, items: Math.floor(STANDALONE.cpu.ceiling) });
  const offered = await claimFigures({ cfg: CFG, host: HOST });
  assert.deepEqual(offered, { freeCpu: STANDALONE.cpu.free, freeMem: STANDALONE.mem.free, budgetCpu: STANDALONE.cpu.ceiling, budgetMem: STANDALONE.mem.ceiling, freeWeight: offered.freeWeight, weightLimit: offered.weightLimit });
  const text = renderAgentMetrics({ now: 0, records: [], claimed: 0, claimAttempts: {}, version: '1', budgetShadow: sample });
  assert.match(series(text, 'cpu_ceiling'), /source="standalone"/);
});

test('a grant that expires without a renewal falls back to the standalone budget once it expires', async (t) => {
  const { shadow, clock, fake, logs } = await harness(t);
  await waitFor(() => shadow.shadow().source === 'bosun');
  await fake.close();
  await waitFor(() => logs.filter((line) => line.startsWith('budget: bosun grants')).length === 2);
  clock.advance(59_000);
  assert.equal(shadow.shadow().source, 'bosun', 'kept until expiresAt');
  clock.advance(2_000);
  const sample = shadow.shadow();
  assert.equal(sample.source, 'standalone');
  assert.equal(sample.figures.cpu_ceiling, STANDALONE.cpu.ceiling);
  assert.ok(logs.includes('budget: now standalone'), logs.join('\n'));
});

test('PKG-601 grantExpiresAt is the end the fake bosun sent with its grant, and null once that end passes without a renewal', async (t) => {
  const { shadow, clock, fake, logs, answers } = await harness(t);
  await waitFor(() => shadow.shadow().source === 'bosun');
  const sentEnds = () => answers.filter((a) => a.status === 200 && a.body?.expiresAt !== undefined).map((a) => (typeof a.body.expiresAt === 'string' ? Date.parse(a.body.expiresAt) : a.body.expiresAt));
  assert.ok(sentEnds().length > 0, 'the fake sent an end with its grant');
  assert.equal(shadow.grantExpiresAt(), sentEnds().at(-1));
  await fake.close();
  await waitFor(() => logs.filter((line) => line.startsWith('budget: bosun grants')).length === 2);
  const last = sentEnds().at(-1);
  assert.ok(last > clock.now());
  assert.equal(shadow.grantExpiresAt(), last, 'kept while the grant stands');
  clock.advance(last - clock.now() + 1_000);
  assert.equal(shadow.grantExpiresAt(), null, 'no end once the grant has ended unrenewed');
});

test('PKG-601 with no bosun grantExpiresAt is null', async (t) => {
  const { shadow } = await harness(t, { bosun: false });
  assert.equal(shadow.grantExpiresAt(), null);
});

test('an idle agent declares its standalone budget as demand, so bosun never shrinks its ceiling to nothing', async (t) => {
  const { shadow, puts } = await harness(t, { records: () => [] });
  await shadow.heartbeat();
  assert.deepEqual([puts[0].body.held, puts[0].body.demand], [{ cpu: 0, mem: 0, items: 0 }, { cpu: STANDALONE.cpu.ceiling, mem: STANDALONE.mem.ceiling }]);
});

test('the usage heartbeat declares what the live lanes hold and their roots, at most once per interval', async (t) => {
  const lanes = [record('run', { pid: 41, pidStart: 'Mon Nov 24 10:00:00 2026' }), record('fetch', { subphase: 'FETCHING' }), record('gone', { subphase: 'DONE', pid: 42, pidStart: 'Mon Nov 24 10:00:01 2026' })];
  const { shadow, clock, puts } = await harness(t, { records: () => lanes });
  await shadow.heartbeat();
  assert.equal(puts.length, 1);
  assert.equal(puts[0].path, '/v1/modules/lane/usage');
  assert.equal(puts[0].authorization, 'Bearer tok');
  assert.deepEqual(puts[0].body, {
    incarnation: 7,
    held: { cpu: 4, mem: 2 * GIB, items: 2 },
    demand: { cpu: Math.max(4, STANDALONE.cpu.ceiling), mem: Math.max(2 * GIB, STANDALONE.mem.ceiling) },
    roots: [{ pid: 41, start: 'linux:boot-1:410' }],
  });
  await shadow.heartbeat();
  assert.equal(puts.length, 1, 'not again within the interval');
  clock.advance(USAGE_HEARTBEAT_MS);
  await shadow.heartbeat();
  assert.equal(puts.length, 2);
});

test('a heartbeat declares at most MAX_USAGE_ROOTS roots and says once that the rest were left out', async (t) => {
  const lanes = Array.from({ length: MAX_USAGE_ROOTS + 1 }, (_, i) => record(`run${i}`, { pid: 100 + i, pidStart: `Mon Nov 24 10:00:${i} 2026` }));
  const { shadow, clock, logs, puts } = await harness(t, { records: () => lanes });
  await shadow.heartbeat();
  clock.advance(USAGE_HEARTBEAT_MS);
  await shadow.heartbeat();
  assert.deepEqual(puts.map((put) => put.body.roots.length), [MAX_USAGE_ROOTS, MAX_USAGE_ROOTS]);
  assert.equal(puts[0].body.held.items, MAX_USAGE_ROOTS + 1, 'held still counts every live lane');
  assert.deepEqual(logs.filter((line) => /heartbeat/.test(line)), [`budget: usage heartbeat declares ${MAX_USAGE_ROOTS} of ${MAX_USAGE_ROOTS + 1} lane roots (bosun's limit)`]);
});

test('a refused or failed heartbeat is logged once and never throws', async (t) => {
  const clock = scheduler();
  const logs = [];
  const call = async () => { throw new Error('ECONNREFUSED'); };
  const env = { BOSUN_SOCKET: '/nope', BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' };
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => HOST, records: () => [], log: (line) => logs.push(line), now: clock.now, env, call });
  t.after(() => shadow.close());
  await shadow.heartbeat();
  clock.advance(USAGE_HEARTBEAT_MS);
  await shadow.heartbeat();
  assert.deepEqual(logs.filter((line) => /heartbeat/.test(line)), ['budget: usage heartbeat failed: ECONNREFUSED']);
  assert.equal(shadow.shadow().source, 'standalone');
});

test('a root declares the identity bosun reads for the pid, once per lane, and skips a reused, unreadable or vanished pid', async () => {
  const reads = [];
  const lstartsOf = async (pids) => new Map(pids.filter((pid) => pid !== 43).map((pid) => [pid, pid === 42 ? 'a later start' : 'Mon Nov 24 10:00:00 2026']));
  const roots = rootsReader({ startsOf: async (pids) => { reads.push(...pids); return bosunIdentities(pids); }, lstartsOf, pidAlive: (pid) => pid !== 44 });
  const lanes = [41, 42, 43, 44, 99].map((pid) => record(`l${pid}`, { pid, pidStart: 'Mon Nov 24 10:00:00 2026' }));
  assert.deepEqual((await roots(lanes)).roots, [{ pid: 41, start: 'linux:boot-1:410' }, { pid: 43, start: 'linux:boot-1:430' }], '42 was reused, 44 is gone, 99 bosun cannot read; 43, which ps did not list though kill(0) sees it, stays');
  await roots(lanes);
  assert.deepEqual(reads, [41, 43, 99, 99]);
});

test('a probe that cannot complete keeps every live lane, as isProcessAlive fails closed', async () => {
  const roots = rootsReader({ startsOf: bosunIdentities, lstartsOf: async () => undefined, pidAlive: () => true });
  assert.deepEqual((await roots([record('a', { pid: 41, pidStart: 'x' })])).roots, [{ pid: 41, start: 'linux:boot-1:410' }]);
});

test('processStartTimes reads this process and a missing pid in one probe, matching processStartTime on every platform', async () => {
  const missing = spawnSync('true').pid;
  const starts = await processStartTimes([process.pid, missing]);
  assert.equal(starts.get(process.pid), processStartTime(process.pid));
  assert.equal(starts.has(missing), false);
  assert.equal(await processStartTimes([process.pid], { signal: AbortSignal.abort() }), undefined, 'an aborted probe is indeterminate');
});

const ENFORCE = { ...CFG, lanePull: { ...CFG.lanePull, budgetEnforce: true } };
const OFFERED = { freeCpu: 5, freeMem: 10 * GIB, budgetCpu: 7, freeWeight: 4, weightLimit: 4 };

async function enforcementScenario(load) {
  const { capByGrant: cap } = await load('agent/budget.js');
  assert.deepEqual(cap(OFFERED, { source: 'bosun', ...GRANT }), { ...OFFERED, freeCpu: 3.5, freeMem: 8 * GIB, budgetCpu: 6.5, budgetMem: 12 * GIB, localFreeCpu: 5, grantCapacityCpu: 3.5 }, 'a grant below admission caps every figure');
  const roomy = { source: 'bosun', cpu: { free: 9, ceiling: 9 }, mem: { free: 20 * GIB, ceiling: 20 * GIB } };
  assert.deepEqual(cap(OFFERED, roomy), { ...OFFERED, budgetMem: 20 * GIB, localFreeCpu: 5, grantCapacityCpu: 9 }, 'a grant above admission changes nothing');
  assert.deepEqual(cap(OFFERED, { source: 'bosun', cpu: { free: -1, ceiling: 2 }, mem: { free: -GIB, ceiling: GIB } }), { ...OFFERED, freeCpu: 0, freeMem: 0, budgetCpu: 2, budgetMem: GIB, localFreeCpu: 5, grantCapacityCpu: 0 }, 'an overdrawn grant offers nothing, never a negative');
  assert.deepEqual(cap(OFFERED, { source: 'standalone', ...GRANT }), OFFERED, 'a standalone budget never caps');
  assert.equal(cap(null, { source: 'bosun', ...GRANT }), null, 'an unmeasurable claim stays unmeasurable');
  const fullGrant = { source: 'bosun', cpu: { free: 2, ceiling: 2 }, mem: { free: 4 * GIB, ceiling: 4 * GIB } };
  const holding = [{ subphase: 'FETCHING', claim: { cpuCores: 2, header: { memoryBytes: 4 * GIB } } }, { subphase: 'DONE', claim: { cpuCores: 2, header: { memoryBytes: 4 * GIB } } }];
  assert.deepEqual(cap(OFFERED, fullGrant, holding), { ...OFFERED, freeCpu: 0, freeMem: 0, budgetCpu: 2, budgetMem: 4 * GIB, localFreeCpu: 5, grantCapacityCpu: 4 }, 'a claim made since the last heartbeat is charged against the grant at once; a DONE one is not');
}

test('an enforced bosun grant caps what a claim offers, and a standalone budget leaves it alone', () => enforcementScenario(realSrc));

test('canary: a cap that trusts the heartbeat-stale free fails the enforcement test', () => assertCanaryFails('agent/budget.js',
  ['Math.min(offered.freeCpu, budget.cpu.free, budget.cpu.ceiling - held.cpu)', 'Math.min(offered.freeCpu, budget.cpu.free)'], enforcementScenario));

test('canary: a claim the grant does not cap fails the enforcement test', () => assertCanaryFails('agent/budget.js',
  ['if (!offered || !CAPPING_SOURCES.has(budget?.source)) return offered;', 'return offered;'], enforcementScenario));

test('a grant that already charges an unleased simulation does not take it off the capacity, and a low grant still caps it (PKG-697)', () => {
  const offered = { freeCpu: 8, freeMem: 10 * GIB, budgetCpu: 8 };
  const claimOf = (cpuCores, laneClass) => ({ subphase: 'FETCHING', execId: 'none', claim: { cpuCores, header: { memoryBytes: GIB, laneClass } } });
  const capacity = (free, records) => {
    const budget = { source: 'bosun', cpu: { free, ceiling: 8 }, mem: { free: 10 * GIB, ceiling: 10 * GIB } };
    return claimCapacity(capByGrant(offered, budget, records), records, { head_reserve: true }).cpu;
  };
  assert.equal(capacity(5, [claimOf(3, 'sim')]), 8, 'the sim is all that holds cores');
  assert.equal(capacity(2, [claimOf(3)]), 5, "another user's 3 cores stay out of reach");
  assert.equal(capacity(2, [claimOf(3, 'sim')]), 5, 'beside an unleased sim too');
  const records = [claimOf(3)];
  assert.equal(claimCapacity(capByGrant({ ...offered, freeCpu: 4 }, { source: 'standalone' }, records), records, { head_reserve: true }).cpu, 7, 'no grant: the free figure plus the held claim');
});

test('the grant is enforced only while lanePull.budgetEnforce is set, and each switch is logged once', async (t) => {
  const { shadow, logs } = await harness(t);
  await waitFor(() => shadow.shadow().source === 'bosun');
  assert.equal(shadow.enforced(CFG), null, 'off by default');
  assert.deepEqual(shadow.enforced(ENFORCE), { source: 'bosun', ...GRANT, gates: [] });
  shadow.enforced(ENFORCE);
  assert.equal(shadow.enforced(CFG), null);
  assert.deepEqual(logs.filter((line) => line.startsWith('budget: claims')), ['budget: claims capped by the bosun grant', 'budget: claims no longer capped by bosun']);
});

test('an unreadable budget under enforcement is logged and answers null', async (t) => {
  const logs = [];
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => { throw new Error('no host'); }, records: () => [], log: (line) => logs.push(line), env: {}, rootOptions: ROOTS });
  t.after(() => shadow.close());
  assert.equal(shadow.enforced(ENFORCE), null);
  assert.ok(logs.includes('budget: budget unreadable: no host'), logs.join('\n'));
});

// PKG-723: under bosun, a missing or expired grant falls back to a safe limit, and a send whose offer was overtaken takes nothing new.

const ROOMY = { cpu: { free: 9, ceiling: 9 }, mem: { free: 20 * GIB, ceiling: 20 * GIB } };
const WITH_FALLBACK = { ...ENFORCE, lanePull: { ...ENFORCE.lanePull, budgetFallback: { cpuCores: 2.5, memoryBytes: 4 * GIB } } };
const OFFER = { freeCpu: 5, freeMem: 10 * GIB, budgetCpu: 7, budgetMem: 16 * GIB };
const capped = ({ freeCpu, freeMem, budgetCpu, budgetMem }) => ({ freeCpu, freeMem, budgetCpu, budgetMem });
const grantLogs = (logs) => logs.filter((line) => line.startsWith('budget: bosun grants')).length;

/** As the expiry test above: bosun goes silent, and the clock passes the last grant's `expiresAt`. */
async function endGrant({ fake, clock, logs }) {
  const before = grantLogs(logs);
  await fake.close();
  await waitFor(() => grantLogs(logs) > before);
  clock.advance(61_000);
}

/** A shadow under the fake bosun; `grant: false` points it at a socket nobody serves, so no grant ever comes. `inNextClockRead(fn)` runs fn inside the next clock read, bosun's `current()`. */
async function grantHarness(t, { grant = true, bosun = true, readConfig = () => CFG, host = () => HOST, records = () => [], budget = ROOMY } = {}) {
  const clock = scheduler();
  const socketPath = join(makeTmpDir('lb-budget-', t), 'b.sock');
  const fake = grant ? await createFakeBudget({ socketPath, elastic: ['lane'], token: 'tok', timers: clock, budget }) : null;
  const env = bosun ? { BOSUN_SOCKET: socketPath, BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' } : {};
  let pending = null;
  const now = () => {
    const run = pending;
    pending = null;
    run?.();
    return clock.now();
  };
  const logs = [];
  const puts = [];
  const call = (socket, options) => (options.method === 'PUT' ? (puts.push(options), Promise.resolve({ status: 204 })) : requestSocket(socket, options));
  const shadow = openBudgetShadow({ readConfig, host, records, log: (line) => logs.push(line), now, env, call, rootOptions: ROOTS });
  t.after(async () => { await shadow.close(); await fake?.close(); });
  if (grant) await waitFor(() => shadow.shadow()?.source === 'bosun');
  return { shadow, clock, fake, logs, puts, inNextClockRead: (fn) => { pending = fn; } };
}

test('PKG-723 under bosun with the grant expired, an enforced offer is capped at the configured fallback, a decimal kept as it is', async (t) => {
  const h = await grantHarness(t);
  assert.deepEqual(capped(h.shadow.cap(OFFER, WITH_FALLBACK)), OFFER, 'the live grant is above the offer');
  await endGrant(h);
  assert.deepEqual(h.shadow.cap(OFFER, WITH_FALLBACK), { ...OFFER, freeCpu: 2.5, freeMem: 4 * GIB, budgetCpu: 2.5, budgetMem: 4 * GIB, localFreeCpu: 5, grantCapacityCpu: 2.5 });
  assert.ok(h.logs.includes(`budget: no bosun grant, claims capped by the fallback: 2.5 cpu, ${4 * GIB} bytes`), h.logs.join('\n'));
});

test('PKG-723 under bosun before any grant, with no budgetFallback, the fallback is half the standalone figures', async (t) => {
  const { shadow, logs } = await grantHarness(t, { grant: false });
  const enforced = standaloneBudget({ cfg: ENFORCE, host: HOST });
  const half = { cpu: enforced.cpu.ceiling / 2, mem: clampMem(enforced.mem.ceiling / 2) };
  assert.ok(half.cpu < OFFER.freeCpu && half.mem < OFFER.budgetMem, 'the halved figures bind');
  const quarter = Math.floor(half.cpu * 4) / 4;
  assert.deepEqual(capped(shadow.cap(OFFER, ENFORCE)), { freeCpu: quarter, freeMem: Math.min(OFFER.freeMem, half.mem), budgetCpu: quarter, budgetMem: half.mem });
  assert.ok(logs.some((line) => line.startsWith('budget: no bosun grant') && line.endsWith('(default: half)')), logs.join('\n'));
});

test('PKG-723 with no bosun and enforcement on the offer is capped at the fallback and a config change overtakes it; with enforcement off under bosun it is unchanged and never overtaken, also after a config change', async (t) => {
  const changed = (cfg) => () => ({ ...cfg, cpuAdmissionPercent: 37 });
  const none = await grantHarness(t, { bosun: false, grant: false });
  const fallback = capByGrant(OFFER, fallbackBudget(ENFORCE, () => standaloneBudget({ cfg: ENFORCE, host: HOST })));
  assert.ok(fallback.freeCpu < OFFER.freeCpu, 'the fallback binds');
  assert.deepEqual(none.shadow.cap(OFFER, ENFORCE), fallback);
  assert.equal(none.shadow.overtaken(changed(ENFORCE)), true);
  const off = await grantHarness(t);
  assert.deepEqual(off.shadow.cap(OFFER, CFG), OFFER);
  assert.equal(off.shadow.overtaken(changed(CFG)), false);
});

test('PKG-723 a fallback caps budgetMem and rounds its processor figures down to a quarter after the held claims are off; a bosun grant is not rounded', () => {
  const fallback = (cpu) => ({ source: 'fallback', cpu: { free: cpu, ceiling: cpu }, mem: { free: 4 * GIB, ceiling: 4 * GIB }, gates: [] });
  assert.equal(capByGrant(OFFER, fallback(2.5)).budgetMem, 4 * GIB);
  const held = [{ subphase: 'FETCHING', claim: { cpuCores: 0.25000003, header: {} } }];
  const withClaim = capByGrant(OFFER, fallback(2.25), held);
  const nearlyTwo = capByGrant(OFFER, fallback(1.99999999));
  const figures = [withClaim.freeCpu, withClaim.budgetCpu, nearlyTwo.freeCpu, nearlyTwo.budgetCpu];
  assert.deepEqual(figures, [1.75, 2.25, 1.75, 1.75]);
  for (const figure of figures) assert.equal(Math.fround(figure), figure, 'a Postgres real holds it exactly');
  const grant = capByGrant(OFFER, { source: 'bosun', cpu: { free: 1.9, ceiling: 1.9 }, mem: { free: 4 * GIB, ceiling: 4 * GIB } });
  assert.deepEqual([grant.freeCpu, grant.budgetCpu], [1.9, 1.9]);
});

test('PKG-723 any config change before the send overtakes the offer, though the grant is above it in every figure', async (t) => {
  const { shadow } = await grantHarness(t);
  for (const [measured, now] of [
    [ENFORCE, { ...ENFORCE, cpuAdmissionPercent: 37 }],
    [ENFORCE, { ...ENFORCE, schedulerMode: 'active' }],
    [CFG, ENFORCE],
  ]) {
    assert.deepEqual(capped(shadow.cap(OFFER, measured)), OFFER, 'the grant changes no figure');
    assert.equal(shadow.overtaken(() => measured), false, 'nothing changed');
    assert.equal(shadow.overtaken(() => now), true, JSON.stringify(now));
  }
});

test('PKG-716 a fall in drainedMem alone overtakes the offer', async (t) => {
  let claims = 3;
  const records = () => Array.from({ length: claims }, () => ({ subphase: 'FETCHING', claim: { header: { memoryBytes: 4 * GIB } } }));
  const budget = { cpu: ROOMY.cpu, mem: { free: 2 * GIB, ceiling: 16 * GIB } };
  const { shadow } = await grantHarness(t, { records, budget });
  assert.equal(shadow.cap({ ...OFFER, drainedMem: 20 * GIB }, ENFORCE).drainedMem, 14 * GIB);
  assert.equal(shadow.overtaken(() => ENFORCE), false, 'nothing changed');
  claims = 2;
  assert.equal(shadow.overtaken(() => ENFORCE), true);
});

test('PKG-723 an overlay that goes away overtakes the offer though the agent sees 2 processors and the limit it computes is the same', async (t) => {
  const host = () => ({ cpuCores: 2, hostCpuCores: 8, memoryBytes: 16 * GIB });
  const { shadow } = await grantHarness(t, { host });
  const overlay = { ...ENFORCE, cpuAdmissionPercent: 75 };
  const base = { ...ENFORCE, cpuAdmissionPercent: 50 };
  assert.equal(standaloneBudget({ cfg: overlay, host: host() }).cpu.ceiling, standaloneBudget({ cfg: base, host: host() }).cpu.ceiling, 'a limit from the agent\'s own host cannot tell them apart');
  shadow.cap(OFFER, overlay);
  assert.equal(shadow.overtaken(() => base), true);
});

test('PKG-723 a config file written again with the same content and another file time, read by the real reader, does not overtake the offer', async (t) => {
  const home = makeTmpDir('lb-budget-home-', t);
  writeGlobalConfig(home, { version: 1, lanePull: { budgetEnforce: true } });
  const prior = process.env.LANE_BROKER_HOME;
  process.env.LANE_BROKER_HOME = home;
  t.after(() => { if (prior === undefined) delete process.env.LANE_BROKER_HOME; else process.env.LANE_BROKER_HOME = prior; });
  const read = brokerConfigReader({ log: () => {} });
  const { shadow } = await grantHarness(t);
  shadow.cap(OFFER, read());
  const file = join(home, 'config.json');
  fs.writeFileSync(file, fs.readFileSync(file));
  const later = new Date(Date.now() + 60_000);
  fs.utimesSync(file, later, later);
  assert.equal(shadow.overtaken(read), false);
  writeGlobalConfig(home, { version: 1, lanePull: { budgetEnforce: true }, cpuAdmissionPercent: 37 });
  assert.equal(shadow.overtaken(read), true, 'a real change still overtakes');
});

test('PKG-723 a host that cannot be read at the offer overtakes it, nothing throws, and the send reads no host', async (t) => {
  let hostReads = 0;
  const { shadow } = await grantHarness(t, { host: () => { hostReads += 1; throw new Error('no host'); } });
  assert.deepEqual(shadow.cap(OFFER, ENFORCE), { ...OFFER, freeCpu: 0, grantCapacityCpu: 0 });
  const before = hostReads;
  assert.equal(shadow.overtaken(() => ENFORCE), true);
  assert.equal(hostReads, before);
});

test('PKG-723 an overlay that ends while the budget is read at the send overtakes the offer', async (t) => {
  const { shadow, clock, inNextClockRead } = await grantHarness(t);
  const endsAt = clock.now() + 1000;
  const overlay = { ...ENFORCE, cpuAdmissionPercent: 75 };
  const readNow = () => (clock.now() >= endsAt ? { ...overlay, cpuAdmissionPercent: 50 } : overlay);
  shadow.cap(OFFER, readNow());
  assert.equal(shadow.overtaken(readNow), false);
  inNextClockRead(() => clock.advance(1000));
  assert.equal(shadow.overtaken(readNow), true);
});

test('PKG-723 a grant that ends while the config is read at the send overtakes the offer, on a first send and on a retry', async (t) => {
  for (const retry of [false, true]) {
    const { shadow, clock } = await grantHarness(t);
    let endWhileReading = false;
    const readNow = () => {
      if (endWhileReading) clock.advance(61_000);
      endWhileReading = false;
      return WITH_FALLBACK;
    };
    shadow.cap(OFFER, WITH_FALLBACK);
    if (retry) assert.equal(shadow.overtaken(readNow), false, 'the first send');
    endWhileReading = true;
    assert.equal(shadow.overtaken(readNow), true, retry ? 'the retry' : 'the first send');
  }
});

test('PKG-723 with no grant at the offer or the send, overtaken reads the config once and nothing reads it after that', async (t) => {
  let reads = 0;
  const read = () => {
    reads += 1;
    return reads === 1 ? WITH_FALLBACK : { ...WITH_FALLBACK, cpuAdmissionPercent: 37 };
  };
  const { shadow } = await grantHarness(t, { grant: false, readConfig: read });
  shadow.cap(OFFER, WITH_FALLBACK);
  assert.equal(reads, 0, 'the offer is measured under the cfg it was given');
  assert.equal(shadow.overtaken(read), false);
  assert.equal(reads, 1);
});

// PKG-722: with enforcement on, bosun's grant alone bounds the processors a claim offers; the hand-set percent and reserve do not.

const MACHINE = { cpuCores: 12, memoryBytes: 16 * GIB };
const grantOf = (cpu) => ({ cpu: { free: cpu, ceiling: cpu }, mem: ROOMY.mem });
const HEAD_RESERVE = { head_reserve: true };

/** A real broker home with `config.json` holding `cfg` and, when given, `config.d/40-hand.json` holding `overlay`; answers the agent's live reader. */
function brokerHomeReader(t, cfg, overlay) {
  const home = makeTmpDir('lb-budget-home-', t);
  writeGlobalConfig(home, { version: 1, ...cfg });
  if (overlay) {
    fs.mkdirSync(join(home, CONFIG_OVERLAY_DIR));
    fs.writeFileSync(join(home, CONFIG_OVERLAY_DIR, '40-hand.json'), JSON.stringify(overlay));
  }
  const prior = process.env.LANE_BROKER_HOME;
  process.env.LANE_BROKER_HOME = home;
  t.after(() => { if (prior === undefined) delete process.env.LANE_BROKER_HOME; else process.env.LANE_BROKER_HOME = prior; });
  return brokerConfigReader({ log: () => {} });
}

async function bosunMovesTheOffer(t, read) {
  assert.equal(read().cpuAdmissionPercent, 40, 'the hand-set percent is in force');
  const offers = [];
  for (const cpu of [4, 10]) {
    const { shadow } = await grantHarness(t, { budget: grantOf(cpu), host: () => MACHINE, readConfig: read });
    const cfg = read();
    const offered = shadow.cap(await claimFigures({ cfg, host: MACHINE }), cfg, MACHINE);
    offers.push([offered.freeCpu, offered.budgetCpu, claimCapacity(offered, [], HEAD_RESERVE).cpu]);
  }
  assert.deepEqual(offers, [[4, 4, 4], [10, 10, 10]], 'bosun going from 4 to 10 processors moves the offer up as well as down');
}

test('PKG-722 enforced, with 40% in config.json on a machine of 12, a grant of 4 and then of 10 makes the offer 4 and then 10', async (t) => {
  await bosunMovesTheOffer(t, brokerHomeReader(t, { cpuAdmissionPercent: 40, lanePull: { budgetEnforce: true } }));
});

test('PKG-722 enforced, with 40% set by a config.d overlay on a machine of 12, a grant of 4 and then of 10 makes the offer 4 and then 10', async (t) => {
  await bosunMovesTheOffer(t, brokerHomeReader(t, { lanePull: { budgetEnforce: true } }, { cpuAdmissionPercent: 40, expiresAt: '2099-12-31T00:00:00Z' }));
});

test('PKG-722 the heartbeat of an enforced agent with 40% in config.json declares the whole machine of 12 as demand', async (t) => {
  const read = brokerHomeReader(t, { cpuAdmissionPercent: 40, lanePull: { budgetEnforce: true } });
  const { shadow, puts } = await grantHarness(t, { host: () => MACHINE, readConfig: read });
  await shadow.heartbeat();
  assert.equal(puts[0].body.demand.cpu, 12);
});

test('PKG-722 a configured fallback as large as the machine or larger is taken as half of it, with or without bosun; a smaller one as it is', async (t) => {
  for (const bosun of [true, false]) {
    for (const [cpuCores, expected] of [[12, 6], [16, 6], [2.5, 2.5]]) {
      const cfg = { ...ENFORCE, lanePull: { ...ENFORCE.lanePull, budgetFallback: { cpuCores } } };
      const { shadow } = await grantHarness(t, { bosun, grant: false, host: () => MACHINE });
      const offered = shadow.cap(await claimFigures({ cfg, host: MACHINE }), cfg, MACHINE);
      assert.deepEqual([offered.freeCpu, offered.budgetCpu], [expected, expected], `bosun ${bosun}, fallback ${cpuCores}`);
    }
  }
});

test('PKG-722 an enforced demand and default fallback follow the capacity the offer was measured at; with enforcement off the demand stays on the agent\'s own', async (t) => {
  const own = { cpuCores: 2, hostCpuCores: 8, memoryBytes: 16 * GIB };
  const supervisors = (cpuCores) => ({ cpuCores, memoryBytes: 16 * GIB });
  let cfg = ENFORCE;
  const h = await grantHarness(t, { grant: false, host: () => own, readConfig: () => cfg });
  const demand = async () => {
    h.clock.advance(USAGE_HEARTBEAT_MS);
    await h.shadow.heartbeat();
    return h.puts.at(-1).body.demand.cpu;
  };
  const offer = async (host) => h.shadow.cap(await claimFigures({ cfg, host }), cfg, host).freeCpu;
  assert.deepEqual([await offer(supervisors(8)), await demand()], [4, 8]);
  assert.deepEqual([await offer(supervisors(4)), await demand()], [2, 4], 'a later measurement replaces the first');
  cfg = CFG;
  const unenforced = standaloneBudget({ cfg: CFG, host: own }).cpu.ceiling;
  assert.notEqual(unenforced, 8);
  await offer(supervisors(8));
  assert.equal(await demand(), unenforced, 'enforcement off: the demand is what it always was');
});

test('PKG-722 with no bosun and enforcement on, the offer is capped at the fallback and a lowered fallback overtakes it; an offer made with enforcement off is overtaken once it is on', async (t) => {
  const { shadow } = await grantHarness(t, { bosun: false, grant: false });
  const lowered = { ...WITH_FALLBACK, lanePull: { ...WITH_FALLBACK.lanePull, budgetFallback: { cpuCores: 1, memoryBytes: 4 * GIB } } };
  assert.deepEqual(capped(shadow.cap(OFFER, WITH_FALLBACK)), { freeCpu: 2.5, freeMem: 4 * GIB, budgetCpu: 2.5, budgetMem: 4 * GIB });
  assert.equal(shadow.overtaken(() => WITH_FALLBACK), false, 'nothing changed');
  assert.equal(shadow.overtaken(() => lowered), true);
  assert.deepEqual(shadow.cap(OFFER, CFG), OFFER, 'enforcement off: as before');
  assert.equal(shadow.overtaken(() => CFG), false);
  assert.equal(shadow.overtaken(() => WITH_FALLBACK), true, 'switched on before the send');
});

test('PKG-722 enforced, with no budget to be had, a claim offers no processors and claimCapacity gives 0', async (t) => {
  const { shadow } = await grantHarness(t, { bosun: false, grant: false, host: () => { throw new Error('no host'); } });
  const offered = shadow.cap(OFFER, ENFORCE);
  assert.equal(offered.freeCpu, 0);
  assert.equal(claimCapacity(offered, [], HEAD_RESERVE).cpu, 0);
  assert.equal(shadow.overtaken(() => ENFORCE), true);
});

const AGENT_OFFER = { freeCpu: 5, freeMem: 8 * GIB, budgetCpu: 7 };
const figuresOf = (args) => args.slice(1, 3);

/** An agent under the fake bosun with a stub queue, `budgetEnforce` on and a fallback of 2.25 processors and 2 GiB. It claims once `start()` is called. */
async function agentUnderBosun(t, { grant = true, bosun = true, answers = {}, tools = () => null, figures = () => AGENT_OFFER, lanePull = { budgetEnforce: true, budgetFallback: { cpuCores: 2.25, memoryBytes: 2 * GIB } }, host = () => HOST, supervisorHost = () => HOST } = {}) {
  const { startAgent } = await realSrc('agent/run.js');
  const tmp = makeTmpDir('lb-budget-agent-', t);
  const home = join(tmp, 'home');
  fs.mkdirSync(home, { recursive: true });
  writeGlobalConfig(home, { version: 1, lanePull });
  const clock = scheduler();
  const socketPath = join(tmp, 'b.sock');
  const fake = grant ? await createFakeBudget({ socketPath, elastic: ['lane'], token: 'tok', timers: clock, budget: ROOMY }) : null;
  const logs = [];
  const stub = makeStubPg({ answers: { ld_claim: () => ({ status: 'none' }), ...answers } });
  let drained = true;
  const puts = [];
  class Driver { adoptAll() {} adopt() {} poke() {} watchScope() {} scopeBlock() { return null; } supervisorHost() { return supervisorHost(); } async close() {} }
  const prior = { LANE_BROKER_HOME: process.env.LANE_BROKER_HOME, LANE_BROKER_STATE: process.env.LANE_BROKER_STATE };
  const agent = await startAgent({
    remoteRoot: join(tmp, 'remote'), version: 't', s3: {}, Driver, figures: figures ?? undefined, tools, draining: () => drained, log: (line) => logs.push(line),
    deviceSampler: async () => ({ thermal: {}, power: {}, memory: {}, load: {} }),
    config: { runnerName: 'a1', pollMs: 100, schedule: null, stopClaimingBeforeCloseMs: 0, brokerHome: home, stateDir: join(tmp, 'state'), pg: {} },
    coreOptions: { connect: stub.connect, backoff: { minMs: 5, maxMs: 20 } },
    budgetOptions: {
      env: bosun ? { BOSUN_SOCKET: socketPath, BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' } : {}, host, now: clock.now, rootOptions: ROOTS,
      call: (socket, options) => (options.method === 'PUT' ? (puts.push(options), Promise.resolve({ status: 204 })) : requestSocket(socket, options)),
    },
  });
  t.after(async () => {
    await agent.stop();
    await fake?.close();
    for (const [name, value] of Object.entries(prior)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });
  if (grant) await waitFor(() => grantLogs(logs) > 0);
  const claims = () => stub.sqlLog.filter((c) => c.name === 'ld_claim').map((c) => c.args);
  return { agent, fake, clock, logs, claims, puts, home, start: () => { drained = false; }, pause: () => { drained = true; } };
}

test('PKG-723 agent: when nothing changes, the first send carries the capped figures and a retry repeats them', async (t) => {
  let sends = 0;
  const h = await agentUnderBosun(t, { answers: { ld_claim: () => {
    sends += 1;
    if (sends === 1) throw sqlError('57P01');
    return { status: 'none' };
  } } });
  h.start();
  await waitFor(() => h.claims().length >= 2);
  const [sent, retried] = h.claims();
  assert.deepEqual(figuresOf(sent), [5, String(8 * GIB)]);
  assert.deepEqual(retried, sent);
});

test('PKG-723 agent: a grant that ends while the tools check runs makes the first send take nothing new, and the next is within the fallback', async (t) => {
  let armed = true;
  const h = await agentUnderBosun(t, { tools: async () => {
    if (armed) {
      armed = false;
      await endGrant(h);
    }
    return null;
  } });
  h.start();
  await waitFor(() => h.claims().length >= 2);
  const [first, next] = h.claims();
  assert.deepEqual(figuresOf(first), [-1, '-1']);
  assert.deepEqual(figuresOf(next), [2.25, String(2 * GIB)]);
});

test('PKG-723 agent: a send that fails with 57P01 and whose grant ends before the retry is retried with the same req taking nothing new, and its claim is recorded', async (t) => {
  const id = randomUUID();
  let sends = 0;
  const claimed = { status: 'claimed', id, epoch: 1, token: randomUUID(), repo_key: 'r', lane: 'default', lane_key: 'lk', binding: {}, header: {}, snapshot: {} };
  const h = await agentUnderBosun(t, { answers: { ld_claim: async () => {
    sends += 1;
    if (sends === 1) {
      await endGrant(h);
      throw sqlError('57P01');
    }
    return sends === 2 ? claimed : { status: 'none' };
  } } });
  h.start();
  await waitFor(() => h.agent.core.table.get(executionIdOf(id, 1)));
  const [first, retried] = h.claims();
  assert.deepEqual(figuresOf(first), [5, String(8 * GIB)]);
  assert.deepEqual(retried, [first[0], -1, '-1', []]);
});

test('PKG-723 agent: a claim that starts between the offer and the send makes the send take nothing new, and the next offer is rounded with it off', async (t) => {
  const id = randomUUID();
  let armed = true;
  const h = await agentUnderBosun(t, { grant: false, tools: () => {
    if (armed) {
      armed = false;
      h.agent.core.table.put({ id, epoch: 1, token: randomUUID(), execId: executionIdOf(id, 1), claim: { laneKey: 'lk-held', header: {}, cpuCores: 0.25000003 }, subphase: 'FETCHING', claimedAt: 0, kernelBootId: null });
    }
    return null;
  } });
  h.start();
  await waitFor(() => h.claims().length >= 2);
  const [first, next] = h.claims();
  assert.deepEqual(figuresOf(first), [-1, '-1']);
  assert.deepEqual(figuresOf(next), [1.75, String(2 * GIB)]);
});

test('a failed supervisor capacity probe omits the limit and leaves claims running', async (t) => {
  const h = await agentUnderBosun(t, {
    bosun: false, grant: false, lanePull: { budgetEnforce: false },
    supervisorHost: () => { throw new Error('capacity probe failed'); },
  });
  h.start();
  const status = await waitFor(() => {
    // An in-flight startup tick can skip its claim before start() opens the drain.
    const published = readJsonSafe(h.agent.core.paths.status);
    return published?.claims === 'running' && h.claims().length > 0 ? published : null;
  });
  assert.ok(h.claims().length > 0);
  assert.equal(status.limit, undefined);
  assert.deepEqual(h.logs.filter((line) => line.startsWith('limit report:')), ['limit report: capacity probe failed']);
});

test('PKG-722 agent: claims, the default fallback and the heartbeat demand follow the supervisors\' capacity, read once per offer, not the agent\'s own', async (t) => {
  let cores = 8;
  let reads = 0;
  const h = await agentUnderBosun(t, {
    grant: false, figures: null, lanePull: { budgetEnforce: true },
    host: () => ({ cpuCores: 2, memoryBytes: 16 * GIB }),
    supervisorHost: () => {
      reads += 1;
      return { cpuCores: cores, memoryBytes: 16 * GIB };
    },
  });
  const sentCpu = () => h.claims().map((args) => args[1]);
  const declares = async (cpu) => {
    h.clock.advance(USAGE_HEARTBEAT_MS);
    await waitFor(() => h.puts.some((put) => put.body.demand.cpu === cpu));
  };
  await waitFor(() => reads > 0);
  let beforeReads = reads;
  h.start();
  await waitFor(() => h.claims().length >= 1);
  h.pause();
  assert.equal(reads - beforeReads, h.claims().length, 'one reading per offer');
  await declares(8);
  assert.deepEqual([...new Set(sentCpu())], [4], 'half of the 8 processors the supervisors see');
  cores = 4;
  const before = h.claims().length;
  beforeReads = reads;
  h.start();
  await waitFor(() => h.claims().length > before);
  h.pause();
  assert.equal(reads - beforeReads, h.claims().length - before, 'one reading per offer after resuming');
  await declares(4);
  assert.deepEqual([...new Set(sentCpu().slice(before))], [2]);
});

test('PKG-722 agent: with no bosun, enforcement switched on while the tools check runs makes the first send take nothing new, and the next is within the fallback', async (t) => {
  const budgetFallback = { cpuCores: 2.25, memoryBytes: 2 * GIB };
  let armed = true;
  const h = await agentUnderBosun(t, { bosun: false, grant: false, lanePull: { budgetEnforce: false, budgetFallback }, tools: () => {
    if (armed) {
      armed = false;
      writeGlobalConfig(h.home, { version: 1, lanePull: { budgetEnforce: true, budgetFallback } });
    }
    return null;
  } });
  h.start();
  await waitFor(() => h.claims().length >= 2);
  const [first, next] = h.claims();
  assert.deepEqual(figuresOf(first), [-1, '-1']);
  assert.deepEqual(figuresOf(next), [2.25, String(2 * GIB)]);
});
