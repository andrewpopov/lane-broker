import assert from 'node:assert/strict';
import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import test from 'node:test';
import { MAX_USAGE_ROOTS, requestSocket } from '@andrewpopov/bosun/module';
import { createFakeBudget } from '@andrewpopov/bosun/testing/budget';
import { capByGrant, openBudgetShadow, rootsReader, standaloneBudget, USAGE_HEARTBEAT_MS } from '../src/agent/budget.js';
import { claimCapacity, claimFigures } from '../src/agent/claims.js';
import { renderAgentMetrics } from '../src/agent/metrics.js';
import { ConfigError, DEFAULT_GLOBAL_CONFIG, loadGlobalConfig } from '../src/config.js';
import { waitFor } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { makeStubPg, sqlError } from './helpers/stub-pg.js';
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
  const call = (socket, options) => {
    if (options.method !== 'PUT') return requestSocket(socket, options);
    puts.push(options);
    return Promise.resolve({ status: 204 });
  };
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => HOST, records, log: (line) => logs.push(line), now: clock.now, env, call, rootOptions: ROOTS });
  t.after(async () => { await shadow.close(); await fake.close(); });
  return { shadow, clock, fake, logs, puts };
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
  assert.deepEqual(offered, { freeCpu: STANDALONE.cpu.free, freeMem: STANDALONE.mem.free, budgetCpu: STANDALONE.cpu.ceiling, freeWeight: offered.freeWeight, weightLimit: offered.weightLimit });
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
  assert.deepEqual(cap(OFFERED, { source: 'bosun', ...GRANT }), { ...OFFERED, freeCpu: 3.5, freeMem: 8 * GIB, budgetCpu: 6.5, budgetMem: 12 * GIB }, 'a grant below admission caps every figure');
  const roomy = { source: 'bosun', cpu: { free: 9, ceiling: 9 }, mem: { free: 20 * GIB, ceiling: 20 * GIB } };
  assert.deepEqual(cap(OFFERED, roomy), { ...OFFERED, budgetMem: 20 * GIB }, 'a grant above admission changes nothing');
  assert.deepEqual(cap(OFFERED, { source: 'bosun', cpu: { free: -1, ceiling: 2 }, mem: { free: -GIB, ceiling: GIB } }), { ...OFFERED, freeCpu: 0, freeMem: 0, budgetCpu: 2, budgetMem: GIB }, 'an overdrawn grant offers nothing, never a negative');
  assert.deepEqual(cap(OFFERED, { source: 'standalone', ...GRANT }), OFFERED, 'a standalone budget never caps');
  assert.deepEqual(cap(OFFERED, { source: 'fallback', ...GRANT }), { ...OFFERED, freeCpu: 3.5, freeMem: 8 * GIB, budgetCpu: 6.5, budgetMem: 12 * GIB }, 'a fallback caps as a grant does');
  assert.equal(cap(null, { source: 'bosun', ...GRANT }), null, 'an unmeasurable claim stays unmeasurable');
  const fullGrant = { source: 'bosun', cpu: { free: 2, ceiling: 2 }, mem: { free: 4 * GIB, ceiling: 4 * GIB } };
  const holding = [{ subphase: 'FETCHING', claim: { cpuCores: 2, header: { memoryBytes: 4 * GIB } } }, { subphase: 'DONE', claim: { cpuCores: 2, header: { memoryBytes: 4 * GIB } } }];
  assert.deepEqual(cap(OFFERED, fullGrant, holding), { ...OFFERED, freeCpu: 0, freeMem: 0, budgetCpu: 2, budgetMem: 4 * GIB }, 'a claim made since the last heartbeat is charged against the grant at once; a DONE one is not');
}

test('an enforced bosun grant caps what a claim offers, and a standalone budget leaves it alone', () => enforcementScenario(realSrc));

test('canary: a cap that trusts the heartbeat-stale free fails the enforcement test', () => assertCanaryFails('agent/budget.js',
  ['Math.min(offered.freeCpu, budget.cpu.free, budget.cpu.ceiling - held.cpu)', 'Math.min(offered.freeCpu, budget.cpu.free)'], enforcementScenario));

test('canary: a claim the grant does not cap fails the enforcement test', () => assertCanaryFails('agent/budget.js',
  ['if (!offered || !CAPPING_SOURCES.has(budget?.source)) return offered;', 'return offered;'], enforcementScenario));

test('the grant is enforced only while lanePull.budgetEnforce is set, and each switch is logged once', async (t) => {
  const { shadow, logs } = await harness(t);
  await waitFor(() => shadow.shadow().source === 'bosun');
  assert.equal(shadow.enforced(CFG), null, 'off by default');
  assert.deepEqual(shadow.enforced(ENFORCE), { source: 'bosun', ...GRANT, gates: [] });
  shadow.enforced(ENFORCE);
  assert.equal(shadow.enforced(CFG), null);
  assert.deepEqual(logs.filter((line) => line.startsWith('budget: claims')), ['budget: claims capped by the bosun grant', 'budget: claims no longer capped by bosun']);
});

test('an unreadable budget under enforcement is logged and leaves the claim uncapped', async (t) => {
  const logs = [];
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => { throw new Error('no host'); }, records: () => [], log: (line) => logs.push(line), env: {}, rootOptions: ROOTS });
  t.after(() => shadow.close());
  assert.equal(shadow.enforced(ENFORCE), null);
  assert.ok(logs.includes('budget: budget unreadable: no host'), logs.join('\n'));
});

// ---- PKG-714: a lost grant falls back to a safe limit ----

const FALLBACK = { cpuCores: 2, memoryBytes: 3 * GIB };
const withFallback = (cfg, fallback) => ({ ...cfg, lanePull: { ...cfg.lanePull, budgetFallback: fallback } });
const UNREACHABLE_BOSUN = { BOSUN_SOCKET: '/nonexistent/bosun.sock', BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' };

/** As in the expiry test above: once bosun's last grant is in after its close, moving the clock past its end leaves no grant. */
async function endGrant({ fake, clock, logs }) {
  // Closing answers only a waiting long poll; without one the second grant line never comes.
  await waitFor(() => fake.waiters() === 1);
  await fake.close();
  await waitFor(() => logs.filter((line) => line.startsWith('budget: bosun grants')).length >= 2);
  clock.advance(61_000);
}

function shadowWithoutGrant(t, env, records = () => []) {
  const logs = [];
  const shadow = openBudgetShadow({ readConfig: () => CFG, host: () => HOST, records, log: (line) => logs.push(line), now: scheduler().now, env, call: async () => ({ status: 204 }), rootOptions: ROOTS });
  t.after(() => shadow.close());
  return { shadow, logs };
}

test('PKG-714: under bosun, an expired grant caps the offer at the configured fallback, and an offer made under the grant is overtaken', async (t) => {
  const { shadow, clock, fake, logs } = await harness(t);
  const cfg = withFallback(ENFORCE, FALLBACK);
  await waitFor(() => shadow.shadow().source === 'bosun');
  assert.deepEqual(shadow.cap(OFFERED, cfg), { ...OFFERED, freeCpu: 3.5, freeMem: 8 * GIB, budgetCpu: 6.5, budgetMem: 12 * GIB });
  assert.equal(shadow.overtaken(cfg), false, 'the grant still stands');
  await endGrant({ fake, clock, logs });
  assert.equal(shadow.overtaken(cfg), true, 'the offer asks for more than the fallback');
  assert.deepEqual(shadow.enforced(cfg), { source: 'fallback', cpu: { free: 2, ceiling: 2 }, mem: { free: 3 * GIB, ceiling: 3 * GIB }, gates: [] });
  assert.deepEqual(shadow.cap(OFFERED, cfg), { ...OFFERED, freeCpu: 2, freeMem: 3 * GIB, budgetCpu: 2, budgetMem: 3 * GIB });
  assert.equal(shadow.overtaken(cfg), false, 'a new offer is made within the fallback');
  assert.deepEqual(logs.filter((line) => /fallback/.test(line)), [`budget: no bosun grant, claims capped at the fallback of 2 cores and ${3 * GIB} bytes`]);
});

test('PKG-714: under bosun with no grant yet and no budgetFallback, the fallback is half of the standalone budget', (t) => {
  const { shadow, logs } = shadowWithoutGrant(t, UNREACHABLE_BOSUN);
  const half = { cpu: STANDALONE.cpu.ceiling / 2, mem: Math.floor(STANDALONE.mem.ceiling / 2) };
  assert.deepEqual(shadow.enforced(ENFORCE), { source: 'fallback', cpu: { free: half.cpu, ceiling: half.cpu }, mem: { free: half.mem, ceiling: half.mem }, gates: [] });
  assert.deepEqual(shadow.cap(OFFERED, ENFORCE), { ...OFFERED, freeCpu: Math.min(OFFERED.freeCpu, half.cpu), freeMem: Math.min(OFFERED.freeMem, half.mem), budgetCpu: Math.min(OFFERED.budgetCpu, half.cpu), budgetMem: half.mem });
  assert.ok(logs.some((line) => /claims capped at the fallback .*default: half/.test(line)), logs.join('\n'));
  const memOnly = shadow.enforced(withFallback(ENFORCE, { memoryBytes: GIB }));
  assert.deepEqual([memOnly.cpu.ceiling, memOnly.mem.ceiling], [half.cpu, GIB], 'a figure left out is halved on its own');
});

test('PKG-714: a decimal budgetFallback.cpuCores loads from config.json and caps the offer at that figure; a bad fallback is refused', (t) => {
  const home = makeTmpDir('lb-budget-fallback-', t);
  const write = (lanePull) => fs.writeFileSync(join(home, 'config.json'), JSON.stringify({ schedulerMode: 'shadow', cpuLimit: 'off', lanePull }));
  write({ budgetEnforce: true, budgetFallback: { cpuCores: 2.5 } });
  const cfg = loadGlobalConfig({ home });
  assert.deepEqual(cfg.lanePull.budgetFallback, { cpuCores: 2.5 });
  const { shadow } = shadowWithoutGrant(t, UNREACHABLE_BOSUN);
  const capped = shadow.cap(OFFERED, cfg);
  assert.deepEqual([capped.freeCpu, capped.budgetCpu], [2.5, 2.5]);
  for (const fallback of [{ cpuCores: 0 }, { cpuCores: -1 }, { cpuCores: '2' }, { memoryBytes: 1.5 }, { memoryBytes: 0 }, { cores: 2 }, [2]]) {
    write({ budgetEnforce: true, budgetFallback: fallback });
    assert.throws(() => loadGlobalConfig({ home }), (err) => err instanceof ConfigError && /lanePull\.budgetFallback/.test(err.message), JSON.stringify(fallback));
  }
});

test('PKG-714: with no bosun in the environment, an enforced budget leaves the offer unchanged', async (t) => {
  const { shadow } = await harness(t, { bosun: false });
  const cfg = withFallback(ENFORCE, FALLBACK);
  assert.equal(shadow.enforced(cfg).source, 'standalone');
  assert.deepEqual(shadow.cap(OFFERED, cfg), OFFERED);
  assert.equal(shadow.overtaken(cfg), false);
});

test('PKG-714: with budgetEnforce off, a runner under bosun with no grant is not capped', (t) => {
  const { shadow } = shadowWithoutGrant(t, UNREACHABLE_BOSUN);
  const cfg = withFallback(CFG, FALLBACK);
  assert.equal(shadow.enforced(cfg), null);
  assert.deepEqual(shadow.cap(OFFERED, cfg), OFFERED);
  assert.equal(shadow.overtaken(cfg), false);
});

test('PKG-714: a limit that tightens after the offer overtakes it, though the fallback still allows the old figures', (t) => {
  const { shadow } = shadowWithoutGrant(t, UNREACHABLE_BOSUN);
  const admitted = { ...withFallback(ENFORCE, { cpuCores: 4, memoryBytes: 8 * GIB }), capacity: 6, cpuAdmissionPercent: 75, cpuReserveCores: 1, memoryReserveBytes: GIB };
  shadow.cap(OFFERED, admitted);
  assert.equal(shadow.overtaken({ ...admitted }), false, 'the same limits');
  assert.equal(shadow.overtaken({ ...admitted, capacity: 8, cpuAdmissionPercent: 90, memoryReserveBytes: 0 }), false, 'looser limits');
  for (const tighter of [{ cpuAdmissionPercent: 25 }, { cpuReserveCores: 6 }, { memoryReserveBytes: 2 * GIB }, { capacity: 2 }]) {
    assert.equal(shadow.overtaken({ ...admitted, ...tighter }), true, JSON.stringify(tighter));
  }
});

test('PKG-714: with no bosun, a limit that tightens after the offer leaves the send as before', (t) => {
  const { shadow } = shadowWithoutGrant(t, {});
  shadow.cap(OFFERED, ENFORCE);
  assert.equal(shadow.overtaken({ ...ENFORCE, cpuAdmissionPercent: 25 }), false);
});

test('PKG-714: the capacity a runner advertises stays within the fallback memory while its claims hold more', (t) => {
  const live = [record('a', { claim: { cpuCores: 2, header: { memoryBytes: 8 * GIB } } })];
  const { shadow } = shadowWithoutGrant(t, UNREACHABLE_BOSUN, () => live);
  const offered = shadow.cap(OFFERED, withFallback(ENFORCE, { cpuCores: 4, memoryBytes: 4 * GIB }));
  assert.equal(offered.freeMem, 0);
  assert.equal(claimCapacity(offered, live, { head_reserve: true }).mem, 4 * GIB);
});

test('PKG-714: a memory ceiling that falls under an offer with no free memory overtakes it', async (t) => {
  const live = [record('a', { claim: { cpuCores: 0, header: { memoryBytes: 12 * GIB } } })];
  const { shadow, clock, fake, logs } = await harness(t, { records: () => live });
  const cfg = withFallback(ENFORCE, { cpuCores: 4, memoryBytes: 4 * GIB });
  await waitFor(() => shadow.shadow().source === 'bosun');
  assert.equal(shadow.cap({ ...OFFERED, freeCpu: 1, budgetCpu: 2 }, cfg).freeMem, 0);
  await endGrant({ fake, clock, logs });
  assert.equal(shadow.overtaken(cfg), true);
});

test('PKG-714: the return of a grant after the fallback is logged once', async (t) => {
  const { shadow, logs } = await harness(t);
  assert.equal(shadow.enforced(ENFORCE).source, 'fallback', 'no grant has arrived yet');
  await waitFor(() => shadow.shadow().source === 'bosun');
  shadow.enforced(ENFORCE);
  shadow.enforced(ENFORCE);
  assert.deepEqual(logs.filter((line) => /grant is back/.test(line)), ['budget: bosun grant is back, claims capped by it again']);
});

// The agent: a grant that ends between the offer and a send of ld_claim. No database: the queue is a stub.

const TICKET = { status: 'claimed', id: '11111111-1111-4111-8111-111111111111', epoch: 1, token: '22222222-2222-4222-8222-222222222222', repo_key: 'r', lane: 'verify', lane_key: 'r/verify', binding: {}, header: {}, snapshot: {}, requires: [] };
const AGENT_FALLBACK = { cpuCores: 2.5, memoryBytes: 4 * GIB };

/**
 * Runs an agent under the fake bosun with `budgetEnforce` and `AGENT_FALLBACK` in a real config.json. The injected figures wait for the first grant
 * and offer OFFERED; `onTools(round, end)` and `onClaim(call, end)` may end the grant. Returns once `until(sent ld_claim args)` holds.
 */
async function agentUnderBosun(load, { onTools = async () => {}, onClaim = () => ({ status: 'none' }), until, firstWork, now, budgetNow }) {
  const { startAgent } = await load('agent/run.js');
  const tmp = makeTmpDir('lb-budget-agent-');
  const home = join(tmp, 'home');
  fs.mkdirSync(home, { recursive: true });
  fs.writeFileSync(join(home, 'config.json'), JSON.stringify({ schedulerMode: 'shadow', cpuLimit: 'off', lanePull: { budgetEnforce: true, budgetFallback: AGENT_FALLBACK } }));
  const clock = scheduler();
  const socketPath = join(tmp, 'b.sock');
  const fake = await createFakeBudget({ socketPath, elastic: ['lane'], token: 'tok', timers: clock, budget: GRANT });
  const logs = [];
  const log = (line) => logs.push(line);
  const end = () => endGrant({ fake, clock, logs });
  let claims = 0;
  const stub = makeStubPg({ answers: { ld_claim: async () => onClaim((claims += 1), end) } });
  const adopted = [];
  class Driver { adoptAll() {} adopt(execId) { adopted.push(execId); } poke() {} watchScope() {} scopeBlock() { return null; } async close() {} }
  let rounds = 0;
  const saved = [process.env.LANE_BROKER_HOME, process.env.LANE_BROKER_STATE];
  const agent = await startAgent({
    remoteRoot: join(tmp, 'remote'), version: 't', s3: {}, Driver, log, draining: () => false, ...(now ? { now } : {}),
    figures: async () => { await waitFor(() => logs.some((line) => line.startsWith('budget: bosun grants'))); return { ...OFFERED }; },
    tools: async () => { await onTools((rounds += 1), end); return null; },
    deviceSampler: async () => ({ thermal: {}, power: {}, memory: {}, load: {} }),
    config: { runnerName: 'a1', pollMs: 50, schedule: null, stopClaimingBeforeCloseMs: 0, brokerHome: home, stateDir: join(tmp, 'state'), pg: {}, firstWork },
    coreOptions: { connect: stub.connect, backoff: { minMs: 5, maxMs: 20 } },
    budgetOptions: { env: { BOSUN_SOCKET: socketPath, BOSUN_MODULE: 'lane', BOSUN_TOKEN: 'tok', BOSUN_INCARNATION: '7' }, call: (socket, options) => (options.method === 'PUT' ? Promise.resolve({ status: 204 }) : requestSocket(socket, options)), now: () => { budgetNow?.(); return clock.now(); }, host: () => HOST, rootOptions: ROOTS },
  });
  const sent = () => stub.sqlLog.filter((call) => call.name === 'ld_claim').map((call) => call.args);
  try {
    await waitFor(() => until(sent()));
    return { sent: sent(), adopted, table: agent.core.table, logs };
  } finally {
    await agent.stop();
    await fake.close();
    for (const [name, value] of [['LANE_BROKER_HOME', saved[0]], ['LANE_BROKER_STATE', saved[1]]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

const UNDER_GRANT = [3.5, String(8 * GIB), []];
const WITHIN_FALLBACK = [2.5, String(4 * GIB), []];
const REPLAY_ONLY = [-1, '-1', []];

async function grantEndsDuringTools(load) {
  const { sent } = await agentUnderBosun(load, { onTools: (round, end) => (round === 1 ? end() : undefined), until: (claims) => claims.length >= 2 });
  assert.deepEqual(sent[0].slice(1), REPLAY_ONLY, 'the send after the grant ended asks for nothing new');
  assert.notEqual(sent[1][0], sent[0][0], 'the next round is a new request');
  assert.deepEqual(sent[1].slice(1), WITHIN_FALLBACK, 'and offers within the fallback');
}

test('PKG-714 agent: the grant ends while the tools check runs, so the send replays only and the next offer is within the fallback', () => grantEndsDuringTools(realSrc));

test('canary: with overtaken left out of replayOnly, a send asks for more than the fallback', () => assertCanaryFails('agent/run.js',
  ['const replayOnly = () => budget.overtaken(readBrokerConfig()) || firstWorkHold(config.firstWork, now()) !== null;', 'const replayOnly = () => firstWorkHold(config.firstWork, now()) !== null;'], grantEndsDuringTools));

test('PKG-714 agent: the grant ends before a retry of ld_claim, so the retry keeps its req, asks for nothing new, and a claim it returns is recorded', async () => {
  const onClaim = async (call, end) => {
    if (call === 1) {
      await end();
      throw sqlError('57P01');
    }
    return call === 2 ? TICKET : { status: 'none' };
  };
  const { sent, adopted, table } = await agentUnderBosun(realSrc, { onClaim, until: (claims) => claims.length >= 3 });
  assert.deepEqual(sent[0].slice(1), UNDER_GRANT, 'the first send was made under the grant');
  assert.deepEqual(sent[1], [sent[0][0], ...REPLAY_ONLY], 'the retry carries the same req with a negative budget');
  const execId = `${TICKET.id}.e${TICKET.epoch}`;
  assert.deepEqual(adopted, [execId]);
  assert.ok(table.get(execId), 'the committed claim was recorded');
  assert.deepEqual(sent[2].slice(1, 3), WITHIN_FALLBACK.slice(0, 2), 'the next round offers within the fallback (its held keys now name the claimed lane)');
});

test('PKG-714 agent: while the grant stands, a retry of ld_claim repeats the first figures', async () => {
  const onClaim = (call) => {
    if (call === 1) throw sqlError('57P01');
    return { status: 'none' };
  };
  const { sent } = await agentUnderBosun(realSrc, { onClaim, until: (claims) => claims.length >= 2 });
  assert.deepEqual(sent[0].slice(1), UNDER_GRANT);
  assert.deepEqual(sent[1], sent[0]);
});

test('PKG-714 agent: a firstWork hold that begins while a retry reads the budget still makes it replay only', async () => {
  // Monday 11:00 UTC, an hour before the window; the budget check of the retry moves the agent's clock into it.
  let skew = Date.UTC(2026, 0, 5, 11) - Date.now();
  let retrying = false;
  const firstWork = [{ name: 'pla', leadMinutes: 15, schedule: { timezone: 'UTC', available: [{ days: ['mon'], from: '12:00', to: '13:00' }] } }];
  const onClaim = (call) => {
    if (call > 1) return { status: 'none' };
    retrying = true;
    throw sqlError('57P01');
  };
  const budgetNow = () => {
    if (!retrying) return;
    retrying = false;
    skew += 3_600_000;
  };
  const { sent } = await agentUnderBosun(realSrc, { onClaim, firstWork, now: () => Date.now() + skew, budgetNow, until: (claims) => claims.length >= 2 });
  assert.deepEqual(sent[0].slice(1), UNDER_GRANT);
  assert.deepEqual(sent[1], [sent[0][0], ...REPLAY_ONLY]);
});
