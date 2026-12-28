// PKG-716: the machine that runs a test writes the memory that lane used there before on its lease, when it starts it.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeCpuBusyFile, writeGlobalConfig, writeMemoryFile, writeRepoConfig, laneRun } from './helpers.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { bootId, paths } from '../src/state.js';
import { LEASE_STATE, readLease, writeLease } from '../src/lease.js';
import { settleMemoryKill } from '../src/memory-kill.js';

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
const SCHEDULER = 'scheduler.js';
const learnedOf = (peak) => Math.max(512 * MIB, Math.ceil(peak * 1.15));

const baseCfg = (over = {}) => ({
  ...DEFAULT_GLOBAL_CONFIG, schedulerMode: 'active', capacity: 10, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1,
  cpuAdmissionPercent: 100, cpuReserveCores: 1, admissionCooldownMs: 0, memoryReserveBytes: 0, ...over,
});
const sampler = () => ({ hostBusyCores: 0, cores: 10, stale: false, sampledAt: Date.now() });
const memory = (totalBytes) => () => ({ totalBytes, availableBytes: totalBytes, macPressure: 'normal', source: 'test' });

function ticket(id, { lane = 'default', ...over } = {}) {
  return {
    id, key: `r:${lane}`, repoId: 'r', lane, weight: 1, resources: { cpuCores: 1, memoryBytes: 4 * GIB }, learnMemory: true,
    cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null', ...over,
  };
}
const other = (id, over = {}) => ticket(id, { lane: `other-${id}`, learnMemory: undefined, ...over });
const heldLease = (id, memoryBytes, over = {}) => ({
  id, key: `r:${id}`, bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 1,
  state: LEASE_STATE.RUNNING, resources: { cpuCores: 1, memoryBytes }, ...over,
});

const passing = (peak, i, over = {}) => ({
  repo: 'r', lane: 'default', executor: 'local', exit: 0, signal: null, startedAt: Date.now() - 120_000 - i * 1000, endedAt: Date.now() - 60_000 - i * 1000,
  runMs: 60_000, observedCpu: { peak: 1, mean: 0.5, samples: 10 }, observedCgroupMemoryPeakBytes: peak, ...over,
});
const history = (peak, n = 5) => Array.from({ length: n }, (_, i) => passing(peak, i));

/** A fresh state root holding `rows` as its history, selected as production selects it (LANE_BROKER_STATE), so tryStart's own refresh reads it. */
async function withHistory(rows, body, load = realSrc) {
  const { state } = freshEnv();
  const saved = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  try {
    fs.writeFileSync(paths(state).history, `${rows.map((r) => JSON.stringify(r)).join('\n')}\n`);
    const { enqueue, tryStart } = await load(SCHEDULER);
    const { leaseResources } = await load('resources.js');
    const start = async (t, cfg, mem, reloadCfg = undefined) => {
      await enqueue(state, t);
      return tryStart(state, t, cfg, undefined, sampler, reloadCfg, mem);
    };
    const poll = (t, cfg, mem) => tryStart(state, t, cfg, undefined, sampler, undefined, mem);
    const charged = (id, cfg = baseCfg()) => leaseResources(readLease(state, id), cfg).memoryBytes;
    const log = () => (fs.existsSync(paths(state).admissionLog) ? fs.readFileSync(paths(state).admissionLog, 'utf8') : '');
    return await body({ state, enqueue, start, poll, charged, log, load });
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = saved;
  }
}

async function loweredScenario(load) {
  const peak = 800 * MIB;
  await withHistory(history(peak), async ({ state, start, charged }) => {
    const mem = memory(6 * GIB);
    assert.equal((await start(ticket('a'), baseCfg(), mem)).started, true);
    assert.equal(readLease(state, 'a').learnedMemoryBytes, learnedOf(peak), 'the lease holds the learned figure');
    assert.equal(readLease(state, 'a').resources.memoryBytes, 4 * GIB, 'and keeps the declaration');
    assert.equal(charged('a'), learnedOf(peak));
    assert.equal((await start(other('b'), baseCfg(), mem)).started, true, 'a second 4 GiB run starts in the room the first gave back');
  }, load);
}

test('learned 0.9 GiB, declared 4: the lease holds 0.9 and a second run that needs the freed room starts beside it', () => loweredScenario(realSrc));
test('canary: writing the declared figure fails the lowered test', () => assertCanaryFails(SCHEDULER,
  ['{ learnedMemoryBytes: memGrant.granted }', '{}'], loweredScenario));
test('canary: charging a lease its declaration fails the lowered test', () => assertCanaryFails('resources.js',
  ['Number.isFinite(lease.learnedMemoryBytes) ? lease.learnedMemoryBytes : lease.resources?.memoryBytes', 'lease.resources?.memoryBytes'], loweredScenario));

test('learned 8, declared 4, room for 5: it starts at once and the lease holds 5', () => withHistory(history(7 * GIB), async ({ state, start, charged }) => {
  assert.equal((await start(ticket('a'), baseCfg(), memory(5 * GIB))).started, true);
  assert.equal(readLease(state, 'a').learnedMemoryBytes, 5 * GIB);
  assert.equal(charged('a'), 5 * GIB);
}));

test('learned 8, declared 4, room for 4 only: it starts at 4, and the event says so', () => withHistory(history(7 * GIB), async ({ state, start, charged, log }) => {
  assert.equal((await start(ticket('a'), baseCfg(), memory(4 * GIB))).started, true);
  assert.equal(readLease(state, 'a').learnedMemoryBytes, undefined);
  assert.equal(charged('a'), 4 * GIB);
  assert.match(log(), new RegExp(`event=memory-learned candidateId=a declared=${4 * GIB} learned=${learnedOf(7 * GIB)} granted=${4 * GIB}`));
}));

async function queueScenario(load) {
  await withHistory(history(9 * GIB), async ({ state, enqueue, poll, charged }) => {
    const mem = memory(12 * GIB);
    const a = ticket('a');
    const b = other('b');
    await enqueue(state, a);
    await enqueue(state, b);
    assert.equal((await poll(a, baseCfg(), mem)).started, true);
    assert.equal(charged('a'), 8 * GIB, 'the raise leaves the 4 GiB the waiting ticket was promised');
    assert.equal((await poll(b, baseCfg(), mem)).started, true, 'and the waiting ticket starts beside it');
  }, load);
}

test('learned 10, declared 4, budget 12, a ticket of 4 waits: the lease holds 8 and the second starts beside it', () => queueScenario(realSrc));
test('canary: raising over the held leases alone fails the waiting-ticket test', () => assertCanaryFails(SCHEDULER,
  ['others: [...held, ...rawQueue.filter((t) => t && t.id !== ticket.id)]', 'others: held'], queueScenario));

async function heldPushScenario(load) {
  await withHistory(history(9 * GIB), async ({ state, start, charged }) => {
    // A running push of caller c holds the younger push b of the same caller back, so b is in the queue but not selectable.
    writeLease(state, heldLease('push1', 4 * GIB, { pushGate: { caller: 'c', gitPid: 1, gitStartEpoch: 1, worktree: 'w', branch: 'one', pushArgsHash: 'h' }, repoId: 'r' }));
    const { enqueue } = await load(SCHEDULER);
    await enqueue(state, other('b', { pushGate: { caller: 'c', gitPid: 2, gitStartEpoch: 2, worktree: 'w', branch: 'two', pushArgsHash: 'h' } }));
    assert.equal((await start(ticket('a'), baseCfg(), memory(16 * GIB))).started, true);
    assert.equal(charged('a'), 8 * GIB, 'a held push keeps its 4 GiB too');
  }, load);
}

test('a held push in the queue keeps its room from a raise', () => heldPushScenario(realSrc));
test('canary: raising over the selectable queue only fails the held-push test', () => assertCanaryFails(SCHEDULER,
  ['rawQueue.filter((t) => t && t.id !== ticket.id)', 'queue.filter((t) => t && t.id !== ticket.id)'], heldPushScenario));

async function blockedHeadScenario(load) {
  await withHistory(history(11 * GIB), async ({ state, enqueue, poll, charged }) => {
    const mem = memory(18 * GIB);
    writeLease(state, heldLease('blk', 4 * GIB));
    const head = other('head', { key: 'r:blk', resources: { cpuCores: 1, memoryBytes: 8 * GIB } });
    const backfill = ticket('fill');
    await enqueue(state, head);
    await enqueue(state, backfill);
    assert.equal((await poll(head, baseCfg(), mem)).started, false, 'the head waits on its key');
    assert.equal((await poll(backfill, baseCfg(), mem)).started, true, 'the backfill starts past it');
    assert.ok(charged('fill') <= 6 * GIB, `the backfill holds at most 6 GiB, not ${charged('fill')}`);
    writeLease(state, heldLease('blk', 4 * GIB, { state: LEASE_STATE.DONE }));
    assert.equal((await poll(head, baseCfg(), mem)).started, true, 'the head starts once the blocker ends');
  }, load);
}

test('budget 18, a blocker of 4, a blocked head of 8, a backfill declared 4 learned 12: at most 6, and the head still starts', () => blockedHeadScenario(realSrc));
test('canary: raising over the held leases alone fails the blocked-head test', () => assertCanaryFails(SCHEDULER,
  ['others: [...held, ...rawQueue.filter((t) => t && t.id !== ticket.id)]', 'others: held'], blockedHeadScenario));

async function notLearnedScenario(load) {
  const peak = 800 * MIB;
  const declaredLease = async (t, cfg, mem = memory(64 * GIB)) => withHistory(history(peak), async ({ state, start }) => {
    assert.equal((await start(t, cfg, mem)).started, true, t.id);
    return readLease(state, t.id).learnedMemoryBytes;
  }, load);
  assert.equal(await declaredLease(ticket('shadow'), baseCfg({ schedulerMode: 'shadow' })), undefined, 'shadow mode');
  assert.equal(await declaredLease(ticket('excl', { exclusive: true }), baseCfg()), undefined, 'an exclusive ticket that carries learnMemory');
  assert.equal(await declaredLease(ticket('plain', { learnMemory: undefined }), baseCfg()), undefined, 'a ticket its submitter did not mark');
}

test('shadow mode, an exclusive ticket and an unmarked one keep the declared lease', () => notLearnedScenario(realSrc));
test('canary: learning in shadow mode fails the not-learned test', () => assertCanaryFails(SCHEDULER,
  ["submitted.learnMemory === true && cfg.schedulerMode === 'active'", 'submitted.learnMemory === true'], notLearnedScenario));
test('canary: learning an exclusive ticket fails the not-learned test', () => assertCanaryFails(SCHEDULER,
  ["classOf(ticket) !== 'sim' && !isExclusive(ticket)", "classOf(ticket) !== 'sim'"], notLearnedScenario));

async function switchScenario(load) {
  const peak = 800 * MIB;
  const { refreshCpuEstimates } = await load('cpu-estimates.js');
  await withHistory(history(peak), async ({ state, start }) => {
    refreshCpuEstimates(baseCfg(), Date.now(), state);
    assert.equal((await start(ticket('off'), baseCfg({ historyDemandEnabled: false }), memory(64 * GIB))).started, true);
    assert.equal(readLease(state, 'off').learnedMemoryBytes, undefined, 'historyDemandEnabled: false reads no snapshot');
  }, load);
  await withHistory(history(peak), async ({ state, start }) => {
    const turnedOff = () => baseCfg({ rightSizeFromHistory: false });
    assert.equal((await start(ticket('late'), baseCfg(), memory(64 * GIB), turnedOff)).started, true);
    assert.equal(readLease(state, 'late').learnedMemoryBytes, undefined, 'rightSizeFromHistory turned off while the ticket waited');
  }, load);
}

test('historyDemandEnabled false, and rightSizeFromHistory turned off while the ticket waits: declared', () => switchScenario(realSrc));
test('canary: no check of rightSizeFromHistory at the grant fails the switch test', () => assertCanaryFails(SCHEDULER,
  ["cfg.rightSizeFromHistory && classOf(ticket) !== 'sim'", "classOf(ticket) !== 'sim'"], switchScenario));
test('canary: a snapshot read without the config check fails the switch test', () => assertCanaryFails('cpu-estimates.js',
  ['return usableSnapshot(cfg, now, root)?.memory ?? new Map();', 'return snapshots.get(root)?.memory ?? new Map();'], switchScenario));

async function snapshotScenario(load) {
  const { refreshCpuEstimates, peekMemoryNeeds, SNAPSHOT_MAX_AGE_MS } = await load('cpu-estimates.js');
  await withHistory(history(800 * MIB), async ({ state }) => {
    const at = Date.now();
    refreshCpuEstimates(baseCfg(), at, state);
    assert.equal(peekMemoryNeeds(baseCfg(), at + 1000, state).size, 1, 'a fresh snapshot is read');
    assert.equal(peekMemoryNeeds(baseCfg(), at + SNAPSHOT_MAX_AGE_MS, state).size, 0, 'one as old as peekCpuEstimates refuses is not');
  }, load);
}

test('a memory snapshot too old for peekCpuEstimates is not read', () => snapshotScenario(realSrc));
test('canary: no freshness rule in peekMemoryNeeds fails the snapshot test', () => assertCanaryFails('cpu-estimates.js',
  ['return usableSnapshot(cfg, now, root)?.memory ?? new Map();', 'return snapshots.get(root)?.memory ?? new Map();'], snapshotScenario));

async function eventScenario(load) {
  const peak = 800 * MIB;
  await withHistory(history(peak), async ({ start, log }) => {
    await start(ticket('a'), baseCfg(), memory(64 * GIB));
    assert.match(log(), new RegExp(`event=memory-learned candidateId=a declared=${4 * GIB} learned=${learnedOf(peak)} granted=${learnedOf(peak)}`));
  }, load);
  await withHistory(history(peak), async ({ state, start, log }) => {
    await start(ticket('same', { resources: { cpuCores: 1, memoryBytes: learnedOf(peak) } }), baseCfg(), memory(64 * GIB));
    assert.equal(readLease(state, 'same').learnedMemoryBytes, undefined);
    assert.doesNotMatch(log(), /memory-learned/, 'no event when declared, learned and granted are equal');
  }, load);
}

test('the event memory-learned holds declared, learned and granted, and is absent when they are equal', () => eventScenario(realSrc));
test('canary: logging every grant fails the event test', () => assertCanaryFails(SCHEDULER,
  ['if (memGrant && (memGrant.learned !== memGrant.declared || memGrant.granted !== memGrant.declared)) events.push', 'if (memGrant) events.push'], eventScenario));

async function simScenario(load) {
  for (const peak of [100 * MIB, 40 * GIB]) {
    await withHistory(history(peak), async ({ state, start }) => {
      assert.equal((await start(ticket('sim', { class: 'sim' }), baseCfg(), memory(64 * GIB))).started, true);
      assert.equal(readLease(state, 'sim').learnedMemoryBytes, undefined, `a sim with history at ${peak} keeps its declared figure`);
    }, load);
  }
}

test('a sim keeps its declared memory whatever its history says', () => simScenario(realSrc));
test('canary: learning a sim fails the sim test', () => assertCanaryFails(SCHEDULER,
  ["cfg.rightSizeFromHistory && classOf(ticket) !== 'sim' && ", 'cfg.rightSizeFromHistory && '], simScenario));

async function rssOnlyKillScenario(load) {
  const failed = passing(undefined, 0, { exit: 1 });
  const killed = settleMemoryKill(failed, { lease: { observedRssPeakBytes: 3 * GIB }, memoryPeak: { sample: () => null, oomKills: () => 1 }, write: () => {} });
  await withHistory([...history(800 * MIB), killed], async ({ start, charged }) => {
    assert.equal((await start(ticket('a'), baseCfg(), memory(64 * GIB))).started, true);
    assert.equal(charged('a'), 4 * GIB, 'a memory kill with only an RSS peak keeps the declared figure');
  }, load);
}

test('after a memory-killed run with no cgroup peak the lane keeps its declared memory', () => rssOnlyKillScenario(realSrc));
test('canary: ignoring the memory-killed reason fails the RSS-only test', () => assertCanaryFails('right-size.js',
  [' || r.reason === MEMORY_KILLED_REASON', ''], rssOnlyKillScenario));

async function changedHistoryScenario(load) {
  const { refreshCpuEstimates, peekMemoryNeeds } = await load('cpu-estimates.js');
  await withHistory(history(800 * MIB), async ({ state }) => {
    const at = Date.now();
    refreshCpuEstimates(baseCfg(), at, state);
    fs.appendFileSync(paths(state).history, `${JSON.stringify(passing(3 * GIB, 0, { exit: 1 }))}\n`);
    assert.equal(peekMemoryNeeds(baseCfg(), at + 1000, state).size, 0, 'figures from before the append are not read');
    refreshCpuEstimates(baseCfg(), at + 1000, state);
    assert.equal([...peekMemoryNeeds(baseCfg(), at + 1000, state).values()][0]?.failedPeak, 3 * GIB, 'the next refresh reads the failure');
  }, load);
}

test('a failure appended within REFRESH_MS is seen by the next memory read', () => changedHistoryScenario(realSrc));
test('canary: a memory snapshot kept for REFRESH_MS fails the appended-failure test', () => assertCanaryFails('cpu-estimates.js',
  ['if (fresh && hit.stamp === stamp) return;', 'if (fresh) return;'], changedHistoryScenario));
test('canary: peeking past a changed history fails the appended-failure test', () => assertCanaryFails('cpu-estimates.js',
  ['if (snapshots.get(root)?.stamp !== historyStamp(paths(root).history)) return new Map();', ''], changedHistoryScenario));

async function waitingScenario(load) {
  await withHistory(history(800 * MIB), async ({ state, start, poll, charged }) => {
    const mem = memory(64 * GIB);
    writeLease(state, heldLease('blk', 4 * GIB, { key: 'r:default' }));
    const a = ticket('a');
    assert.equal((await start(a, baseCfg(), mem)).started, false, 'waits behind a run of its own lane');
    fs.appendFileSync(paths(state).history, `${JSON.stringify(passing(3 * GIB, 0, { exit: 1 }))}\n`);
    writeLease(state, heldLease('blk', 4 * GIB, { key: 'r:default', state: LEASE_STATE.DONE }));
    assert.equal((await poll(a, baseCfg(), mem)).started, true);
    assert.equal(charged('a'), 4 * GIB, 'not the reduction cached before the failure');
  }, load);
}

test('a supervisor that waited behind a run that failed on memory starts at its declared figure', () => waitingScenario(realSrc));

// `lane run`: the declaration stays on the ticket, so the history row, the command's env and a nested run all see it.
const PEAK = 800 * MIB;

async function laneFixture(bin) {
  const { base, home, state, env: brokerEnv } = freshEnv();
  // writeGlobalConfig defaults to shadow mode, which never learns; the fixed readings keep this machine's load out of admission.
  writeGlobalConfig(home, { version: 1, capacity: 8, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, schedulerMode: 'active', admissionCooldownMs: 0, memoryReserveBytes: 0 });
  const env = { ...brokerEnv, LANE_BROKER_CPU_BUSY_FILE: writeCpuBusyFile(base, 0, 10), LANE_BROKER_MEMORY_FILE: writeMemoryFile(base, 0, 0, 0, 64 * GIB, 64 * GIB) };
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, cpuCores: 1, memoryBytes: 4 * GIB } } });
  const run = (cmd) => laneRun(['run', '--repo', 'r', '--lane', 'default', '--', 'sh', '-c', cmd], { env, cwd: repoDir, bin });
  const probe = await run('true');
  assert.equal(probe.code, 0, probe.stderr);
  const file = paths(state).history;
  const repoId = JSON.parse(fs.readFileSync(file, 'utf8').trim().split('\n').pop()).repo;
  fs.writeFileSync(file, `${history(PEAK).map((r) => JSON.stringify({ ...r, repo: repoId })).join('\n')}\n`);
  const copyLease = `cp "${state}/leases/$LANE_BROKER_LEASE.json" "${base}/lease.json"`;
  return { run, base, file, copyLease };
}
const lastRow = (file) => JSON.parse(fs.readFileSync(file, 'utf8').trim().split('\n').pop());

test('lane run: the lease holds the learned figure; the history row and LANE_BROKER_MEMORY_BYTES keep the declared one', async () => {
  const f = await laneFixture();
  const r = await f.run(`${f.copyLease} && echo "mem=$LANE_BROKER_MEMORY_BYTES"`);
  assert.equal(r.code, 0, r.stderr);
  assert.equal(JSON.parse(fs.readFileSync(path.join(f.base, 'lease.json'), 'utf8')).learnedMemoryBytes, learnedOf(PEAK), 'the run was learned');
  assert.match(r.stdout, new RegExp(`mem=${4 * GIB}\\b`));
  const row = lastRow(f.file);
  assert.equal(row.resources.memoryBytes, 4 * GIB);
  assert.equal(row.grantedMemoryBytes, 4 * GIB);
});

async function nestedScenario(load) {
  const f = await laneFixture(load.laneBin);
  const r = await f.run(`${f.copyLease} && "${process.execPath}" "${load.laneBin}" run --repo r --lane default -- echo inner-ran`);
  assert.equal(JSON.parse(fs.readFileSync(path.join(f.base, 'lease.json'), 'utf8')).learnedMemoryBytes, learnedOf(PEAK), 'the outer run was learned');
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /inner-ran/, 'the nested run on the same key, declared 4 GiB, runs under the learned lease');
}

test('lane run inside lane run on the same key is compared with the declared memory', () => nestedScenario(realSrc));
test('canary: comparing a nested run with the learned figure fails the nested test', () => assertCanaryFails('run.js',
  ['leaseResources({ ...inheritedLeaseRecord, learnedMemoryBytes: undefined }, globalCfg)', 'leaseResources(inheritedLeaseRecord, globalCfg)'], nestedScenario));
