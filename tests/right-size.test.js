import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun, BIN } from './helpers.js';
import { rightSizedCpuCores, rightSizedMemoryBytes, memoryCapBytes, localMemoryBudgetBytes } from '../src/right-size.js';
import { childEnv } from '../src/supervisor.js';
import { collectStatus, renderStatusText } from '../src/status.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { writeLease, LEASE_STATE } from '../src/lease.js';
import { bootId } from '../src/state.js';

const REPO_PR_LANE = JSON.parse(fs.readFileSync(new URL('../.lane-broker.json', import.meta.url), 'utf8')).lanes.pr;

// BRAIN-550: a lane's CPU request follows what its finished runs used, within [floor, declared].

const NOW = 1_800_000_000_000;
const row = (mean, i, over = {}) => ({
  repo: 'r',
  lane: 'default',
  startedAt: NOW - 400_000 - i * 1000,
  endedAt: NOW - 100_000 - i * 1000,
  runMs: 300_000,
  exit: 0,
  observedCpu: { peak: mean + 1, mean, samples: 30 },
  resources: { cpuCores: 4 },
  grantedCpuCores: 4,
  ...over,
});
const rows = (means, over) => means.map((m, i) => row(m, i, over));
const size = (history, over = {}) => rightSizedCpuCores(history, { repoId: 'r', lane: 'default', declared: 4, now: NOW, ...over });

test('5+ samples with a p90 mean of 1.5 on a declared 4 request 2', () => {
  assert.deepEqual(size(rows([1.5, 1.5, 1.5, 1.5, 1.5, 1.0])), { cpuCores: 2, runs: 6 });
});

test('fewer than 5 samples: no right-size (the declaration stands)', () => {
  assert.equal(size(rows([1.5, 1.5, 1.5, 1.5])), null);
});

test('a target above the declaration is clamped to the declaration', () => {
  assert.equal(size(rows([4.5, 4.5, 4.5, 4.5, 4.5])).cpuCores, 4);
});

test('a target below the floor is clamped to the floor, and to 1 without one', () => {
  const tiny = rows([0.1, 0.1, 0.1, 0.1, 0.1]);
  assert.equal(size(tiny, { floor: 2 }).cpuCores, 2);
  assert.equal(size(tiny).cpuCores, 1);
});

test('other lanes and other repos are not samples', () => {
  const noise = [...rows([1.5], { lane: 'other' }), ...rows([1.5], { repo: 'x' }), ...rows([1.5, 1.5, 1.5, 1.5])];
  assert.equal(size(noise), null);
});

test('BRAIN-552: a 40 second run with 6 samples counts; a run with 2 samples does not', () => {
  const short = { runMs: 40_000, observedCpu: { peak: 2, mean: 1.5, samples: 6 } };
  assert.deepEqual(size(rows([1.5, 1.5, 1.5, 1.5, 1.5], short)), { cpuCores: 2, runs: 5 });
  assert.equal(size(rows([1.5, 1.5, 1.5, 1.5, 1.5], { ...short, observedCpu: { peak: 2, mean: 1.5, samples: 2 } })), null);
});

test('a run granted less than it requested counts at its requested-equivalent', () => {
  // mean 1.0 on a grant of 2 out of a request of 4: it was throttled, so it needed ~2 (x1.2 -> 3)
  assert.equal(size(rows([1, 1, 1, 1, 1], { grantedCpuCores: 2 })).cpuCores, 3);
});

test('an ad-hoc lane name is sized from its declared lane', () => {
  const history = rows([1.5, 1.5, 1.5, 1.5, 1.5], { lane: 'zirk812', configLane: 'default' });
  assert.equal(size(history).cpuCores, 2);
});

test('the env export is the grant the lease carries', () => {
  const env = childEnv({ id: 'l', key: 'k', resources: { cpuCores: 2, memoryBytes: 1 } }, { PATH: '/bin' });
  assert.equal(env.LANE_BROKER_CPU_CORES, '2');
});

test('config: rightSizeFromHistory defaults on', () => {
  assert.equal(DEFAULT_GLOBAL_CONFIG.rightSizeFromHistory, true);
});

/** Run once to learn the repo id the broker resolves for this fixture, then seed history under it. */
async function fixture({ lane = { weight: 1, cpuCores: 4 }, global = {}, means = [1.5, 1.5, 1.5, 1.5, 1.5, 1.0], over = {} } = {}) {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 8, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, ...global });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: lane } });
  const args = ['run', '--repo', 'r', '--lane', 'default', '--', 'sh', '-c', 'echo "grant=$LANE_BROKER_CPU_CORES"'];
  const probe = await laneRun(args, { env, cwd: repoDir });
  assert.equal(probe.code, 0, probe.stderr);
  const history = path.join(state, 'history.jsonl');
  const { repo: repoId, key } = JSON.parse(fs.readFileSync(history, 'utf8').trim().split('\n').pop());
  const now = Date.now();
  const seeded = means.map((m, i) => JSON.stringify(row(m, i, { repo: repoId, endedAt: now - 1000 - i, startedAt: now - 400_000 - i, ...over })));
  fs.writeFileSync(history, `${seeded.join('\n')}\n`);
  return { args, env, repoDir, history, state, key };
}
const lastRow = (history) => JSON.parse(fs.readFileSync(history, 'utf8').trim().split('\n').pop());

test('lane run: a right-sized lane is granted 2 of a declared 4, exported, and recorded', async () => {
  const f = await fixture();
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /grant=2\b/);
  const h = lastRow(f.history);
  assert.equal(h.requestedCpuCores, 2);
  assert.equal(h.grantedCpuCores, 2);
  assert.equal(h.declaredCpuCores, 4);
});

test('lane run: fewer than 5 samples keeps the declaration', async () => {
  const f = await fixture({ means: [1.5, 1.5, 1.5, 1.5] });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=4\b/);
  assert.equal(lastRow(f.history).declaredCpuCores, undefined);
});

test('lane run: a lane with rightSize false keeps the declaration', async () => {
  const f = await fixture({ lane: { weight: 1, cpuCores: 4, rightSize: false } });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=4\b/);
});

test('lane run: rightSizeFromHistory false keeps the declaration everywhere', async () => {
  const f = await fixture({ global: { rightSizeFromHistory: false } });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=4\b/);
});

test('lane run: an explicit --cpu is never right-sized', async () => {
  const f = await fixture();
  const r = await laneRun([...f.args.slice(0, 5), '--cpu', '3', ...f.args.slice(5)], { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=3\b/);
});

test('lane run: a right-sized lane with a floor can still be granted down to its floor, never below it', async () => {
  const f = await fixture({ lane: { weight: 1, cpuCores: 4, minCpuCores: 2 }, means: [0.1, 0.1, 0.1, 0.1, 0.1] });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=2\b/);
});

test('PKG-472: this repo\'s pr lane declaration is granted 2 cores whatever its history says (a floor equal to the claim drops, so rightSize must be off)', async () => {
  const lane = { weight: REPO_PR_LANE.weight, cpuCores: REPO_PR_LANE.cpuCores, minCpuCores: REPO_PR_LANE.minCpuCores, rightSize: REPO_PR_LANE.rightSize };
  const f = await fixture({ lane, means: [0.1, 0.1, 0.1, 0.1, 0.1] });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.match(r.stdout, /grant=2\b/);
  const control = await fixture({ lane: { ...lane, rightSize: undefined }, means: [0.1, 0.1, 0.1, 0.1, 0.1] });
  assert.match((await laneRun(control.args, { env: control.env, cwd: control.repoDir })).stdout, /grant=1\b/, 'without rightSize:false the same declaration shrinks to 1 core');
});

test('lane status shows declared to granted for a right-sized lease', async () => {
  const { state } = freshEnv();
  const prev = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  try {
    writeLease(state, {
      id: 'l', key: 'r:l', bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: process.pid, startedAt: Date.now(), heartbeatAt: Date.now(),
      weight: 1, state: LEASE_STATE.RUNNING, resources: { cpuCores: 2, memoryBytes: 1024 ** 3 }, declaredCpuCores: 4,
    });
    const status = await collectStatus();
    const running = status.running.find((r) => r.id === 'l');
    assert.equal(running.declaredCpuCores, 4);
    assert.equal(running.grantedCpuCores, 2);
    assert.match(renderStatusText(status), /cpu 4\u21922 \(right-sized\)/);
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = prev;
  }
});

// PKG-716: a lane's memory follows the peaks of its passing runs, up as well as down, within what a machine is shown to hold.

const MIB = 1024 ** 2;
const GIB = 1024 ** 3;
const DAY = 24 * 3600 * 1000;
const peakRows = (peaks, over = {}) => peaks.map((p, i) => row(1, i, { observedRssPeakBytes: p * MIB, ...over }));
const learn = (history, over = {}) => rightSizedMemoryBytes(history, { repoId: 'r', lane: 'default', now: NOW, ...over });

test('memory: 1.5 x p90 wins, 1.15 x the highest peak wins, and tiny peaks give 512 MiB', () => {
  assert.deepEqual(learn(peakRows([1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1100])), { memoryBytes: 1500 * MIB, runs: 10 });
  assert.deepEqual(learn(peakRows([100, 100, 100, 100, 100, 100, 100, 100, 100, 2000])), { memoryBytes: Math.ceil(2000 * MIB * 1.15), runs: 10 });
  assert.deepEqual(learn(peakRows([1, 1, 1, 1, 1])), { memoryBytes: 512 * MIB, runs: 5 });
});

test('memory: 4 passes give null; failed, cancelled and signalled rows do not count', () => {
  const four = peakRows([1000, 1000, 1000, 1000]);
  assert.equal(learn(four), null);
  assert.equal(learn([...four, ...peakRows([1000], { exit: 1 })]), null);
  assert.equal(learn([...four, ...peakRows([1000], { cancelled: true })]), null);
  assert.equal(learn([...four, ...peakRows([1000], { signal: 'SIGKILL', exit: null })]), null);
  assert.equal(learn([...four, ...peakRows([1000])]).runs, 5);
});

test('memory: a row with both peaks uses the cgroup one; a row with only RSS counts', () => {
  const both = peakRows([2000, 2000, 2000, 2000], { observedCgroupMemoryPeakBytes: 1000 * MIB });
  assert.deepEqual(learn([...both, ...peakRows([1000])]), { memoryBytes: 1500 * MIB, runs: 5 });
});

test('memory: another repo and another lane are not samples; an ad-hoc lane uses its declared lane', () => {
  const four = peakRows([1000, 1000, 1000, 1000]);
  assert.equal(learn([...four, ...peakRows([1000], { repo: 'x' }), ...peakRows([1000], { lane: 'other' })]), null);
  assert.equal(learn(peakRows([1000, 1000, 1000, 1000, 1000], { lane: 'zirk812', configLane: 'default' })).memoryBytes, 1500 * MIB);
});

const pullRow = (runner, memoryBytes, over = {}) => ({
  repo: 'other', lane: 'x', startedAt: NOW - 2000, endedAt: NOW - 1000, exit: 0, executor: 'remote', transport: 'pull', runner, resources: { cpuCores: 2, memoryBytes }, ...over,
});
const own = (runner, memoryBytes, over = {}) => pullRow(runner, memoryBytes, { repo: 'r', lane: 'default', ...over });
const cap = (history, over = {}) => memoryCapBytes(history, { repoId: 'r', lane: 'default', declared: GIB, cpuCores: 2, remote: true, localBudget: null, pinned: false, now: NOW, ...over });

test('cap there: a larger reservation counts on a runner where this lane passed, and not on one where it never ran', () => {
  assert.equal(cap([own('a', 2 * GIB), pullRow('a', 8 * GIB), pullRow('b', 16 * GIB)]), 8 * GIB);
});

test('cap there: a local row and a push row are no proof', () => {
  const local = { executor: 'local', transport: 'local' };
  const push = { transport: undefined };
  assert.equal(cap([own('a', 2 * GIB), pullRow('a', 16 * GIB, local), pullRow('a', 16 * GIB, push)]), 2 * GIB);
  assert.equal(cap([own('a', 2 * GIB, push), pullRow('a', 8 * GIB)]), GIB, 'a lane that only ran on a runner by push proves no runner');
});

test('cap there: a failed run\'s reservation, and one 15 days old, do not count', () => {
  assert.equal(cap([own('a', 2 * GIB), pullRow('a', 16 * GIB, { exit: 1 }), pullRow('a', 16 * GIB, { endedAt: NOW - 15 * DAY, startedAt: NOW - 15 * DAY - 1000 })]), 2 * GIB);
});

test('cap there: a reservation proves nothing for a claim that needs more CPU than that run held', () => {
  // runner a held 16 GiB only at 2 cores; runner b held this lane at 8 cores but only 1 GiB
  const history = [own('a', 2 * GIB), pullRow('a', 16 * GIB), own('b', GIB, { resources: { cpuCores: 8, memoryBytes: GIB } })];
  assert.equal(cap(history, { cpuCores: 8 }), GIB);
  assert.equal(cap(history, { cpuCores: 2 }), 16 * GIB);
  assert.equal(cap([own('a', GIB), pullRow('a', 16 * GIB, { resources: { cpuCores: 8, memoryBytes: 16 * GIB }, grantedCpuCores: 2 })], { cpuCores: 8 }), GIB, 'an elastic run is judged by the cores it was granted');
});

test('cap: a lane that can run in both places gets the smaller; on a dispatch-only machine the cap there', () => {
  const history = [own('a', 2 * GIB), pullRow('a', 8 * GIB)];
  assert.equal(cap(history, { localBudget: 4 * GIB }), 4 * GIB);
  assert.equal(cap(history, { localBudget: 16 * GIB }), 8 * GIB);
  assert.equal(cap(history, { localBudget: null }), 8 * GIB);
});

test('cap: a run pinned to certain machines (--runner, --tag, --avoid-host, --class) is never raised', () => {
  assert.equal(cap([own('a', 2 * GIB), pullRow('a', 8 * GIB)], { pinned: true, localBudget: 16 * GIB }), GIB);
});

test('cap here: the budget, or the declared value when that is larger', () => {
  assert.equal(cap([], { remote: false, localBudget: 6 * GIB }), 6 * GIB);
  assert.equal(cap([], { remote: false, localBudget: 6 * GIB, declared: 10 * GIB }), 10 * GIB);
});

test('local budget: memory held outside the broker is never counted, broker leases are, and an active sim cap bounds it', () => {
  const host = { memoryBytes: 32 * GIB, availableMemoryBytes: 10 * GIB };
  const budget = (over = {}) => localMemoryBudgetBytes({ host, memoryReserveBytes: 2 * GIB, now: NOW, ...over });
  assert.equal(budget(), 8 * GIB);
  assert.equal(budget({ heldLeases: [{ observedMemoryBytes: 4 * GIB, observedAt: NOW - 1000 }] }), 12 * GIB);
  assert.equal(budget({ heldLeases: [{ observedMemoryBytes: 4 * GIB, observedAt: NOW - 60_000 }] }), 8 * GIB, 'a stale observation is not counted');
  assert.equal(budget({ host: { memoryBytes: 32 * GIB, availableMemoryBytes: 40 * GIB } }), 30 * GIB, 'never above the static budget');
  assert.equal(budget({ simCapBytes: 3 * GIB }), 3 * GIB);
});

const BIG_HOST = { LANE_BROKER_TEST_HOST_MEMORY: `${64 * GIB},${64 * GIB}` };
/** A lane declaring `declared` memory (cpu 1, so CPU right-sizing changes nothing) with 5 passing runs that peaked at `peak` bytes. */
async function memFixture({ declared, peak, lane = {}, global = {}, env = BIG_HOST }) {
  const f = await fixture({ lane: { weight: 1, cpuCores: 1, memoryBytes: declared, ...lane }, global, means: [0.5, 0.5, 0.5, 0.5, 0.5], over: { observedRssPeakBytes: peak } });
  Object.assign(f.env, env);
  return f;
}

test('lane run: history above the declared memory raises the reservation, stderr says so, and no declaredCpuCores is written', async () => {
  const f = await memFixture({ declared: GIB, peak: 2 * GIB });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stderr, /lane run: memory 1024MB -> 3072MB \(history, 5 runs\)/);
  const h = lastRow(f.history);
  assert.equal(h.resources.memoryBytes, 3 * GIB);
  assert.equal(h.declaredCpuCores, undefined, 'a change of memory alone is not a right-sized CPU');
});

test('lane run: a raise stops at the memory this machine can admit while memory outside the broker stays used', async () => {
  // 64 GiB total but only 4 GiB available and the default 2 GiB reserve: at most 2 GiB could ever be admitted here
  const f = await memFixture({ declared: GIB, peak: 2 * GIB, env: { LANE_BROKER_TEST_HOST_MEMORY: `${64 * GIB},${4 * GIB}` } });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stderr, /lane run: memory 1024MB -> 2048MB/);
  assert.equal(lastRow(f.history).resources.memoryBytes, 2 * GIB);
});

test('lane run: history far below the declared memory lowers the reservation', async () => {
  const f = await memFixture({ declared: 4 * GIB, peak: 100 * MIB });
  const r = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stderr, /lane run: memory 4096MB -> 512MB \(history, 5 runs\)/);
  assert.equal(lastRow(f.history).resources.memoryBytes, 512 * MIB);
});

test('lane run: --memory, rightSize false and rightSizeFromHistory false keep the declared memory', async () => {
  const explicit = await memFixture({ declared: 4 * GIB, peak: 100 * MIB });
  const r = await laneRun([...explicit.args.slice(0, 5), '--memory', '4GiB', ...explicit.args.slice(5)], { env: explicit.env, cwd: explicit.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.doesNotMatch(r.stderr, /lane run: memory/);
  assert.equal(lastRow(explicit.history).resources.memoryBytes, 4 * GIB);
  for (const f of [await memFixture({ declared: 4 * GIB, peak: 100 * MIB, lane: { rightSize: false } }), await memFixture({ declared: 4 * GIB, peak: 100 * MIB, global: { rightSizeFromHistory: false } })]) {
    const off = await laneRun(f.args, { env: f.env, cwd: f.repoDir });
    assert.equal(off.code, 0, off.stderr);
    assert.equal(lastRow(f.history).resources.memoryBytes, 4 * GIB);
  }
});

test('lane run inside lane run on the same key, declared 4 GiB and learned 1.5: the inner one runs', async () => {
  const f = await memFixture({ declared: 4 * GIB, peak: GIB });
  const inner = [process.execPath, BIN, 'run', '--repo', 'r', '--lane', 'default', '--', 'sh', '-c', 'echo inner-ran'];
  const r = await laneRun([...f.args.slice(0, 6), ...inner], { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /inner-ran/);
  assert.equal(lastRow(f.history).resources.memoryBytes, 1536 * MIB);
});

test('a nested --memory above the parent\'s reservation is still refused with 64', async () => {
  const f = await memFixture({ declared: 4 * GIB, peak: GIB });
  const inner = [process.execPath, BIN, 'run', '--repo', 'r', '--lane', 'default', '--memory', '8GiB', '--', 'true'];
  const r = await laneRun([...f.args.slice(0, 6), ...inner], { env: f.env, cwd: f.repoDir });
  assert.equal(r.code, 64, r.stderr);
});

test('a stale LANE_BROKER_LEASE neither lowers a fresh run to it nor stops learning', async () => {
  const f = await memFixture({ declared: 4 * GIB, peak: 100 * MIB });
  const r = await laneRun(f.args, { env: { ...f.env, LANE_BROKER_LEASE: 'no-such-lease', LANE_BROKER_KEY: f.key, LANE_BROKER_MEMORY_BYTES: String(GIB) }, cwd: f.repoDir });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(lastRow(f.history).resources.memoryBytes, 512 * MIB);
});
