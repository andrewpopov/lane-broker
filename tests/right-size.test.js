import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { rightSizedCpuCores } from '../src/right-size.js';
import { childEnv } from '../src/supervisor.js';
import { collectStatus, renderStatusText } from '../src/status.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { writeLease, LEASE_STATE } from '../src/lease.js';
import { bootId } from '../src/state.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';

const REPO_PR_LANE = JSON.parse(fs.readFileSync(new URL('../.lane-broker.json', import.meta.url), 'utf8')).lanes.pr;

// BRAIN-550: a lane's CPU request follows what its finished runs used, within [floor, declared].

const NOW = 1_800_000_000_000;
const row = (mean, i, over = {}) => ({
  ranOn: { host: 'h', transport: 'local', ticket: `t${i}` },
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
async function fixture({ lane = { weight: 1, cpuCores: 4 }, global = {}, means = [1.5, 1.5, 1.5, 1.5, 1.5, 1.0] } = {}) {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 8, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, ...global });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: lane } });
  const args = ['run', '--repo', 'r', '--lane', 'default', '--', 'sh', '-c', 'echo "grant=$LANE_BROKER_CPU_CORES"'];
  const probe = await laneRun(args, { env, cwd: repoDir });
  assert.equal(probe.code, 0, probe.stderr);
  const history = path.join(state, 'history.jsonl');
  const repoId = JSON.parse(fs.readFileSync(history, 'utf8').trim().split('\n').pop()).repo;
  const now = Date.now();
  const seeded = means.map((m, i) => JSON.stringify(row(m, i, { repo: repoId, endedAt: now - 1000 - i, startedAt: now - 400_000 - i })));
  fs.writeFileSync(history, `${seeded.join('\n')}\n`);
  return { args, env, repoDir, history, state };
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

// PKG-716: a lane's memory reservation learned from the cgroup peaks of its own passing runs on this machine.
const RS = 'right-size.js';
const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
const mrow = (peak, i, over = {}) => ({
  repo: 'r', lane: 'default', startedAt: NOW - 400_000 - i * 1000, endedAt: NOW - 100_000 - i * 1000, runMs: 300_000,
  exit: 0, signal: null, observedCpu: { peak: 1, mean: 0.5, samples: 10 }, observedCgroupMemoryPeakBytes: peak, ...over,
});
const mrows = (peaks, over) => peaks.map((p, i) => mrow(p, i, over));
async function needOf(load, history, lane = 'default') {
  const { memoryNeeds, memoryNeedKey } = await load(RS);
  return memoryNeeds(history, { now: NOW }).get(memoryNeedKey('r', lane));
}
const bytesOf = async (load, history, lane) => (await needOf(load, history, lane))?.bytes ?? null;

async function figureScenario(load) {
  assert.equal(await bytesOf(load, mrows([GIB, 2 * GIB, 4 * GIB, 3 * GIB, 2 * GIB])), Math.ceil(4 * GIB * 1.15), '1.15 x the highest peak');
  assert.equal(await bytesOf(load, mrows([100 * MIB, 100 * MIB, 100 * MIB, 100 * MIB, 100 * MIB])), 512 * MIB, 'never below 512 MiB');
  assert.equal(await bytesOf(load, mrows([GIB, GIB, GIB, GIB])), null, '4 samples learn nothing');
}

test('PKG-716: the learned memory is 1.15 x the highest peak, at least 512 MiB, from 5 samples', () => figureScenario(realSrc));
test('canary: dropping the factor fails the figure test', () => assertCanaryFails(RS, ['Math.ceil(peak * RIGHT_SIZE_MEMORY_FACTOR)', 'Math.ceil(peak)'], figureScenario));
test('canary: dropping the floor fails the figure test', () => assertCanaryFails(RS, ['MIN_LEARNED_MEMORY_BYTES, Math.ceil', '0, Math.ceil'], figureScenario));
test('canary: dropping the run count fails the figure test', () => assertCanaryFails(RS, ['recent.length >= RIGHT_SIZE_MIN_RUNS ?', 'recent.length >= 1 ?'], figureScenario));

const NOT_SAMPLES = {
  failed: { exit: 1 },
  signalled: { exit: null, signal: 'SIGTERM' },
  cancelled: { cancelled: true },
  remote: { executor: 'remote' },
  '15 days old': { endedAt: NOW - 15 * 24 * 3600 * 1000 },
  'RSS only': { observedCgroupMemoryPeakBytes: undefined, observedRssPeakBytes: GIB },
  '2 readings': { observedCpu: { peak: 1, mean: 0.5, samples: 2 } },
};

async function filterScenario(load) {
  for (const [name, over] of Object.entries(NOT_SAMPLES)) {
    assert.equal(await bytesOf(load, [...mrows([GIB, GIB, GIB, GIB]), mrow(GIB, 9, over)]), null, `a ${name} row is no sample`);
  }
}

test('PKG-716: failed, signalled, cancelled, remote, old, RSS-only and 2-reading rows are no samples', () => filterScenario(realSrc));
test('canary: counting failed runs fails the filter test', () => assertCanaryFails(RS, ['const passed = (r) => r.exit === 0 && ', 'const passed = (r) => '], filterScenario));
test('canary: counting remote runs fails the filter test', () => assertCanaryFails(RS, [" || (r.executor ?? 'local') !== 'local'", ''], filterScenario));
test('canary: counting old runs fails the filter test', () => assertCanaryFails(RS, ['now - r.endedAt > WINDOW_MS', 'false'], filterScenario));
test('canary: counting runs with 2 readings fails the filter test', () => assertCanaryFails(RS, ['r.observedCpu?.samples >= RIGHT_SIZE_MIN_SAMPLES', 'true'], filterScenario));

test('PKG-716: an ad-hoc lane learns under its declared lane; another repo or lane does not count', async () => {
  assert.equal(await bytesOf(realSrc, mrows([GIB, GIB, GIB, GIB, GIB], { lane: 'zirk812', configLane: 'default' })), Math.ceil(GIB * 1.15));
  const noise = [...mrows([GIB, GIB, GIB, GIB]), mrow(GIB, 5, { repo: 'x' }), mrow(GIB, 6, { lane: 'other' })];
  assert.equal(await bytesOf(realSrc, noise), null);
});

async function failedScenario(load) {
  const { learnedMemoryBytes } = await load(RS);
  const declared = 4 * GIB;
  const learn = async (extra) => learnedMemoryBytes({ need: await needOf(load, [...mrows([GIB, GIB, GIB, GIB, GIB]), ...extra]), declared, admissible: null });
  assert.equal(await learn([]), Math.ceil(GIB * 1.15), 'passing runs alone lower it');
  assert.equal(await learn([mrow(2 * GIB, 9, { exit: 1 })]), declared, 'a failed run that peaked above the figure keeps the declared one');
  assert.equal(await learn([mrow(2 * GIB, 9, { exit: 1, cancelled: true })]), Math.ceil(GIB * 1.15), 'a cancelled one does not');
}

test('PKG-716: a lane that failed above its learned figure keeps the declared one; a cancelled run does not count', () => failedScenario(realSrc));
test('canary: dropping failedPeak fails the failed-run test', () => assertCanaryFails(RS, ['need.failedPeak > need.bytes ? Math.max(need.bytes, declared) : need.bytes', 'need.bytes'], failedScenario));
test('canary: counting cancelled runs fails the failed-run test', () => assertCanaryFails(RS, ['} else if (r.cancelled !== true) {', '} else {'], failedScenario));

// PKG-715: a run the kernel killed keeps no peak, so only its end shows it.
async function killedScenario(load) {
  const { learnedMemoryBytes } = await load(RS);
  const declared = 4 * GIB;
  const lowered = Math.ceil(GIB * 1.15);
  const learn = async (extra) => learnedMemoryBytes({ need: await needOf(load, [...mrows([GIB, GIB, GIB, GIB, GIB]), ...extra]), declared, admissible: null });
  const noPeak = { observedCgroupMemoryPeakBytes: undefined };
  assert.equal(await learn([mrow(0, 9, { ...noPeak, exit: null, signal: 'SIGKILL' })]), declared, 'killed by SIGKILL without a peak');
  assert.equal(await learn([mrow(0, 9, { ...noPeak, exit: 137 })]), declared, 'exit 137 without a peak');
  assert.equal(await learn([mrow(0, 9, { ...noPeak, exit: 1, reason: 'leader-exited-group-reaped' })]), declared, 'its group reaped without a peak');
  assert.equal(await learn([mrow(0, 9, { ...noPeak, exit: 1 })]), lowered, 'an ordinary failed run without a peak does not mark the lane');
  assert.equal(await learn([mrow(0, 9, { ...noPeak, exit: null, signal: 'SIGKILL', cancelled: true })]), lowered, 'a cancelled one does not either');
}

test('PKG-715: a run killed without a peak keeps the declared figure; an ordinary failure or a cancel does not', () => killedScenario(realSrc));
test('canary: counting only runs with a peak fails the killed-run test', () => assertCanaryFails(RS, ['killedWithoutPeak(r) ? Infinity : cgroupPeakOf(r) ?? 0', 'cgroupPeakOf(r) ?? 0'], killedScenario));
test('canary: marking every failed run without a peak fails the killed-run test', () => assertCanaryFails(RS,
  ["(r.signal === 'SIGKILL' || r.exit === 137 || r.reason === GROUP_REAPED_REASON || r.reason === MEMORY_KILLED_REASON) && cgroupPeakOf(r) === null", 'cgroupPeakOf(r) === null'], killedScenario));

async function raiseScenario(load) {
  const { learnedMemoryBytes } = await load(RS);
  const need = { bytes: 8 * GIB, failedPeak: 0 };
  const declared = 4 * GIB;
  assert.equal(learnedMemoryBytes({ need, declared, admissible: 5 * GIB }), 5 * GIB, 'a raise stops at the room left');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: 10 * GIB }), 8 * GIB, 'and takes no more than learned');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: 2 * GIB }), declared, 'never below the declared figure');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: null }), declared, 'unknown room raises nothing');
  assert.equal(learnedMemoryBytes({ need: { bytes: GIB, failedPeak: 0 }, declared, admissible: null }), GIB, 'a smaller figure always applies');
  assert.equal(learnedMemoryBytes({ need: undefined, declared, admissible: 10 * GIB }), declared, 'nothing learned: declared');
}

test('PKG-716: a raise stops at the room left, never below declared, and not at all with the room unknown', () => raiseScenario(realSrc));
test('canary: a raise without the room cap fails the raise test', () => assertCanaryFails(RS, ['Math.max(declared, Math.min(learned, Math.floor(admissible)))', 'Math.max(declared, learned)'], raiseScenario));
test('canary: a raise without the declared floor fails the raise test', () => assertCanaryFails(RS, ['Math.max(declared, Math.min(learned, Math.floor(admissible)))', 'Math.min(learned, Math.floor(admissible))'], raiseScenario));

// PKG-719: after a memory kill on this machine the lane holds at least 1.5 x that run's cgroup peak, as far as the room allows.
async function killFloorScenario(load) {
  const { learnedMemoryBytes } = await load(RS);
  const declared = 4 * GIB;
  const need = await needOf(load, [...mrows([GIB, GIB]), mrow(4 * GIB, 9, { exit: 1, reason: 'memory-killed' })]);
  assert.equal(need.killFloor, 6 * GIB, '1.5 x the cgroup peak of the killed run');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: 10 * GIB }), 6 * GIB, 'with room, the floor, from fewer than 5 runs');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: 5 * GIB }), 5 * GIB, 'as far as the room allows');
  assert.equal(learnedMemoryBytes({ need, declared, admissible: null }), declared, 'with no room known, the declared figure');
}

test('PKG-719: a memory kill with a 4 GiB cgroup peak raises a declared 4 GiB lane to 6 GiB with room, and keeps 4 GiB with none', () => killFloorScenario(realSrc));
test('canary: needing 5 runs before the floor fails the kill-floor test', () => assertCanaryFails(RS,
  ['if (!Number.isFinite(need?.bytes) && !(killFloor > 0)) return declared;', 'if (!Number.isFinite(need?.bytes)) return declared;'], killFloorScenario));

async function floorBelowScenario(load) {
  const { learnedMemoryBytes } = await load(RS);
  assert.equal(learnedMemoryBytes({ need: { bytes: null, failedPeak: 2 * GIB, killFloor: 3 * GIB }, declared: 4 * GIB, admissible: null }), 4 * GIB, 'a floor below declared, nothing else learned');
  assert.equal(learnedMemoryBytes({ need: { bytes: GIB, failedPeak: 0, killFloor: 3 * GIB }, declared: 4 * GIB, admissible: null }), 3 * GIB, 'a smaller learned figure stops at the floor');
}

test('PKG-719: a floor below declared never lowers a lane with no learned figure', () => floorBelowScenario(realSrc));
test('canary: the floor alone fails the floor-below test', () => assertCanaryFails(RS, [': declared, killFloor);', ': 0, killFloor);'], floorBelowScenario));

async function floorSourceScenario(load) {
  const rssOnly = await needOf(load, [mrow(undefined, 9, { exit: 1, reason: 'memory-killed', observedRssPeakBytes: 4 * GIB })]);
  assert.equal(rssOnly.killFloor, 0, 'an RSS peak never sets the floor');
  const { memoryGrant, memoryNeedKey } = await load(RS);
  const needs = new Map([[memoryNeedKey('r', 'default'), { bytes: null, failedPeak: 0, killFloor: 3 * GIB }]]);
  const ticket = { repoId: 'r', lane: 'default', weight: 1, resources: { memoryBytes: 4 * GIB } };
  const grant = memoryGrant({ ticket, cfg: { defaultMemoryBytesPerWeight: GIB }, needs, memoryInfo: null, others: [] });
  assert.deepEqual(grant, { declared: 4 * GIB, learned: 3 * GIB, granted: 4 * GIB }, 'a lane with only a floor has a grant');
}

test('PKG-719: a killed run with only an RSS peak sets no floor, and memoryGrant with only a floor is not null', () => floorSourceScenario(realSrc));
test('canary: an RSS peak as the floor fails the floor-source test', () => assertCanaryFails(RS,
  ['if (r.reason === MEMORY_KILLED_REASON && cgroupPeakOf(r) !== null) group.killFloor = Math.max(group.killFloor, Math.ceil(MEMORY_RETRY_FACTOR * cgroupPeakOf(r)));',
    'if (r.reason === MEMORY_KILLED_REASON) group.killFloor = Math.max(group.killFloor, Math.ceil(MEMORY_RETRY_FACTOR * (cgroupPeakOf(r) ?? r.observedRssPeakBytes)));'], floorSourceScenario));
test('canary: the old null check fails the floor-source test', () => assertCanaryFails(RS, ['if (!(top > 0)) return null;', 'if (!Number.isFinite(need?.bytes)) return null;'], floorSourceScenario));

async function learnsScenario(load) {
  const { learnsMemory } = await load(RS);
  const cfg = { rightSizeFromHistory: true, defaultMemoryBytesPerWeight: GIB };
  const lane = { weight: 1, memoryBytes: 4 * GIB, rightSize: true };
  const learns = (over = {}) => learnsMemory({ cfg, resolved: lane, exclusive: false, memoryBytes: 4 * GIB, ...over });
  assert.equal(learns(), true, "the lane's own declared memory, also when a runner passes it as an override equal to the snapshot's lane");
  assert.equal(learns({ resolved: { ...lane, rightSize: false } }), false, 'rightSize: false');
  assert.equal(learns({ cfg: { ...cfg, rightSizeFromHistory: false } }), false, 'the global switch');
  assert.equal(learns({ exclusive: true }), false, 'an exclusive run');
  assert.equal(learns({ memoryBytes: 6 * GIB }), false, 'a memory someone chose');
  assert.equal(learns({ resolved: { weight: 1, memoryBytes: null, rightSize: true }, memoryBytes: 4 * GIB }), false, 'a weight-1 lane run with --weight 4');
  const half = { weight: 0.5, memoryBytes: null, rightSize: true };
  assert.equal(learns({ resolved: half, memoryBytes: GIB }), true, 'a weight-0.5 lane with no memory declares 1 GiB');
  assert.equal(learns({ resolved: half, memoryBytes: 512 * MIB }), false, 'and --memory 512 MiB is chosen');
}

test("PKG-716: learnsMemory only for the lane's own declared memory, with both switches on and no exclusive", () => learnsScenario(realSrc));
test('canary: ignoring rightSize fails the learns test', () => assertCanaryFails(RS, [' || resolved.rightSize === false', ''], learnsScenario));
test('canary: ignoring the global switch fails the learns test', () => assertCanaryFails(RS, ['!cfg.rightSizeFromHistory || ', ''], learnsScenario));
test('canary: learning an exclusive run fails the learns test', () => assertCanaryFails(RS, [' || exclusive) return false;', ') return false;'], learnsScenario));
test('canary: treating every memory as declared fails the learns test', () => assertCanaryFails(RS, ['return memoryBytes === own;', 'return true;'], learnsScenario));
test('canary: the lane memory without the weight floor fails the learns test', () => assertCanaryFails(RS,
  ['resolveTicketResources({ weight: resolved.weight, memoryBytes: resolved.memoryBytes ?? undefined, defaultMemoryBytesPerWeight: cfg.defaultMemoryBytesPerWeight }).memoryBytes',
    '(resolved.memoryBytes ?? (Number(resolved.weight) || 1) * cfg.defaultMemoryBytesPerWeight)'], learnsScenario));

// PKG-735: a lane's usual processor use on this machine, the p90 of the mean cores of its last 50 counted runs.
async function usualOf(load, history, lane = 'default') {
  const { usualCpuCores, memoryNeedKey } = await load(RS);
  return usualCpuCores(history, { now: NOW }).get(memoryNeedKey('r', lane));
}
const series = (mean, n, from, over = {}) => Array.from({ length: n }, (_, k) => row(mean, from + k, over));

async function lastCountedScenario(load) {
  assert.equal(await usualOf(load, [...series(3, 5, 50), ...series(1, 50, 0, { cancelled: true })]), 3, '50 newer cancelled runs are left out before the last 50 are taken');
  assert.equal(await usualOf(load, [...series(4, 10, 50), ...series(2, 50, 0)]), 2, 'only the last 50 counted runs');
}

test('5: the usual use comes from the last 50 runs that count, the others left out first', () => lastCountedScenario(realSrc));
test('canary 5: taking the last 50 rows before the filter fails test 5', () => assertCanaryFails(RS,
  ["  for (const r of rows) {\n    if (!r || typeof r !== 'object' || !Number.isFinite(r.endedAt) || r.endedAt < now - WINDOW_MS) continue;",
    "  for (const r of rows.slice().sort((a, b) => a.endedAt - b.endedAt).slice(-WINDOW_RUNS)) {\n    if (!r || typeof r !== 'object' || !Number.isFinite(r.endedAt) || r.endedAt < now - WINDOW_MS) continue;"], lastCountedScenario));
test('canary 5: no last 50 at all fails test 5', () => assertCanaryFails(RS,
  ['const recent = runs.sort((a, b) => a.endedAt - b.endedAt).slice(-WINDOW_RUNS);', 'const recent = runs;'], lastCountedScenario));

async function p90Scenario(load) {
  assert.equal(await usualOf(load, [...series(2, 9, 1), ...series(4, 1, 0)]), 2, 'nine runs at 2 and one at 4: the p90 of the means is 2, not a peak (3)');
}

test('9: the usual use is the p90 of the runs\' mean cores', () => p90Scenario(realSrc));
test('canary 9: using the peak fails test 9', () => assertCanaryFails(RS,
  ['groups.get(key).push({ endedAt: r.endedAt, mean });', 'groups.get(key).push({ endedAt: r.endedAt, mean: r.observedCpu.peak });'], p90Scenario));
test('canary 9: using the highest fails test 9', () => assertCanaryFails(RS,
  ['.sort((a, b) => a - b), 0.9));', '.sort((a, b) => a - b), 1));'], p90Scenario));

test('10: failed, remote, 15-day-old, 2-reading and partly granted runs do not count, nor another repo\'s', async () => {
  const good = series(3, 4, 1);
  assert.equal(await usualOf(realSrc, [...good, row(3, 0)]), 3, 'five counted runs give a figure');
  const bad = {
    failed: row(3, 0, { exit: 1 }),
    remote: row(3, 0, { executor: 'remote' }),
    old: row(3, 0, { startedAt: NOW - 15 * 24 * 3600 * 1000 - 300_000, endedAt: NOW - 15 * 24 * 3600 * 1000 }),
    'two readings': row(3, 0, { observedCpu: { peak: 4, mean: 3, samples: 2 } }),
    'partly granted': row(3, 0, { grantedCpuCores: 2 }),
    'another repo': row(3, 0, { repo: 'x' }),
  };
  for (const [name, r] of Object.entries(bad)) assert.equal(await usualOf(realSrc, [...good, r]), undefined, `${name}: does not count`);
});
