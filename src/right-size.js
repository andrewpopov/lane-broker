import { classifyRow, percentile } from './estimates-history.js';
import { WINDOW_RUNS, WINDOW_MS } from './cpu-estimates.js';

/**
 * BRAIN-550: reserve a lane's CPU from what its finished runs actually used (their time-weighted mean cores), not
 * from its declared `cpuCores`. The target is ceil(p90 mean x headroom), within [floor, declared]; a lane with fewer than
 * RIGHT_SIZE_MIN_RUNS usable runs keeps its declaration. The sizing is `lane suggest`'s (BRAIN-361): a run granted less than it
 * requested is scaled back up to a requested-equivalent. A run counts once it has RIGHT_SIZE_MIN_SAMPLES heartbeat readings (BRAIN-552),
 * not a minimum duration: most ad-hoc runs are under two minutes, and the lanes that most need sizing down are exactly those.
 */
export const RIGHT_SIZE_MIN_RUNS = 5;
export const RIGHT_SIZE_HEADROOM = 1.2;
export const RIGHT_SIZE_MIN_SAMPLES = 3;

const rowTime = (r) => r.endedAt;

const inWindow = (r, now) => r && typeof r === 'object' && Number.isFinite(r.endedAt) && now - rowTime(r) <= WINDOW_MS;

/** The last WINDOW_RUNS rows of (repoId, lane) within WINDOW_MS, oldest first. An ad-hoc lane matches by the declared lane it inherited. */
function laneWindow(rows, { repoId, lane, now }) {
  return rows
    .filter((r) => inWindow(r, now) && r.repo === repoId && (r.configLane ?? r.lane) === lane)
    .sort((a, b) => rowTime(a) - rowTime(b))
    .slice(-WINDOW_RUNS);
}

/** What one finished run needed, as cores of the claim it was requested at; null when the run says nothing. */
function needOf(row) {
  if (classifyRow(row).kind === 'ignored' || !Number.isFinite(row.endedAt)) return null;
  if (!(row.observedCpu?.samples >= RIGHT_SIZE_MIN_SAMPLES)) return null;
  const mean = row.observedCpu?.mean;
  if (!Number.isFinite(mean) || mean < 0) return null;
  const requested = row.resources?.cpuCores;
  const granted = row.grantedCpuCores;
  return Number.isFinite(granted) && granted > 0 && Number.isFinite(requested) ? (mean / granted) * requested : mean;
}

/**
 * Pure: history rows -> `{ cpuCores, runs }`, the right-sized request for (repoId, lane) clamped to [floor, declared], or null
 * when history is too thin. `lane` is the declared lane name an ad-hoc lane inherited, else the lane itself.
 */
export function rightSizedCpuCores(rows, { repoId, lane, declared, floor = 1, now = Date.now() }) {
  const needs = laneWindow(rows, { repoId, lane, now })
    .map(needOf)
    .filter((n) => n !== null)
    .sort((a, b) => a - b);
  if (needs.length < RIGHT_SIZE_MIN_RUNS) return null;
  // the epsilon keeps an exact product (5 x 1.2) from ceiling to the next whole core
  const target = Math.ceil(percentile(needs, 0.9) * RIGHT_SIZE_HEADROOM - 1e-9);
  return { cpuCores: Math.min(declared, Math.max(floor, target)), runs: needs.length };
}

/**
 * PKG-716: reserve a lane's memory from the peaks its passing runs reached, up as well as down. The target is the larger of
 * MEMORY_P90_HEADROOM x the p90 peak and MEMORY_MAX_HEADROOM x the highest peak, at least MEMORY_FLOOR_BYTES, from at least
 * RIGHT_SIZE_MIN_RUNS passing runs. The caller bounds it by `memoryCapBytes`.
 */
export const MEMORY_FLOOR_BYTES = 512 * 1024 * 1024;
export const MEMORY_P90_HEADROOM = 1.5;
export const MEMORY_MAX_HEADROOM = 1.15;

const passed = (r) => r.exit === 0 && !r.signal && r.cancelled !== true;
const positive = (n) => Number.isFinite(n) && n > 0;

/** The memory one run peaked at: the cgroup peak, else the RSS peak; null when the row has neither. */
export function memoryPeakOf(row) {
  if (positive(row.observedCgroupMemoryPeakBytes)) return row.observedCgroupMemoryPeakBytes;
  return positive(row.observedRssPeakBytes) ? row.observedRssPeakBytes : null;
}

/** Pure: history rows -> `{ memoryBytes, runs }` for (repoId, lane), or null under RIGHT_SIZE_MIN_RUNS passing runs with a peak. */
export function rightSizedMemoryBytes(rows, { repoId, lane, now = Date.now() }) {
  const peaks = laneWindow(rows, { repoId, lane, now })
    .filter(passed)
    .map(memoryPeakOf)
    .filter((p) => p !== null)
    .sort((a, b) => a - b);
  if (peaks.length < RIGHT_SIZE_MIN_RUNS) return null;
  const target = Math.max(percentile(peaks, 0.9) * MEMORY_P90_HEADROOM, peaks[peaks.length - 1] * MEMORY_MAX_HEADROOM);
  return { memoryBytes: Math.max(MEMORY_FLOOR_BYTES, Math.ceil(target)), runs: peaks.length };
}

const cpuHeldBy = (r) => (positive(r.grantedCpuCores) ? r.grantedCpuCores : r.resources?.cpuCores);

/**
 * The largest reservation a passing pull-queue run held in the window on a runner where (repoId, lane) also passed a pull-queue run,
 * counting only runs that held at least `cpuCores` at the same time: the queue places CPU and memory on one runner together. 0 when none.
 */
function provenRemoteBytes(rows, { repoId, lane, cpuCores, now }) {
  const proof = rows.filter((r) => inWindow(r, now) && r.transport === 'pull' && typeof r.runner === 'string' && r.runner !== '' && passed(r));
  const laneRunners = new Set(proof.filter((r) => r.repo === repoId && (r.configLane ?? r.lane) === lane).map((r) => r.runner));
  return proof
    .filter((r) => laneRunners.has(r.runner) && positive(r.resources?.memoryBytes) && cpuHeldBy(r) >= cpuCores)
    .reduce((most, r) => Math.max(most, r.resources.memoryBytes), 0);
}

/**
 * Pure: the most a learned memory reservation may be, never below `declared`. `remote`: the lane can go to a runner, where a
 * reservation is proven by `provenRemoteBytes`. `localBudget`: what this machine could ever admit (null when it only dispatches).
 * A lane that can run in both places gets the smaller limit, since a remote ticket may fall back here. `pinned` (a run that asks
 * for certain machines) is never raised: its proof may come from a machine it excludes.
 */
export function memoryCapBytes(rows, { repoId, lane, declared, cpuCores, remote, localBudget, pinned, now = Date.now() }) {
  if (pinned) return declared;
  const limits = [];
  if (remote) limits.push(provenRemoteBytes(rows, { repoId, lane, cpuCores, now }));
  if (localBudget !== null && localBudget !== undefined) limits.push(localBudget);
  return limits.length === 0 ? declared : Math.max(declared, Math.min(...limits));
}

/**
 * Pure: the most memory a claim could ever be admitted with here once the broker's own leases drain (BRAIN-653's
 * probeAdmissibleMemoryBytes): the static budget, bounded by what is available plus what live leases observably hold, minus the
 * reserve, so memory held outside the broker never counts. `simCapBytes` bounds a sim lane under active class caps.
 */
export function localMemoryBudgetBytes({ host, memoryReserveBytes, heldLeases = [], simCapBytes = null, now = Date.now() }) {
  const reserve = Number.isFinite(memoryReserveBytes) ? memoryReserveBytes : 0;
  const fresh = (l) => Number.isFinite(l?.observedMemoryBytes) && Number.isFinite(l.observedAt) && now - l.observedAt <= 30_000;
  const brokerHeld = heldLeases.reduce((sum, l) => sum + (fresh(l) ? l.observedMemoryBytes : 0), 0);
  const admissible = Number.isFinite(host.availableMemoryBytes) ? Math.max(0, host.availableMemoryBytes + brokerHeld - reserve) : 0;
  const budget = Math.min(Math.max(0, host.memoryBytes - reserve), admissible);
  return Number.isFinite(simCapBytes) ? Math.min(budget, simCapBytes) : budget;
}
