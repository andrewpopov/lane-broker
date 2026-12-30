import { classifyRow, percentile } from './estimates-history.js';
import { WINDOW_RUNS, WINDOW_MS, runPeakCores } from './cpu-estimates.js';
import { admissibleMemoryBytes, resolveTicketResources } from './resources.js';
import { MEMORY_KILLED_REASON } from './reasons.js';
import { MEMORY_RETRY_FACTOR } from './memory-kill.js';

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
  const needs = rows
    .filter((r) => r && typeof r === 'object' && r.repo === repoId && (r.configLane ?? r.lane) === lane && Number.isFinite(r.endedAt) && now - rowTime(r) <= WINDOW_MS)
    .sort((a, b) => rowTime(a) - rowTime(b))
    .slice(-WINDOW_RUNS)
    .map(needOf)
    .filter((n) => n !== null)
    .sort((a, b) => a - b);
  if (needs.length < RIGHT_SIZE_MIN_RUNS) return null;
  // the epsilon keeps an exact product (5 x 1.2) from ceiling to the next whole core
  const target = Math.ceil(percentile(needs, 0.9) * RIGHT_SIZE_HEADROOM - 1e-9);
  return { cpuCores: Math.min(declared, Math.max(floor, target)), runs: needs.length };
}

/**
 * PKG-716: memory a lane reserves from the cgroup peaks of its own passing runs ON THIS MACHINE. The figure is
 * RIGHT_SIZE_MEMORY_FACTOR x the highest peak of the last WINDOW_RUNS samples in WINDOW_MS, at least MIN_LEARNED_MEMORY_BYTES, and
 * only from RIGHT_SIZE_MIN_RUNS samples. A sample is a passing local run with a cgroup peak and RIGHT_SIZE_MIN_SAMPLES readings; RSS never counts.
 */
export const RIGHT_SIZE_MEMORY_FACTOR = 1.15;
export const MIN_LEARNED_MEMORY_BYTES = 512 * 1024 ** 2;
const GROUP_REAPED_REASON = 'leader-exited-group-reaped';

export const memoryNeedKey = (repo, lane) => `${repo}\0${lane}`;

const passed = (r) => r.exit === 0 && !r.signal && r.cancelled !== true;
const cgroupPeakOf = (r) => (Number.isFinite(r.observedCgroupMemoryPeakBytes) && r.observedCgroupMemoryPeakBytes > 0 ? r.observedCgroupMemoryPeakBytes : null);
const killedWithoutPeak = (r) => (r.signal === 'SIGKILL' || r.exit === 137 || r.reason === GROUP_REAPED_REASON || r.reason === MEMORY_KILLED_REASON) && cgroupPeakOf(r) === null;

/**
 * Pure: history rows -> Map<memoryNeedKey(repo, configLane ?? lane), { bytes, failedPeak }>. `bytes` is the learned figure, null below
 * RIGHT_SIZE_MIN_RUNS samples. `failedPeak` is the highest cgroup peak of a run in the window that did not pass and was not cancelled;
 * Infinity when such a run was killed (SIGKILL, exit 137, its group reaped or `memory-killed`) and kept no cgroup peak (PKG-715); else 0.
 * `killFloor` (PKG-719) is the largest MEMORY_RETRY_FACTOR x cgroup peak of a `memory-killed` run in the window, else 0; an RSS peak never counts.
 */
export function memoryNeeds(rows, { now = Date.now() } = {}) {
  const groups = new Map();
  for (const r of rows) {
    if (!r || typeof r !== 'object' || !r.repo || !r.lane || (r.executor ?? 'local') !== 'local') continue;
    if (!Number.isFinite(r.endedAt) || now - r.endedAt > WINDOW_MS) continue;
    const key = memoryNeedKey(r.repo, r.configLane ?? r.lane);
    const group = groups.get(key) ?? { samples: [], failedPeak: 0, killFloor: 0 };
    groups.set(key, group);
    if (passed(r)) {
      if (cgroupPeakOf(r) !== null && r.observedCpu?.samples >= RIGHT_SIZE_MIN_SAMPLES) group.samples.push({ endedAt: r.endedAt, peak: r.observedCgroupMemoryPeakBytes });
    } else if (r.cancelled !== true) {
      group.failedPeak = Math.max(group.failedPeak, killedWithoutPeak(r) ? Infinity : cgroupPeakOf(r) ?? 0);
      if (r.reason === MEMORY_KILLED_REASON && cgroupPeakOf(r) !== null) group.killFloor = Math.max(group.killFloor, Math.ceil(MEMORY_RETRY_FACTOR * cgroupPeakOf(r)));
    }
  }
  const out = new Map();
  for (const [key, { samples, failedPeak, killFloor }] of groups) {
    const recent = samples.sort((a, b) => a.endedAt - b.endedAt).slice(-WINDOW_RUNS);
    const peak = recent.reduce((max, s) => Math.max(max, s.peak), 0);
    const bytes = recent.length >= RIGHT_SIZE_MIN_RUNS ? Math.max(MIN_LEARNED_MEMORY_BYTES, Math.ceil(peak * RIGHT_SIZE_MEMORY_FACTOR)) : null;
    if (bytes !== null || failedPeak > 0) out.set(key, { bytes, failedPeak, killFloor });
  }
  return out;
}

/**
 * PKG-735: Pure: history rows -> Map<memoryNeedKey(repo, configLane ?? lane), cores>, a lane's usual processor use ON THIS MACHINE: the p90 of the
 * mean cores of its last WINDOW_RUNS counted runs in WINDOW_MS, from RIGHT_SIZE_MIN_RUNS of them. A run counts when `runPeakCores` accepts it
 * (completed, local, granted all it requested), its row says where it ran (`ranOn`; an older row may hide a pull grant) and it has
 * RIGHT_SIZE_MIN_SAMPLES readings; the others are left out BEFORE the last runs are taken.
 */
export function usualCpuCores(rows, { now = Date.now() } = {}) {
  const groups = new Map();
  for (const r of rows) {
    if (!r || typeof r !== 'object' || !Number.isFinite(r.endedAt) || r.endedAt < now - WINDOW_MS) continue;
    const { samples, mean } = r.observedCpu ?? {};
    if (!r.ranOn || runPeakCores(r) === null || !(samples >= RIGHT_SIZE_MIN_SAMPLES)) continue;
    if (!Number.isFinite(mean) || mean < 0) continue;
    const key = memoryNeedKey(r.repo, r.configLane ?? r.lane);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push({ endedAt: r.endedAt, mean });
  }
  const out = new Map();
  for (const [key, runs] of groups) {
    const recent = runs.sort((a, b) => a.endedAt - b.endedAt).slice(-WINDOW_RUNS);
    if (recent.length >= RIGHT_SIZE_MIN_RUNS) out.set(key, percentile(recent.map((r) => r.mean).sort((a, b) => a - b), 0.9));
  }
  return out;
}

/**
 * Pure: the memory a lease holds for a learned ticket. `declared` without a learned figure; a lane that failed above its figure keeps at least
 * `declared`. A smaller figure applies; a larger one only up to `admissible` (the room nobody here has asked for), never below `declared`,
 * and not at all when `admissible` is unknown. PKG-719: never below the lane's `killFloor`, nor below `declared` when only that floor was learned.
 */
export function learnedMemoryBytes({ need, declared, admissible }) {
  const killFloor = need?.killFloor ?? 0;
  if (!Number.isFinite(need?.bytes) && !(killFloor > 0)) return declared;
  const learned = Math.max(Number.isFinite(need.bytes) ? (need.failedPeak > need.bytes ? Math.max(need.bytes, declared) : need.bytes) : declared, killFloor);
  if (learned <= declared) return learned;
  return Number.isFinite(admissible) ? Math.max(declared, Math.min(learned, Math.floor(admissible))) : declared;
}

/**
 * Pure: the memory of a learned ticket at its lease write, as `{ declared, learned, granted }`, or null when this machine learned nothing for
 * its lane. `others` are the held leases and every other ticket in this machine's queue, each at its own memory, so a raise takes only room
 * nobody here has asked for.
 */
export function memoryGrant({ ticket, cfg, needs, memoryInfo, others, now = Date.now() }) {
  const need = needs.get(memoryNeedKey(ticket.repoId, ticket.configLane ?? ticket.lane));
  const top = Math.max(Number.isFinite(need?.bytes) ? need.bytes : 0, need?.killFloor ?? 0);
  if (!(top > 0)) return null;
  const declared = resolveTicketResources({ weight: ticket.weight, memoryBytes: ticket.resources?.memoryBytes, defaultMemoryBytesPerWeight: cfg.defaultMemoryBytesPerWeight }).memoryBytes;
  const admissible = top > declared ? admissibleMemoryBytes({ memoryInfo, heldLeases: others, cfg, now }) : null;
  return { declared, learned: top, granted: learnedMemoryBytes({ need, declared, admissible }) };
}

/**
 * Pure: whether a ticket's memory may be learned where it runs: the global and the lane's switch are on, the run is not exclusive, and
 * the ticket's memory is the lane's own declared figure (at the lane's weight, not a `--weight`), not one someone chose.
 */
export function learnsMemory({ cfg, resolved, exclusive, memoryBytes, memoryRetry }) {
  if (memoryRetry || !cfg.rightSizeFromHistory || resolved.rightSize === false || exclusive) return false;
  const own = resolveTicketResources({ weight: resolved.weight, memoryBytes: resolved.memoryBytes ?? undefined, defaultMemoryBytesPerWeight: cfg.defaultMemoryBytesPerWeight }).memoryBytes;
  return memoryBytes === own;
}
