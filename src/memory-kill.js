import { sanitizeRssPeak } from './observed.js';
import { MEMORY_KILLED_REASON } from './reasons.js';

const mib = (bytes) => `${Math.round(bytes / 2 ** 20)} MiB`;

/**
 * The memory a finished run used: the sampled process-tree RSS peak from the lease, and the higher of the lease's cgroup peak and one
 * last sample of the scope. `memoryPeak` is a `scopeMemoryPeakTracker`. No file access of its own.
 */
export function withObservedMemory(result, { lease, memoryPeak }) {
  let out = result;
  const rssPeak = sanitizeRssPeak(lease?.observedRssPeakBytes);
  if (rssPeak !== undefined) out = { ...out, observedRssPeakBytes: rssPeak };
  const leasePeak = sanitizeRssPeak(lease?.observedCgroupMemoryPeakBytes);
  const exitPeak = memoryPeak?.sample() ?? null;
  const cgroupPeak = leasePeak === undefined ? (exitPeak ?? undefined) : Math.max(leasePeak, exitPeak ?? 0);
  if (cgroupPeak !== undefined) out = { ...out, observedCgroupMemoryPeakBytes: cgroupPeak };
  return out;
}

/**
 * PKG-715: a run that failed after the kernel killed one of its processes for memory (the scope's `memory.events` counted an
 * `oom_kill`) settles as `memory-killed` with its peak, the cgroup peak else the RSS peak. Any process of the run counts, a helper
 * too. Its exit code is kept. A pass, a cancel, an error or a result that already has a reason is returned unchanged, and so is a run
 * with no proof (no readable `memory.events`, as on macOS or once the scope is gone) or no finite peak. `write` gets one line.
 */
export function settleMemoryKill(result, { lease, memoryPeak, reservedBytes, write }) {
  if (result.reason || result.error || result.cancelled) return result;
  if (result.exit === 0 && !result.signal) return result;
  const observed = withObservedMemory(result, { lease, memoryPeak });
  if (!((memoryPeak?.oomKills?.() ?? 0) > 0)) return result;
  const memoryPeakBytes = observed.observedCgroupMemoryPeakBytes ?? observed.observedRssPeakBytes;
  if (!Number.isFinite(memoryPeakBytes)) return result;
  const reserved = Number.isFinite(reservedBytes) ? mib(reservedBytes) : 'none';
  write(`lane run: a process of this run was killed for lack of memory (peak ${mib(memoryPeakBytes)}, reserved ${reserved})\n`);
  return { ...result, reason: MEMORY_KILLED_REASON, memoryPeakBytes };
}
