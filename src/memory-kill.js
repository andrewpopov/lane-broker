import { sanitizeRssPeak } from './observed.js';
import { MEMORY_KILLED_REASON } from './reasons.js';
import { detectResourceCapacity, exclusiveBudget } from './resources.js';
import { timeoutBudget } from './run-budget.js';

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
  return { ...result, reason: MEMORY_KILLED_REASON, memoryPeakBytes, ...(Number.isFinite(reservedBytes) ? { chargedMemoryBytes: reservedBytes } : {}) };
}

/** PKG-719: the retry of a memory kill, and later leases of its lane on this machine, reserve at least this times the run's peak. */
export const MEMORY_RETRY_FACTOR = 1.5;

/** A run the retry never covers: a detached or keyed submission, a chosen memory, an exclusive run and a nested run (it holds a lease already). */
function retryCovered(options, env) {
  if (options.json || options.detach || options.ticketId !== undefined || options.dispatchKey !== undefined) return false;
  return options.memoryOverride === undefined && !options.exclusive && !env.LANE_BROKER_LEASE;
}

const retryEligible = ({ resolved, globalCfg, error }) =>
  !error && globalCfg.rightSizeFromHistory && resolved.rightSize !== false && !resolved.exclusive && resolved.class !== 'sim';

/**
 * PKG-719: `run(options)` (runCommand) once more when its result says `memory-killed`, with at least MEMORY_RETRY_FACTOR x its peak. Never a third
 * run, and no other failure is retried. Both submissions check eligibility against their own resolved configuration.
 * Both runs share one `--timeout` clock. The retry asks at least one byte more than the
 * first reservation and pins that request on the execution host. The second run's own answer is
 * returned, also a 75 (it may still be queued or running) and a 130 (cancelled while queued). `write` gets one line before it and one after.
 */
export async function runWithMemoryRetry(run, options, {
  readResult, write, now = Date.now, env = process.env,
  retryLimit = (cfg) => exclusiveBudget(detectResourceCapacity(), cfg).memoryBudgetBytes,
}) {
  if (!retryCovered(options, env)) return run(options);
  const budget = timeoutBudget(options.timeoutMs, now(), now);
  const keeping = (keep) => async (id) => {
    keep(id);
    return options.onTicketCreated ? options.onTicketCreated(id) : true;
  };
  let firstId = null;
  let initiallyEligible = false;
  const first = await run({
    ...options,
    onRunConfig(config) { initiallyEligible = retryEligible(config); },
    onTicketCreated: keeping((id) => { firstId = id; }),
  });
  if (!initiallyEligible || first.cancelRequested || first.exitCode === 0 || firstId === null) return first;
  const killed = readResult(firstId);
  if (killed?.reason !== MEMORY_KILLED_REASON || !Number.isFinite(killed.memoryPeakBytes) || !Number.isFinite(killed.ranOn?.memoryBytes)) return first;
  const peak = killed.memoryPeakBytes;
  const charged = Number.isFinite(killed.chargedMemoryBytes) ? killed.chargedMemoryBytes : 0;
  const next = Math.max(Math.ceil(MEMORY_RETRY_FACTOR * peak), killed.ranOn.memoryBytes + 1, charged + 1);
  const wait = budget.waitLeft();
  if (wait.expired) {
    write(`lane run: no second run of ${firstId}: the --timeout ran out\n`);
    return first;
  }
  let secondId = null;
  const second = await run({
    ...options, memoryOverride: next, memoryRetry: true, noReuse: true, timeoutMs: wait.timeoutMs, retryDeadlineAt: budget.deadlineAt,
    onRunConfig(config) {
      if (config.error) write(`lane run: skipping memory retry: ${config.error.message}\n`);
      if (!retryEligible(config)) return first;
      const limit = retryLimit(config.globalCfg);
      if (limit === null) return first;
      if (next > limit) {
        write(`lane run: no second run of ${firstId}: it would need ${mib(next)} (${MEMORY_RETRY_FACTOR} x its peak ${mib(peak)}), above this machine's memory budget of ${mib(limit)}\n`);
        return first;
      }
      write(`lane run: ${firstId} was killed for lack of memory (peak ${mib(peak)}); running it once more with ${mib(next)}\n`);
    },
    onTicketCreated: keeping((id) => { secondId = id; }),
  });
  if (second === first) return first; // The configuration check declined the retry.
  const settled = secondId === null ? null : readResult(secondId);
  if (!settled) write(`lane run: the second run ${secondId ?? '(no ticket)'} has no result (exit ${second.exitCode}); the first run ${firstId} was killed for lack of memory (exit ${first.exitCode})\n`);
  else if (second.exitCode === 0) write(`lane run: the second run ${secondId} passed with ${mib(next)}\n`);
  else if (settled.reason === MEMORY_KILLED_REASON) write(`lane run: the second run ${secondId} was killed for lack of memory again, with ${mib(next)}; no further run\n`);
  else write(`lane run: the second run ${secondId} failed (exit ${second.exitCode}), not for lack of memory\n`);
  return second;
}
