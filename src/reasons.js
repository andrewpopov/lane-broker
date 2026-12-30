import { NO_PROGRESS_REASON, SILENCE_REASON } from './no-progress.js';

export const RUN_LIMIT_REASON = 'run-limit';
export const SPAWN_DEADLINE_REASON = 'spawn-deadline';
export const DEADLINE_EXCEEDED_REASON = 'deadline_exceeded';

/** Each reason a settled command can carry, mapped to the field holding the window that elapsed. */
export const WINDOW_FIELD = Object.freeze({
  [NO_PROGRESS_REASON]: 'noProgressTimeoutMs',
  [SILENCE_REASON]: 'silenceTimeoutMs',
  [RUN_LIMIT_REASON]: 'runLimitMs',
  [SPAWN_DEADLINE_REASON]: 'spawnDeadlineMs',
  [DEADLINE_EXCEEDED_REASON]: 'deadlineMs',
});

export const SETTLEMENT_REASONS = Object.freeze(Object.keys(WINDOW_FIELD));

/**
 * PKG-715: the kernel killed a process of the run for memory and the run failed. It carries `memoryPeakBytes`, not a window, and is kept
 * out of `WINDOW_FIELD` on purpose: the queue strips each `WINDOW_FIELD` entry when a cancel wins over a `guard` result, so an entry there
 * would need a live database change. A memory kill has no `guard`; the broker did not make it.
 */
export const MEMORY_KILLED_REASON = 'memory-killed';

/**
 * The settlement fields every relay of a command's terminal record forwards, so a kill's reason survives each hop instead of reading as a bare exit.
 * Only a completed record relays: a cancel recorded before publication wins, so its result never keeps a kill reason. A reason is relayed only with its finite window (`memoryPeakBytes` for a memory kill); `deadlineMs`, `deadlineSource`, `lastOutput`, `deadline`, `guard` and `stopProven` ride with it. Empty for any other record.
 */
export function relayedSettlement(record) {
  const windowField = record?.reason === MEMORY_KILLED_REASON ? 'memoryPeakBytes' : WINDOW_FIELD[record?.reason];
  if (record.kind !== 'completed' || windowField === undefined || !Number.isFinite(record[windowField])) return {};
  return {
    reason: record.reason,
    [windowField]: record[windowField],
    ...(record.reason === MEMORY_KILLED_REASON && Number.isFinite(record.chargedMemoryBytes) ? { chargedMemoryBytes: record.chargedMemoryBytes } : {}),
    ...(Number.isFinite(record.deadlineMs) ? { deadlineMs: record.deadlineMs } : {}),
    ...(typeof record.deadlineSource === 'string' ? { deadlineSource: record.deadlineSource } : {}),
    ...(typeof record.lastOutput === 'string' ? { lastOutput: record.lastOutput } : {}),
    ...(record.deadline && typeof record.deadline === 'object' ? { deadline: record.deadline } : {}),
    ...(typeof record.guard === 'string' ? { guard: record.guard } : {}),
    ...(typeof record.stopProven === 'boolean' ? { stopProven: record.stopProven } : {}),
  };
}
