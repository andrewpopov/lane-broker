import { NO_PROGRESS_REASON, SILENCE_REASON } from './no-progress.js';

export const RUN_LIMIT_REASON = 'run-limit';
export const DEADLINE_EXCEEDED_REASON = 'deadline_exceeded';

/** Each reason a settled command can carry, mapped to the field holding the window that elapsed. */
const WINDOW_FIELD = Object.freeze({
  [NO_PROGRESS_REASON]: 'noProgressTimeoutMs',
  [SILENCE_REASON]: 'silenceTimeoutMs',
  [RUN_LIMIT_REASON]: 'runLimitMs',
  [DEADLINE_EXCEEDED_REASON]: 'deadlineMs',
});

export const SETTLEMENT_REASONS = Object.freeze(Object.keys(WINDOW_FIELD));

/**
 * The settlement fields every relay of a command's terminal record forwards, so a kill's reason survives each hop instead of reading as a bare exit.
 * Only a completed record relays: a cancel recorded before publication wins, so its result never keeps a kill reason. A reason is relayed only with its finite window; `deadlineMs`, `deadline`, `guard` and `stopProven` ride with it.
 * A `deadlineOverrun` stamp rides alone, since an audited run that outlived its deadline still exits 0 with no reason and must not be reused as a pass downstream. Empty for any other record.
 */
export function relayedSettlement(record) {
  const windowField = WINDOW_FIELD[record?.reason];
  const overrun = record?.kind === 'completed' && Number.isFinite(record.deadlineOverrun?.deadlineMs) && Number.isFinite(record.deadlineOverrun?.at) ? { deadlineOverrun: record.deadlineOverrun } : {};
  if (record.kind !== 'completed' || windowField === undefined || !Number.isFinite(record[windowField])) return overrun;
  return {
    reason: record.reason,
    [windowField]: record[windowField],
    ...(Number.isFinite(record.deadlineMs) ? { deadlineMs: record.deadlineMs } : {}),
    ...(record.deadline && typeof record.deadline === 'object' ? { deadline: record.deadline } : {}),
    ...(typeof record.guard === 'string' ? { guard: record.guard } : {}),
    ...(typeof record.stopProven === 'boolean' ? { stopProven: record.stopProven } : {}),
    ...overrun,
  };
}
