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

/** The audit evidence of a run (spawn anchor, deadline in force, overrun stamp), relayed whatever the outcome: a cancel suppresses a kill reason, never this. */
function relayedAudit(record) {
  const overrun = record.deadlineOverrun;
  return {
    ...(Number.isFinite(record.spawnedAt) ? { spawnedAt: record.spawnedAt } : {}),
    ...(Number.isFinite(record.deadline?.ms) ? { deadline: record.deadline } : {}),
    ...(Number.isFinite(overrun?.deadlineMs) && Number.isFinite(overrun?.at) ? { deadlineOverrun: overrun } : {}),
  };
}

/**
 * The settlement fields every relay of a command's terminal record forwards, so a kill's reason survives each hop instead of reading as a bare exit.
 * Only a completed record relays a kill: a cancel recorded before publication wins, so its result never keeps a kill reason. A reason is relayed only with its finite window; `deadlineMs`, `guard` and `stopProven` ride with it.
 * The audit evidence (`spawnedAt`, `deadline`, `deadlineOverrun`) rides with every record, since an audited run that outlived its deadline still exits 0 with no reason and must not be reused as a pass downstream.
 */
export function relayedSettlement(record) {
  const windowField = WINDOW_FIELD[record?.reason];
  const audit = relayedAudit(record ?? {});
  if (record.kind !== 'completed' || windowField === undefined || !Number.isFinite(record[windowField])) return audit;
  return {
    reason: record.reason,
    [windowField]: record[windowField],
    ...(Number.isFinite(record.deadlineMs) ? { deadlineMs: record.deadlineMs } : {}),
    ...(typeof record.guard === 'string' ? { guard: record.guard } : {}),
    ...(typeof record.stopProven === 'boolean' ? { stopProven: record.stopProven } : {}),
    ...audit,
  };
}

/** The audit evidence a lease still holds when its supervisor is gone, for a recovery that writes the result itself: the spawn anchor, the run measured from it and an overrun stamp. */
export function leaseAudit(lease, endedAt) {
  const overrun = lease?.deadlineOverrun;
  return {
    ...(Number.isFinite(lease?.spawnedAt) ? { spawnedAt: lease.spawnedAt, runMs: Math.max(0, endedAt - lease.spawnedAt) } : {}),
    ...(Number.isFinite(overrun?.deadlineMs) && Number.isFinite(overrun?.at) ? { deadlineOverrun: overrun } : {}),
  };
}
