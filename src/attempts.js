import fs from 'node:fs';
import path from 'node:path';
import { paths, atomicWriteJson, readJsonSafe, withLock, bootId, kernelBootId, isCancelled, assertNotMigrating, listJsonRecordsStrict } from './state.js';
import { previousBoot, isProcessAlive, processStartTime } from './process-liveness.js';
import { cancelGraceMs } from './descendants.js';

/** How long a remote cancel/withdraw round trip may take: the grace a local cancel gives plus 5 s, so one knob scales every cancel deadline in tests. */
export const remoteCancelDeadlineMs = () => cancelGraceMs() + 5000;
/** Bound on each join of a settled/aborted ssh session (BRAIN-850): the session's close is never waited on past this after an abort. */
export const POST_ABORT_JOIN_MS = 1500;
/** Lock acquire bound for the writes a cancelling supervisor makes: failing fast lets it exit instead of retrying contention forever. */
export const CANCELLING_LOCK_TIMEOUT_MS = 3000;
const CANCEL_MARGIN_MS = 1000;
/** BRAIN-850 S3: a remote supervisor still alive this long after its cancel signal exits: the remote cancel, the post-abort join, the publish lock, and a margin. */
export const remoteCancelExitDeadlineMs = () => remoteCancelDeadlineMs() + POST_ABORT_JOIN_MS + CANCELLING_LOCK_TIMEOUT_MS + CANCEL_MARGIN_MS;
/** How long `lane cancel` waits on a live supervisor after its SIGTERM: the supervisor's exit deadline plus a margin. */
export const cancelWaitMs = () => remoteCancelExitDeadlineMs() + 2 * CANCEL_MARGIN_MS;
/** Exit code of a supervisor that gave up on a cancel it could not finish: the attempt, binding and cancel marker stay for the orphaned-remote path. */
export const REMOTE_CANCEL_ABANDONED_EXIT = 74;
/** A retried `--id` submission whose first supervisor owns the ticket: not 0, so no foreground caller can ever read it as a clean cancel. */
export const DUPLICATE_SUBMISSION_EXIT = 78;

/**
 * BRAIN-319 (.review-plan.md v3 C3/C4/C5): one durable ATTEMPT record per
 * remote-eligible ticket, `attempts/<id>.json`, write-temp+rename under the
 * SAME global mutex `withLock` already serializes every other piece of
 * shared state on (leases, queue, cancel markers, ...) -- an attempt record
 * and, say, a cancel marker must never be observed half-updated relative to
 * each other. `generation` is the fence: a caller only ever advances or acts
 * on the generation it last observed, so a slow/stale writer (e.g. a remote
 * dispatch that is still probing after the ticket already fell back to
 * local) can never clobber a newer state.
 *
 * This module does not itself reap or auto-remove a record whose supervisor
 * has died -- unlike a lease (see `reapIfStale` in lease.js), an orphaned
 * remote attempt must survive to be reconciled (C4: "ORPHANED-REMOTE ...
 * survives reboot ... no automatic rerun"), not be treated as gone the
 * moment the boot id changes. `supervisorAlive` only ever reports liveness;
 * callers (the supervisor, `lane status`/`wait`/`cancel` -- all future
 * slices) decide what to do with a dead answer.
 */

function attemptFile(root, id) {
  return path.join(paths(root).attempts, `${id}.json`);
}

function removeAttempt(root, id) {
  try {
    fs.unlinkSync(attemptFile(root, id));
  } catch {
    // already gone
  }
}

export function readAttempt(root, id) {
  return readJsonSafe(attemptFile(root, id));
}

export function listAttempts(root) {
  const dir = paths(root).attempts;
  let names;
  try {
    names = fs.readdirSync(dir);
  } catch {
    return [];
  }
  return names
    .filter((n) => n.endsWith('.json'))
    .map((n) => readJsonSafe(path.join(dir, n)))
    .filter(Boolean);
}

/** Every attempt record, or a thrown `UnreadableRecordError`: for decisions that must not proceed past a record they cannot read. */
export function listAttemptsStrict(root) {
  return listJsonRecordsStrict(paths(root).attempts);
}

/**
 * Is the supervisor that OWNS this attempt still alive? pid + start time +
 * boot id, never pid alone (PID reuse) and never elapsed time (clock skew
 * across a reboot) -- the same liveness discipline `isSupervisorAlive`
 * (lease.js) applies to a lease, plus the boot id check up front: a boot
 * change makes any pid/start-time comparison meaningless (the number spaces
 * are for a different kernel boot), so it is checked first and short-
 * circuits straight to "not alive" rather than falling through to a
 * probe that can't mean anything. Fails closed: an indeterminate probe
 * (`processStartTime` returning `undefined`) is never treated as dead.
 */
export function supervisorAlive(attempt) {
  const sup = attempt && attempt.supervisor;
  if (!sup) return false;
  if (previousBoot(sup, bootId(), kernelBootId())) return false;
  return isProcessAlive(sup.pid, sup.startTime);
}

/**
 * BRAIN-319 T3b-4 (C5): exit 130, signal null, so `run.js`'s own `resultExit`
 * (`result.exit ?? 1`) reports 130 for this ticket -- the same convention
 * `dispatchRemote` (remote-client.js) already uses for a runner-confirmed
 * `kind: 'cancelled'` result. Shared here (not duplicated per caller) since
 * both the live-supervisor path (supervisor.js) and the ORPHANED-REMOTE
 * reconciliation path (cancel.js) need to write the exact same shape.
 */
export function remoteCancelledResult(id, startedAt) {
  const endedAt = Date.now();
  return {
    id,
    exit: 130,
    signal: null,
    startedAt: startedAt ?? null,
    endedAt,
    waitedMs: startedAt ? endedAt - startedAt : null,
    cancelled: true,
    executor: 'remote',
  };
}

/**
 * BRAIN-436: the label for an attempt whose supervisor died with a runner-to-runner move recorded (`moving`), or null. Once
 * `dispatching` the ticket was withdrawn from `from` and may be on `to`; `withdrawing` is the same move before the withdraw's
 * outcome was known. Nothing resumes it: `lane cancel` cancels on every runner involved and clears the record.
 */
export function moveInterruptedLabel(id, attempt) {
  const m = attempt?.moving;
  if (!m) return null;
  const state = m.phase === 'dispatching' ? `withdrawn from ${m.from}, may be on ${m.to}` : `withdrawing from ${m.from} (outcome unknown, may have been withdrawn)`;
  return `MOVE-INTERRUPTED ${id} ${state}`;
}

/** BRAIN-759: a dead supervisor's remote attempt stranded mid-withdraw, still on the runner it was withdrawing from. Reconcile may
 *  settle it, but only on proof from both hosts (remote-reconcile.js); `dispatching` never qualifies. Attempt writes are not fsynced,
 *  so the supervisor must have died in THIS boot, proven by the same kernel boot UUID: after a reboot `moving` may be stale, and an
 *  attempt (or host) with no kernel boot id stays cancel-only. */
export const isStrandedWithdrawingMove = (attempt) =>
  attempt?.executor === 'remote' && Boolean(attempt.supervisor?.kernelBootId) && attempt.supervisor.kernelBootId === kernelBootId() && !isProcessAlive(attempt.supervisor.pid, attempt.supervisor.startTime) && attempt.moving?.phase === 'withdrawing' && attempt.runner === attempt.moving.from;

/** Create the initial attempt record for `id` (generation 0, executor 'remote',
 *  phase 'probe'), stamped with THIS process's own identity as the owning
 *  supervisor. `runner` is not yet known at this point in the real dispatch
 *  flow (selection happens after), so it defaults to null. */
export async function createAttempt(root, id, { runner = null, resources, logPath, cwd, key, refuseIf, leaveRequested = false } = {}) {
  const attempt = {
    id,
    generation: 0,
    // PKG-708: `--leave` is in the attempt's first write, so the attempt says it at every moment it exists (force-settle refuses on it alone)
    ...(leaveRequested ? { leaveRequested: true } : {}),
    executor: 'remote',
    phase: 'probe',
    runner,
    // BRAIN-425: kept so an orphan-cancel history row can still say what the run was charged
    ...(resources ? { resources } : {}),
    // BRAIN-462: the submitter's handle on a remote attempt (its --log path) and where it was launched from, so a
    // caller that crashed between `lane run --detach` and learning the id can still find the attempt.
    ...(logPath ? { logPath } : {}),
    ...(cwd ? { cwd } : {}),
    // BRAIN-782: the dispatch key (`repo:lane`), so `lane status` can say what the remote run is
    ...(key ? { key } : {}),
    startedAt: Date.now(),
    supervisor: {
      pid: process.pid,
      startTime: processStartTime(process.pid) ?? null,
      bootId: bootId(),
      ...(kernelBootId() ? { kernelBootId: kernelBootId() } : {}),
    },
  };
  // BRAIN-321: a client-supplied id (`refuseIf` given) is claimed here, under the same lock as the write: an id that is already
  // queued, leased, finished or mid-attempt is the same ticket, and nothing is written (so nothing is dispatched).
  let existing = null;
  await withLock(root, () => {
    // dedup first: an id some ticket already owns is deduped even during a migration (see `enqueue`)
    if (refuseIf) {
      existing = refuseIf();
      if (existing) return;
    }
    assertNotMigrating(root);
    atomicWriteJson(attemptFile(root, id), attempt);
  });
  return existing ? { existing } : attempt;
}

/** BRAIN-770: the `onRunnerPhase` callback for a dispatch of attempt `id` at `generation`: records the runner's phase (and the command's
 *  start, once known) on the attempt, refused by `updateAttempt`'s generation fence once the attempt has moved on. Resolves its `{ok}`. */
export function runnerPhaseRecorder(root, id, generation) {
  return ({ phase, commandStartedAt }) => updateAttempt(root, id, generation, { runnerPhase: phase, ...(commandStartedAt === null ? {} : { commandStartedAt }) });
}

/** BRAIN-405: patch the stored record with no generation fence, for a caller that already holds the broker lock. `undefined` drops a key. */
export function patchAttemptLocked(root, id, patch) {
  const current = readAttempt(root, id);
  if (!current) return null;
  const next = { ...current, ...patch };
  atomicWriteJson(attemptFile(root, id), next);
  return next;
}

/** Apply `patch` to the stored record, but only if its generation is still
 *  exactly `expectedGeneration` -- the fence against a stale writer acting
 *  on state that has since moved on (e.g. already fell back to local). */
export async function updateAttempt(root, id, expectedGeneration, patch, { refuseWhileMigrating = false, lockTimeoutMs, fsync = false } = {}) {
  return withLock(root, () => {
    // BRAIN-380: the intake check and the write are one locked step, so a migration cannot start between them.
    if (refuseWhileMigrating) assertNotMigrating(root);
    const current = readAttempt(root, id);
    if (!current || current.generation !== expectedGeneration) {
      return { ok: false };
    }
    const next = { ...current, ...(typeof patch === 'function' ? patch(current) : patch) };
    atomicWriteJson(attemptFile(root, id), next, { fsync });
    return { ok: true, attempt: next };
  }, { timeoutMs: lockTimeoutMs });
}

/**
 * Transition an attempt to a local fallback: generation+1, executor
 * 'local', phase 'queued', `fallbackReason` recorded. Refuses (never
 * advances the generation, never touches the record) once the ticket has
 * been cancelled -- C5: cancellation is checked before any fallback, not
 * just before the terminal write, so a cancelled ticket can never be
 * silently re-queued locally.
 */
export async function fallbackToLocal(root, id, reason) {
  return withLock(root, () => {
    if (isCancelled(root, id)) {
      return { ok: false, cancelled: true };
    }
    const current = readAttempt(root, id);
    if (!current) return { ok: false };
    const next = { ...current, generation: current.generation + 1, executor: 'local', phase: 'queued', fallbackReason: reason };
    atomicWriteJson(attemptFile(root, id), next);
    return { ok: true, attempt: next };
  });
}

/**
 * The ONE function every terminal path (remote confirmed/cancelled, local
 * fallback finished) must go through, under the mutex, in this order (C5):
 *  0. The attempt record is read FIRST. Absent -> `{ ok: false,
 *     alreadyPublished: true }` and the writer is never called: the record is
 *     removed only by a publish, so a missing one means another publisher
 *     already settled this attempt, and a second writer must not overwrite its
 *     result or append a second history row. This holds even when the cancel
 *     marker exists.
 *  1. `expect(current)`, when given, is evaluated against that record; false
 *     -> `{ ok: false, stale: true }`, nothing written, the attempt kept.
 *  2. Cancel marker present -> call `resultWriterFn({ cancelled: true })`
 *     instead of whatever outcome the caller actually observed -- a
 *     cancelled ticket's result is exit 130 regardless of the remote
 *     outcome, and the caller (owning the real result.json shape, which
 *     this module has no opinion on) is what actually renders that.
 *  3. Generation mismatch -> refuse ({ ok: false }); some other writer has
 *     already moved this attempt on, so nothing here may be published.
 *  4. Otherwise -> call `resultWriterFn({ cancelled: false })`, the caller's
 *     real terminal outcome.
 * Either way (steps 2 or 4), the attempt record is removed once
 * `resultWriterFn` returns -- the attempt is over.
 * `cancelPrecedence: 'decision'` (the pull transport only) skips step 2: the marker is ignored and the caller's own decision is
 * always published (`{ cancelled: false }`), since a pull settles cancels from the queue row, not from this local marker.
 */
/**
 * `resultWriterFn` MUST be synchronous. Everything that can take real time
 * (draining logs/output pipes, an ssh round trip, ...) has to happen BEFORE
 * calling `publishTerminal`, not inside its callback: this whole function
 * runs as one `withLock` transaction, and if the callback kicked off async
 * work without awaiting it, `withLock` would release the mutex and this
 * function would report success LONG before that work (or even the actual
 * `atomicWriteJson`) has happened -- a crash or SIGINT in that gap then
 * leaves neither an attempt record nor a result.json (BRAIN-319 T3b-5).
 * Enforced here, not just documented: a writer that returns a thenable
 * throws immediately, so a regression fails loudly instead of silently
 * reopening the gap.
 */
function assertSyncWriter(returned) {
  if (returned && typeof returned.then === 'function') {
    throw new TypeError(
      'publishTerminal: resultWriterFn must be synchronous (it returned a Promise) -- drain/await ' +
        'everything BEFORE calling publishTerminal, then pass a plain synchronous writer',
    );
  }
}

export async function publishTerminal(root, id, generation, resultWriterFn, { expect, lockTimeoutMs, cancelPrecedence = 'marker' } = {}) {
  return withLock(root, () => {
    const current = readAttempt(root, id);
    if (!current) {
      return { ok: false, alreadyPublished: true };
    }
    if (expect && !expect(current)) {
      return { ok: false, stale: true };
    }
    if (cancelPrecedence === 'marker' && isCancelled(root, id)) {
      assertSyncWriter(resultWriterFn({ cancelled: true }));
      removeAttempt(root, id);
      return { ok: true, cancelled: true };
    }
    if (current.generation !== generation) {
      return { ok: false };
    }
    assertSyncWriter(resultWriterFn({ cancelled: false }));
    removeAttempt(root, id);
    return { ok: true, cancelled: false };
  }, { timeoutMs: lockTimeoutMs });
}
