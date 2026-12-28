import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { supervisorAlive } from './attempts.js';

/**
 * PKG-708: `lane run --detach --leave --dispatch-key K` submits a test and leaves: once the queue holds the row the supervisor exits, and the
 * reconcile sweep, `lane wait` or `lane cancel` settle the ticket later. No "left" mark is ever written, so there is no window between marking and
 * exiting: an attempt is left when it asked to leave from its first write, an enqueue was sent, the queue did not refuse it, and no supervisor lives.
 */
/** A `--leave` ticket whose enqueue was sent and not refused: the queue may hold it, so only the queue settles it, never an outage. */
export const mayBeQueued = (attempt) => attempt?.leaveRequested === true && (attempt.pull?.enqueue?.attempts?.length ?? 0) > 0 && attempt.pull.enqueue.refusal === undefined;

export const isLeft = (attempt) => mayBeQueued(attempt) && !supervisorAlive(attempt);

/** The usage refusal (exit 64) of a `--leave` without `--detach` or `--dispatch-key`, given before anything is looked up or submitted. */
export function refuseLeaveUsage() {
  process.stderr.write('lane run: --leave needs --detach and --dispatch-key (the key is how the run is found again); nothing was submitted\n');
  return { exitCode: 64 };
}

/** A left ticket's log is reopened by whichever process reconciles it, so a relative `--log` is stored resolved against the submitting directory. */
export const storedLogPath = (log, cwd, leave) => (leave && !path.isAbsolute(log) ? path.resolve(cwd, log) : log);

// the step states in which the queue holds the test: the supervisor may leave it there
const HELD_STEP_STATES = new Set(['waiting', 'queued', 'claimed', 'running']);

/** The stop condition of a leaving supervisor: the queue holds the test (a row was seen) and no cancel is pending, which the supervisor would still send. */
export const mayLeave = (step, attempt, cancelling) => HELD_STEP_STATES.has(step.state) && Boolean(attempt?.pull?.enqueue?.seenRowAt) && !cancelling;

// a sweep that read the queue this pass and found it holding the test; `waiting` counts only with a row seen in this pass (a stale queue reference has none)
const QUEUE_HELD = new Set(['queued', 'claimed', 'running']);

/** A sweep outcome that is no error for a left ticket: the queue answered and still holds the test. `contended`, `unreachable`, `ambiguous` stay errors. */
export const leftAndHeld = (outcome) => outcome.state === 'running' && (QUEUE_HELD.has(outcome.step) || (outcome.step === 'waiting' && outcome.rowSeen === true));

/**
 * A late result's file is not installed over one that changed after its ticket was submitted and now holds other bytes. The same bytes are no
 * conflict, so an install repeated after a crash still passes. `dest` is `{mtimeMs, sha256}` of the destination, or null when there is none.
 */
export const changedSinceSubmit = (file, dest, submittedAtMs) => dest !== null && Number.isFinite(submittedAtMs) && dest.mtimeMs > submittedAtMs && dest.sha256 !== file.sha256;

function sha256OfFile(file) {
  const fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
  try {
    const hash = crypto.createHash('sha256');
    const chunk = Buffer.alloc(1024 * 1024);
    for (let n = fs.readSync(fd, chunk); n > 0; n = fs.readSync(fd, chunk)) hash.update(chunk.subarray(0, n));
    return hash.digest('hex');
  } finally {
    fs.closeSync(fd);
  }
}

// null only for an absent destination; one that exists but cannot be inspected throws
function destinationFacts(target) {
  const st = fs.lstatSync(target, { throwIfNoEntry: false });
  return st ? { mtimeMs: st.mtimeMs, get sha256() { return sha256OfFile(target); } } : null;
}

/** The installer's per-file check of a left result, asked directly before each replace: why `target` must be kept, or null. */
export const lateReplaceRefusal = (submittedAtMs) => (target, file) => {
  const changed = 'changed since this ticket was submitted';
  try {
    const before = destinationFacts(target);
    if (changedSinceSubmit(file, before, submittedAtMs)) return changed;
    // hashing takes as long as the file is large: a write made meanwhile is caught by asking again
    return destinationFacts(target)?.mtimeMs === before?.mtimeMs ? null : changed;
  } catch (err) {
    return `could not check the destination: ${err.message}`;
  }
};

/** The queue's own end of a left ticket's run (`finished_at` of its row) in ms, or undefined: a result fetched late is dated when the test ended, not when it was fetched. */
export function rowFinishedAt(row) {
  if (row?.finished_at == null) return undefined;
  const ms = new Date(row.finished_at).getTime();
  return Number.isFinite(ms) ? ms : undefined;
}
