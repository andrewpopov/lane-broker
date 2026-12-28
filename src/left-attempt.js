import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { supervisorAlive } from './attempts.js';

/**
 * PKG-708: `lane run --detach --leave --dispatch-key K` submits a test and leaves: once the queue holds the row the supervisor exits, and the
 * reconcile sweep, `lane wait` or `lane cancel` settle the ticket later. No "left" mark is ever written, so there is no window between marking and
 * exiting: an attempt is left when it asked to leave from its first write, an enqueue was sent, the queue did not refuse it, and no supervisor lives.
 */
export const isLeft = (attempt) => attempt?.leaveRequested === true && (attempt.pull?.enqueue?.attempts?.length ?? 0) > 0 && attempt.pull.enqueue.refusal === undefined && !supervisorAlive(attempt);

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

function destinationFacts(realRoot, rel) {
  try {
    const target = path.join(realRoot, rel);
    const st = fs.lstatSync(target, { throwIfNoEntry: false });
    if (!st?.isFile()) return null;
    return { mtimeMs: st.mtimeMs, sha256: crypto.createHash('sha256').update(fs.readFileSync(target)).digest('hex') };
  } catch {
    return null;
  }
}

/** Splits the received files of a left result into those to install and the refusals (in the form of the installer's own) for files changed since the submit. */
export function lateFileRefusals(worktreeRoot, files, submittedAtMs) {
  let realRoot;
  try {
    realRoot = fs.realpathSync(worktreeRoot);
  } catch {
    return { install: files, refused: [] };
  }
  const install = [];
  const refused = [];
  for (const file of files) {
    if (changedSinceSubmit(file, destinationFacts(realRoot, file.path), submittedAtMs)) refused.push({ path: file.path, reason: 'changed since this ticket was submitted' });
    else install.push(file);
  }
  return { install, refused };
}

/** The queue's own end of a left ticket's run (`finished_at` of its row) in ms, or undefined: a result fetched late is dated when the test ended, not when it was fetched. */
export function rowFinishedAt(row) {
  if (row?.finished_at == null) return undefined;
  const ms = new Date(row.finished_at).getTime();
  return Number.isFinite(ms) ? ms : undefined;
}
