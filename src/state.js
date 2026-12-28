import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import crypto from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';
import { execFileSync } from 'node:child_process';
import { isPidAlive, processStartTime, isProcessAlive, sameProcessStart } from './process-liveness.js';

export { isPidAlive, processStartTime };

export const defaultStateHome = () => path.join(os.homedir(), '.cache', 'lane-broker');

export function stateHome() {
  return process.env.LANE_BROKER_STATE || defaultStateHome();
}

/** What the migration leaves where old code expects the queue DIRECTORY, so old code fails on its own: `mkdir` and every
 *  queue write underneath it hit ENOTDIR/EEXIST. New code then keeps its queue in `queue-v2/`. */
export const QUEUE_FENCE_NOTE = 'lane-broker scheduler migrated to v2; upgrade lane-broker\n';

/**
 * Has `lane migrate-scheduler` replaced the legacy `queue/` directory with the fence file? True ONLY for a regular file
 * that starts with the exact note. A symlink (even to a directory) or anything else is the legacy `queue/`, because
 * that is what old code would follow: new code must never be sent to `queue-v2/` while old code uses the same `queue`.
 */
export function queueFenced(root) {
  const file = path.join(root, 'queue');
  let fd;
  try {
    if (!fs.lstatSync(file).isFile()) return false;
    fd = fs.openSync(file, fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0));
    const buf = Buffer.alloc(Buffer.byteLength(QUEUE_FENCE_NOTE));
    const read = fs.readSync(fd, buf, 0, buf.length, 0);
    return buf.subarray(0, read).toString('utf8') === QUEUE_FENCE_NOTE;
  } catch {
    return false;
  } finally {
    if (fd !== undefined) fs.closeSync(fd);
  }
}

export function paths(root = stateHome()) {
  return {
    root,
    leases: path.join(root, 'leases'),
    // A getter, not a value: every queue read and write goes through it, and the answer (legacy `queue/` or `queue-v2/`)
    // is whatever the state root says at the moment of use.
    get queue() {
      return path.join(root, queueFenced(root) ? 'queue-v2' : 'queue');
    },
    logs: path.join(root, 'logs'),
    results: path.join(root, 'results'),
    cancel: path.join(root, 'cancel'),
    // BRAIN-320 S1d: a queue-timeout expiry marker, one file per ticket id --
    // kept separate from `cancel` (see `isExpired`'s doc comment) so a later
    // reader can always tell a runner-side queue-timeout expiry apart from a
    // user cancel, even though both end a queued ticket without a lease.
    expire: path.join(root, 'expire'),
    // BRAIN-436: a runner-side withdraw marker (see `writeWithdrawMarkerFile`).
    withdraw: path.join(root, 'withdraw'),
    // BRAIN-1036: one directory per pull ticket (`pull/<id>/envelope.json`), the durable record a recovery rebuilds from.
    pull: path.join(root, 'pull'),
    // BRAIN-1036: one acceptance entry per pull ticket (`pull-ledger/<id>.json`), created by link and never replaced.
    pullLedger: path.join(root, 'pull-ledger'),
    // BRAIN-731: one file per ticket cancelled because a repeat of its push replaced it; the content is the superseding id.
    superseded: path.join(root, 'superseded'),
    // BRAIN-731: one file per push-gate ticket whose foreground client gave up at --timeout and left it queued for `lane wait`.
    released: path.join(root, 'released'),
    // BRAIN-504: what each queued ticket is waiting on, one file per ticket (src/ticket-wait.js).
    waits: path.join(root, 'waits'),
    history: path.join(root, 'history.jsonl'),
    pause: path.join(root, 'PAUSE'),
    lock: path.join(root, 'lock'),
    loadGate: path.join(root, 'load-gate.json'),
    memoryGate: path.join(root, 'memory-gate.json'),
    configWarning: path.join(root, 'config-warning.json'),
    cpuSample: path.join(root, 'cpu-sample.json'),
    cpuGate: path.join(root, 'cpu-gate.json'),
    // BRAIN-532 step 2: the queue head's shadow idle-credit verdict, for transition-only logging
    idleCreditShadow: path.join(root, 'idle-credit-shadow.json'),
    admissionLog: path.join(root, 'admission-decisions.log'),
    // BRAIN-551: p50 run time per (repo, lane[, command]) from history, and this host's express admissions in the last minute.
    expressEstimates: path.join(root, 'express-estimates.json'),
    expressAdmissions: path.join(root, 'express-admissions.json'),
    // BRAIN-438: the last admission decision written per candidate, so an unchanged one is not written again.
    admissionLast: path.join(root, 'admission-last.json'),
    // BRAIN-438: when the opportunistic logs/results sweep last ran (src/gc.js).
    gcLastRun: path.join(root, 'gc-last-run'),
    // BRAIN-515: when the ORPHANED-REMOTE reconcile sweep last claimed a run (src/reconcile-sweep.js).
    reconcileLastRun: path.join(root, 'reconcile-last-run'),
    reconcileLastSuccess: path.join(root, 'reconcile-last-success'),
    sweepLast: path.join(root, 'sweep-last.json'),
    sweepErrorsLog: path.join(root, 'sweep-errors.log'),
    // BRAIN-594: `{ [runner]: firstUnreachableAt }`, persisted because each reconcile runs in its own process (src/remote-reconcile.js).
    runnerUnreachable: path.join(root, 'runner-unreachable.json'),
    // BRAIN-597: guards every read-modify-write of runner-unreachable.json; and the one-tick-at-a-time lock of `lane runner watch`.
    runnerUnreachableLock: path.join(root, 'runner-unreachable.lock'),
    runnerWatchLock: path.join(root, 'runner-watch.lock'),
    // BRAIN-1057: `{ [runner]: { at, by } }`, the runners `lane runner offline` marked; overlaid on `runners[].offline` when the global config loads (src/runner-offline.js). Lock group `heartbeat`.
    runnerOffline: path.join(root, 'runner-offline.json'),
    runnerOfflineLock: path.join(root, 'runner-offline.lock'),
    conflictSkipState: path.join(root, 'conflict-skip-state.json'),
    // BRAIN-249 part 2: the capacity-blocked head's own skip counter — kept
    // separate from conflictSkipState (see readCapacitySkipState's doc
    // comment in scheduler.js for why a shared counter would let the two
    // block reasons interfere with each other's allowance).
    capacitySkipState: path.join(root, 'capacity-skip-state.json'),
    // BRAIN-346: the projected-over-budget head's backfill allowance and reservation latch.
    resourceSkipState: path.join(root, 'resource-skip-state.json'),
    // BRAIN-463: since when admission has been starved by CPU burned outside any lease; see src/external-cpu.js.
    externalStarved: path.join(root, 'external-starved.json'),
    // BRAIN-379: when sim demand last existed (arms the sim soft lock); see src/sim-arm.js.
    simArm: path.join(root, 'sim-arm.json'),
    simArmLock: path.join(root, 'sim-arm.lock'),
    // BRAIN-321: present while a global config carrying a `classes` block has been loaded; its file vanishing then fails the sim class closed.
    classesConfigured: path.join(root, 'classes-configured'),
    seq: path.join(root, 'seq'),
    // BRAIN-380: the scheduler fence (its presence, valid, switches priority ordering on) and the per-ticket
    // fairness records that replace the three singleton skip files behind it; see src/fairness.js.
    schedFence: path.join(root, 'sched-v2.json'),
    fairness: path.join(root, 'fairness-v2.json'),
    // BRAIN-380: broker-wide high-water mark of wall time (the priority clock); see src/priority-clock.js.
    hwm: path.join(root, 'priority-hwm.json'),
    // BRAIN-380 slice 3: present only while `lane migrate-scheduler` runs; every new-code admission entry point refuses on it.
    migrating: path.join(root, 'migrating'),
    // BRAIN-380 slice 4: present only while `lane migrate-scheduler --when-idle` waits for the broker to go quiet. Every
    // NEW intake entry point refuses on it (like `migrating`); already-queued tickets keep being admitted. Holds
    // `{pid, startTime, startedAt}` of the waiting command, so a SIGKILLed one is recognisably stale.
    draining: path.join(root, 'draining'),
    // BRAIN-520: the operator's `lane drain` marker (`{version, reason, since, host}`). Unrelated to `draining` above: this one
    // only takes the runner out of REMOTE selection, is owned by no pid, and outlives processes and reboots.
    remoteDrain: path.join(root, 'remote-drain.json'),
    drainOwners: path.join(root, 'drain-owners'),
    // BRAIN-380 slice 3: a queue record without `schedVersion` found behind the fence is moved here and never selected.
    queueQuarantine: path.join(root, 'queue-quarantine'),
    // BRAIN-319 T3b-2 (C3): one durable attempt record per remote-eligible
    // ticket, keyed by ticket id -- see src/attempts.js.
    attempts: path.join(root, 'attempts'),
    // BRAIN-494: one record per `lane run --detach` id, written before the id is printed (src/pending.js).
    pending: path.join(root, 'pending'),
  };
}

const UUID_PATTERN = '[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}';
const UUID_RE = new RegExp(`^${UUID_PATTERN}$`);

/** The text of `file`, or null only when it genuinely does not exist (ENOENT/ENOTDIR). Any other read error throws. */
export function readIfExists(file) {
  try {
    return fs.readFileSync(file, 'utf8').trim();
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return null;
    throw err;
  }
}

export function isUuid(v) {
  return typeof v === 'string' && UUID_RE.test(v);
}

/** The one form a ticket uuid is stored, printed and looked up in: lowercase, as Postgres `uuid` returns it. `isUuid` still reads either case so a record already on disk under an uppercase name (`uuidgen` on macOS) is found and settled under that name. Any other ticket id is returned unchanged. */
export function canonicalTicketId(v) {
  return isUuid(v) ? v.toLowerCase() : v;
}

const EXECUTION_ID_RE = new RegExp(`^(${UUID_PATTERN})(?:\\.e([1-9][0-9]{0,14}))?$`);

/** A runner-side execution id: the submitter's ticket UUID, or that UUID plus `.e<epoch>` when a pull agent runs one epoch of it. */
export function isExecutionId(v) {
  return typeof v === 'string' && EXECUTION_ID_RE.test(v);
}

export function executionIdOf(ticketId, epoch) {
  if (!isUuid(ticketId) || !Number.isSafeInteger(epoch) || epoch < 1) throw new Error(`invalid execution id parts: ${ticketId} e${epoch}`);
  const id = `${ticketId}.e${epoch}`;
  if (!isExecutionId(id)) throw new Error(`invalid execution id parts: ${ticketId} e${epoch}`);
  return id;
}

/** The logical ticket UUID and epoch (null for a bare uuid) of an execution id, or null when `v` is not one. */
export function parseExecutionId(v) {
  const m = typeof v === 'string' ? EXECUTION_ID_RE.exec(v) : null;
  return m ? { ticketId: m[1], epoch: m[2] === undefined ? null : Number(m[2]) } : null;
}

const TICKET_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

/** A ticket id `lane run` can create: a generated UUID or a caller's `--id`. Safe to use as a single path component. */
export function isTicketId(v) {
  return typeof v === 'string' && TICKET_ID_RE.test(v);
}

/** BRAIN-436: the runner-side record that a ticket id was cancelled or withdrawn before its `remote-exec` arrived (one file
 *  per id under the REMOTE root, not the broker root). `remote-exec` refuses an id that has one; src/gc.js decides how long it lives. */
export function tombstonePath(remoteRoot, ticketId) {
  return path.join(path.resolve(remoteRoot), 'tombstones', ticketId);
}

/** Deterministic path of a ticket's cancel marker: one file per id under
 *  `paths(root).cancel`. Single source of truth for the naming convention
 *  `cancel.js` (write), `attempts.js` and `supervisor.js` (read) all share. */
export function cancelMarkerPath(root, id) {
  return path.join(paths(root).cancel, id);
}

/** Does a cancel marker exist for `id`? Existence-only -- its contents (a
 *  timestamp, written by `cancel.js`) are never read by any consumer. */
export function isCancelled(root, id) {
  return fs.existsSync(cancelMarkerPath(root, id));
}

/** Write the cancel marker for `id`, durably and idempotently. Single writer
 *  used by every "we have accepted a cancellation" site (`cancel.js`'s
 *  `lane cancel`, `wait.js`'s Ctrl-C forwarding, `supervisor.js`'s own
 *  signal handlers) -- BRAIN-319 T3b-5: a cancellation a caller has already
 *  decided to honour must be recorded BEFORE anything else happens, so a
 *  later `publishTerminal`/`isCancelled` check can never miss it. */
export function writeCancelMarkerFile(root, id) {
  fs.mkdirSync(paths(root).cancel, { recursive: true });
  atomicWriteFile(cancelMarkerPath(root, id), String(Date.now()));
}

/** Deterministic path of a ticket's queue-timeout expiry marker (BRAIN-320 S1d) --
 *  same one-file-per-id convention as `cancelMarkerPath`, but a DISTINCT
 *  directory, so "expired" and "cancelled" can never be confused by a later
 *  reader even though both end a queued ticket the same way (never leased). */
export function expireMarkerPath(root, id) {
  return path.join(paths(root).expire, id);
}

/** Does a queue-timeout expiry marker exist for `id`? Existence-only, same
 *  contract as `isCancelled`. */
export function isExpired(root, id) {
  return fs.existsSync(expireMarkerPath(root, id));
}

/** Write the queue-timeout expiry marker for `id`, durably and idempotently --
 *  the expiry counterpart of `writeCancelMarkerFile`, written by
 *  `scheduler.js`'s `tryStart` under the same admission lock as every other
 *  decision it makes. */
export function writeExpireMarkerFile(root, id) {
  fs.mkdirSync(paths(root).expire, { recursive: true });
  atomicWriteFile(expireMarkerPath(root, id), String(Date.now()));
}

/** Deterministic path of a ticket's withdraw marker (BRAIN-436): a queued remote ticket its submitter has taken back to
 *  move it to another runner. A DISTINCT directory from cancel/expire so the three can never be confused. */
export function withdrawMarkerPath(root, id) {
  return path.join(paths(root).withdraw, id);
}

/** Does a withdraw marker exist for `id`? Existence-only, same contract as `isCancelled`. */
export function isWithdrawn(root, id) {
  return fs.existsSync(withdrawMarkerPath(root, id));
}

/** Write the withdraw marker for `id`, fsynced. It is the irreversible commit of a withdrawal: written under the
 *  admission lock, never removed except with the ticket's other markers, and `tryStart` refuses a ticket that has it. */
export function writeWithdrawMarkerFile(root, id) {
  const dir = paths(root).withdraw;
  const created = !fs.existsSync(dir);
  fs.mkdirSync(dir, { recursive: true });
  if (created) fsyncDirectory(root);
  atomicWriteFile(withdrawMarkerPath(root, id), String(Date.now()), { fsync: true });
}

export function supersededMarkerPath(root, id) {
  return path.join(paths(root).superseded, id);
}

/** The id of the ticket that superseded `id`, or null. */
export function readSupersededBy(root, id) {
  try {
    return fs.readFileSync(supersededMarkerPath(root, id), 'utf8') || null;
  } catch {
    return null;
  }
}

export function removeSupersededMarker(root, id) {
  try {
    fs.unlinkSync(supersededMarkerPath(root, id));
  } catch {
    // none pending
  }
}

/** A cancelled result (or history row) that was a repeat push replacing it says so, and is exit 130 whoever wrote it. */
export function withSupersession(root, id, result) {
  const supersededBy = readSupersededBy(root, id);
  return supersededBy && result.cancelled ? { ...result, exit: 130, signal: null, reason: 'superseded', supersededBy } : result;
}

export function releasedMarkerPath(root, id) {
  return path.join(paths(root).released, id);
}

/** Every per-ticket marker file for `id`: the one list `clearTicketMarkers` and GC both delete from. */
export function ticketMarkerPaths(root, id) {
  return [cancelMarkerPath(root, id), expireMarkerPath(root, id), withdrawMarkerPath(root, id), supersededMarkerPath(root, id), releasedMarkerPath(root, id)];
}

export function removeReleasedMarker(root, id) {
  try {
    fs.unlinkSync(releasedMarkerPath(root, id));
  } catch {
    // none pending
  }
}

export function isReleased(root, id) {
  return fs.existsSync(releasedMarkerPath(root, id));
}

export function writeReleasedMarkerFile(root, id) {
  fs.mkdirSync(paths(root).released, { recursive: true });
  atomicWriteFile(releasedMarkerPath(root, id), String(Date.now()));
}

export function writeSupersededMarkerFile(root, id, byId) {
  fs.mkdirSync(paths(root).superseded, { recursive: true });
  atomicWriteFile(supersededMarkerPath(root, id), byId);
}

/** Make every withdraw marker's directory entry durable. A marker that exists may have been renamed in by a process that
 *  died before its own directory fsync, so an answer that relies on one existing must call this first. */
export function syncWithdrawMarkers(root) {
  fsyncDirectory(paths(root).withdraw);
}

export function ensureStateDirs(root = stateHome()) {
  const p = paths(root);
  for (const dir of [p.root, p.leases, p.queue, p.logs, p.results, p.cancel, p.expire, p.attempts]) {
    fs.mkdirSync(dir, { recursive: true });
  }
  return p;
}

/**
 * Write `data` to `file` atomically: write to a temp file in the same dir, then rename. Never follows symlinks.
 * `fsync` makes the result durable across power loss: the file is fsynced before the rename and the directory after it,
 * so neither the bytes nor the rename can be lost behind a later write. Without it a crash can leave a zero-byte file,
 * so every record a later read must find intact (queue records, the queue seq, migration and pending writes) passes it.
 */
export function atomicWriteFile(file, data, { fsync = false } = {}) {
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = path.join(dir, `.tmp-${process.pid}-${crypto.randomBytes(6).toString('hex')}`);
  if (fsync) {
    const fd = fs.openSync(tmp, 'wx');
    try {
      fs.writeFileSync(fd, data);
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
  } else {
    fs.writeFileSync(tmp, data, { flag: 'wx' });
  }
  fs.renameSync(tmp, file);
  if (fsync) fsyncDirectory(dir);
}

/** Make a rename, create or unlink inside `dir` durable. */
export function fsyncDirectory(dir) {
  const dirFd = fs.openSync(dir, 'r');
  try {
    fs.fsyncSync(dirFd);
  } finally {
    fs.closeSync(dirFd);
  }
}

/** Make a file's contents durable (its data, not the directory entry that names it: see `fsyncDirectory`). */
export function fsyncFile(file) {
  const fd = fs.openSync(file, 'r');
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
}

/**
 * `mkdir -p` that survives power loss. Fsyncs `dir` and every ancestor up to `boundary` inclusive, never above it, whether this
 * call created a component or it already existed: an existing component may have been linked by a process that died before its own
 * directory fsync. Outermost first. `boundary` is required and must contain `dir`.
 */
export function ensureDurableDir(dir, { boundary } = {}) {
  if (!boundary) throw new TypeError('ensureDurableDir requires a boundary');
  const target = path.resolve(dir);
  const top = path.resolve(boundary);
  if (target !== top && !target.startsWith(`${top}${path.sep}`)) throw new Error(`ensureDurableDir: ${target} is not inside ${top}`);
  fs.mkdirSync(target, { recursive: true });
  const chain = [];
  for (let d = target; ; d = path.dirname(d)) {
    chain.unshift(d);
    if (d === top) break;
  }
  for (const d of chain) fsyncDirectory(d);
}

export function atomicWriteJson(file, obj, opts) {
  atomicWriteFile(file, `${JSON.stringify(obj, null, 2)}\n`, opts);
}

export const DRAINING_MESSAGE = 'scheduler migration pending (draining)';

/** Thrown by `assertNotMigrating`; callers map it to exit 75 ("try again later", the same convention as a lock timeout). */
export class MigrationInProgressError extends Error {
  constructor(message = 'scheduler migration in progress') {
    super(message);
    this.name = 'MigrationInProgressError';
    this.code = 'LANE_MIGRATION_IN_PROGRESS';
  }
}

/** What `lane migrate-scheduler --when-idle` writes into PAUSE when IT pauses the broker (see `pausedByDrain`). Includes the owner's pid, so no other pause can carry it by accident. */
export const drainPauseReason = (pid) => `paused for scheduler migration (lane migrate-scheduler --when-idle, pid ${pid})`;

/**
 * The drain marker, or null when there is none. `state` is:
 *  - `live`: the `lane migrate-scheduler --when-idle` that wrote it is running (pid alive AND the same start time, which
 *    defeats pid reuse; see `isProcessAlive`);
 *  - `stale`: it parsed, and its owner is confirmed gone;
 *  - `unknown`: the file cannot be read, parsed or understood. Fails closed: intake refuses, and nothing deletes it until
 *    it can be judged (`drainBlocksIntake`, `clearStaleDrainMarker`). An operator clears one by hand: see docs/reference/runner-lifecycle.md "Taking a runner out of rotation".
 * `pausedByDrain` is true when that drain, not an operator, paused the broker (so recovery may resume it).
 */
export function readDrainMarker(root) {
  const file = paths(root).draining;
  let raw;
  try {
    raw = fs.readFileSync(file, 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT') return null;
    return { state: 'unknown', pid: null, startedAt: null, startTime: null, pausedByDrain: false };
  }
  let marker;
  try {
    marker = JSON.parse(raw);
  } catch {
    marker = null;
  }
  if (marker === null || typeof marker !== 'object' || !Number.isInteger(marker.pid)) {
    return { state: 'unknown', pid: null, startedAt: null, startTime: null, pausedByDrain: false };
  }
  return {
    state: isProcessAlive(marker.pid, marker.startTime) ? 'live' : 'stale',
    pid: marker.pid,
    startedAt: marker.startedAt ?? null,
    startTime: marker.startTime ?? null,
    pausedByDrain: marker.pausedByDrain === true,
  };
}

/** Does this marker refuse new intake? Everything but a confirmed-dead owner does. */
export const drainBlocksIntake = (marker) => marker !== null && marker.state !== 'stale';

/**
 * Release the pause a drain made, if it still owns it: the marker says the drain paused the broker AND PAUSE still holds
 * that drain's own reason. A pause someone else set (or re-set) is never touched. Caller holds the broker lock.
 */
export function releaseDrainPause(root, marker) {
  const file = paths(root).pause;
  if (!marker.pausedByDrain || marker.pid === null) return false;
  let reason;
  try {
    reason = fs.readFileSync(file, 'utf8');
  } catch {
    return false;
  }
  if (reason !== drainPauseReason(marker.pid)) return false;
  fs.rmSync(file, { force: true });
  fsyncDirectory(root);
  return true;
}

/**
 * Clean up after a SIGKILLed drain: resume the broker if that drain paused it (`releaseDrainPause`), then remove its
 * marker. Only a marker that parsed AND whose owner is confirmed dead is touched; an `unknown` one stays. Caller holds
 * the broker lock: an unlocked remove could delete a marker a new drain just wrote. Returns whether one was removed.
 */
export function clearStaleDrainMarker(root) {
  const marker = readDrainMarker(root);
  if (marker?.state !== 'stale') return false;
  releaseDrainPause(root, marker);
  fs.rmSync(paths(root).draining, { force: true });
  fsyncDirectory(root);
  return true;
}

/**
 * Test seam (precedent: LANE_BROKER_TEST_PAUSE_AFTER_TICKET_ID): `LANE_BROKER_TEST_DRAIN_AT=<point>` starts a drain, owned by
 * the live pid in `LANE_BROKER_TEST_DRAIN_PID`, the moment a caller reaches `<point>`, so a test can land the drain
 * exactly in the window between an intake check and the write it guards. A no-op unless the variable is set.
 */
export function testDrainAt(root, point) {
  if (process.env.LANE_BROKER_TEST_DRAIN_AT !== point) return;
  const pid = Number(process.env.LANE_BROKER_TEST_DRAIN_PID);
  atomicWriteJson(paths(root).draining, { pid, startTime: processStartTime(pid) ?? null, startedAt: Date.now() });
}

/**
 * Test seam: `LANE_BROKER_TEST_HOLD_AT=<point>` makes a caller reaching `<point>` write `LANE_BROKER_TEST_HOLD_READY` and wait
 * for `LANE_BROKER_TEST_HOLD_GO` to exist, so a test can act at an exact point of a multi-step intake. A no-op unless set.
 */
export async function testHoldAt(point) {
  if (process.env.LANE_BROKER_TEST_HOLD_AT !== point) return;
  fs.writeFileSync(process.env.LANE_BROKER_TEST_HOLD_READY, 'x');
  while (!fs.existsSync(process.env.LANE_BROKER_TEST_HOLD_GO)) await sleep(20);
}

/**
 * The one guard every new-code intake entry point calls. Existence-only for `migrating` (the migrator's own business);
 * a drain marker refuses while its owner is alive or it cannot be judged, so a SIGKILLed `--when-idle` cannot block
 * intake for ever (a stale marker is ignored) but a half-written or damaged one never lets intake through.
 */
export function assertNotMigrating(root) {
  if (fs.existsSync(paths(root).migrating)) throw new MigrationInProgressError();
  if (drainBlocksIntake(readDrainMarker(root))) throw new MigrationInProgressError(DRAINING_MESSAGE);
}

/** An unreadable record found by a strict listing; `file` names it. */
export class UnreadableRecordError extends Error {
  constructor(file, cause) {
    super(`${file}: ${cause}`);
    this.name = 'UnreadableRecordError';
    this.file = file;
  }
}

/**
 * Fail-closed counterpart of `readJsonSafe` + `.filter(Boolean)`: every `*.json` in `dir`, sorted by name, THROWING
 * `UnreadableRecordError` for any file that cannot be read or is not a JSON object. Only a file that vanishes between
 * the listing and the read (a benign removal race) is skipped, as is a directory that does not exist.
 */
export function listJsonRecordsStrict(dir) {
  let names;
  try {
    names = fs.readdirSync(dir).sort();
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw new UnreadableRecordError(dir, err.message);
  }
  const records = [];
  for (const name of names.filter((n) => n.endsWith('.json'))) {
    const file = path.join(dir, name);
    let record;
    try {
      record = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch (err) {
      if (err.code === 'ENOENT') continue;
      throw new UnreadableRecordError(file, err.message);
    }
    if (record === null || typeof record !== 'object' || Array.isArray(record)) throw new UnreadableRecordError(file, 'not a JSON object');
    records.push(record);
  }
  return records;
}

/**
 * Encode one fingerprint value so the join below can't be forged: a plain
 * `number` is its bare `String(...)` form (a JS number's string form never
 * contains the `|` delimiter or a quote character, and this keeps the
 * fingerprint of today's all-numeric callers byte-identical to before this
 * function existed — no forced reset of already-persisted gate state).
 * Anything else (string, boolean, etc.) goes through `JSON.stringify`, which
 * is self-delimiting: it owns its surrounding quotes and escapes any
 * interior quote or backslash, so an embedded `|` inside a string value
 * stays unambiguously inside that one token instead of reading as a
 * separator. Mixing a bare number token with a quoted JSON token is also
 * how `1` and `"1"` end up encoded differently, which a delimiter-joined
 * `String(value)` on its own would not do.
 */
function encodeFingerprintValue(value) {
  return typeof value === 'number' ? String(value) : JSON.stringify(value);
}

/**
 * Fingerprint of the threshold values that govern a gate's hysteresis
 * (order matters), so a config change can be detected against shared,
 * unversioned gate state written by multiple independent readers —
 * concurrent supervisors reload their own config independently and all
 * write the same shared file, so a threshold edit lands mid-countdown for
 * some of them and not others; blending a countdown started under old
 * thresholds with samples judged under new ones can produce a decision no
 * config that was ever installed would have produced. Not a cryptographic
 * hash, just a stable, cheap-to-compute-every-poll join. Shared by every
 * gate (src/load.js, src/admission.js) so they can't drift apart by each
 * keeping a private copy.
 */
export function fingerprintOf(...values) {
  return values.map(encodeFingerprintValue).join('|');
}

export function readJsonSafe(file) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return null;
  }
}

const DRAIN_MARKER_VERSION = 1;
const DRAIN_REASON_MAX = 200;
export const DRAIN_UNREADABLE_REASON = 'drain marker unreadable';
const DEFAULT_DRAIN_REASON = 'drained by operator';
/** BRAIN-350: the `reason` of an `unfinished` runner record for a job the runner stopped because its host is shutting down. */
export const RUNNER_SHUTDOWN_REASON = 'runner-shutdown';
/** The reason on every result settled because a queued ticket's supervisor died before admission (BRAIN-457, BRAIN-605). */
export const DEAD_QUEUED_SUPERVISOR_REASON = 'supervisor-died-while-queued';
/** PKG-601: the reason on a pull claim the agent returns because its own host's memory kept local admission from ever admitting it; the queue requeues it without counting a failure. */
export const MEMORY_STALLED_REASON = 'admission-memory-stalled';
/** BRAIN-350: the same stop when the runner cannot prove the job is dead; the submitter treats it as possibly still running. */
export const RUNNER_SHUTDOWN_UNPROVEN_REASON = 'runner-shutdown-unproven';
/** BRAIN-350 S3: every reason that PROVES a runner no longer holds the job, so the submitter may place it again (a reconcile `lost` reason; `runner-lost` only from a runner-confirmed gone, never the unreachable bound, which settles the ticket instead). */
export const LOST_REASONS = new Set([RUNNER_SHUTDOWN_REASON, 'runner-lost', 'runner-offline', 'runner-never-started']);

/** A drain reason is shown to operators and in submitter logs: no ANSI/control characters, one line, at most 200 chars. */
export function sanitizeDrainReason(raw) {
  const clean = String(raw ?? '')
    // eslint-disable-next-line no-control-regex
    .replace(/\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?/g, '')
    // eslint-disable-next-line no-control-regex
    .replace(/\x1b\[[0-?]*[ -/]*[@-~]?/g, '')
    // eslint-disable-next-line no-control-regex
    .replace(/[\u0000-\u001f\u007f-\u009f]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  return clean.slice(0, DRAIN_REASON_MAX);
}

export const HUMAN_DRAIN_OWNER = 'human';
export const DRAIN_MODES = ['wait', 'interrupt'];
export const DRAIN_OWNER_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;
const DRAIN_UNREADABLE = (owner) => ({ owner, reason: DRAIN_UNREADABLE_REASON, since: null, unreadable: true });

const drainFileOf = (root, owner) => (owner === HUMAN_DRAIN_OWNER ? paths(root).remoteDrain : path.join(paths(root).drainOwners, `${owner}.json`));

// A malformed marker FAILS CLOSED (draining, unreadable, unknown since); shape is checked here because readJsonSafe cannot tell a parse failure from JSON `null`.
const loadDrainFile = (file, owner) => parseDrain(readDrainJson(file), owner);

/** What the file holds: undefined when there is none, null when it cannot be read or parsed. */
function readDrainJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch (err) {
    return err.code === 'ENOENT' ? undefined : null;
  }
}

function parseDrain(m, owner) {
  if (m === undefined) return null;
  const ok = m && typeof m === 'object' && !Array.isArray(m) && m.version === DRAIN_MARKER_VERSION && typeof m.reason === 'string' && Number.isFinite(m.since) && (m.expiresAt === undefined || Number.isFinite(m.expiresAt));
  if (!ok) return DRAIN_UNREADABLE(owner);
  const marker = {
    owner, reason: sanitizeDrainReason(m.reason) || DEFAULT_DRAIN_REASON, since: m.since, unreadable: false,
    ...(m.expiresAt === undefined ? {} : { expiresAt: m.expiresAt }),
    ...(typeof m.drainId === 'string' ? { drainId: m.drainId } : {}),
    ...(typeof m.applied === 'string' ? { applied: m.applied } : {}),
    ...(DRAIN_MODES.includes(m.mode) ? { mode: m.mode } : {}),
  };
  // BRAIN-350: a shutdown drain ends with the boot it was written in (the host comes back taking work), unless it replaced a drain somebody set: that one, kept inside it, is in force again.
  if (m.shutdown === true) {
    // the kernel boot id survives a wall-clock correction that shifts `bootId`; an old marker (none stored) or a host without one keeps `bootId`
    const kernel = typeof m.kernelBootId === 'string' ? kernelBootId() : null;
    if (kernel !== null ? m.kernelBootId !== kernel : m.bootId !== bootId()) return parseDrain(m.kept, owner);
    return { ...marker, shutdown: true };
  }
  return marker;
}

const drainExpired = (marker, now) => Number.isFinite(marker.expiresAt) && marker.expiresAt <= now;

function drainOwnersOnDisk(root) {
  let names;
  try {
    names = fs.readdirSync(paths(root).drainOwners);
  } catch (err) {
    return err.code === 'ENOENT' ? [HUMAN_DRAIN_OWNER] : [HUMAN_DRAIN_OWNER, null];
  }
  const owners = names.filter((n) => n.endsWith('.json')).map((n) => n.slice(0, -'.json'.length)).filter((o) => DRAIN_OWNER_RE.test(o) && o !== HUMAN_DRAIN_OWNER).sort();
  return [HUMAN_DRAIN_OWNER, ...owners];
}

export function readDrainMarkers(root = stateHome(), now = Date.now()) {
  return drainOwnersOnDisk(root).flatMap((owner) => {
    if (owner === null) return [DRAIN_UNREADABLE('unknown')];
    const marker = loadDrainFile(drainFileOf(root, owner), owner);
    return marker === null || drainExpired(marker, now) ? [] : [marker];
  });
}

export function readRemoteDrain(root = stateHome()) {
  const first = readDrainMarkers(root)[0];
  if (!first) return null;
  const { reason, since, unreadable, shutdown } = first;
  return { reason, since, unreadable, ...(shutdown ? { shutdown } : {}) };
}

// Called under the state lock, so a re-drain cannot land between the read and the unlink.
export function pruneExpiredDrains(root, now = Date.now()) {
  for (const owner of drainOwnersOnDisk(root).filter((o) => o !== null)) {
    const file = drainFileOf(root, owner);
    const marker = loadDrainFile(file, owner);
    if (marker !== null && drainExpired(marker, now)) fs.rmSync(file, { force: true });
  }
}

export async function writeRemoteDrain(root, reason, { shutdown = false, timeoutMs, owner = HUMAN_DRAIN_OWNER, expiresAt, drainId, mode, applied } = {}) {
  return withLock(root, () => {
    pruneExpiredDrains(root);
    const file = drainFileOf(root, owner);
    const raw = readDrainJson(file);
    const prev = parseDrain(raw, owner); // null after a reboot when nothing was kept
    const kept = raw?.shutdown === true && !prev?.unreadable ? raw.kept : raw;
    const marker = {
      version: DRAIN_MARKER_VERSION,
      reason: sanitizeDrainReason(reason) || DEFAULT_DRAIN_REASON,
      since: prev && !prev.unreadable ? prev.since : Date.now(),
      host: os.hostname(),
      ...(owner === HUMAN_DRAIN_OWNER ? {} : { owner }),
      ...(expiresAt === undefined ? {} : { expiresAt }),
      ...(drainId === undefined ? {} : { drainId }),
      ...(applied === undefined ? {} : { applied }),
      ...(mode === undefined ? {} : { mode }),
      ...(shutdown ? { shutdown: true, bootId: bootId(), ...(kernelBootId() ? { kernelBootId: kernelBootId() } : {}), ...(kept === undefined ? {} : { kept }) } : {}),
    };
    fs.mkdirSync(path.dirname(file), { recursive: true });
    atomicWriteJson(file, marker, { fsync: true });
    return { owner, reason: marker.reason, since: marker.since, unreadable: false, ...(expiresAt === undefined ? {} : { expiresAt }), ...(drainId === undefined ? {} : { drainId }), ...(applied === undefined ? {} : { applied }), ...(mode === undefined ? {} : { mode }), ...(shutdown ? { shutdown: true } : {}) };
  }, { timeoutMs });
}

export async function clearRemoteDrain(root, owner = HUMAN_DRAIN_OWNER) {
  const file = drainFileOf(root, owner);
  return withLock(root, () => {
    pruneExpiredDrains(root);
    try {
      fs.unlinkSync(file);
    } catch (err) {
      if (err.code === 'ENOENT') return false;
      throw new Error(`cannot remove drain marker ${file}: ${err.message}`);
    }
    fsyncDirectory(path.dirname(file));
    return true;
  });
}

export function appendHistory(root, record) {
  try {
    fs.appendFileSync(paths(root).history, `${JSON.stringify(record)}\n`);
  } catch {
    // Disk-full or similar on the history log must never fail the lane.
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Is the owner of the lock alive? Fails closed: an indeterminate probe never counts as stale. */
function isLockOwnerAlive(owner) {
  if (!owner || owner.unreadable) return false;
  if (!isPidAlive(owner.pid)) return false;
  if (!owner.start) return true; // couldn't capture a start time at acquire time; fall back to pid-alive
  const same = sameProcessStart(owner.pid, owner.start);
  if (same === undefined) return true; // probe failed: fail closed, never steal
  if (same === null) return isPidAlive(owner.pid); // the probe alone cannot declare a pid that kill(0) just saw alive dead
  return same;
}

/**
 * What `withLock` and `recoverDeadLock` observe in a lock's `owner.json`: the parsed owner, or, when the file is empty or unparsable and
 * was last written before this boot (a power cut left it so: the file was never fsynced), a stand-in owner that is dead by definition.
 * The stand-in's token is the file's inode and mtime, so the tomb CAS keys on that exact file. Null when the file is absent, or is
 * unreadable but not provably from a previous boot (it may be a lock being written right now), or the boot time is unknown.
 * Using the boot time here is safe even though the wall clock can step: a live owner is published by one rename, never visible
 * half-written, so only a file that really is empty or unparsable is ever compared with it; and the boot time is read once per process.
 */
function observeLockOwner(ownerFile) {
  let raw;
  try {
    raw = fs.readFileSync(ownerFile, 'utf8');
  } catch {
    return null; // a failed read (EMFILE, EIO, EACCES, ENOENT) says nothing about the content
  }
  let owner = null;
  try {
    owner = JSON.parse(raw);
  } catch {
    // unparsable: falls through to the stand-in
  }
  if (owner && typeof owner === 'object' && !Array.isArray(owner)) return owner;
  const boot = bootTimeMs();
  if (boot === null) return null;
  let stat;
  try {
    stat = fs.statSync(ownerFile);
  } catch {
    return null;
  }
  if (stat.mtimeMs >= boot) return null;
  return { pid: 'unreadable', token: `unreadable-${stat.ino}-${stat.mtimeMs}`, unreadable: true };
}

function deadHolder(owner) {
  return owner.unreadable ? 'an unreadable owner.json from a previous boot' : `dead pid ${owner.pid}`;
}

/** How long a tomb (a moved-aside dead lock dir) is kept before GC removes it. Exported for tests.
 * 7 days: the residual this trades off against is a contender suspended longer than the TTL
 * between observing a dead owner and attempting its rename — 7 days makes that a non-event on a
 * machine that reboots. */
export const TOMB_TTL_MS = 7 * 24 * 60 * 60 * 1000;

/** Deterministic tomb path for a dead owner: one per crashed holder (pid + its random token). */
function tombPath(root, ownerPid, ownerToken) {
  return path.join(root, `.lock-tomb-${ownerPid}-${ownerToken}`);
}

/**
 * Thrown by `withLock` when it gives up waiting for the global lock, on every
 * timeout path. Contention, not a fault: a caller that can simply try again
 * (a queued supervisor's poll loop) catches this class by identity, never by
 * message text.
 */
export class LockTimeoutError extends Error {
  constructor(message) {
    super(message);
    this.name = 'LockTimeoutError';
    this.code = 'LANE_LOCK_TIMEOUT';
  }
}

let lockContentionPolicy = null;

/**
 * BRAIN-730: a process that must not die of lock contention (the supervisor) sets this. A `withLock` that did not pass its own
 * `timeoutMs` then reports a live-holder timeout to `onContention(err)`, backs off with jitter and starts a fresh acquisition,
 * instead of throwing. Only acquisition is retried, never the callback, and never against a holder in this same process.
 */
export function setLockContentionPolicy({ onContention }) {
  lockContentionPolicy = { onContention };
}

export function resetLockContentionPolicy() {
  lockContentionPolicy = null;
}

const BUSY_WAIT_CAP_MS = 250;

/**
 * PKG-462: how a contender waits on a lock whose owner is alive. Full-jitter exponential backoff from `pollMs`, capped at
 * BUSY_WAIT_CAP_MS (never below `pollMs`), restarting whenever the holder (its token) changes or `reset()` is called.
 */
function createBusyBackoff(pollMs, random = Math.random) {
  let streak = 0;
  let holderToken;
  return {
    next(token) {
      if (token !== holderToken) streak = 0;
      holderToken = token;
      const ceiling = Math.min(pollMs * 2 ** streak, Math.max(BUSY_WAIT_CAP_MS, pollMs));
      streak = Math.min(streak + 1, 30);
      return random() * ceiling;
    },
    reset() {
      streak = 0;
      holderToken = undefined;
    },
  };
}

const CONTENTION_BACKOFF_MIN_MS = 100;
const CONTENTION_BACKOFF_MAX_MS = 2000;
const UNREADABLE_OWNER_DEADLINES_MAX = 3;

// `LANE_BROKER_TEST_LOCK_TIMEOUT_MS` (docs/guides/testing.md "Testing hooks") shortens the
// default acquire deadline so a test can force a timeout without holding the
// lock for 15s.
function lockTimeoutMsDefault() {
  const override = Number(process.env.LANE_BROKER_TEST_LOCK_TIMEOUT_MS);
  return Number.isFinite(override) && override > 0 ? override : 15_000;
}

/**
 * Best-effort GC of tombs older than TOMB_TTL_MS. Run once per withLock call,
 * before the acquire loop. A contender suspended for longer than the TTL
 * between reading a dead owner and attempting the takeover rename could in
 * theory displace a live lock that has since re-acquired the same tomb name
 * (vanishingly unlikely: tokens are random UUIDs) — that is the accepted
 * bound this TTL trades off against leaking tomb directories forever.
 *
 * Ages tombs by the `stolen-at` timestamp written INSIDE the directory at
 * takeover time, never by the directory's own mtime: renaming lockDir onto
 * the tomb path keeps the directory's OLD mtime (only its parent changes on a
 * rename), so a lock acquired more than TTL ago would otherwise become an
 * immediately GC-eligible tomb the instant it is moved — and deleting a fresh
 * tomb reopens the exact stale-contender hole the tomb exists to close. A
 * tomb with a missing or unparsable `stolen-at` is kept (fail safe: never
 * delete what we cannot date).
 */
function gcTombs(root) {
  let names;
  try {
    names = fs.readdirSync(root);
  } catch {
    return;
  }
  const now = Date.now();
  for (const name of names) {
    if (!name.startsWith('.lock-tomb-')) continue;
    const full = path.join(root, name);
    let raw;
    try {
      raw = fs.readFileSync(path.join(full, 'stolen-at'), 'utf8');
    } catch {
      continue; // missing stamp: keep, fail safe
    }
    // Strict: a real stamp is a positive epoch-ms integer. Number('') is 0
    // and passes isFinite, which would make an empty or truncated stamp read
    // as 1970 and GC a brand-new tomb — the exact hole this stamp closes.
    const stolenAtMs = /^\d{12,}$/.test(raw.trim()) ? Number(raw.trim()) : NaN;
    if (!Number.isFinite(stolenAtMs)) continue; // missing/empty/unparsable stamp: keep, fail safe
    if (now - stolenAtMs > TOMB_TTL_MS) {
      try {
        fs.rmSync(full, { recursive: true, force: true });
      } catch {
        // leaked; harmless, will be retried on a future GC pass
      }
    }
  }
}

/**
 * Best-effort GC of `.lock-stage-<pid>-<rand>` directories a crashed acquirer left behind. A stage is only ever renamed by the process
 * that made it, so one whose pid is dead (the liveness check the dead-owner takeover uses), or whose mtime is before this boot, can
 * never be renamed again; one whose pid is alive is left alone. A stage is renamed aside before it is removed (as release does): a
 * recursive remove unlinks `owner.json` first, and an acquirer whose stage was misjudged must find it gone, never renamed empty onto `lock/`.
 */
function gcStages(root) {
  let names;
  try {
    names = fs.readdirSync(root);
  } catch {
    return;
  }
  const boot = bootTimeMs();
  for (const name of names) {
    const m = /^\.lock-stage-(\d+|gc)-[0-9a-f]+$/.exec(name);
    if (!m) continue;
    let doomed = path.join(root, name);
    try {
      if (m[1] !== 'gc') {
        const beforeBoot = boot !== null && fs.statSync(doomed).mtimeMs < boot;
        if (!beforeBoot && isLockOwnerAlive({ pid: Number(m[1]) })) continue;
        const aside = path.join(root, `.lock-stage-gc-${crypto.randomBytes(6).toString('hex')}`);
        fs.renameSync(doomed, aside);
        doomed = aside;
      }
      fs.rmSync(doomed, { recursive: true, force: true });
    } catch {
      // gone already, or leaked; retried on a future GC pass
    }
  }
}

/**
 * Take over a lock whose owner was just observed dead, by renaming the whole
 * lock DIRECTORY onto a tomb path. This replaces an earlier claim/tomb-FILE
 * protocol that CAS'd only on the *existence* of a fixed `owner.json` name:
 * a delayed, stale rename from a contender that observed the same dead owner
 * could land on a NEW, live owner's record (a fixed destination name means
 * "does src still exist" is not the same question as "is src still the dead
 * owner I observed"), and two independent stale contenders promoting two
 * different dead observations could both end up believing they hold the
 * lock. Renaming the DIRECTORY, keyed by a name derived from the dead
 * owner's own (pid, token), fixes both: the tomb name is deterministic per
 * dead acquisition, so a second stale contender's rename onto the SAME tomb
 * name fails atomically (rename onto an existing non-empty directory is
 * ENOTEMPTY/EEXIST) instead of silently succeeding on unrelated state.
 *
 *   1. Re-read owner.json fresh; if its token no longer matches what we
 *      observed, someone already recovered this dead lock — give up and let
 *      the caller loop.
 *   2. `renameSync(lockDir, tomb)`, tomb = `.lock-tomb-<pid>-<token>` under
 *      root (sibling of lockDir, not inside it — the rename must move the
 *      whole lockDir, so the destination can't be a path under itself).
 *      Any failure here means we lost the race: either another contender
 *      already moved this exact dead lock to the same tomb name (tomb
 *      exists, non-empty -> ENOTEMPTY/EEXIST), or lockDir is already gone or
 *      was re-acquired out from under us.
 *   3. Verify what we actually moved: read `tomb/owner.json` and confirm its
 *      token still matches. This should be unreachable — while `owner.json`
 *      names a dead pid and the tomb name is derived from that exact
 *      (pid, token) pair, nothing else can have repopulated lockDir with a
 *      DIFFERENT live owner under the same tomb name — but if it somehow
 *      happens, rename the tomb back onto lockDir rather than strand a live
 *      lock in tomb form; if that restore itself fails, throw loudly rather
 *      than silently leave the lock undiscoverable.
 *   4. Do NOT delete the tomb. It must persist: a stale contender B that
 *      observed the SAME dead owner will later attempt
 *      `renameSync(lockDir, tomb)` with the identical tomb name; because the
 *      tomb still exists and is non-empty, B's rename fails, so B can never
 *      move the live lock that a subsequent acquire will have placed back at
 *      lockDir. Deleting the tomb here is exactly the hole this protocol
 *      replaces (an earlier version deleted it immediately after a
 *      successful takeover, which reopened the same stale-contender race).
 *      Tombs are tiny (one JSON file) and are reclaimed by `gcTombs` above.
 *
 * Returns true if this call moved the dead lock dir out of the way (the
 * lockDir path is now free for anyone, including us, to acquire normally on
 * the next loop iteration); false if we lost the race. Neither outcome
 * grants ownership by itself — the caller always re-enters the normal
 * acquire path afterward.
 */
function recoverDeadLock(root, lockDir, ownerFile, observedOwner) {
  const current = observeLockOwner(ownerFile);
  if (!current || current.token !== observedOwner.token) {
    return false; // already recovered by someone else; re-evaluate from scratch
  }

  // Stamp the takeover time INSIDE the directory before moving it, so GC can
  // age the tomb by when it was taken over rather than by the directory's
  // own (stale, pre-rename) mtime. Writing into a dead owner's dir is
  // harmless; if the owner has meanwhile changed to a live one, the stray
  // file rides along until release renames the whole dir away. If the write
  // fails, a tomb without a stamp must never be created by us — skip the
  // rename and report the loss like any other failed takeover.
  try {
    // Atomic stamp: a per-contender temp file renamed onto `stolen-at`. Two
    // contenders racing plain writeFileSync on the SAME path can leave it
    // momentarily EMPTY (one truncates while the other is descheduled), and
    // an empty stamp must never read as "ancient" to GC. Rename replaces the
    // whole content or nothing.
    const stampTmp = path.join(lockDir, `stolen-at.${process.pid}.${crypto.randomBytes(4).toString('hex')}.tmp`);
    fs.writeFileSync(stampTmp, String(Date.now()));
    fs.renameSync(stampTmp, path.join(lockDir, 'stolen-at'));
  } catch {
    return false;
  }

  const tomb = tombPath(root, observedOwner.pid, observedOwner.token);
  try {
    fs.renameSync(lockDir, tomb);
  } catch {
    return false;
  }

  const moved = observeLockOwner(path.join(tomb, 'owner.json'));
  if (!moved || moved.token !== observedOwner.token) {
    try {
      fs.renameSync(tomb, lockDir);
    } catch (err) {
      throw new Error('lane-broker: lock takeover displaced a live lock and could not restore it');
    }
    return false;
  }

  return true;
}

/**
 * Lock order (BRAIN-597): `withLock` serves several locks by `lockPath` (the broker lock by default; `runner-watch.lock` and
 * `runner-unreachable.lock`, group `heartbeat`). A lock of one group is never taken while holding one of another group, so a
 * broker-lock holder cannot wait on the heartbeat files and the reverse (the sweep, which takes the broker lock, runs after the
 * watch lock is released). The groups held by the current async context are tracked and a violation throws.
 */
// Each entry is a live handle `{ group, held }` that the release flips, because a timer or promise continuation created inside a
// callback keeps the context it was created in after the lock is gone; only entries still held count. Enforced within a process: a
// child process spawned while holding a lock does not inherit the held groups.
const heldGroups = new AsyncLocalStorage();
function assertLockOrder(group) {
  const held = (heldGroups.getStore() ?? []).filter((h) => h.held);
  const other = held.find((h) => h.group !== group)?.group;
  if (other) throw new Error(`lane-broker: lock order violation: taking a ${group} lock while holding a ${other} lock`);
}

/**
 * Acquire the global mutex. Ownership is published atomically: the owner
 * file is written inside a staging directory first, then the whole staging
 * directory is renamed onto the lock dir path. A rename onto an existing
 * non-empty directory fails atomically (ENOTEMPTY/EEXIST/ENOTDIR), so a
 * contender can never observe a lock dir with no owner file — the two-step
 * mkdir-then-write race this replaces is exactly what let a mid-acquire lock
 * be mistaken for stale and stolen.
 *
 * Release is: rename the whole lock dir away (one atomic syscall so the
 * "lock" path goes straight from existing-with-our-owner to gone) then `rm`
 * it, guarded by a compare-and-remove fallback keyed on our token if the
 * rename itself fails. A live holder can never be displaced under this
 * protocol (see below), so whoever reaches release is always the
 * legitimate holder.
 *
 * Recovery (taking over a lock whose owner is confirmed dead — pid + start
 * time, to defeat pid reuse, never elapsed time alone, and never on an
 * indeterminate liveness probe) is `recoverDeadLock` (above): rename the
 * whole lock DIRECTORY onto a tomb path keyed by the dead owner's own
 * (pid, token), so the CAS is on "is this still the exact dead lock I
 * observed", not merely "does a fixed-name file still exist". At most one
 * contender's rename can land on any given tomb name; every later one gets
 * ENOTEMPTY/EEXIST and has lost the race. The tomb is never deleted early —
 * see `recoverDeadLock`'s own comment for why that permanence is what makes
 * a second, stale contender's takeover of the SAME dead owner fail cleanly
 * instead of silently displacing whoever re-acquired lockDir since.
 *
 * `recoverDeadLock` never itself grants ownership: whether it moves the dead
 * lock aside or loses that race, the caller always loops back to the normal
 * acquire path above, and the lockDir path (now absent, since the dead lock
 * was moved to its tomb) is acquired by whichever contender's staging
 * rename lands first — the same single-winner rename semantics as any other
 * acquire, so no separate "I already hold it" special case exists.
 *
 * Invariants: lockDir exists <=> someone holds it, or a foreign/legacy dir
 * with no readable owner.json sits there (timed out and reported by name
 * rather than assumed stale). A live holder can never be displaced — nothing
 * in this protocol renames or removes lockDir except its own release, or a
 * takeover that first re-confirms the exact dead (pid, token) it is acting
 * on. Elapsed time alone never enters a takeover decision; liveness does,
 * plus one proof of death by boot: an empty or unparsable owner.json last
 * written before this boot (see `observeLockOwner`) belongs to no live process.
 */
export async function withLock(root, fn, { timeoutMs, pollMs = 25, lockPath = paths(root).lock, group = 'broker' } = {}) {
  assertLockOrder(group);
  const handle = { group, held: true };
  const lockDir = lockPath;
  const retryContention = timeoutMs === undefined && lockContentionPolicy !== null;
  if (timeoutMs === undefined) timeoutMs = lockTimeoutMsDefault();
  fs.mkdirSync(root, { recursive: true });
  const ownerFile = path.join(lockDir, 'owner.json');
  let deadline = Date.now() + timeoutMs;
  let backoffCeilingMs = CONTENTION_BACKOFF_MIN_MS;
  let unreadableDeadlines = 0;
  const backOff = async (err) => {
    lockContentionPolicy.onContention(err);
    await sleep(Math.random() * backoffCeilingMs);
    backoffCeilingMs = Math.min(backoffCeilingMs * 2, CONTENTION_BACKOFF_MAX_MS);
    deadline = Date.now() + timeoutMs;
  };
  const token = crypto.randomUUID();
  const start = processStartTime(process.pid);
  const busyBackoff = createBusyBackoff(pollMs);
  // The deadline and wait for a live holder; staging while one is visible only burns filesystem operations for a rename that cannot win.
  const waitOnLiveOwner = async (owner) => {
    if (Date.now() > deadline) {
      const err = new LockTimeoutError(`lane-broker: timed out waiting for the global lock held by pid ${owner.pid}`);
      // our own process holding it may be an awaited nested acquisition, which waiting can never end
      if (!retryContention || owner.pid === process.pid) throw err;
      await backOff(err);
      return;
    }
    await sleep(busyBackoff.next(owner.token));
  };

  gcTombs(root);
  gcStages(root);

  for (;;) {
    if (fs.existsSync(lockDir)) {
      const holder = observeLockOwner(ownerFile);
      if (holder && isLockOwnerAlive(holder)) {
        unreadableDeadlines = 0;
        await waitOnLiveOwner(holder);
        continue;
      }
    }
    busyBackoff.reset();
    const staging = path.join(root, `.lock-stage-${process.pid}-${crypto.randomBytes(6).toString('hex')}`);
    let acquired = false;
    try {
      fs.mkdirSync(staging, { recursive: true });
      const stagedOwner = path.join(staging, 'owner.json');
      fs.writeFileSync(
        stagedOwner,
        JSON.stringify({ pid: process.pid, token, start: start === undefined ? null : start, at: Date.now() }),
      );
      fs.renameSync(staging, lockDir);
      acquired = true;
      // Only the winner pays for durability. A crash before these leaves exactly the empty owner.json that observeLockOwner reclaims.
      try {
        fsyncFile(path.join(lockDir, 'owner.json'));
        fsyncDirectory(lockDir);
        fsyncDirectory(path.dirname(lockDir));
      } catch {
        // best effort: we hold the lock, and a failed fsync must not read as contention
      }
    } catch {
      // Any failure here (contention, or a transient ENOENT/EINVAL racing a
      // concurrent recoverer) must never escape as a hard error — it is
      // treated as contention and retried below.
      try {
        fs.rmSync(staging, { recursive: true, force: true });
      } catch {
        // already gone
      }
    }
    if (acquired) break;

    const owner = observeLockOwner(ownerFile);
    if (!owner) {
      // owner.json unreadable while lockDir still exists: a foreign/legacy
      // dir with no owner.json of our shape, or a transient race with a
      // concurrent recoverer's rename. Either way there is nothing to act
      // on but wait and re-evaluate; report by name rather than assume
      // stale.
      if (Date.now() > deadline) {
        const err = new LockTimeoutError(
          `lane-broker: timed out waiting for the global lock at ${lockDir} — owner.json is unreadable and not provably from a previous boot; needs manual removal`,
        );
        // a holder releasing between our rename and this read is ordinary contention; only a persistently unreadable owner is a fault
        if (!retryContention || ++unreadableDeadlines >= UNREADABLE_OWNER_DEADLINES_MAX) throw err;
        await backOff(err);
        continue;
      }
      await sleep(pollMs);
      continue;
    }
    unreadableDeadlines = 0;
    if (!isLockOwnerAlive(owner)) {
      // recoverDeadLock never itself grants ownership: whether it moves the
      // dead lock dir aside or loses that race, loop back to the top and
      // re-attempt the normal staging rename — the lockDir path is either
      // now free (we or someone else moved it to a tomb) or still occupied
      // by whoever won the CAS, and either way the single-winner rename
      // above is what actually decides the next owner.
      const won = recoverDeadLock(root, lockDir, ownerFile, owner);
      if (won && Date.now() > deadline && !retryContention) {
        // We moved a dead lock aside but our own deadline has passed: leave
        // the path free for whoever is still waiting and give up honestly.
        throw new LockTimeoutError(
          `lane-broker: timed out waiting for the global lock (recovered ${deadHolder(owner)}, but the deadline passed)`,
        );
      }
      if (won) continue;
      // Recovery lost the race or failed outright. A persistently failing
      // recovery (e.g. something occupies the tomb path and rename keeps
      // failing) must never spin the CPU with no sleep and no deadline
      // check — sleep and re-evaluate the deadline like any other
      // contention wait.
      if (Date.now() > deadline) {
        throw new LockTimeoutError(
          `lane-broker: timed out waiting for the global lock held by ${deadHolder(owner)} (recovery kept failing)`,
        );
      }
      await sleep(pollMs);
      continue;
    }
    await waitOnLiveOwner(owner);
  }

  try {
    return await heldGroups.run([...(heldGroups.getStore() ?? []), handle], fn);
  } finally {
    handle.held = false;
    const owner = readJsonSafe(ownerFile);
    if (owner && owner.token === token) {
      // A recursive rmSync on the live path is not atomic: it unlinks
      // owner.json, then rmdir's the now-empty lockDir as a second step. In
      // that gap a concurrent contender's rename(staging, lockDir) can land
      // on the momentarily-empty directory and succeed, so our rmdir then
      // fails on a directory someone else just repopulated (ENOTEMPTY).
      // Renaming the whole lock dir away first is one atomic syscall: the
      // "lock" path goes straight from existing-with-our-owner to gone.
      const trash = path.join(root, `.lock-release-${process.pid}-${crypto.randomBytes(6).toString('hex')}`);
      let renamedAway = false;
      try {
        fs.renameSync(lockDir, trash);
        renamedAway = true;
      } catch {
        // The rename itself failed (lockDir already gone, or some other
        // transient issue) — fall back to a guarded compare-and-remove: only
        // touch lockDir if it still shows our own token, since a contender
        // may have already acquired it.
        const current = readJsonSafe(ownerFile);
        if (current && current.token === token) {
          try {
            fs.rmSync(lockDir, { recursive: true, force: true });
          } catch {
            // already gone
          }
        }
      }
      if (renamedAway) {
        // We are released: the lockDir path is free (or already reclaimed by
        // a contender). Cleaning up the trash directory is best-effort — a
        // failure here is a leak, never a reason to touch lockDir again,
        // since a contender may already own that path by now.
        try {
          fs.rmSync(trash, { recursive: true, force: true });
        } catch {
          // leaked trash dir; ignore
        }
      }
    }
  }
}

let cachedBootId = process.env.LANE_BROKER_BOOT_ID || null;
let cachedKernelBootId = null;
let cachedBootTimeMs = null;

/** A boot identifier that changes across a reboot: darwin sysctl, linux /proc/stat btime,
 *  or a computed epoch-boot-time fallback derived from os.uptime(). The fallback is rounded
 *  to the nearest 10s so two processes sampling Date.now()/os.uptime() microseconds apart
 *  agree on the same id instead of drifting by a second and reaping each other's leases. */
export function bootId() {
  if (process.env.LANE_BROKER_BOOT_ID) return process.env.LANE_BROKER_BOOT_ID;
  if (cachedBootId) return cachedBootId;
  try {
    if (process.platform === 'darwin') {
      const out = execFileSync('sysctl', ['-n', 'kern.boottime'], { encoding: 'utf8' });
      const m = out.match(/sec\s*=\s*(\d+)/);
      if (m) {
        cachedBootId = m[1];
        return cachedBootId;
      }
    } else if (process.platform === 'linux') {
      const out = fs.readFileSync('/proc/stat', 'utf8');
      const m = out.match(/^btime\s+(\d+)/m);
      if (m) {
        cachedBootId = m[1];
        return cachedBootId;
      }
    }
  } catch {
    // fall through to the computed fallback
  }
  const approxBootEpoch = Date.now() / 1000 - os.uptime();
  cachedBootId = String(Math.round(approxBootEpoch / 10) * 10);
  return cachedBootId;
}

/** The kernel's own boot id: unlike `bootId` (linux btime, darwin kern.boottime) it does not move when the wall clock is corrected, so a reboot PROOF uses it.
 *  linux /proc boot_id, darwin `kern.bootsessionuuid`. `LANE_BROKER_KERNEL_BOOT_ID` overrides (tests); null where the host exposes none, and nothing may then be proven by a reboot. */
export function kernelBootId() {
  if (process.env.LANE_BROKER_KERNEL_BOOT_ID) return process.env.LANE_BROKER_KERNEL_BOOT_ID;
  if (cachedKernelBootId) return cachedKernelBootId;
  try {
    if (process.platform === 'linux') cachedKernelBootId = fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim() || null;
    else if (process.platform === 'darwin') cachedKernelBootId = execFileSync('sysctl', ['-n', 'kern.bootsessionuuid'], { encoding: 'utf8' }).trim() || null;
  } catch {
    return null;
  }
  return cachedKernelBootId;
}

/** When the host booted, epoch ms; null when unknown, and nothing may then be proven by a boot. `LANE_BROKER_BOOT_TIME_MS` overrides (tests); a non-numeric value means unknown.
 *  linux and WSL /proc/stat btime, darwin `kern.boottime`. */
export function bootTimeMs() {
  const override = process.env.LANE_BROKER_BOOT_TIME_MS;
  if (override !== undefined) return override.trim() !== '' && Number.isFinite(Number(override)) ? Number(override) : null;
  if (cachedBootTimeMs !== null) return cachedBootTimeMs;
  try {
    if (process.platform === 'linux') {
      const m = fs.readFileSync('/proc/stat', 'utf8').match(/^btime\s+(\d+)/m);
      if (m) cachedBootTimeMs = Number(m[1]) * 1000;
    } else if (process.platform === 'darwin') {
      const m = execFileSync('sysctl', ['-n', 'kern.boottime'], { encoding: 'utf8' }).match(/sec\s*=\s*(\d+)/);
      if (m) cachedBootTimeMs = Number(m[1]) * 1000;
    }
  } catch {
    return null;
  }
  return cachedBootTimeMs;
}

/** Test-only access to the lock takeover's internal steps, so tests can drive the CAS directly instead of racing real processes. Not part of the public API. */
export const __test = { tombPath, recoverDeadLock, isLockOwnerAlive, gcTombs, gcStages, observeLockOwner, createBusyBackoff };
