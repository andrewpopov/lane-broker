import path from 'node:path';
import fs from 'node:fs';
import { paths, atomicWriteJson, readJsonSafe, bootId, kernelBootId, listJsonRecordsStrict, stateHome, isTicketId, canonicalTicketId } from './state.js';
import { trackerForLease, reapLogLine, cancelGraceMs } from './descendants.js';
import { writeBrokerLog } from './admission.js';
import { previousBoot, isPidAlive, processStartTime, isProcessAlive } from './process-liveness.js';
import { touchSimArmFor } from './sim-arm.js';
import { stopLeaseCpuScope } from './cpu-limit.js';

export { isPidAlive, processStartTime };

export const LEASE_STATE = { RUNNING: 'RUNNING', ORPHANED: 'ORPHANED', DONE: 'DONE' };

/**
 * How long a reader tolerates a ticket id being neither queued, leased, nor
 * resulted before concluding it doesn't exist. A `lane run`/`lane wait`
 * supervisor is spawned before it has enqueued its own ticket, and
 * `tryStart` (scheduler.js) dequeues a ticket and only then writes its lease
 * -- an unlocked reader can land in either gap. One shared constant so both
 * readers (src/wait.js, src/run.js) tolerate the same race the same way,
 * rather than each guessing its own window.
 */
export const NOT_FOUND_GRACE_MS = 3000;

export function leaseFile(root, id) {
  return path.join(paths(root).leases, `${id}.json`);
}

export function leaseOwner(ticket) {
  const kernel = ticket.kernelBootId ?? kernelBootId();
  return {
    bootId: bootId(),
    ...(kernel ? { kernelBootId: kernel } : {}),
    supervisorPid: ticket.supervisorPid,
    supervisorStart: ticket.supervisorStart,
  };
}

/**
 * The fields that name a new lease's lane and owner. PKG-735: the plain `lane` is kept beside its sanitized `key`, so a lane's learned processor
 * figure is looked up by its own name (`Unit Tests` and `Unit_Tests` share a key, never a figure); an ad-hoc lane keeps the `configLane` it inherits.
 */
export function leaseIdentity(ticket) {
  return {
    key: ticket.key,
    ...(typeof ticket.lane === 'string' && ticket.lane ? { lane: ticket.lane } : {}),
    ...(ticket.configLane ? { configLane: ticket.configLane } : {}),
    ...(ticket.localLane ? { localLane: ticket.localLane } : {}),
    ...leaseOwner(ticket),
  };
}

export function writeLease(root, lease) {
  atomicWriteJson(leaseFile(root, lease.id), lease);
}

export function readLease(root, id) {
  return readJsonSafe(leaseFile(root, id));
}

export function removeLease(root, id) {
  try {
    fs.unlinkSync(leaseFile(root, id));
  } catch {
    // already gone
  }
}

export function listLeases(root) {
  const dir = paths(root).leases;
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

/** Every lease record, or a thrown `UnreadableRecordError`: for decisions that must not proceed past a record they cannot read. */
export function listLeasesStrict(root) {
  return listJsonRecordsStrict(paths(root).leases);
}

export function isGroupAlive(pgid) {
  if (!Number.isInteger(pgid) || pgid <= 1) return false;
  try {
    process.kill(-pgid, 0);
    return true;
  } catch {
    return false;
  }
}

/**
 * Is the supervisor that holds this lease still alive? Fails closed: if the
 * liveness probe itself cannot be completed (e.g. `ps` cannot fork under
 * load), the lease is kept rather than declared dead — a transient probe
 * failure must never look like the supervisor exited.
 */
export function isSupervisorAlive(lease) {
  return isProcessAlive(lease.supervisorPid, lease.supervisorStart);
}

// BRAIN-553: `lane lease-check`, so a hook can ask whether its LANE_BROKER_LEASE names a real lease before trusting it.
export const LEASE_CHECK_CAPABILITY = 'lease-check/1';

/**
 * The lease `id` names, if it is live on this host: recorded this boot, RUNNING, and held by the supervisor that took
 * it (start time compared, so a reused pid does not count). Otherwise `{ lease: null, reason }`. ORPHANED is never live:
 * the reaper writes it only once the supervisor is confirmed dead. A remote runner's job is covered without a special
 * case, because the runner admits it through its own broker and the job's LANE_BROKER_LEASE is that local lease.
 */
export function liveLease(root, id, currentBootId = bootId()) {
  if (!isTicketId(id)) return { lease: null, reason: 'not a ticket id' };
  const lease = readLease(root, id);
  if (!lease) return { lease: null, reason: 'no lease record' };
  if (previousBoot(lease, currentBootId, kernelBootId())) return { lease: null, reason: 'recorded before this boot' };
  if (lease.state !== LEASE_STATE.RUNNING) return { lease: null, reason: `lease is ${lease.state ?? 'in no state'}` };
  if (!isSupervisorAlive(lease)) return { lease: null, reason: 'its supervisor has exited' };
  return { lease, reason: null };
}

/** `lane lease-check <id>`: exit 0, silently, only for a live lease on this host; 1 with one stderr line otherwise. */
export function leaseCheckCommand(args, root = stateHome()) {
  const id = args.length === 1 ? canonicalTicketId(args[0]) : '';
  const { lease, reason } = args.length === 1 ? liveLease(root, id) : { lease: null, reason: 'expected exactly one <id>' };
  if (lease) return { exitCode: 0 };
  process.stderr.write(`lane lease-check: ${id || '""'} is not a live lease on this host (${reason})\n`);
  return { exitCode: 1 };
}

const ORPHAN_KILL_GIVE_UP_MS = 30_000;
const ORPHAN_UNREADABLE_GIVE_UP_MS = 60_000;

/**
 * Dead supervisor, dead group: the lease is the only record of descendants that left the group (BRAIN-419), so it is
 * kept ORPHANED while any are alive, and every call advances a synchronous, non-blocking state machine so the lease
 * heals itself instead of waiting for `lane cancel`. Each pass rescans and persists what it found. Before `killAt` it
 * TERMs every newly found live member (the first pass records `termAt`); the first pass past the grace period sets
 * `killAt` and from then on every live member is KILLed once. A pass that finds none removes the lease.
 * It never gives up before a KILL was sent: it releases (with the incomplete-reap log line) only
 * ORPHAN_KILL_GIVE_UP_MS after `killAt`, or ORPHAN_UNREADABLE_GIVE_UP_MS after `termAt` while the process table is
 * unreadable (no KILL can be sent then), so a lease never blocks its lane forever.
 * Returns 'released' (lease removed) or 'held'. `clock.now`/`kill`/`readTable` are injectable for tests.
 */
function stepOrphanReap(root, lease, { now = Date.now(), kill, readTable, exec } = {}) {
  const state = lease.orphanReap ?? { termAt: now, signalled: 0, termed: [], killed: [] };
  const release = (result) => {
    if (lease.orphanReap || !result.complete) writeBrokerLog(root, reapLogLine(lease.id, result));
    removeLease(root, lease.id);
    return 'released';
  };
  // BRAIN-651 L3: stop the lane's CPU scope once, before any release, so a setsid'd process the tracker lost cannot outlive the lease
  if (!state.scopeStopAttempted) stopLeaseCpuScope(lease, { exec, log: (line) => writeBrokerLog(root, line) });
  const tracker = trackerForLease(lease, { readTable });
  const rows = tracker.scan();
  const live = rows ? tracker.live(rows) : null;
  if (live && live.length === 0) return release({ signalled: state.signalled, survivors: [], complete: true });
  if (live === null && now - state.termAt >= ORPHAN_UNREADABLE_GIVE_UP_MS) {
    return release({ signalled: state.signalled, survivors: [], complete: false });
  }
  if (state.killAt !== undefined && now - state.killAt >= ORPHAN_KILL_GIVE_UP_MS) {
    return release({ signalled: state.signalled, survivors: live ?? [], complete: false });
  }
  const pastGrace = rows !== null && lease.orphanReap !== undefined && now - state.termAt >= cancelGraceMs();
  const termed = new Set(state.termed);
  const killed = new Set(state.killed);
  const phaseKill = state.killAt !== undefined || pastGrace;
  const signalled = rows ? tracker.signalLive(rows, phaseKill ? 'SIGKILL' : 'SIGTERM', kill, phaseKill ? killed : termed) : [];
  // killAt records a KILL actually sent: unknown/unreadable members are skipped by signalLive and must not start the clock
  const killAt = state.killAt ?? (pastGrace && signalled.length > 0 ? now : undefined);
  if (killAt === undefined && now - state.termAt >= ORPHAN_UNREADABLE_GIVE_UP_MS) {
    // the final scan signalled whatever it could see; nothing could be killed, so release rather than wedge the lane
    return release({ signalled: state.signalled + signalled.length, survivors: live ?? [], complete: false });
  }
  if (signalled.length > 0) writeBrokerLog(root, reapLogLine(lease.id, { signalled: signalled.length, survivors: [], complete: true }));
  writeLease(root, {
    ...lease,
    state: LEASE_STATE.ORPHANED,
    descendants: tracker.snapshot(),
    orphanReap: {
      termAt: state.termAt,
      ...(lease.cpuScopeUnit ? { scopeStopAttempted: true } : {}),
      ...(killAt !== undefined ? { killAt } : {}),
      signalled: state.signalled + signalled.length,
      termed: [...termed],
      killed: [...killed],
    },
  });
  return 'held';
}

/**
 * Apply the exact reap rule to one lease. Returns one of:
 *  - 'kept'    the lease is untouched
 *  - 'reaped'  removed: boot changed, or (supervisor dead AND group gone AND no recorded/marked descendant alive)
 *  - 'orphaned' marked ORPHANED: supervisor dead but the child group or a descendant is alive (never auto-removed)
 */
export function reapIfStale(root, lease, currentBootId = bootId(), clock = {}) {
  if (previousBoot(lease, currentBootId, kernelBootId())) {
    removeLease(root, lease.id);
    touchSimArmFor(root, lease);
    return 'reaped';
  }
  if (isSupervisorAlive(lease)) return 'kept';
  if (!isGroupAlive(lease.childPgid)) {
    const outcome = stepOrphanReap(root, lease, clock); // when held, it has already written the ORPHANED lease
    touchSimArmFor(root, lease);
    return outcome === 'released' ? 'reaped' : 'orphaned';
  }
  if (lease.state !== LEASE_STATE.ORPHANED) {
    writeLease(root, { ...lease, state: LEASE_STATE.ORPHANED });
  }
  touchSimArmFor(root, lease);
  return 'orphaned';
}

/** Reap/orphan every lease on disk. Caller must hold the global lock. */
export function reapAll(root, currentBootId = bootId()) {
  const results = [];
  for (const lease of listLeases(root)) {
    results.push({ id: lease.id, action: reapIfStale(root, lease, currentBootId) });
  }
  return results;
}
