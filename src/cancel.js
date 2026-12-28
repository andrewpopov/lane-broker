import path from 'node:path';
import { ensureStateDirs, paths, appendHistory, atomicWriteJson, withLock, LockTimeoutError, writeCancelMarkerFile, withSupersession, removeSupersededMarker } from './state.js';
import { readLease, removeLease, isSupervisorAlive, isGroupAlive } from './lease.js';
import { dequeueSync, listQueue } from './scheduler.js';
import { touchSimArmFor } from './sim-arm.js';
import { readAttempt, supervisorAlive, publishTerminal, remoteCancelledResult, cancelWaitMs } from './attempts.js';
import { terminalRowDefaults } from './resources.js';
import { remoteCancel } from './remote-client.js';
import { loadGlobalConfigOrError } from './config.js';
import { loadPullRecovery, reconcileRemoteAttempt, settleLostOrphan } from './remote-reconcile.js';
import { writeBrokerLog } from './admission.js';
import { stopLeaseCpuScope, CPU_SCOPE_STOP_WAIT_MS } from './cpu-limit.js';
import { trackerForLease, groupHasLeaseMember, reapLogLine, cancelGraceMs, KILL_WAIT_MS } from './descendants.js';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

const msUntil = (deadline) => Math.max(0, deadline - Date.now());
export const CANCEL_REQUESTED_EXIT_CODE = 75;

/** TERM the group, wait a grace period, KILL, verify gone. Used when there is no supervisor left to do it.
 *  Also reaps the descendants the dead supervisor last recorded on the lease (BRAIN-419), token-checked.
 *  With an absolute `deadline` (ms epoch) every wait stops there; resolves whether the group is confirmed gone. */
async function killGroupDirectly(lease, root, exec, deadline) {
  const graceMs = deadline === undefined ? cancelGraceMs() : Math.min(cancelGraceMs(), msUntil(deadline));
  const killWaitMs = deadline === undefined ? KILL_WAIT_MS : Math.min(KILL_WAIT_MS, msUntil(deadline) - graceMs);
  // the numeric pgid is signalled only while a live member proves the group is still this lease's (checked before the reap thins it out); otherwise it counts as unproven, never as gone
  const groupLive = Boolean(lease.childPgid) && isGroupAlive(lease.childPgid);
  const groupIsOurs = groupLive && groupHasLeaseMember(lease);
  const reaping = trackerForLease(lease).reap({ graceMs, killWaitMs: Math.max(0, killWaitMs) });
  let groupGone = true;
  try {
    if (groupLive) groupGone = groupIsOurs ? await killGroupOnly(lease.childPgid, deadline, () => groupHasLeaseMember(lease)) : !isGroupAlive(lease.childPgid);
  } finally {
    const result = await reaping;
    writeBrokerLog(root, reapLogLine(lease.id, result));
    // BRAIN-651 L3: no supervisor is left to stop the lane's CPU scope, and a setsid'd process in it is invisible to the group kill
    // spawnSync blocks the event loop, so under a deadline the stop gets only what is left, and none at 0 (the result stays unproven)
    const stopBudgetMs = deadline === undefined ? CPU_SCOPE_STOP_WAIT_MS : Math.min(CPU_SCOPE_STOP_WAIT_MS, msUntil(deadline));
    if (stopBudgetMs > 0) stopLeaseCpuScope(lease, { exec, timeoutMs: stopBudgetMs, log: (line) => writeBrokerLog(root, line) });
    else if (lease.cpuScopeUnit) groupGone = false;
  }
  return groupGone;
}

/** Resolves true once the group is gone, false when the optional absolute `deadline` passes with it still alive. */
export async function killGroupOnly(pgid, deadline = Infinity, owns = () => true) {
  // ownership is re-verified immediately before every signal: a group that outlives its proof (its pgid reused meanwhile) is left alone and unproven
  const signal = (name) => {
    if (!isGroupAlive(pgid)) return true;
    if (!owns()) return !isGroupAlive(pgid); // ownership could not be shown: only a group that has meanwhile emptied is settled, a live one is never signalled
    try {
      process.kill(-pgid, name);
    } catch {
      // gone
    }
    return true;
  };
  if (!signal('SIGTERM')) return false;
  const graceEnd = Math.min(Date.now() + cancelGraceMs(), deadline);
  while (Date.now() < graceEnd && isGroupAlive(pgid)) {
    await sleep(100);
  }
  if (isGroupAlive(pgid)) {
    if (!signal('SIGKILL')) return false;
    while (isGroupAlive(pgid)) {
      if (Date.now() >= deadline) return false;
      await sleep(50);
    }
  }
  return true;
}

/**
 * Cancel a ticket still tracked ONLY as an attempt record (BRAIN-319 T3b-4,
 * C4/C5) -- mid remote-dispatch, or ORPHANED-REMOTE.
 *  - Live supervisor: write the cancel marker and SIGTERM it, exactly the
 *    lease path above -- the supervisor's own abort -> remote-cancel ->
 *    `publishTerminal` chain (supervisor.js) does the actual cancellation;
 *    this just waits for the attempt record to disappear as proof it did.
 *  - ORPHANED-REMOTE (dead supervisor): no supervisor left to react, so
 *    reconcile it here directly: best-effort `remote-cancel` against the
 *    runner recorded on the attempt (looked up BY NAME in the CURRENT
 *    global config -- a runner that has since been removed/renamed is
 *    reported and skipped, never a reason to fail the reconciliation), then
 *    `publishTerminal` with the shared cancelled-result shape, which also
 *    removes the record. Idempotent: once reconciled, a second call finds
 *    no attempt record (and no lease/queue entry) and falls through to the
 *    ordinary "nothing to cancel" branch above -- same as re-cancelling any
 *    already-finished ticket today.
 */
export async function cancelAttempt(root, id, attempt, { orphanOnly = false, pullContext } = {}) {
  if (!orphanOnly && supervisorAlive(attempt)) {
    writeCancelMarkerFile(root, id);
    try {
      process.kill(attempt.supervisor.pid, 'SIGTERM');
    } catch {
      // race: supervisor just exited
    }
    const deadline = Date.now() + cancelWaitMs();
    while (Date.now() < deadline && readAttempt(root, id) && supervisorAlive(readAttempt(root, id))) {
      await sleep(100);
    }
    const stillHeld = readAttempt(root, id);
    if (stillHeld && !supervisorAlive(stillHeld)) {
      // BRAIN-850 S3: the supervisor died or abandoned a cancel it could not finish, leaving its record (even an `unresolved` one): an orphaned
      // remote. The orphan path removes nothing without every named runner's confirmation, so it is safe; `orphanOnly` makes it a single pass.
      return cancelAttempt(root, id, stillHeld, { orphanOnly: true, pullContext });
    }
    if (stillHeld) {
      process.stderr.write(
        `lane cancel: supervisor ${attempt.supervisor.pid} did not release ${id} within the grace period; ` +
          `remote attempt is still held (runner=${stillHeld.runner ?? '-'})\n`,
      );
      return { exitCode: 1 };
    }
    process.stdout.write(`lane cancel: cancelled ${id}\n`);
    return { exitCode: 0 };
  }

  // ORPHANED-REMOTE: reconcile directly, no supervisor left to do it.
  if (attempt.transport === 'pull' && attempt.executor !== 'local') {
    const recovery = await loadPullRecovery();
    return recovery.cancelPullAttempt(id, attempt, pullContext ?? recovery.configuredPullContext(root));
  }
  const { config: globalCfg, error: configError } = loadGlobalConfigOrError();
  // BRAIN-594: a runner the operator marked offline cannot confirm anything and is never contacted: the attempt settles as lost
  // (exit 75, `runner-offline`) through the reconcile path, exactly as a sweep would. Ahead of the cancel marker, which would
  // turn the settle into a cancelled result.
  const offline = !configError && (globalCfg.runners || []).find((r) => r.name === attempt.runner)?.offline;
  if (offline) {
    const outcome = await reconcileRemoteAttempt(root, id, { globalCfg });
    if (outcome.settled) {
      process.stdout.write(`lane cancel: ${id} settled as lost (runner ${attempt.runner} is marked offline)\n`);
      return { exitCode: 0 };
    }
    process.stderr.write(`lane cancel: could not settle ${id} for offline runner ${attempt.runner}: ${outcome.state}${outcome.reason ? ` (${outcome.reason})` : ''}\n`);
    return { exitCode: 1 };
  }
  writeCancelMarkerFile(root, id);
  // BRAIN-436: a move that was in flight may have left the ticket on either runner, so every runner it names is cancelled.
  const involved = [...new Set([attempt.runner, attempt.moving?.from, attempt.moving?.to].filter(Boolean))];
  // BRAIN-321: with the config unreadable the runner cannot be reached, so "cancelled" must not be published nor the attempt deleted.
  if (configError && involved.length > 0) {
    process.stderr.write(`lane cancel: cannot confirm remote cancel: global config unreadable (${configError}); attempt kept\n`);
    return { exitCode: 1 };
  }
  const unconfirmed = [];
  for (const name of involved) {
    const runnerCfg = (globalCfg.runners || []).find((r) => r.name === name);
    if (!runnerCfg) {
      process.stderr.write(`lane cancel: runner "${name}" is no longer configured; skipping remote-cancel\n`);
      unconfirmed.push(name);
    } else if (!(await remoteCancel(runnerCfg, attempt.binding?.ticketId ?? id))) {
      unconfirmed.push(name);
    }
  }
  // A dead supervisor says nothing about the runner: the job may still be running there (a killed supervisor leaves neither
  // `moving` nor `unresolved`). The record is only forgotten once every runner it names has confirmed -- or proven the ticket
  // absent and tombstoned it. Otherwise the record stays, so it can be cancelled again.
  if (unconfirmed.length > 0) {
    process.stderr.write(`lane cancel: ${id} is still held: remote-cancel not confirmed on ${unconfirmed.join(', ')}; retry lane cancel once reachable\n`);
    return { exitCode: 1 };
  }

  const resultPath = path.join(paths(root).results, `${id}.json`);
  const published = await publishTerminal(root, id, attempt.generation, () => {
    atomicWriteJson(resultPath, remoteCancelledResult(id, attempt.startedAt));
    appendHistory(root, { ...terminalRowDefaults(attempt), id, exit: 130, cancelled: true, endedAt: Date.now(), executor: 'remote', runner: attempt.runner });
  });
  if (published.alreadyPublished) {
    process.stdout.write(`lane cancel: ${id} was already settled; nothing to cancel\n`);
    return { exitCode: 0 };
  }
  if (!published.ok) {
    process.stderr.write(`lane cancel: could not reconcile orphaned remote attempt ${id}\n`);
    return { exitCode: 1 };
  }
  process.stdout.write(`lane cancel: cancelled orphaned remote attempt ${id} (runner ${attempt.runner ?? '-'})\n`);
  return { exitCode: 0 };
}

/**
 * `lane cancel <id>`: cancels a queued ticket or a running/ORPHANED lease. An absolute `deadline` (ms epoch, `lane drain --shutdown`)
 * bounds the lock wait, the supervisor grace loop and the kill waits; what it cannot finish by then is reported as exit 1, never as a cancel.
 */
export async function cancelCommand(id, { exec, quiet = false, deadline, forceSettle = false } = {}) {
  const root = ensureStateDirs().root;
  const say = (line) => {
    if (!quiet) process.stdout.write(line);
  };

  if (forceSettle) {
    const attempt = readAttempt(root, id);
    // PKG-708: a ticket submitted with --leave is settled only by the queue; `leaveRequested` is on the attempt from its first write, so no lock or queue read is needed
    if (attempt?.leaveRequested === true) {
      process.stderr.write(`lane cancel: cannot force-settle ${id}: it was submitted with --leave, so only the queue settles it; use lane cancel ${id} or lane reconcile --now\n`);
      return { exitCode: 1 };
    }
    if (attempt?.executor !== 'remote' || attempt.moving || supervisorAlive(attempt)) {
      const reason = attempt && supervisorAlive(attempt) ? 'its supervisor is alive' : 'expected an orphaned remote attempt without an interrupted move';
      process.stderr.write(`lane cancel: cannot force-settle ${id}: ${reason}\n`);
      return { exitCode: 1 };
    }
    const outcome = await settleLostOrphan(root, attempt, 'force-settled', 'operator requested local settlement');
    if (!outcome.settled) {
      process.stderr.write(`lane cancel: could not force-settle ${id}: ${outcome.reason ?? outcome.state}\n`);
      return { exitCode: 1 };
    }
    if (outcome.state === 'lost') writeBrokerLog(root, `lane: cancel: ${id}: settled as lost (force-settled)\n`);
    say(outcome.state === 'lost' ? `lane cancel: ${id} settled as lost (force-settled)\n` : `lane cancel: ${id} was already settled\n`);
    return { exitCode: 0 };
  }

  // Dequeue and mark cancelled atomically, under the same lock the scheduler
  // uses to move a ticket from queue to lease -- otherwise the supervisor
  // can win the race and start the ticket between our (unlocked) read of the
  // queue and the dequeue, and we'd report "removed" for a ticket that is
  // actually now running.
  let dequeuedHere;
  try {
    dequeuedHere = await withLock(root, () => {
      const stillQueued = listQueue(root).find((t) => t && t.id === id);
      if (!stillQueued) return false;
      dequeueSync(root, id);
      writeCancelMarkerFile(root, id);
      touchSimArmFor(root, stillQueued);
      return true;
    }, { timeoutMs: deadline === undefined ? undefined : msUntil(deadline) });
  } catch (err) {
    if (!(err instanceof LockTimeoutError)) throw err;
    // PKG-462: only a ticket still queued (no lease, no attempt) has a waiting supervisor that consumes the marker; 75 is "requested, not confirmed"
    const queuedOnly = listQueue(root).some((t) => t && t.id === id) && !readLease(root, id) && !readAttempt(root, id);
    if (!queuedOnly) throw err;
    writeCancelMarkerFile(root, id);
    say(`lane cancel: cancel requested for ${id} (the broker lock is busy; the waiting supervisor will dequeue it)\n`);
    return { exitCode: CANCEL_REQUESTED_EXIT_CODE };
  }
  if (dequeuedHere) {
    say(`lane cancel: removed queued ticket ${id}\n`);
    return { exitCode: 0 };
  }

  const lease = readLease(root, id);
  if (!lease) {
    // BRAIN-319 T3b-4 (C4): a ticket that fell back to local already shows
    // up as a queue entry or a lease above/below -- this branch is reached
    // only while it is still genuinely mid remote-dispatch (or ORPHANED-
    // REMOTE), so today's queued/leased cancel behaviour is unchanged.
    const attempt = readAttempt(root, id);
    if (attempt) {
      return cancelAttempt(root, id, attempt);
    }
    process.stderr.write(`lane cancel: no queued ticket or lease for ${id}\n`);
    return { exitCode: 1 };
  }

  writeCancelMarkerFile(root, id);

  if (isSupervisorAlive(lease)) {
    try {
      process.kill(lease.supervisorPid, 'SIGTERM');
    } catch {
      // race: supervisor just exited
    }
    const graceEnd = Math.min(Date.now() + cancelGraceMs() + 5000, deadline ?? Infinity);
    while (Date.now() < graceEnd && readLease(root, id)) {
      await sleep(100);
    }
    const stillHeld = readLease(root, id);
    if (stillHeld) {
      // The supervisor is alive but did not react (e.g. stopped/starved) --
      // do not take over killing it ourselves, since it may resume and race
      // our cleanup. Report honestly instead of lying about success.
      process.stderr.write(
        `lane cancel: supervisor ${lease.supervisorPid} did not release ${id} within the grace period; ` +
          `lease is still held (pgid=${stillHeld.childPgid ?? '-'})\n`,
      );
      return { exitCode: 1 };
    }
    say(`lane cancel: cancelled ${id}\n`);
    return { exitCode: 0 };
  }

  // ORPHANED: no supervisor left to react to the cancel request. Do the kill
  // sequence ourselves, then release.
  if (!(await killGroupDirectly(lease, root, exec, deadline))) {
    process.stderr.write(`lane cancel: the process group of ${id} did not exit before the deadline; lease kept\n`);
    return { exitCode: 1 };
  }

  // BRAIN-319 (older bug, fixed alongside P1/P2/P3): a ticket that fell back
  // to local and was ADMITTED (leased) still has its attempt record --
  // attempts.js's own doc comment is explicit that it survives until
  // `publishTerminal`, exactly like the still-queued/mid-remote-dispatch
  // cases `cancelAttempt` above already finalizes through. Writing the
  // plain lease-only SIGKILL result directly here (as this used to) leaves
  // that record stale once the lease is removed below: a LATER `lane
  // cancel` on the same id would find no lease, find the stale attempt, and
  // "reconcile" it via `cancelAttempt`'s ORPHANED-REMOTE branch --
  // overwriting this already-published result with a synthetic one.
  // Publishing through the SAME `publishTerminal` transaction removes the
  // attempt atomically with the result write, and reuses `remoteCancelled
  // Result` (exit 130, signal null) -- the same shape every other
  // attempt-tracked cancellation path in this file already produces --
  // rather than the plain-lease SIGKILL/exit-null shape, so an
  // attempt-tracked ticket's cancellation result looks the same regardless
  // of which of the three reconciliation paths actually caught it.
  const attempt = readAttempt(root, id);
  if (attempt) {
    const published = await publishTerminal(root, id, attempt.generation, () => {
      atomicWriteJson(lease.resultPath, withSupersession(root, id, { ...remoteCancelledResult(id, attempt.startedAt), executor: attempt.executor }));
      appendHistory(root, withSupersession(root, id, { ...terminalRowDefaults(lease), id, key: lease.key, exit: 130, cancelled: true, endedAt: Date.now(), executor: attempt.executor }));
    });
    // `alreadyPublished`: the attempt was settled between the read above and this publish, so its result and history row
    // stand. Fall through to release the lease; the plain-lease branch below must not write a second result.
    if (!published.ok && !published.alreadyPublished) {
      process.stderr.write(`lane cancel: could not reconcile orphaned lease ${id} against its own attempt record\n`);
      return { exitCode: 1 };
    }
  } else {
    // Plain lease-only ticket (no attempt record) -- unchanged behaviour.
    const endedAt = Date.now();
    atomicWriteJson(lease.resultPath, withSupersession(root, id, { id, exit: null, signal: 'SIGKILL', startedAt: null, endedAt, waitedMs: null, cancelled: true }));
    appendHistory(root, withSupersession(root, id, { ...terminalRowDefaults(lease), id, key: lease.key, signal: 'SIGKILL', cancelled: true, endedAt, executor: 'local' }));
  }
  removeLease(root, id);
  removeSupersededMarker(root, id);
  touchSimArmFor(root, lease);
  say(`lane cancel: cancelled orphaned lease ${id}\n`);
  return { exitCode: 0 };
}
