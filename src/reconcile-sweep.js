import fs from 'node:fs';
import path from 'node:path';
import { paths, atomicWriteFile, atomicWriteJson, ensureStateDirs, readJsonSafe, withLock } from './state.js';
import { loadGlobalConfigOrError } from './config.js';
import { listAttempts, supervisorAlive, isStrandedWithdrawingMove } from './attempts.js';
import { loadPullRecovery, reconcileRemoteAttempt, settleLostOrphan } from './remote-reconcile.js';
import { envelopeFile, owedCancelIds } from './pull-envelope.js';
import { heartbeatUpRunners } from './runner-unreachable.js';
import { settleAbandonedLocalAttempts } from './local-reconcile.js';
import { leftAndHeld } from './left-attempt.js';

/**
 * BRAIN-515: settle every ORPHANED-REMOTE attempt whose runner answers, without anyone typing `lane cancel`. A runner that comes
 * back after a reboot or power-off is asked about each attempt (`reconcileRemoteAttempt`, which never runs anything again). Run
 * by `lane reconcile` and, detached, by `lane status` whenever it lists an orphan.
 *
 * At most one sweep per SWEEP_INTERVAL_MS: the marker is claimed under the broker lock, so concurrent sweeps (several `lane
 * status` calls) run exactly one. Attempts are asked one at a time, oldest first; the first transport failure for a runner skips
 * that runner's remaining attempts this sweep (no repeated ssh timeouts), and other runners carry on. Exception (TPWR-674): a
 * runner the heartbeat vouches for (pinged OK within HEARTBEAT_FRESH_MS, read before the sweep, because a failed fetch starts the
 * unreachable clock) is up, so one attempt it cannot answer is that ticket's problem and must not hide the newer, finished ones.
 */
export const SWEEP_INTERVAL_MS = 5 * 60_000;
const CLAIM_LOCK_TIMEOUT_MS = 5000;
const PRE_DISPATCH_MAX_AGE_MS = 30 * 60_000;
const RECONCILE_MAX_ERROR_AGE_MS = 24 * 60 * 60_000;

export function isTransientReconcileError({ state, reason, transport }) {
  return transport === true || state === 'unreachable' || state === 'skipped-runner-down' ||
    reason === 'runner down' || reason === 'unreachable' || reason === 'skipped-runner-down';
}

function isPreDispatchPull(root, attempt) {
  if (attempt.transport !== 'pull' || attempt.moving) return false;
  const enqueue = attempt.pull?.enqueue;
  // A pull job can have no runner name even after the queue accepted it.
  if (enqueue?.seenRowAt || enqueue?.attempts?.length) return false;
  return attempt.pull?.stage === 'PREPARING' || !fs.existsSync(envelopeFile(root, attempt.id));
}

const canAgeOut = ({ state, transient }) => !transient && (state === 'error' || state === 'ambiguous');

function sweepErrorReason({ state, reason }) {
  return state === 'skipped-runner-down' ? 'runner down' : state === 'unreachable' ? 'unreachable' : reason ?? state;
}

function reconcileError(id, outcome, previous, now) {
  const row = { id, state: outcome.state, reason: sweepErrorReason(outcome), transient: isTransientReconcileError(outcome) };
  const sameClass = previous?.transient === row.transient && canAgeOut(previous) === canAgeOut(row);
  return { ...row, firstSeenAt: (sameClass ? previous.firstSeenAt : null) ?? new Date(now).toISOString() };
}

function persistSweep(root, now, errors, writer = atomicWriteJson) {
  writer(paths(root).sweepLast, { ran: new Date(now).toISOString(), ok: errors.length === 0, errors });
  if (errors.length === 0) atomicWriteFile(paths(root).reconcileLastSuccess, new Date(now).toISOString());
  return errors;
}

/** Test-only seam (docs/guides/testing.md "Testing hooks"): park inside the claim, after the marker read, until `<dir>/go` exists. */
async function pauseInClaimForTest() {
  const dir = process.env.LANE_BROKER_TEST_PAUSE_IN_RECONCILE_CLAIM;
  if (!dir) return;
  fs.writeFileSync(path.join(dir, `ready-${process.pid}`), '');
  while (!fs.existsSync(path.join(dir, 'go'))) await new Promise((resolve) => setTimeout(resolve, 20));
}

/** Atomically (under the lock) decide whether this caller owns the sweep, and if so record it. */
async function claimSweep(root, now, force) {
  return withLock(
    root,
    async () => {
      const marker = paths(root).reconcileLastRun;
      let last = NaN;
      try {
        last = Number(fs.readFileSync(marker, 'utf8').trim());
      } catch {
        // never swept
      }
      await pauseInClaimForTest();
      if (!force && Number.isFinite(last) && now - last < SWEEP_INTERVAL_MS) return false;
      atomicWriteFile(marker, String(now));
      return true;
    },
    { timeoutMs: CLAIM_LOCK_TIMEOUT_MS },
  );
}

// a pull marker that cannot be delivered (config gone, a refused login) is recorded and left for the operator: it never costs the push recovery below its turn
async function sendOwedPullCancels(root, globalCfg, pullContext) {
  if (owedCancelIds(root).length === 0) return [];
  try {
    const recovery = await loadPullRecovery();
    const owed = await recovery.sendOwedCancels(root, pullContext ?? recovery.pullContextFactory(root, globalCfg));
    return owed.map((r) => ({ id: r.id, runner: null, state: r.state, ...(r.reason === undefined ? {} : { reason: r.reason }) }));
  } catch (err) {
    return [{ id: null, runner: null, state: 'failed', reason: `owed pull cancels: ${err.message}` }];
  }
}

/** Returns `{ ran: false, reason }` or `{ ran: true, results, errors }`; persistence is best-effort and never changes reconciliation results. */
export async function sweepOrphans(root, { globalCfg, force = false, now = Date.now(), sshBin, env, deadlineMs = 15_000, pullContext, reconcileAttempt = reconcileRemoteAttempt, persistSweepWriter } = {}) {
  try {
    if (!globalCfg) return { ran: false, reason: 'config unreadable' };
    if (!(await claimSweep(root, now, force))) return { ran: false, reason: 'recently swept' };

    const orphans = listAttempts(root)
      .filter((a) => a.executor === 'remote' && !supervisorAlive(a) && (!a.moving || isStrandedWithdrawingMove(a)))
      .sort((a, b) => (a.startedAt ?? 0) - (b.startedAt ?? 0));
    const vouchedUp = new Set(heartbeatUpRunners(root, globalCfg, now));
    const downRunners = new Set();
    const results = [];
    const previous = readJsonSafe(paths(root).sweepLast);
    const previousById = new Map((previous?.errors ?? []).filter((row) => typeof row.transient === 'boolean').map((row) => [row.id, row]));
    const errors = [];
    for (const attempt of orphans) {
      const entry = { id: attempt.id, runner: attempt.runner };
      // a runner already found down this sweep is not asked again, but the operator flag and the unreachable bound still settle (BRAIN-594)
      const assumeDown = downRunners.has(attempt.runner);
      // a pull step has no ssh deadline of its own, so the sweep's budget bounds it
      let outcome;
      const previousError = previousById.get(attempt.id);
      let error;
      try {
        if (isPreDispatchPull(root, attempt)) {
          const age = now - (attempt.startedAt ?? attempt.createdAt);
          outcome = age > PRE_DISPATCH_MAX_AGE_MS
            ? await settleLostOrphan(root, attempt, 'prepare-interrupted', 'supervisor died before enqueue', (cur) => isPreDispatchPull(root, cur))
            : { settled: false, state: 'preparing', reason: 'supervisor died before enqueue' };
        } else {
          try {
            outcome = await reconcileAttempt(root, attempt.id, { globalCfg, sshBin, env, deadlineMs, now, assumeDown, pullContext, ...(attempt.transport === 'pull' ? { deadlineAt: Date.now() + deadlineMs } : {}) });
            if (assumeDown && !outcome.settled) outcome = { settled: false, state: 'skipped-runner-down' };
          } catch (err) {
            outcome = { settled: false, state: 'error', reason: err.message || String(err) };
          }
          if (outcome.transport && !vouchedUp.has(attempt.runner)) downRunners.add(attempt.runner);
          if (!outcome.settled) {
            error = reconcileError(attempt.id, outcome, previousError, now);
            // PKG-708: a left ticket ends only through the queue: never aged out by guess, and no error while the queue answered and holds it
            if (attempt.leaveRequested === true && leftAndHeld(outcome)) error = null;
            if (error && attempt.leaveRequested !== true && !assumeDown && !attempt.moving && canAgeOut(error) && now - Date.parse(error.firstSeenAt) > RECONCILE_MAX_ERROR_AGE_MS) {
              outcome = await settleLostOrphan(root, attempt, 'reconcile-gave-up', error.reason);
              error = undefined;
            }
          }
        }
      } catch (err) {
        outcome = { settled: false, state: 'error', reason: err.message || String(err) };
        error = undefined;
      }
      if (!outcome.settled && error !== null) {
        errors.push(error ?? reconcileError(attempt.id, outcome, previousError, now));
      }
      results.push({
        ...entry,
        state: outcome.state,
        ...(outcome.exit === undefined ? {} : { exit: outcome.exit }),
        ...(outcome.reason === undefined ? {} : { reason: outcome.reason }),
      });
    }
    const unsettledById = new Map(errors.map((row) => [row.id, row]));
    const followUps = [...await sendOwedPullCancels(root, globalCfg, pullContext), ...await settleAbandonedLocalAttempts(root)];
    for (const row of followUps) {
      const unsettled = unsettledById.get(row.id);
      if (unsettled) errors.push({ id: row.id, reason: sweepErrorReason(row), firstSeenAt: unsettled.firstSeenAt });
      results.push(row);
    }
    try {
      persistSweep(root, now, errors, persistSweepWriter);
    } catch {
      // Persistence is best-effort; reconciliation results remain authoritative for this run.
    }
    return { ran: true, results, errors };
  } catch (err) {
    return { ran: false, reason: `sweep failed: ${err.message}` };
  }
}

/** `lane reconcile [--now] [--json]`: one sweep; one line per attempt (or the JSON result). Exit 0 unless the sweep itself threw. */
export async function reconcileCommand({ force = false, json = false } = {}) {
  try {
    const { config, error } = loadGlobalConfigOrError();
    const sweep = await sweepOrphans(ensureStateDirs().root, { globalCfg: error ? null : config, force });
    if (json) {
      process.stdout.write(`${JSON.stringify(sweep)}\n`);
    } else if (!sweep.ran) {
      process.stdout.write(
        sweep.reason === 'recently swept' ? 'lane reconcile: swept recently; use --now\n' : `lane reconcile: not run (${sweep.reason}${error ? `: ${error}` : ''})\n`,
      );
    } else {
      for (const r of sweep.results) {
        process.stdout.write(`${r.id} ${r.runner ?? '-'} ${r.state}${r.exit === undefined ? '' : ` exit ${r.exit}`}${r.reason ? ` — ${r.reason}` : ''}\n`);
      }
    }
    return { exitCode: 0 };
  } catch (err) {
    process.stderr.write(`lane reconcile: ${err.message}\n`);
    return { exitCode: 1 };
  }
}
