import fs from 'node:fs';
import path from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { paths, atomicWriteJson, appendHistory, LockTimeoutError, RUNNER_SHUTDOWN_REASON } from './state.js';
import { readUnreachable, recordContact } from './runner-unreachable.js';
import { readAttempt, supervisorAlive, publishTerminal, remoteCancelledResult, isStrandedWithdrawingMove } from './attempts.js';
import { terminalRowDefaults, noRunnerRefusal } from './resources.js';
import { fetchRemoteResult, classifyRemoteResult, provesNeverStarted, provesStopped, remoteCancel, remoteWithdraw, REFUSED_CAP_REASON } from './remote-client.js';
import { relayedUsage, relayedDeps, relayedEvidence } from './remote-relay.js';
import { relayedRanOn } from './ran-on.js';
import { relayedSettlement } from './reasons.js';
import { writeBrokerLog } from './admission.js';

/**
 * BRAIN-515: settle an ORPHANED-REMOTE attempt (remote executor, supervisor dead) from the runner's own answer. This NEVER
 * runs anything again: a job that may still be running on a runner is never re-run by the broker (BRAIN-437/363). It settles
 * only on
 *  - a runner result record that `classifyRemoteResult` CONFIRMS against the binding stored at dispatch (adopted: the
 *    runner's exit is kept), or
 *  - a runner-CONFIRMED `remote-cancel` of a job the runner reports gone with no result (lost: exit 75, `runner-lost`), or
 *  - (BRAIN-570) a binding-matched runner record that itself proves the job never started (`provesNeverStarted`: rejected,
 *    queue-timeout, withdrawn; lost: exit 75, `runner-never-started`), or
 *  - (BRAIN-350) a binding-matched runner record that proves its host shut down and stopped the job (`provesStopped`; lost: exit 75,
 *    `runner-shutdown`), or
 *  - a probe-phase attempt that never reached a runner (no runner, no dispatchedRunners, no binding: the supervisor persists all
 *    three before its first ssh submit, so nothing was ever sent; lost: exit 75, `never-dispatched`, no ssh at all).
 *  - (BRAIN-594) a runner the operator marked `offline: true` (lost: exit 75, `runner-offline`, settled WITHOUT contacting it), or a
 *    runner that has given no usable answer for longer than `runnerLostAfterMs`, measured from the first failed fetch and persisted
 *    in `runner-unreachable.json` (lost: exit 75, `runner-lost`). Any answer from the runner, `running` included, clears that clock.
 *  - (BRAIN-759) a move stranded in phase `withdrawing` (`isStrandedWithdrawingMove`): settled only when the source's bound record proves the
 *    job never started there (or is adopted if it ran there) AND the destination, asked for the same ticket, has no record and no queued or running job,
 *    and a `remote-withdraw` answers `no-such-ticket` with `tombstoned: true` (lost: exit 75, `runner-never-started`). Every other move stays `skipped`.
 * Anything else leaves the attempt untouched, with the state saying why: `running` (the runner still has it), `unreachable`
 * (no usable answer), `ambiguous` (a record that cannot be trusted), `skipped` (not an orphan, or already settled).
 *
 * `deadlineMs` bounds each ssh call; `deadlineAt` (ms epoch, optional) bounds the whole reconcile: every call gets at most what is
 * left of it, and the next call is not made when under `MIN_CALL_MS` remain (`{ state: 'unreachable', timedOut: true }`).
 *
 * `now` (ms epoch) is the clock for the unreachable bound; `assumeDown` skips contacting the runner because this sweep already found it
 * unreachable (only the offline flag and the bound can settle then).
 *
 * `self` (BRAIN-350 S3): the caller is the supervisor that OWNS the attempt (`attempt.supervisor.pid === process.pid`), waiting for proof
 * before it re-dispatches. It is not skipped for being alive, its publish fence accepts itself, an `adopted` outcome is published as
 * usual, but a PROVEN `lost` outcome (runner-offline, a runner-confirmed gone, runner-shutdown, runner-never-started) is NOT published: it returns
 * `{ settled: false, state: 'lost', reason, lostDetail }` for the caller to re-dispatch on. The `runnerLostAfterMs` bound is no proof (a partitioned
 * runner may still run the job, BRAIN-437), so it is published like any caller's (exit 75, `runner-lost`) and comes back settled. `runner` pins the
 * runner object captured at dispatch (self mode only), so a config reload cannot swap the host asked; only its `offline` flag is read from `globalCfg`.
 *
 * Returns `{ settled, state, exit?, reason?, transport?, timedOut? }` (`transport: true`: the runner gave no usable answer at all, so
 * asking it about another attempt would fail the same way); never throws.
 */
export async function reconcileRemoteAttempt(root, id, { globalCfg, sshBin = 'ssh', env, deadlineMs = 30_000, deadlineAt, now = Date.now(), assumeDown = false, self = false, runner, pullContext } = {}) {
  try {
    return await reconcile(root, id, { globalCfg, sshBin, env, deadlineMs, deadlineAt, now, assumeDown, self, pinnedRunner: self ? runner : undefined, pullContext });
  } catch (err) {
    // the clock lock stayed held past the caller's deadline: the same outcome as an ssh call that ran out of time
    if (err instanceof LockTimeoutError && deadlineAt !== undefined) return waitTimedOut();
    return { settled: false, state: 'error', reason: err.message };
  }
}

// imported on demand: pull-ticket imports the supervisor, which imports this module
export const loadPullRecovery = async () => ({ ...(await import('./pull-recover.js')), ...(await import('./pull-services.js')) });

/** The attempt's supervisor is this very process and the caller said it is the one asking. */
const ownedBySelf = (attempt, self) => self === true && attempt.supervisor?.pid === process.pid;

const skipped = (reason) => ({ settled: false, state: 'skipped', reason });

const MIN_CALL_MS = 250;
const waitTimedOut = () => ({ settled: false, state: 'unreachable', reason: 'wait timeout reached', timedOut: true });

async function reconcile(root, id, { globalCfg, sshBin, env, deadlineMs, deadlineAt, now, assumeDown, self, pinnedRunner, pullContext }) {
  const resultPath = path.join(paths(root).results, `${id}.json`);
  const attempt = readAttempt(root, id);
  if (!attempt) return skipped('no attempt record');
  if (attempt.executor !== 'remote') return skipped('not a remote attempt');
  if (supervisorAlive(attempt) && !ownedBySelf(attempt, self)) return skipped('its supervisor is alive');
  const strandedWithdraw = !self && isStrandedWithdrawingMove(attempt);
  if (attempt.moving && !strandedWithdraw) return skipped('a runner-to-runner move was interrupted');
  if (fs.existsSync(resultPath)) return skipped('already settled');

  /** The time the next ssh call may take, or null when too little of the overall deadline is left to make it. */
  const callBudget = () => {
    const ms = deadlineAt === undefined ? deadlineMs : Math.min(deadlineMs, deadlineAt - Date.now());
    return ms < MIN_CALL_MS ? null : ms;
  };
  if (strandedWithdraw) return settleStrandedWithdraw(root, id, attempt, resultPath, { globalCfg, sshBin, env, now, assumeDown, callBudget, deadlineAt });

  if (neverDispatched(attempt)) {
    return publishSettled(root, id, attempt, resultPath, 'lost', () => lostResult(id, attempt, 'never-dispatched', 'supervisor died before dispatching to any runner'), { stillEligible: neverDispatched, self });
  }

  if (attempt.transport === 'pull') {
    const recovery = await loadPullRecovery();
    return recovery.reconcilePullAttempt(attempt, pullContext ?? recovery.pullContextFactory(root, globalCfg), { deadlineAt });
  }

  const configured = (globalCfg?.runners ?? []).find((r) => r.name === attempt.runner);
  const runner = pinnedRunner ?? configured;
  if (!runner) return { settled: false, state: 'unreachable', reason: 'runner not configured' };

  if (pinnedRunner ? configured?.offline : runner.offline) {
    return publishSettled(root, id, attempt, resultPath, 'lost', () => lostResult(id, attempt, 'runner-offline', `runner ${runner.name} is marked offline ${(pinnedRunner ? configured : runner).offlineSource === 'cli' ? '(lane runner offline)' : 'in the config'}; not contacted`), { self });
  }
  const publishUnreachable = (since) => {
    const unreachableMs = now - since;
    if (!(globalCfg.runnerLostAfterMs > 0) || unreachableMs <= globalCfg.runnerLostAfterMs) return null;
    return publishSettled(root, id, attempt, resultPath, 'lost', () =>
      lostResult(id, attempt, 'runner-lost', `runner ${runner.name} unreachable for ${Math.round(unreachableMs / 60_000)} min (limit ${Math.round(globalCfg.runnerLostAfterMs / 60_000)} min)`),
      { self, boundOnly: true },
    );
  };
  const unreachable = async (outcome) => {
    const since = readUnreachable(root)[runner.name];
    return (since === undefined ? null : await publishUnreachable(since)) ?? outcome;
  };
  if (assumeDown) return unreachable({ settled: false, state: 'unreachable', transport: true, reason: `no usable answer from ${runner.name}` });

  // the runner's ticket id: the lane id, except after a cache repair retry (BRAIN-642), which dispatched under a fresh one
  const remoteId = attempt.binding?.ticketId ?? id;
  const firstBudget = callBudget();
  if (firstBudget === null) return waitTimedOut();
  const fetched = await fetchRemoteResult(runner, remoteId, sshBin, firstBudget, env);
  if (fetched === null) {
    const since = await recordContact(root, runner.name, false, now, { deadlineAt });
    return (await publishUnreachable(since)) ?? { settled: false, state: 'unreachable', transport: true, reason: `no usable answer from ${runner.name}` };
  }
  await recordContact(root, runner.name, true, now, { deadlineAt });

  const publish = (kind, build) => publishSettled(root, id, attempt, resultPath, kind, build, { self });

  if (!fetched.missing) return await adoptOrAmbiguous(attempt, id, fetched, publish);
  if (fetched.state === 'queued' || fetched.state === 'running') return { settled: false, state: 'running' };
  if (fetched.state !== 'gone') return { settled: false, state: 'ambiguous', reason: 'the runner reported no job state' };

  // The runner's job is gone with no result. Only a runner-confirmed cancel makes that safe to settle: the job can no longer
  // start or still be running there.
  const cancelBudget = callBudget();
  if (cancelBudget === null) return waitTimedOut();
  if (!(await remoteCancel(runner, remoteId, { sshBin, deadlineMs: cancelBudget, env }))) {
    // an unconfirmed cancel is no answer to build on: the rest of a sweep treats this runner as down, like a failed fetch
    return { settled: false, state: 'unreachable', transport: true, reason: 'remote cancel not confirmed' };
  }
  // The job may have published a result between the first fetch and the cancel; that real outcome wins over "lost".
  const lateBudget = callBudget();
  if (lateBudget === null) return waitTimedOut();
  const late = await fetchRemoteResult(runner, remoteId, sshBin, lateBudget, env);
  if (late && !late.missing) {
    const adopted = await adoptOrAmbiguous(attempt, id, late, publish);
    if (adopted.state !== 'ambiguous') return adopted;
  }
  return publish('lost', () => lostResult(id, attempt, 'runner-lost', attempt.unresolved ?? 'supervisor gone; runner reported the job gone'));
}

/**
 * BRAIN-759: the supervisor died mid-move in phase `withdrawing`. The `withdrawing` record alone proves nothing (the attempt file is not
 * fsynced), so this settles only on both hosts' own answers; every unclear answer leaves the attempt kept.
 */
async function settleStrandedWithdraw(root, id, attempt, resultPath, { globalCfg, sshBin, env, now, assumeDown, callBudget, deadlineAt }) {
  const { from, to } = attempt.moving;
  const held = (state, reason, extra = {}) => ({ settled: false, state, reason, ...extra });
  if (assumeDown) return held('unreachable', `no usable answer from ${from} earlier in this sweep`);
  const runners = globalCfg?.runners ?? [];
  const source = runners.find((r) => r.name === from);
  if (!source) return held('unreachable', 'source runner not configured');
  if (source.offline) return held('unreachable', `source runner ${from} is marked offline; not contacted`);

  const sourceId = attempt.binding?.ticketId ?? id;
  const sourceBudget = callBudget();
  if (sourceBudget === null) return waitTimedOut();
  const fetched = await fetchRemoteResult(source, sourceId, sshBin, sourceBudget, env);
  if (fetched === null) {
    await recordContact(root, from, false, now, { deadlineAt });
    return held('unreachable', `no usable answer from ${from}`, { transport: true });
  }
  await recordContact(root, from, true, now, { deadlineAt });

  if (fetched.missing && fetched.state === 'queued' && attempt.moving.kind === 'refuse') {
    // BRAIN-770: the intent is persisted before the withdraw is sent, so the supervisor may have died before it went out. Re-issue it:
    // only the runner's `withdrawn` answer settles the refusal; any other answer keeps the ticket held and the next pass looks again
    // (a ticket the runner started meanwhile is then found completed and adopted).
    const withdrawBudget = callBudget();
    if (withdrawBudget === null) return waitTimedOut();
    const withdrawal = await remoteWithdraw(source, sourceId, { sshBin, deadlineMs: withdrawBudget, env });
    if (withdrawal.action !== 'withdrawn') return held('running', `source ${from} still has the job (queued; withdraw answered ${withdrawal.action})`);
    return publishSettled(root, id, attempt, resultPath, 'refused', () => refusedResult(id, attempt, `source ${from} confirmed the withdraw; withdrawn with no other runner able to take it`), {});
  }
  if (fetched.missing) {
    return fetched.state === 'queued' || fetched.state === 'running'
      ? held('running', `source ${from} still has the job (${fetched.state})`)
      : held('ambiguous', `source ${from} has no record of the job (${fetched.state ?? 'no state'}); the withdraw is unproven`);
  }
  const { binding } = attempt;
  if (!binding) return held('ambiguous', 'legacy attempt has no dispatch binding');
  const expected = { protocol: binding.protocol, ticketId: binding.ticketId ?? id, generation: binding.generation, manifestHash: binding.manifestHash };
  const publishMove = (kind, build) => publishSettled(root, id, attempt, resultPath, kind, build, {});
  const classified = classifyRemoteResult(fetched, expected);
  if (classified.outcome === 'confirmed' && fetched.kind === 'completed') return adoptOrAmbiguous(attempt, id, fetched, (kind, build) => publishMove(kind, build));
  if (!provesNeverStarted(fetched, expected)) return held('ambiguous', `source ${from} record (${fetched.kind}) does not prove the job never started`);

  if (attempt.moving.kind === 'refuse') {
    // BRAIN-770: a refusal withdraw has no destination; the source's bound record proving it never started is the whole proof
    const detail = fetched.reason ? `${fetched.kind}: ${fetched.reason}` : fetched.kind;
    return publishMove('refused', () => refusedResult(id, attempt, `source ${from} reported ${detail}; withdrawn with no other runner able to take it`));
  }
  const destination = runners.find((r) => r.name === to);
  if (!destination) return held('unreachable', 'destination runner not configured');
  const asDestination = async () => {
    const budget = callBudget();
    return budget === null ? undefined : fetchRemoteResult(destination, id, sshBin, budget, env);
  };
  const heldByDestination = (record) => {
    if (record === undefined) return waitTimedOut();
    if (record === null) return held('unreachable', `no usable answer from destination ${to}`);
    if (!record.missing) return held('ambiguous', `destination ${to} has a record for the job`);
    if (record.state === 'queued' || record.state === 'running') return held('running', `destination ${to} has the job (${record.state})`);
    return record.state === 'gone' ? null : held('ambiguous', `destination ${to} reported no job state`);
  };
  const atDestination = await asDestination();
  const destinationHold = heldByDestination(atDestination);
  if (destinationHold) return destinationHold;

  const cancelBudget = callBudget();
  if (cancelBudget === null) return waitTimedOut();
  const withdrawn = await remoteWithdraw(destination, id, { sshBin, deadlineMs: cancelBudget, env });
  if (withdrawn.action !== 'no-such-ticket' || withdrawn.tombstoned !== true) return held('unreachable', `destination ${to} did not confirm a tombstone (withdraw answered ${withdrawn.action})`);
  const afterCancel = heldByDestination(await asDestination());
  if (afterCancel) return afterCancel;

  const kind = fetched.reason ? `${fetched.kind}: ${fetched.reason}` : fetched.kind;
  return publishMove('lost', () => lostResult(id, attempt, 'runner-never-started', `source ${from} reported ${kind}; destination ${to} confirmed absent and tombstoned`));
}

/** BRAIN-770: the retryable refusal (exit 76) a supervisor died before publishing, rebuilt from the intent it persisted (`moving.lane`). */
const refusedResult = (id, attempt, detail) => ({
  id,
  exit: noRunnerRefusal(attempt.moving.lane, detail).exitCode,
  signal: null,
  executor: 'remote',
  runner: attempt.runner ?? null,
  reason: REFUSED_CAP_REASON,
  error: noRunnerRefusal(attempt.moving.lane, detail).message.trim(),
  startedAt: attempt.startedAt,
  endedAt: Date.now(),
  reconciled: true,
});

export const lostResult = (id, attempt, reason, lostDetail) => ({
  id,
  exit: 75,
  signal: null,
  executor: 'remote',
  runner: attempt.runner ?? null,
  reason,
  lostDetail,
  startedAt: attempt.startedAt,
  endedAt: Date.now(),
  reconciled: true,
});

export async function settleLostOrphan(root, attempt, reason, detail, stillEligible = () => true) {
  const { id } = attempt;
  const resultPath = path.join(paths(root).results, `${id}.json`);
  const outcome = await publishSettled(root, id, attempt, resultPath, 'lost', () => ({
    ...lostResult(id, attempt, reason, detail),
    ...(attempt.transport === 'pull' ? { transport: 'pull' } : {}),
  }), {
    cancelPrecedence: 'decision',
    stillEligible: (cur) => !cur.moving && cur.transport === attempt.transport && !fs.existsSync(resultPath) && stillEligible(cur),
  });
  return outcome.state === 'lost' ? { ...outcome, reason } : outcome;
}

/** A probe-phase attempt that nothing was ever sent for: the supervisor writes `runner`, `dispatchedRunners` and `binding` to the
 *  attempt BEFORE the ssh submit (supervisor.js `updateAttempt` ahead of `dispatchRemote`, whose `onBinding` precedes its spawn). */
const neverDispatched = (attempt) => attempt.phase === 'probe' && !attempt.runner && !attempt.binding && !(attempt.dispatchedRunners?.length > 0) && attempt.transport === undefined;

/** A runner record is adopted only when it is confirmed against the binding stored at dispatch; a legacy attempt has none. */
async function adoptOrAmbiguous(attempt, id, record, publish) {
  const { binding } = attempt;
  if (!binding) return { settled: false, state: 'ambiguous', reason: 'legacy attempt has no dispatch binding' };
  const classified = classifyRemoteResult(record, { protocol: binding.protocol, ticketId: binding.ticketId ?? id, generation: binding.generation, manifestHash: binding.manifestHash });
  if (classified.outcome !== 'confirmed') {
    const expected = { protocol: binding.protocol, ticketId: binding.ticketId ?? id, generation: binding.generation, manifestHash: binding.manifestHash };
    if (provesNeverStarted(record, expected)) {
      const kind = record.reason ? `${record.kind}: ${record.reason}` : record.kind;
      return publish('lost', () => lostResult(id, attempt, 'runner-never-started', `runner ${attempt.runner} reported ${kind}`));
    }
    if (provesStopped(record, expected)) return publish('lost', () => lostResult(id, attempt, RUNNER_SHUTDOWN_REASON, `runner ${attempt.runner} stopped the job: host shutting down`));
    return { settled: false, state: 'ambiguous', reason: classified.reason };
  }
  return publish('adopted', () => ({
    id,
    exit: classified.exitCode,
    signal: null,
    executor: 'remote',
    runner: attempt.runner,
    remoteKind: record.kind,
    remotePhase: record.phase ?? null,
    ...relayedUsage(record),
    ...relayedDeps(record),
    ...relayedRanOn(record),
    ...relayedSettlement(record),
    ...relayedEvidence(record),
    startedAt: attempt.startedAt,
    endedAt: Date.now(),
    reconciled: true,
  }));
}

/** Publish through the shared exactly-once path. The fence ties the publish to the attempt this reconcile read: a record that
 *  changed hands (another runner, a restarted supervisor, a move) meanwhile is left alone. */
async function publishSettled(root, id, attempt, resultPath, kind, buildResult, { stillEligible = () => true, self = false, boundOnly = false, cancelPrecedence } = {}) {
  if (self && kind === 'lost' && !boundOnly) {
    const { reason, lostDetail } = buildResult();
    return { settled: false, state: 'lost', reason, lostDetail };
  }
  let written = null;
  const published = await publishTerminal(
    root,
    id,
    attempt.generation,
    ({ cancelled }) => {
      if (cancelled) {
        // cancel precedence, same shape `lane cancel` writes
        written = remoteCancelledResult(id, attempt.startedAt);
        atomicWriteJson(resultPath, written);
        appendHistory(root, { ...terminalRowDefaults(attempt), id, exit: 130, cancelled: true, endedAt: Date.now(), executor: 'remote', runner: attempt.runner, ...(attempt.placement ? { placement: attempt.placement } : {}) });
        return;
      }
      written = buildResult();
      atomicWriteJson(resultPath, written);
      // BRAIN-899 A2: the attempt carries the FINAL dispatch's prediction, which is what this settled row's own wait is measured against
      appendHistory(root, { ...terminalRowDefaults(attempt), ...written, ...(attempt.placement ? { placement: attempt.placement } : {}) });
    },
    {
      cancelPrecedence,
      expect: (cur) =>
        cur.executor === 'remote' &&
        cur.runner === attempt.runner &&
        cur.generation === attempt.generation &&
        cur.startedAt === attempt.startedAt &&
        isDeepStrictEqual(cur.moving, attempt.moving) &&
        (!supervisorAlive(cur) || ownedBySelf(cur, self)) &&
        (!cur.moving || isStrandedWithdrawingMove(cur)) &&
        stillEligible(cur),
    },
  );
  if (published.alreadyPublished) return { settled: true, state: 'already-settled' };
  if (!published.ok) return skipped('attempt changed');
  if (published.cancelled) return { settled: true, state: 'cancelled', exit: written.exit };
  writeBrokerLog(
    root,
    kind === 'adopted' ? `lane: reconcile: ${id}: ${attempt.runner}: adopted exit ${written.exit}\n` : `lane: reconcile: ${id}: ${attempt.runner ?? 'no runner'}: lost (${written.reason})\n`,
  );
  return { settled: true, state: kind, exit: written.exit };
}
