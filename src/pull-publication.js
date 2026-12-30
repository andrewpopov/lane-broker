import { relayedSettlement } from './reasons.js';
import { readEnvelope } from './pull-envelope.js';
import { remoteCpuAllocation } from './remote-client.js';
import { relayedDeps, relayedEvidence, relayedTransfer, relayedUsage } from './remote-relay.js';
import { relayedRanOn } from './ran-on.js';
import { recordSettledResult, relayedPhases } from './supervisor.js';

// exactly what `historyRow` and `settleRun` read from the ticket, so a result published by anyone lands as the supervisor's would
const ENRICHED_FIELDS = ['id', 'key', 'repoId', 'lane', 'configLane', 'configFrom', 'configBlob', 'localFirst', 'exclusive', 'weight', 'resources', 'declaredCpuCores', 'command', 'cmdFingerprint', 'headTree', 'headSha', 'cleanAtSubmit', 'argv', 'receiptRepo', 'snapshotTree', 'contentKey', 'contentKeyTags', 'retryReason', 'pushGate', 'localReason', 'localReasonText', 'cwd'];

/** The exit a proven never-started ticket is refused with, whoever publishes it: 76 where the host only dispatches or the submission is pull-only (keyed, PKG-438, or placed, PKG-439: the key or the same placement finds the run again, so retrying is right), else the lost exit. */
export const refusalExitOf = ({ dispatchOnly, dispatchKey, pullOnly }, noRunnerExit) => (dispatchOnly || dispatchKey || pullOnly ? noRunnerExit : undefined);

export function publicationOf(enriched, { placement, attemptStartedAt, refusalExit }) {
  return {
    logPath: enriched.logPath,
    resultPath: enriched.resultPath,
    createdAt: enriched.createdAt,
    placement: placement ?? null,
    attemptStartedAt,
    refusalExit,
    enriched: Object.fromEntries(ENRICHED_FIELDS.filter((field) => enriched[field] !== undefined).map((field) => [field, enriched[field]])),
  };
}

export function pullFinishedResult(publication, { result, decision, host, acceptedAt, finishedAt }, _attempt, extra) {
  // PKG-708: a left ticket's entry carries the queue's own end of the run, so an old result fetched late never looks newer than a later one
  const ends = [finishedAt, acceptedAt].filter(Number.isFinite);
  const endedAt = ends.length > 0 ? Math.min(...ends) : Date.now();
  const runMs = Number.isFinite(result.runMs) && result.runMs >= 0 ? result.runMs : null;
  const waited = runMs === null ? null : Math.max(0, endedAt - publication.createdAt - runMs);
  return {
    id: publication.enriched.id,
    exit: decision.exit,
    signal: null,
    executor: 'remote',
    transport: 'pull',
    runner: host,
    ...remoteCpuAllocation(result),
    ...relayedUsage(result),
    ...relayedRanOn(result),
    ...relayedDeps(result),
    ...relayedTransfer(null, result),
    ...relayedPhases({ result }),
    ...extra,
    ...relayedSettlement(result),
    ...relayedEvidence(result),
    remoteKind: result.kind,
    remotePhase: decision.phase ?? (result.protocol === 1 && result.kind === 'completed' && result.infraError === false ? 'command' : null),
    ...(result.signal ? { remoteSignal: result.signal } : {}),
    startedAt: waited === null ? publication.attemptStartedAt : publication.createdAt + waited,
    ...(runMs === null ? {} : { runMs }),
    endedAt,
    waitedMs: waited,
  };
}

const msOf = (value) => {
  const ms = value == null ? NaN : new Date(value).getTime();
  return Number.isFinite(ms) ? ms : undefined;
};

/**
 * PKG-797: the queue's own creation and end of a row it cancelled while queued (`source` `queued`), both on the queue's clock, for the ledger
 * entry: a result rebuilt later, without the attempt, dates the wait from them and never from when it was rebuilt. Empty for any other decision.
 */
export function queuedCancelSpan(row, decision) {
  if (decision?.kind !== 'cancelled' || decision.source !== 'queued') return {};
  const [queuedAt, queueEndedAt] = [msOf(row?.created_at), msOf(row?.finished_at)];
  return { ...(queuedAt === undefined ? {} : { queuedAt }), ...(queueEndedAt === undefined ? {} : { queueEndedAt }) };
}

/**
 * PKG-797: a cancel the queue recorded while the ticket waited, at epoch 0 (only a claim raises it, a return to the queue keeps it), proves no
 * machine ever took the ticket: the result says `neverClaimed: true`, and `waitedMs` is the queue's own span, left out when the entry does not
 * carry it. Every other result is returned as it is; a missing field means "not known".
 */
export function withNeverClaimed(entry, result) {
  if (entry?.decision?.kind !== 'cancelled' || entry.decision.source !== 'queued' || entry.epoch !== 0) return result;
  const { waitedMs: _sinceAttempt, ...rest } = result;
  const known = Number.isFinite(entry.queuedAt) && Number.isFinite(entry.queueEndedAt);
  return { ...rest, neverClaimed: true, ...(known ? { waitedMs: Math.max(0, entry.queueEndedAt - entry.queuedAt) } : {}) };
}

/** The step-context fields a settling pull ticket publishes through; one definition for the supervisor that wrote the block and every recovery caller that reads it. */
export function publicationBindings(root, publication) {
  const enriched = { ...publication.enriched, logPath: publication.logPath, resultPath: publication.resultPath, createdAt: publication.createdAt };
  return {
    logPath: publication.logPath,
    resultPath: publication.resultPath,
    writeResult: (result, { fsync = false, rebuilt = false } = {}) => recordSettledResult(root, enriched, result, { fsync, rebuilt, placement: publication.placement }),
    buildFinishedResult: (entry, attempt, extra) => pullFinishedResult(publication, entry, attempt, extra),
  };
}

export function publicationBindingsFor(root, id) {
  const publication = readEnvelope(root, id)?.publication;
  return publication === undefined ? {} : publicationBindings(root, publication);
}
