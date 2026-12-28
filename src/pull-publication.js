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
