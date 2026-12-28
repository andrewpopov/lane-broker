import { pullRunners, pullQueuedTimeoutMs } from './config.js';
import { effectiveNow } from './priority-clock.js';
import { pullQueuePriority, waitedMs } from './priority.js';
import { classTransport, resolveClasses } from './classes.js';
import { isPinnedToHost } from './runner-readiness.js';
import { isConstrained, resolvedPlacement } from './placement.js';
import { withRepoIdentity } from './pull-snapshot.js';
import { withSubmitterStamp } from './repo-name.js';
import { buildExecHeader } from './remote-client.js';
import { artifactLimitsOf } from './remote-artifacts.js';
import { workKeyAt } from './work-key.js';

/** What the envelope records of a placement: the canonical request, without the config aliases that were applied to it. */
const envelopePlacement = ({ capabilityClass, classPlatform, classTags, avoidHosts }) => ({ capabilityClass, classPlatform, classTags, avoidHosts });

/** The `envelopeFields` a pull dispatch prepares its ticket with, `header` included: what the queue row and the runner are told of the ticket. */
export function pullDispatchEnvelope({ root, globalCfg, enriched, manifest, generation: gen, publication }) {
  const [pullRunner] = pullRunners(globalCfg);
  const { worktreeRoot } = enriched.remote;
  const header = withRepoIdentity(withSubmitterStamp(buildExecHeader({
    ...enriched.remote,
    runner: pullRunner,
    argv: enriched.cmd,
    lane: enriched.lane,
    ticketId: enriched.id,
    generation: gen,
    noProgressTimeoutMs: enriched.noProgressTimeoutMs ?? globalCfg.noProgressTimeoutMs,
    silenceTimeoutMs: enriched.silenceTimeoutMs ?? globalCfg.silenceTimeoutMs,
    deadlineMs: enriched.deadlineMs ?? globalCfg.deadlineMs,
    deadlineSource: enriched.deadlineSource ?? 'global',
    priorityRequested: enriched.priorityRequested,
    group: enriched.group,
    ...classTransport(enriched, resolveClasses(globalCfg, root)),
    priorityAccruedMs: waitedMs(enriched, effectiveNow(root)),
  }), enriched.remote.repoName), worktreeRoot);
  // PKG-752: the work key ranks the test in a focus list that names it; a runner passes over the field
  const work = workKeyAt(worktreeRoot);
  if (work) header.work = work;
  return {
    binding: { protocol: header.protocol, ticketId: enriched.id, generation: gen, manifestHash: manifest.manifestHash },
    header,
    repoKey: enriched.remote.repoKey,
    lane: enriched.lane,
    laneKey: enriched.key,
    ...(enriched.dispatchKey ? { dispatchKey: enriched.dispatchKey } : {}),
    cpuCores: enriched.remote.cpuCores,
    ...(enriched.remote.minCpuCores !== undefined ? { minCpuCores: enriched.remote.minCpuCores } : {}),
    memoryBytes: enriched.remote.memoryBytes ?? 0,
    requiresTags: resolvedPlacement(enriched.remote.requiresTags ?? [], enriched.placementRequest).requiresTags,
    ...(isConstrained(enriched.placementRequest) ? { placementRequest: envelopePlacement(enriched.placementRequest) } : enriched.dispatchKey && isPinnedToHost(enriched.remote.requiresTags ?? []) ? { pinCompare: true } : {}),
    requires: enriched.remote.requires ?? [],
    avoidTags: enriched.remote.avoidTags ?? [],
    priority: pullQueuePriority(enriched.priorityRequested),
    queuedTimeoutMs: pullQueuedTimeoutMs(globalCfg, enriched.lane),
    publication,
    worktreeRoot,
    declaredArtifacts: enriched.remote.remoteArtifacts ?? [],
    artifactLimits: artifactLimitsOf(globalCfg),
  };
}
