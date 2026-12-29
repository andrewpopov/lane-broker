import path from 'node:path';
import { isDispatchOnly } from './config.js';
import { CpuLimitUnavailableError } from './cpu-limit.js';
import { checkResourceBudget, detectResourceCapacity, dispatchOnlyRefusal, LOCAL_REFUSED_EXIT_CODE, locallyRefusedNow, localSimRefusal } from './resources.js';
import { liveLease } from './lease.js';
import { localLaneOf } from './run-deadline.js';
import { isPinnedToHost } from './runner-readiness.js';
import { stateHome } from './state.js';

/** Where a local run's supervisor writes its `lane remote-pipeline` preparation, named by its lease id. */
export const localPrepDir = (root, id) => path.join(root, 'local-prep', id);

/** PKG-505: the `localLanes` key a pipeline may run under. pipeline.json is never believed: the key is the live lease's own, only for that
 *  lease's preparation dir and a work dir of that key's repository. PKG-775: each origin hop can take seconds, so the same lease must still
 *  be live once the repository is known. */
export function admittedLocalLane(ticketDir, workDir, root = stateHome()) {
  const id = path.basename(ticketDir);
  if (path.resolve(ticketDir) !== path.resolve(localPrepDir(root, id))) return undefined;
  const lease = liveLease(root, id).lease;
  const localLane = lease?.localLane;
  if (!localLane) return undefined;
  if (localLaneOf(workDir, localLane.split('/').slice(2).join('/')) !== localLane) return undefined;
  const again = liveLease(root, id).lease;
  return again?.supervisorPid === lease.supervisorPid && again.supervisorStart === lease.supervisorStart && again.localLane === localLane ? localLane : undefined;
}

/** Why this machine can never run the ticket (a refusal result), or null: a `localRefused` lane without --allow-local-sim,
 *  an explicit execution ceiling without usable quotas, or a claim over the local budget. The one definition behind local-first, the queued-runner choice, the fallback and
 *  whether the ticket carries a queue timeout (which exists only to enable a local fallback). */
export function localIneligibilityOf(enriched, globalCfg, cpuLimit, { pullFallback = false } = {}) {
  // BRAIN-634: a dispatch-only host can never run anything; every caller treats that as "no local fallback" (no queue timeout,
  // no local-first, no speed-aware local choice, wait on a busy runner). It wins over a BRAIN-629 localWindow. PKG-505: a lane `localLanes` names is not refused.
  if (isDispatchOnly(globalCfg, enriched.localLane)) return dispatchOnlyRefusal(enriched.lane);
  // PKG-468: a ticket pinned to a runner runs there or nowhere, so no local-first, speed-aware, queue-timeout or fallback path may run it here
  if (isPinnedToHost(enriched.remote?.requiresTags ?? [])) return { exitCode: LOCAL_REFUSED_EXIT_CODE, message: `lane run: lane "${enriched.lane}" is pinned to a runner (${enriched.remote.requiresTags.filter((t) => t.startsWith('host:')).join(', ')}) and never runs here\n` };
  if (!pullFallback && locallyRefusedNow(enriched, globalCfg)) return localSimRefusal(enriched.lane, enriched.class);
  if (enriched.maxExecutionCpuCores !== undefined && (cpuLimit?.mode === 'off' || cpuLimit?.available !== true)) {
    const error = new CpuLimitUnavailableError(cpuLimit?.reason ?? 'quota support unavailable', 'maxExecutionCpuCores was requested');
    return { exitCode: LOCAL_REFUSED_EXIT_CODE, message: `lane run: ${error.message}\n` };
  }
  const budget = checkResourceBudget({ resources: enriched.resources, globalCfg, host: detectResourceCapacity() });
  return budget.ok ? null : budget;
}

/** The client's `remoteQueueTimeoutMs` for this ticket: none when it has no local fallback to expire into (BRAIN-509). */
export function queueTimeoutFor(enriched, globalCfg, cpuLimit) {
  return localIneligibilityOf(enriched, globalCfg, cpuLimit) ? undefined : globalCfg.remoteQueueTimeoutMs;
}

/** PKG-505: the `localLanes` this host still runs while it refuses every other lane; empty when it refuses nothing, or everything (marker, env). */
export const activeLocalLanes = (cfg) => (isDispatchOnly(cfg) ? (cfg?.localLanes ?? []).filter((lane) => !isDispatchOnly(cfg, lane)) : []);
