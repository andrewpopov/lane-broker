import { isDispatchOnly } from './config.js';
import { CpuLimitUnavailableError } from './cpu-limit.js';
import { checkResourceBudget, detectResourceCapacity, dispatchOnlyRefusal, LOCAL_REFUSED_EXIT_CODE, locallyRefusedNow, localSimRefusal } from './resources.js';
import { isPinnedToHost } from './runner-readiness.js';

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
