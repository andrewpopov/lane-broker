import { pullConfigured } from './config.js';
import { effectiveRequiresTags, hostTag, isPinnedToHost, isValidRunTag, HOST_TAG_PREFIX } from './runner-readiness.js';
import { pullServices } from './pull-services.js';
import { QUEUE_PROBE } from './queue-client.js';

/** PKG-468: a runner counts as online when it polled the queue within this many seconds (the queue stamps `runners.last_seen` on every claim poll). */
export const RUNNER_ONLINE_WITHIN_S = 120;
// a configured hostAliases key is any lower-case spelling, so only that shape is checked here; the runner id it resolves to is validated by canonicalRunTags
const isRunnerSpelling = (raw) => typeof raw === 'string' && raw !== '' && raw === raw.trim().toLowerCase() && !raw.startsWith('-') && !raw.startsWith(HOST_TAG_PREFIX);

/** The tag one `lane run --tag <t>` / `--runner <name>` flag stands for (`--target-host` is `--runner` by another name); throws a usage message on a bad value. */
export function runTagFromFlag(flag, raw) {
  if (flag === '--runner' || flag === '--target-host') {
    if (!isRunnerSpelling(raw)) throw new Error(`${flag} needs a runner name (lower case, or a hostAliases key; no "${HOST_TAG_PREFIX}" prefix), got "${raw ?? ''}"`);
    return hostTag(raw);
  }
  if (!isValidRunTag(raw)) throw new Error(`--tag needs a tag name (letters, digits, "." "_" "+" "-", optionally "${HOST_TAG_PREFIX}<runner>"), got "${raw ?? ''}"`);
  return raw;
}

const ago = (s) => (s === null || s === undefined ? 'never registered' : `last seen ${s < 90 ? `${s}s` : s < 5400 ? `${Math.round(s / 60)}m` : `${Math.round(s / 3600)}h`} ago`);

const placementWords = (placement) => [
  ...(placement?.capabilityClass ? [`class ${placement.capabilityClass}`] : []),
  ...(placement?.avoidHosts?.length > 0 ? [`not on ${placement.avoidHosts.join(', ')}`] : []),
];

/** The refusal for a run whose tags (and class or avoided hosts, when `placement` is a resolvedPlacement) no online runner satisfies, or null when one can claim it. `detail` is `ld_placeable_detail`'s answer. */
export function noOnlineRunnerMessage(detail, tags, placement) {
  const wanted = `[${[...tags, ...placementWords(placement)].join(', ')}]`;
  const runners = Array.isArray(detail?.runners) ? detail.runners : [];
  if (runners.length === 0) return `waiting: no runner has ${wanted}; nothing registered with the queue can claim it (check the runner name, or tags the runner declares)`;
  if (runners.some((r) => Number.isFinite(r.seenAgoS) && r.seenAgoS <= RUNNER_ONLINE_WITHIN_S)) return null;
  return `waiting: no online runner has ${wanted}; offline: ${runners.map((r) => `${r.host} (${ago(r.seenAgoS ?? null)})`).join(', ')}`;
}

/** The CPU refusal when every candidate has a known budget and none can fit the claim. */
export function cpuBudgetMessage(detail, need) {
  const runners = detail?.runners;
  if (!Number.isFinite(need) || !Array.isArray(runners) || runners.length === 0) return null;
  let best = runners[0];
  for (const runner of runners) {
    if (runner.budgetCpu == null) return null;
    if (runner.budgetCpu > best.budgetCpu || (runner.budgetCpu === best.budgetCpu && runner.host < best.host)) best = runner;
  }
  const { budgetCpu: largest, host } = best;
  return need > largest ? `needs ${need} cores; largest eligible budget is ${largest} (${host})` : null;
}

/**
 * Before a run with per-run tags enqueues anything: `{ ok: true }` when a runner that polls the queue can claim it, else the named refusal.
 * A queue without `ld_placeable_detail` (migration 012 not applied) is asked `ld_placeable` instead, which still catches "no runner has the tag".
 * Best effort beyond that: pull not configured or a queue that cannot be reached never blocks the run.
 */
export async function checkRunnable({ cfg, root, repoKey, repoName, tags, placement, cpuCores, minCpuCores, options = QUEUE_PROBE, servicesFor = pullServices }) {
  if (!pullConfigured(cfg)) return isPinnedToHost(tags) ? { ok: false, message: `no runner can claim [${tags.join(', ')}]: this host does not use pull dispatch, and a run pinned to a runner never runs here` } : { ok: true };
  try {
    const services = servicesFor(cfg, root);
    if (!services.available) return { ok: true };
    const queryTags = placement?.constrained ? placement.requiresTags : tags;
    const need = minCpuCores != null ? Math.min(Math.ceil(minCpuCores), cpuCores) : cpuCores;
    const detail = await services.queue.placeableDetail(repoKey, queryTags, repoName, options, placement, need).catch(async () => ({ eligible: await services.queue.placeable(repoKey, queryTags, repoName, options, placement), runners: null }));
    const onlineMessage = detail.runners === null ? (detail.eligible === 0 ? noOnlineRunnerMessage({ runners: [] }, tags, placement) : null) : noOnlineRunnerMessage(detail, tags, placement);
    const message = onlineMessage ?? cpuBudgetMessage(detail, need);
    return message === null ? { ok: true } : { ok: false, message };
  } catch {
    return { ok: true };
  }
}

export { effectiveRequiresTags };
