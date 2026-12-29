import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { drainBlocksIntake, executionIdOf, readDrainMarker, readDrainMarkers, stateHome, ensureStateDirs, withLock } from '../state.js';
import { runnerAvailability, scheduleOverlaps } from '../runner-schedule.js';
import { closedGateReason } from '../device-gates.js';
import { loadGlobalConfig, reloadGlobalConfig } from '../config.js';
import { collectStatus } from '../status.js';
import { listLeases } from '../lease.js';
import { HELD_STATES, listQueue } from '../scheduler.js';
import { clampQueuedWeight, queuedWeightLimit } from '../exclusive.js';
import { measureHostCpuReadOnly, readMemoryInfo } from '../cpu.js';
import { admissibleMemoryBytes, detectResourceCapacity, cpuBudgetCores, effectiveWeightCapacity, leaseResources } from '../resources.js';
import { PROBE_LOCK_WAIT_MS, probeCpuHeadroom, probeHeadroom } from '../remote-runner.js';
import { leaseDemandBasis } from '../admission.js';
import { clearPendingClaim, newExecutionRecord, readPendingClaim, recordClaimHold, releaseOutbox, writePendingClaim } from './store.js';
import { reportReadiness } from '../runner-readiness.js';
import { MAX_FACT_TEXT, evaluate } from './facts.js';

export const MAX_FREE_MEM = Number.MAX_SAFE_INTEGER;

export const drainOwners = (stateDir = stateHome()) => [...readDrainMarkers(stateDir).map((m) => m.owner), ...(drainBlocksIntake(readDrainMarker(stateDir)) ? ['migration'] : [])];

/** What a tick publishes so a drain's owner can see its marker took hold: each unexpired marker's owner and, when it carries them, its drain id and the application nonce, so an acknowledgement names one application of the drain. */
export const drainsOf = (stateDir = stateHome()) => readDrainMarkers(stateDir).map(({ owner, drainId, applied }) => ({ owner, ...(drainId === undefined ? {} : { id: drainId }), ...(applied === undefined ? {} : { applied }) }));

export const isDraining = (stateDir = stateHome()) => drainOwners(stateDir).length > 0;

/** The name of the first `firstWork` entry whose window has begun or begins within its lead, or null. */
export const firstWorkHold = (firstWork = [], now = Date.now()) =>
  firstWork.find(({ schedule, leadMinutes }) => scheduleOverlaps(schedule, now, now + leadMinutes * 60_000))?.name ?? null;

const isFirstWorkHold = (reason) => reason?.startsWith('first-work (') === true;

/** Why this runner takes no new claim now, or null: a drain marker, a `firstWork` hold, outside its schedule window, too close to the window closing, or a closed device gate (the load gate not while `idle`, PKG-440). */
export function claimBlock({ schedule, stopClaimingBeforeCloseMs, now = Date.now(), draining = isDraining, owners = () => [], deviceGates, firstWork, idle = false }) {
  if (draining()) {
    const by = owners();
    return by.length ? `draining (${by.join(', ')})` : 'draining';
  }
  const held = firstWorkHold(firstWork, now);
  if (held !== null) return `first-work (${held})`;
  const { available, closesAt } = runnerAvailability(schedule, now);
  if (!available) return 'outside-schedule';
  if (closesAt !== null && closesAt - now <= stopClaimingBeforeCloseMs) return 'closing-soon';
  return closedGateReason(deviceGates, { idle });
}

export function brokerConfigReader({ log }) {
  let cfg;
  let reported = null;
  return () => {
    let problem = null;
    cfg = reloadGlobalConfig(cfg, { onError: (err) => { problem = `unreadable, keeping the last good config: ${err.message}`; } });
    problem ??= cfg.overlayWarnings?.join('; ') ?? null;
    if (problem && problem !== reported) log(`broker config ${problem}`);
    reported = problem;
    return cfg;
  };
}

export const clampMem = (bytes) => Math.min(Math.max(0, Math.floor(bytes)), MAX_FREE_MEM);

const readMemoryOrNull = (reader) => {
  try {
    return reader();
  } catch {
    return null;
  }
};

const UNADMITTED_SUBPHASES = new Set(['FETCHING', 'STARTING', 'SPAWNING', 'RUNNING']);

export const readLaneId = (remoteRoot, execId) => {
  try {
    return fs.readFileSync(path.join(path.resolve(remoteRoot), 'tickets', execId, 'remote-id'), 'utf8').trim() || null;
  } catch {
    return null;
  }
};

// PKG-697: a sim holds no cores before its lease: this host's sim cap may keep it waiting for hours, and tests go past it meanwhile.
const claimedCores = ({ cpuCores, header }) => (header?.laneClass === 'sim' ? 0 : Number(cpuCores ?? header?.cpuCores) || 0);

export const liveExecutions = (records, remoteRoot) => records.filter((r) => UNADMITTED_SUBPHASES.has(r.subphase))
  .map((r) => ({ weight: Number(r.claim?.header?.weight) || 0, cpuCores: claimedCores(r.claim ?? {}), memoryBytes: Number(r.claim?.header?.memoryBytes) || 0, laneId: readLaneId(remoteRoot, r.execId) }));

export const unadmittedExecutions = (executions, knownLaneIds) => executions.filter((e) => e.laneId === null || !knownLaneIds.has(e.laneId));

export const unadmittedWeights = (executions, knownLaneIds) => unadmittedExecutions(executions, knownLaneIds).map((e) => e.weight);

export function freeWeightOf({ capacity, used, queued, pendingWeights, cfg }) {
  const limit = queuedWeightLimit(cfg.maxLaneWeight, capacity);
  const queuedWeight = queued.filter(Boolean).reduce((sum, t) => sum + (Number(clampQueuedWeight(t, cfg, capacity).weight) || 0), 0);
  return Math.max(0, capacity - used - queuedWeight - pendingWeights.reduce((sum, w) => sum + Math.min(w, limit), 0));
}

/**
 * The free CPU, memory and weight a claim offers, the CPU budget and the broker's per-ticket weight limit. Active mode measures this host as
 * `remote-probe` does and answers null (skip the tick) when the measurement is missing; shadow mode offers the static budget, which is finite.
 * `executions` is read after the lease and queue snapshots, and `used` comes from that same lease snapshot, so an execution that is enqueued or
 * leased mid-call is charged exactly once. Active free CPU is admission's headroom less the cores of this runner's own test executions that
 * hold no lease yet, queued locally or not; other local queue rows are not charged. Active free memory is what this host's own admission would accept (`admissibleMemoryBytes`, over
 * the held leases) less the memory of locally queued lanes and of executions not yet queued, which neither the leases nor the OS's available figure show yet.
 */
export async function claimFigures({ cfg = loadGlobalConfig(), host = detectResourceCapacity(), executions = () => [], memoryReader = readMemoryInfo, measure = measureHostCpuReadOnly } = {}) {
  const budgetCpu = cpuBudgetCores(host, cfg);
  const budgetMem = clampMem(host.memoryBytes - cfg.memoryReserveBytes);
  const capacity = effectiveWeightCapacity(cfg, host);
  const weightLimit = queuedWeightLimit(cfg.maxLaneWeight, capacity);
  if (cfg.schedulerMode !== 'active') return { freeCpu: budgetCpu, freeMem: budgetMem, budgetCpu, budgetMem, freeWeight: capacity, weightLimit };
  const status = await collectStatus({ lockTimeoutMs: PROBE_LOCK_WAIT_MS });
  const brokerRoot = ensureStateDirs().root;
  const leases = listLeases(brokerRoot);
  // PKG-697: at `host`'s capacity and budget, which may differ from what this process reads for itself.
  const capacityCores = host.cpuCores;
  const cpuHeadroom = await probeCpuHeadroom(brokerRoot, cfg, leases.filter((l) => HELD_STATES.has(l.state)), { capacityCores, measure: () => measure({ capacityCores }) });
  const headroom = probeHeadroom(status.resources && { ...status.resources, cpuBudgetCores: budgetCpu }, cfg, true, undefined, cpuHeadroom);
  if (!headroom || !Number.isFinite(headroom.cpuCores)) return null;
  const heldLeases = leases.filter((l) => HELD_STATES.has(l.state));
  const admissibleMem = admissibleMemoryBytes({ memoryInfo: readMemoryOrNull(memoryReader), heldLeases, cfg });
  if (admissibleMem === null) return null;
  const queued = listQueue(brokerRoot);
  const known = new Set([...leases, ...queued.filter(Boolean)].map((t) => t.id));
  const used = heldLeases.reduce((sum, l) => sum + (l.weight || 0), 0);
  const own = executions();
  const pending = unadmittedExecutions(own, known);
  const freeWeight = freeWeightOf({ capacity: status.capacity, used, queued, pendingWeights: pending.map((e) => e.weight), cfg });
  const queuedMem = queued.filter(Boolean).reduce((sum, t) => sum + leaseResources(t, cfg).memoryBytes, 0);
  const unleasedCpu = unadmittedExecutions(own, new Set(leases.map((l) => l.id))).reduce((sum, e) => sum + (Number(e.cpuCores) || 0), 0);
  const pendingMem = pending.reduce((sum, e) => sum + e.memoryBytes, 0);
  // PKG-735: what the headroom charged each learned lease, so claimCapacity adds that back and not the lease's full claim
  const learnedCpu = new Map(heldLeases.map((l) => [l.id, leaseDemandBasis(l, Date.now(), cfg)]).filter(([, b]) => b.basis === 'learned').map(([id, b]) => [id, b.demand]));
  // PKG-716: one snapshot taken after the measurement, so a lease released or a ticket leased meanwhile is seen once
  const drainedMem = await withLock(brokerRoot, () => {
    const ownLaneIds = new Set(executions().map((e) => e.laneId).filter((id) => id !== null));
    const heldNow = listLeases(brokerRoot).filter((l) => HELD_STATES.has(l.state));
    return drainedMemoryBytes({ heldLeases: heldNow, queued: listQueue(brokerRoot), memoryInfo: readMemoryOrNull(memoryReader), ownLaneIds, cfg });
  }, { timeoutMs: PROBE_LOCK_WAIT_MS }).catch(() => null);
  // No round without it: a claim with no capacity would also drop the weight figures
  if (drainedMem === null) return null;
  return { freeCpu: Math.max(0, headroom.cpuCores - unleasedCpu), freeMem: clampMem(admissibleMem - queuedMem - pendingMem), budgetCpu, budgetMem, freeWeight, weightLimit, leasedLaneIds: new Set(heldLeases.map((l) => l.id)), learnedCpu, drainedMem };
}

/**
 * PKG-716: pure. The memory this host could admit once this runner's own claims (`ownLaneIds`, the lanes of its live executions) have ended:
 * `admissibleMemoryBytes` over the held leases that stay, with the available memory raised by what the leaving leases are freshly seen to use
 * (the 30 s rule of the growth reserve), less the memory of the queued tickets that stay. A lease's learned figure counts as it does in admission,
 * so a lowered or a raised lease is right. Null when the available memory is unknown.
 */
export function drainedMemoryBytes({ heldLeases, queued, memoryInfo, ownLaneIds, cfg, now = Date.now() }) {
  if (!memoryInfo || !Number.isFinite(memoryInfo.availableBytes)) return null;
  const leaving = heldLeases.filter((l) => ownLaneIds.has(l.id));
  const freed = leaving.reduce((sum, l) => sum + (Number.isFinite(l.observedAt) && now - l.observedAt <= 30_000 && Number.isFinite(l.observedMemoryBytes) ? l.observedMemoryBytes : 0), 0);
  const staying = heldLeases.filter((l) => !ownLaneIds.has(l.id));
  const admissible = admissibleMemoryBytes({ memoryInfo: { ...memoryInfo, availableBytes: memoryInfo.availableBytes + freed }, heldLeases: staying, cfg, now });
  const waiting = queued.filter((t) => t && !ownLaneIds.has(t.id)).reduce((sum, t) => sum + leaseResources(t, cfg).memoryBytes, 0);
  return Math.max(0, admissible - waiting);
}

/**
 * BRAIN-1099: what this runner could offer once its own claims end, its free figures plus what those claims hold (CPU and memory capped at their budgets). Outside
 * load stays counted, so the queue holds back only for a head this runner can really reach. Null unless the queue supports the reservation.
 * PKG-716: memory is `drainedMem` when active mode measured it (a lease may hold a learned figure, not its claim's declaration).
 */
export function claimCapacity(offered, records, registered, remoteRoot) {
  if (registered?.head_reserve !== true || !Number.isFinite(offered.budgetCpu)) return null;
  const live = records.filter((r) => r.subphase !== 'DONE');
  // PKG-697: a sim's cores come back only if a lease charged them against freeCpu.
  const charged = live.filter((r) => r.claim.header?.laneClass !== 'sim' || offered.leasedLaneIds?.has(readLaneId(remoteRoot, r.execId)));
  // PKG-735: a learned lease gives back what admission charged it (`learnedCpu`, by lane id); an unleased claim, its claimed cores
  const learnedOf = (r) => (offered.learnedCpu?.size > 0 ? offered.learnedCpu.get(readLaneId(remoteRoot, r.execId)) : undefined);
  const heldCpu = charged.reduce((sum, r) => sum + (learnedOf(r) ?? r.claim.cpuCores ?? r.claim.header?.cpuCores ?? 0), 0);
  const heldMem = live.reduce((sum, r) => sum + (r.claim.header?.memoryBytes ?? 0), 0);
  const weight = registered.claim_weight === true && Number.isFinite(offered.freeWeight) ? { freeWeight: offered.freeWeight, weightLimit: offered.weightLimit } : {};
  return { cpu: Math.min(offered.budgetCpu, offered.grantCapacityCpu ?? Infinity, (offered.localFreeCpu ?? offered.freeCpu) + heldCpu), mem: Math.min(offered.budgetMem ?? MAX_FREE_MEM, clampMem(offered.drainedMem ?? offered.freeMem + heldMem)), ...weight };
}

/** PKG-529: the lane keys this runner's live claims have filled to their ceiling (the header's `maxConcurrent`, else 1), the keys `ld_claim` must not offer again. */
export function saturatedKeys(records) {
  const held = new Map();
  for (const { claim } of records.filter((r) => r.subphase !== 'DONE')) {
    const ceiling = Number.isInteger(claim.header?.maxConcurrent) && claim.header.maxConcurrent >= 1 ? claim.header.maxConcurrent : 1;
    const entry = held.get(claim.laneKey) ?? { count: 0, ceiling };
    held.set(claim.laneKey, { count: entry.count + 1, ceiling: Math.min(entry.ceiling, ceiling) });
  }
  return [...held].filter(([, { count, ceiling }]) => count >= ceiling).map(([key]) => key);
}

const UNDEFINED_FUNCTION = '42883';

/** The names in `names` that the readiness `tools` check finds on `envPath`: the one answer to "does this runner have the tool", push or pull. */
export const toolsOnPath = (names, envPath) => {
  const found = reportReadiness({ tools: names }, { envPath }).tools ?? {};
  return names.filter((name) => found[name] === true);
};

/** BRAIN-1135: the requirements of the queued tickets this agent may claim that hold here (bare names on `envPath`, its lanes' PATH; BRAIN-2074 grammar by `facts`); null on a queue before migration 008. `report` receives each evaluation (BRAIN-2082). */
export async function presentTools({ ld, envPath, facts = evaluate, report }) {
  let needed;
  try {
    needed = await ld.neededTools();
  } catch (err) {
    if (err.code === UNDEFINED_FUNCTION) return null;
    throw err;
  }
  const evaluated = await facts(needed ?? [], { envPath });
  await report?.(evaluated);
  return evaluated.satisfied;
}

const UNSUPPORTED_RETRY_MS = 5 * 60_000;
const MAX_REPORTED = { satisfied: 64, unmet: 32, text: MAX_FACT_TEXT };

/** What `ld_report_facts` takes: the evaluation trimmed to the queue's bounds, so a long list never fails the report (the claim still sends every satisfied requirement). */
export function boundedFacts({ satisfied, unmet }, deny) {
  const fits = (text) => text.length <= MAX_REPORTED.text;
  return {
    satisfied: [...satisfied].filter(fits).sort().slice(0, MAX_REPORTED.satisfied),
    unmet: Object.fromEntries(Object.entries(unmet).sort(([a], [b]) => (a < b ? -1 : 1)).filter(([req]) => fits(req)).slice(0, MAX_REPORTED.unmet).map(([req, reason]) => [req, String(reason).slice(0, MAX_REPORTED.text)])),
    deny,
  };
}

/**
 * BRAIN-2082: publishes the evaluation and the configured deny list through `ld_report_facts` before a claim and again only when they change. A report that fails retryably or
 * otherwise throws, so a runner with a deny list never claims unreported; a queue before migration 016 lacks the function: logged once, and claiming goes on as before.
 */
export function factsReporter({ ld, deny = [], log = () => {}, now = Date.now, retryMs = UNSUPPORTED_RETRY_MS }) {
  let sent = null;
  let unsupportedAt = null;
  let warned = false;
  return async (evaluated) => {
    if (unsupportedAt !== null && now() - unsupportedAt < retryMs) return;
    const facts = boundedFacts(evaluated, deny);
    const key = JSON.stringify(facts);
    if (key === sent) return;
    try {
      await ld.reportFacts(facts.satisfied, facts.unmet, facts.deny);
    } catch (err) {
      if (err.code !== UNDEFINED_FUNCTION) throw err;
      unsupportedAt = now();
      if (!warned) log(`ld_report_facts: the queue predates migration 016; claiming without reporting facts${deny.length > 0 ? ' (deny is NOT enforced by this queue)' : ''}; asking again every ${retryMs / 60_000} minutes`);
      warned = true;
      return;
    }
    unsupportedAt = null;
    sent = key;
  };
}

let fallbackLogged = false;

/**
 * One `ld_claim`. The request id is persisted before the call and kept until a definite answer, however long ago: a replay returns the
 * claim the lost answer carried. A `claimed` answer persists the execution record (adopting one that a replay already wrote) before the
 * request is deleted. Returns `{status}`: `claimed` (with `execId`), `none`, `upgrade` (this agent's protocol is below the queue's
 * minimum: claims must stop), or `skipped` (with `reason`). Only tickets whose required tools `tools()` names are offered.
 * A `firstWork` hold makes no call unless a request is pending, which it replays so that a claim committed before a crash is recovered.
 */
export async function claimOnce({ core, remoteRoot, figures = claimFigures, block, now = Date.now, replayOnly, tools = () => presentTools({ ld: core.ld, envPath: process.env.PATH }), log = () => {} }) {
  const blocked = block();
  const recovering = isFirstWorkHold(blocked) && readPendingClaim(remoteRoot) !== null;
  // The negative budget of a replay takes nothing new, so there is nothing to measure or offer.
  if (recovering) [figures, tools, replayOnly] = [() => ({}), () => null, () => true];
  const reason = recovering ? null : blocked;
  if (reason) return { status: 'skipped', reason };
  let counted = null;
  const offered = await figures({ executions: () => liveExecutions(counted = core.table.all(), remoteRoot) });
  if (!offered) return { status: 'skipped', reason: 'no-headroom' };
  const hasTools = await tools();
  const pending = readPendingClaim(remoteRoot);
  const req = pending?.req ?? randomUUID();
  if (!pending) writePendingClaim(remoteRoot, req);
  const heldKeys = saturatedKeys(core.table.all());
  let execId;
  const capacity = claimCapacity(offered, counted ?? core.table.all(), core.ld.registered, remoteRoot);
  const answer = await core.ld.claim(req, offered.freeCpu, offered.freeMem, heldKeys, hasTools, {
    live: () => {
      const current = block();
      return current === null || (recovering && isFirstWorkHold(current));
    },
    replayOnly,
    persist: (a) => {
      if (a.status === 'claimed') {
        execId = executionIdOf(a.id, a.epoch);
        // Recovered in a hold: it goes straight back, so nothing is fetched or leased for it.
        if (!core.table.get(execId)) core.table.put({ ...newExecutionRecord(a, { now: now() }), ...(recovering ? releaseOutbox() : {}) });
      } else if (a.status !== 'none' && a.status !== 'upgrade') {
        throw new Error(`ld_claim answered ${JSON.stringify(a)}`);
      }
      clearPendingClaim(remoteRoot);
    },
  }, capacity);
  if (answer.skipped) return { status: 'skipped', reason: 'not-live' };
  try {
    recordClaimHold(remoteRoot, answer.reserved_for, now());
  } catch (err) {
    log(`claim hold record: ${err.message}`);
  }
  const fallback = capacity?.freeWeight === undefined && core.ld.registered?.claim_weight !== true;
  if (fallback && !fallbackLogged) {
    fallbackLogged = true;
    log('ld_claim: the queue predates migration 010; claiming without weight figures (the broker may be offered tickets it cannot start yet)');
  }
  return { ...(execId ? { status: 'claimed', execId } : { status: answer.status }), ...(fallback ? { fallback: true } : {}) };
}
