import fs from 'node:fs';
import path from 'node:path';
import { childExitSafeFlags } from './node-exit-safe.js';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { ensureStateDirs, paths, withLock, bootId, readJsonSafe, readDrainMarker, readRemoteDrain, readDrainMarkers, pruneExpiredDrains } from './state.js';
import { listLeases, reapAll, LEASE_STATE } from './lease.js';
import { listQueueCapped, reapOrphanedQueue, HELD_STATES, blockedBy, readSkipState, readCapacitySkipState, readResourceSkipState, futileFresh } from './scheduler.js';
import { refreshCpuEstimates } from './cpu-estimates.js';
import { cpuBudget, hostCpuLoad, projectBusy, ticketCpuEstimate, ticketCpuEstimateBasis } from './admission.js';
import { classLocks, classOf, simArmed, usedByClass } from './allocation.js';
import { resolveClasses, bookedSims, classQueuePolicy } from './classes.js';
import { queuedClaimsByClass } from './allocation-shadow.js';
import { readLastSimDemandAt } from './sim-arm.js';
import { listAttempts, supervisorAlive, moveInterruptedLabel, isStrandedWithdrawingMove } from './attempts.js';
import { isLeft } from './left-attempt.js';
import { readGateState } from './load.js';
import { liveDeviceGates, readMemoryGate, renderDeviceGatesLine, sampleDevice } from './device-gates.js';
import { readMemorySample, classifyMemorySample } from './memory.js';
import { loadGlobalConfigOrError, isDispatchOnly, pullLocalFallbackEnabled } from './config.js';
import { queueDownSince } from './queue-health.js';
import { askAtOf } from './drain-end.js';
import { readPause, pauseEndIso } from './pause-file.js';
import { activeLocalLanes } from './local-eligibility.js';
import { resolveCpuLimit, enforcementOf } from './cpu-limit.js';
import { collectRunnerStates, renderRunnersLines } from './runner-unreachable.js';
import { remoteOwnerMap } from './retier.js';
import { defaultRemoteRoot } from './remote-runner.js';
import { readAgentStatus, readClaimHold, readCurrentAgentGates } from './agent/store.js';
import { effectiveNow } from './priority-clock.js';
import { resolveScheduler, legacyStore, fairnessStore, effectiveView } from './fairness.js';
import { readTicketWait, waitLabel } from './ticket-wait.js';
import { loadExpressTable, expressVerdict } from './express.js';
import { exclusiveHoldView, clampQueuedWeight } from './exclusive.js';
import { priorityOf, effectiveRank, tierName } from './priority.js';
import { leaseOverrun, leaseSilence } from './observed.js';
import { idleCreditCores } from './idle-credit.js';
import { topExternalCpu, describeProcesses, externalBusyCores, windowExternalCores, scanProcWindow, starvedStaleMs, starvedForMs } from './external-cpu.js';
import { detectResourceCapacity, effectiveWeightCapacity, leaseResources, leaseCpuCores, cpuBudgetCores } from './resources.js';
import { fmtMB } from './memory.js';

const LANE_BIN = fileURLToPath(new URL('../bin/lane.js', import.meta.url));

/** Holder pid of the global lock, read directly off disk — used to name the
 *  holder in the "couldn't take the lock" diagnostic without re-taking it. */
function currentLockHolderPid(root) {
  const owner = readJsonSafe(path.join(paths(root).lock, 'owner.json'));
  return owner ? owner.pid : null;
}

/**
 * BRAIN-249: "why is the queue not moving" — read-only, so unlike
 * scheduler.js's resolveHeadBlock/resolveCapacityBlock this never writes
 * either skip-state file (a `lane status` call must never mutate scheduling
 * state); a legacy conflict file with no `blockedSince` is treated as
 * "starting now" here too, purely for this one render, without persisting
 * it — the next real tryStart poll does the actual healing. Returns null
 * whenever there's nothing to report: no queue, the head neither conflicts
 * nor fails to fit capacity, or its skip allowance for whichever reason
 * applies isn't actually exhausted yet (selection is still finding a way to
 * make progress, so this isn't the stalled case this report exists for).
 *
 * `kind` distinguishes the two mutually-exclusive block reasons for
 * renderStatusText: 'conflict' carries the time-bounded blockedMs/graceMs/
 * refused shape (see resolveHeadBlock), 'capacity' does not — BRAIN-249
 * part 2 deliberately has no grace period for capacity (see
 * resolveCapacityBlock's doc comment in scheduler.js), so there is nothing
 * to count down.
 */
function computeHeadBlock(root, store, cfg, queue, leases, now, weightCapacity) {
  const head = queue[0];
  if (!head) return null;
  const held = leases.filter((l) => HELD_STATES.has(l.state));
  const runningWeight = held.reduce((s, l) => s + (l.weight || 0), 0);
  const blocker = blockedBy(held, head);
  if (blocker) {
    const skipState = readSkipState(root, store, head.id);
    const sameHead = skipState.headId === head.id;
    const skipCount = sameHead ? skipState.count : 0;
    if (skipCount < cfg.conflictSkipLimit) return null;
    const blockedSince = sameHead && skipState.blockedSince != null ? skipState.blockedSince : now;
    const blockedMs = now - blockedSince;
    return {
      kind: 'conflict',
      headId: head.id,
      blockingLeaseId: blocker.id,
      blockingKey: blocker.key,
      skipCount,
      skipLimit: cfg.conflictSkipLimit,
      graceMs: cfg.headBlockGraceMs,
      blockedMs,
      refused: blockedMs < cfg.headBlockGraceMs,
    };
  }
  // The EFFECTIVE capacity, never raw cfg.capacity: with `capacity: 'auto'` the raw value is a
  // string, the comparison is always false, and a capacity-blocked head was never reported.
  // BRAIN-452: the weight admission will actually use (an oversized queued ticket is clamped), and the cause when it differs.
  const admitted = clampQueuedWeight(head, cfg, weightCapacity);
  if (runningWeight + admitted.weight > weightCapacity) {
    const capState = readCapacitySkipState(root, store, head.id);
    const sameHead = capState.headId === head.id;
    const skipCount = sameHead ? capState.count : 0;
    if (skipCount < cfg.conflictSkipLimit) return null;
    return {
      kind: 'capacity',
      headId: head.id,
      headWeight: admitted.weight,
      ...(admitted.weightClampedFrom ? { oversizedWeight: admitted.weightClampedFrom } : {}),
      runningWeight,
      capacity: weightCapacity,
      skipCount,
      skipLimit: cfg.conflictSkipLimit,
    };
  }
  return null;
}

/**
 * BRAIN-346: read-only view of resource-skip-state.json for the current head. `projectedBusy` is
 * recomputed from the record's ambient snapshot against the leases held NOW, with the same
 * projectBusy maths admission uses; `budget` is the one the head was last denied against.
 * Null when there is no head, the record belongs to another head, or backfill is off.
 */
function computeResourceBlock(root, store, cfg, head, held, now) {
  if (!head || !(cfg.resourceSkipLimit > 0)) return null;
  const record = readResourceSkipState(root, store, head.id);
  if (!record || record.headId !== head.id) return null;
  const futile = futileFresh(record, cfg, now);
  return {
    headId: head.id,
    count: record.count,
    limit: cfg.resourceSkipLimit,
    reserved: record.reserved && !futile,
    futile,
    ...(futile ? { futileCause: record.futile, headCpu: record.headCpu, externalBusy: record.externalBusy } : {}),
    projectedBusy: projectBusy(record.externalBusy, held, ticketCpuEstimate(head, cfg, now, held.length > 0 ? record.budget : undefined), now, cfg, record.budget),
    budget: record.budget,
    deniedAgeMs: now - record.deniedAt,
  };
}

/**
 * BRAIN-463: CPU burned outside every lease, read from the sidecar's last sampled window when it is fresh, else (lane status only) from a short status-side scan.
 * `top` is [] when the host was quiet, the sample carries no per-process window, or a held lease's tree is not
 * known yet (null from topExternalCpu: naming a lane's own process as external would be worse than saying nothing).
 * `starvedSinceMs` is a DURATION (like noProgressSinceMs): how long admission has been denied projected-over-budget
 * with external CPU at least STARVED_BUSY_SHARE of the budget.
 */
async function computeExternalCpu(root, cfg, lastCpuSample, held, now, scanExternal, scan, describeExternal) {
  const fresh = Number.isFinite(lastCpuSample?.at) && now - lastCpuSample.at <= starvedStaleMs(cfg);
  const stored = fresh ? lastCpuSample.procWindow : undefined;
  // No usable stored window (discounting off, or the sample is old): measure one here, only when the caller asked
  // (`lane status`), never for programmatic callers such as remote-probe.
  const window = stored ?? (scanExternal ? await scan() : null);
  const busyCores = stored ? externalBusyCores(lastCpuSample, held, cfg, now) : window ? windowExternalCores(window, held, cfg) : null;
  const top = (busyCores ?? 0) > 0 ? topExternalCpu({ procWindow: window, heldLeases: held, describe: describeExternal }) ?? [] : [];
  // zirkbot's probe.sh reads `busyCores` with a sed that stops at the first `}`: it must stay before `top`
  return { busyCores, top, sampleAgeMs: stored ? now - lastCpuSample.at : window ? 0 : null, starvedSinceMs: starvedForMs(root, cfg, now) };
}

/** Report-only (BRAIN-202): five minutes without a change to a lane's own log
 *  FILE mtime is flagged in `lane status`. `elapsed` and `heartbeat-age`
 *  describe the SUPERVISOR, which stays healthy while a child goes quiet, so
 *  nothing else surfaced it. This is NOT a "no output" detector:
 *  `CappedLogWriter` (src/supervisor.js) switches to discard mode on cap or
 *  write failure, so the file can stop changing while the child keeps
 *  writing. Nor is it a "hung" detector (a quiet compile looks identical to a
 *  wedged process from mtime alone), so it must never feed an auto-cancel. */
export const LOG_STALE_MS = 5 * 60 * 1000;

/** Age in ms of the last write to `logPath`, or null if unset or unreadable.
 *  Never throws: a lease with no log yet must not crash `lane status`. */
function logMtimeAgeMs(logPath) {
  if (!logPath) return null;
  try {
    return Date.now() - fs.statSync(logPath).mtimeMs;
  } catch {
    return null;
  }
}

/** PKG-747: a keep drain (`lane drain --keep`) shows the end it was set with; only a marker with neither end is `no expiry`. */
function drainEndText(m) {
  if (Number.isFinite(m.expiresAt)) return ` (expires ${new Date(m.expiresAt).toISOString()})`;
  const askAt = askAtOf(m);
  return askAt === null ? ' (no expiry)' : ` (keep: ends ${new Date(askAt).toISOString()}, stays in force after it)`;
}

export function renderDrainMarkerLines(markers) {
  return markers.map((m) => `  drain marker: ${m.owner}: ${m.reason}${drainEndText(m)}`).join('\n');
}

/** BRAIN-520: the `drain:` line shared by `lane status` and `lane drain`. A drained host keeps admitting its own queued and local work, hence the counts. */
export function renderRemoteDrainLine(remoteDrain, { running, queued }) {
  if (!remoteDrain) return 'drain: not draining';
  const since = Number.isFinite(remoteDrain.since) ? new Date(remoteDrain.since).toISOString() : 'unknown';
  return `drain: draining (${remoteDrain.reason}) since ${since}; remaining here: ${running} running, ${queued} queued`;
}

// PKG-505: on a host that refuses all but its `localLanes`, those lanes may still fall back, so the outage is still reported
const pullQueueDownSince = (root, cfg) => ([undefined, ...(cfg.localLanes ?? [])].some((localLane) => pullLocalFallbackEnabled(cfg, { localLane })) ? queueDownSince(root) : null);

const countJsonFiles = (dir) => {
  try {
    return fs.readdirSync(dir).filter((n) => n.endsWith('.json')).length;
  } catch {
    return 0;
  }
};

async function liveStatusGates(deviceGates, root, remoteRoot, sampleGates) {
  const recorded = readCurrentAgentGates(remoteRoot);
  const cpuLoad = async () => recorded?.load?.reading ?? null;
  return { deviceGates: liveDeviceGates(deviceGates, await sampleGates(deviceGates, { cpuLoad }), { memory: readMemoryGate(root, deviceGates).reading }, { load: recorded?.load }) };
}

/** `{ writable, code }`: access(2) names a read-only mount EROFS and a permission or ownership problem EACCES/EPERM. */
export function stateRootAccess(root) {
  try {
    fs.accessSync(root, fs.constants.W_OK);
    return { writable: true, code: null };
  } catch (err) {
    return { writable: false, code: err.code ?? 'UNKNOWN' };
  }
}

export async function collectStatus({ lockTimeoutMs = 5000, scanExternal = false, scan = scanProcWindow, describeExternal, remoteRoot = defaultRemoteRoot(), sampleDeviceGates = false, sampleGates = sampleDevice, rootAccess = stateRootAccess } = {}) {
  const root = paths().root;
  let access = rootAccess(root);
  // A root that does not exist yet (a fresh host before any `lane run`) is created, as it always was, then judged again.
  if (access.code === 'ENOENT') {
    try {
      ensureStateDirs();
      access = rootAccess(root);
    } catch (err) {
      access = { writable: false, code: err.code ?? 'UNKNOWN' };
    }
  }
  // Only EROFS is a sandbox's deliberate read-only mount; any other refusal (EACCES from a wrong owner) is a fault and stays loud.
  const readOnly = access.code === 'EROFS';
  if (access.writable) ensureStateDirs();
  const { config: cfg, error: configError } = loadGlobalConfigOrError();
  refreshCpuEstimates(cfg);
  let lockError = null;
  // BRAIN-4080: a read-only state root can never take the lock, so waiting out the timeout would only delay a report
  // built from files that are readable as they are (a missing subdir reads as empty).
  if (!access.writable && !readOnly) lockError = { message: `state root ${root} is not writable (${access.code})`, code: access.code, holderPid: null };
  if (access.writable) {
    try {
      await withLock(
        root,
        () => {
          reapAll(root, bootId());
          reapOrphanedQueue(root);
          pruneExpiredDrains(root);
        },
        { timeoutMs: lockTimeoutMs },
      );
    } catch (err) {
      // The lock is only needed to reap stale leases before reporting; the
      // leases/queue/gate files underneath are readable without it. A timeout
      // here must be surfaced, never swallowed into a silent blank report.
      lockError = { message: err.message, holderPid: currentLockHolderPid(root) };
    }
  }

  const leases = listLeases(root);
  // BRAIN-380: behind a valid scheduler fence status runs the scheduler's own pipeline, read-only: the persisted
  // clock (never advanced here), orderQueue, then the reservation owner's promotion. Positions below come from
  // that one array, and the skip/reservation views read the per-ticket store, never the singleton files.
  const sched = resolveScheduler(root, { log: false });
  const store = sched.v2 ? fairnessStore(root, sched.tickets) : legacyStore(root);
  const rawQueue = listQueueCapped(root, cfg);
  const gate = readGateState(root);
  const p = paths(root);
  const pause = readPause(root);
  const paused = pause?.reason ?? null;
  const draining = readDrainMarker(root);
  const remoteDrain = readRemoteDrain(root);
  const drainMarkers = readDrainMarkers(root);
  const configWarning = readJsonSafe(p.configWarning);

  // BRAIN-518: one scan of the runner's remote tickets, shared by every running and queued entry.
  const remoteOwners = remoteOwnerMap(remoteRoot);
  const now = Date.now();
  const resourceCapacity = detectResourceCapacity();
  const cpuLimit = resolveCpuLimit(cfg);
  const running = leases
    .filter((l) => l.state === LEASE_STATE.RUNNING || l.state === LEASE_STATE.ORPHANED)
    .map((l) => ({
      id: l.id,
      key: l.key,
      state: l.state,
      pid: l.childPgid,
      elapsedMs: l.startedAt ? now - l.startedAt : null,
      heartbeatAgeMs: l.heartbeatAt ? now - l.heartbeatAt : null,
      logAgeMs: logMtimeAgeMs(l.logPath),
      log: l.logPath,
      weight: l.weight,
      ...(l.queueBypass && now - l.admittedAt < cfg.queueBypassMaxMs ? { queueBypass: true } : {}),
      ...(l.exclusive === true ? { exclusive: true } : {}),
      // BRAIN-695: a held exclusive's maintenance purpose and how long it has left before the supervisor ends it
      ...(l.exclusive === true && l.exclusivePurpose ? { exclusivePurpose: l.exclusivePurpose } : {}),
      ...(l.exclusive === true && Number.isFinite(l.exclusiveDeadlineAt) ? { exclusiveDeadlineRemainingMs: Math.max(0, l.exclusiveDeadlineAt - now) } : {}),
      // BRAIN-255: default 1 for a lease written before this field existed,
      // matching resolveTicketConfig's own compatibility default.
      maxConcurrent: l.maxConcurrent ?? 1,
      resources: leaseResources(l, cfg),
      ...(Number.isFinite(l.grantedCpuCores) || l.declaredCpuCores !== undefined
        ? { declaredCpuCores: l.declaredCpuCores ?? l.resources?.cpuCores ?? l.weight, grantedCpuCores: leaseCpuCores(l), ...(l.declaredCpuCores !== undefined ? { rightSized: true } : {}) }
        : {}),
      observedCpuCores: l.observedCpuCores ?? null,
      // BRAIN-361: report-only; never read by admission
      bookedCpuCores: leaseCpuCores(l) ?? null,
      overrun: leaseOverrun(l),
      observedMemoryBytes: l.observedMemoryBytes ?? null,
      // BRAIN-695: the lease scope's cgroup memory peak against what it booked (report-only; never read by admission)
      observedCgroupMemoryPeakBytes: l.observedCgroupMemoryPeakBytes ?? null,
      memOver: memOver(l, leaseResources(l, cfg)),
      // BRAIN-431: how long the run has shown no output, CPU or process churn (null before the first heartbeat observation)
      noProgressSinceMs: Number.isFinite(l.noProgressSinceMs) ? l.noProgressSinceMs : null,
      // BRAIN-532: silence and CPU-idle streaks (warning only; never read by admission)
      ...leaseSilence(l, now, cfg),
      remoteOwner: remoteOwners.get(l.id) ?? null,
    }));

  const runningWeight = leases.filter((l) => HELD_STATES.has(l.state)).reduce((s, l) => s + (l.weight || 0), 0);
  const held = leases.filter((l) => HELD_STATES.has(l.state));
  const reservedCpuCores = held.reduce((sum, lease) => sum + leaseResources(lease, cfg).cpuCores, 0);
  const reservedMemoryBytes = held.reduce((sum, lease) => sum + leaseResources(lease, cfg).memoryBytes, 0);

  // BRAIN-380: read-only view of the priority clock (status never writes the mark). Without
  // a valid scheduler fence the broker runs the legacy FIFO scheduler, so the queue below
  // stays FIFO and the rank is informational: what the ticket's age would be worth.
  const nowEff = effectiveNow(root, now);
  // BRAIN-321: the same class policy admission uses, so the head, the reservation owner and the blocking reports agree with it.
  // A sim the caps forbid to start leaves the order (as in admission) and is listed after it, tagged with why.
  const classPolicy = classQueuePolicy(rawQueue, resolveClasses(cfg, root), held, resourceCapacity, cfg);
  const { queue: fullQueue, ownerId: reservationOwnerId } = sched.v2
    ? effectiveView(rawQueue, nowEff, cfg, store, classPolicy.eligible, { simsAfterTests: classPolicy.simsAfterTests })
    : { queue: rawQueue, ownerId: null };
  // BRAIN-1217: an unreadable record (a zero-byte file left by an unclean reboot) is counted, never listed: it has no id or key to show.
  // The next admission poll quarantines it; until then it still blocks the head, so no ticket behind it is reported as the head.
  const unreadableQueue = rawQueue.filter((t) => t === null).length;
  const headReadable = fullQueue[0] !== null;
  const queue = [...fullQueue.filter((t) => t !== null && classPolicy.eligible(t)), ...fullQueue.filter((t) => t !== null && !classPolicy.eligible(t))];
  // BRAIN-551: built only for a non-empty queue, in memory (status never writes).
  const expressTable = queue.some(Boolean) ? loadExpressTable(root, now, { write: false, bypassMaxMs: cfg.queueBypassMaxMs }) : null;
  const queued = queue.map((t, i) => {
    const rank = effectiveRank(t, nowEff, cfg);
    const tier = priorityOf(t);
    const recorded = readTicketWait(root, t.id);
    return {
      id: t.id,
      wait: recorded ? { reason: recorded.reason, label: waitLabel(recorded.reason, recorded.detail), since: recorded.since, at: recorded.at } : null,
      key: t.key,
      position: i + 1,
      waitedMs: now - t.createdAt,
      priority: tier,
      ...(t.group ? { group: t.group } : {}),
      ...(t.id === reservationOwnerId ? { reservationOwner: true } : {}),
      ...(classPolicy.capEnforced.has(t.id) ? { classDenied: classPolicy.capEnforced.get(t.id) } : {}),
      ...(t.exclusive === true ? { exclusive: true } : {}),
      ...(t.exclusive !== true && cfg.expressMaxMs > 0 && expressVerdict(expressTable, t, cfg) ? { express: true } : {}),
      ...(tierName(rank) !== tier && tier !== 'urgent' ? { effectiveRank: tierName(rank) } : {}),
      resources: leaseResources(t, cfg),
      cpuEstimate: ticketCpuEstimateBasis(t, cfg, now, held.length > 0 ? cpuBudget({ cores: resourceCapacity.hostCpuCores }, cfg) : undefined),
      remoteOwner: remoteOwners.get(t.id) ?? null,
    };
  });

  const lastCpuSample = readJsonSafe(paths(root).cpuSample)?.lastValid ?? null;
  const externalCpu = await computeExternalCpu(root, cfg, lastCpuSample, held, now, scanExternal, scan, describeExternal);

  // BRAIN-319 T3b-4 (C4): an attempt still mid remote-dispatch (executor
  // 'remote') is neither a lease nor a queue entry -- `used`/`reservedCpu
  // Cores`/`reservedMemoryBytes` above are derived from `leases` alone, so
  // a remote attempt intentionally never counts toward local capacity or
  // resource reservations. An attempt that has already fallen back
  // (executor 'local') is excluded here since it shows up as a normal
  // queued/running entry instead once `enqueue()` runs (or, in the gap
  // between fallback and that enqueue landing, as neither -- a narrow,
  // accepted window no worse than any other ticket's own enqueue race).
  const remote = listAttempts(root)
    .filter((a) => a.executor === 'remote')
    .map((a) => ({
      id: a.id,
      runner: a.runner,
      ...(a.transport === 'pull' ? { transport: 'pull', pullHost: a.pull?.host ?? null, pullStage: a.pull?.stage ?? null, pullUnplaceable: a.pull?.unplaceable ?? null, ...(a.requiredTags?.length > 0 ? { requiredTags: a.requiredTags } : {}) } : {}),
      phase: a.phase,
      elapsedMs: nonNegative(now - (a.startedAt ?? a.createdAt)),
      key: a.key ?? null,
      unresolved: a.unresolved ?? null,
      runnerPhase: a.runnerPhase ?? null,
      commandStartedAt: a.commandStartedAt ?? null,
      waitedMs: a.runnerPhase && a.startedAt ? nonNegative((a.commandStartedAt ?? now) - a.startedAt) : null,
      runMs: a.commandStartedAt ? nonNegative(now - a.commandStartedAt) : null,
      // PKG-708: a ticket submitted with --leave waits in the queue with no supervisor by design: not an orphan
      left: isLeft(a),
      orphaned: !supervisorAlive(a) && !isLeft(a),
      moveInterrupted: !supervisorAlive(a) ? moveInterruptedLabel(a.id, a) : null,
      reconcilable: isStrandedWithdrawingMove(a),
      awaitingProof: supervisorAlive(a) ? (a.awaitingProof ?? null) : null,
    }));

  const claimHold = readClaimHold(remoteRoot);
  const resourceBlock = computeResourceBlock(root, store, cfg, headReadable ? queue[0] : undefined, held, now);
  return {
    capacity: effectiveWeightCapacity(cfg, resourceCapacity),
    used: runningWeight,
    unreadableQueue,
    quarantinedQueue: countJsonFiles(paths(root).queueQuarantine),
    resources: {
      source: resourceCapacity.source,
      cpuCores: resourceCapacity.cpuCores,
      cpuBudgetCores: cpuBudgetCores(resourceCapacity, cfg),
      reservedCpuCores,
      // BRAIN-428: the last valid host sample, read from the sidecar (status never samples: that would perturb the baseline)
      hostBusyCores: lastCpuSample?.hostBusyCores ?? null,
      preemptibleBusyCores: lastCpuSample ? lastCpuSample.preemptibleBusyCores ?? 0 : null,
      memoryBytes: resourceCapacity.memoryBytes,
      availableMemoryBytes: resourceCapacity.availableMemoryBytes,
      memoryBudgetBytes: Math.max(0, resourceCapacity.memoryBytes - cfg.memoryReserveBytes),
      reservedMemoryBytes,
      mode: cfg.schedulerMode,
    },
    externalCpu,
    reconcile: (() => {
      const sweep = readJsonSafe(paths(root).sweepLast);
      const safeRead = (file) => {
        try { return fs.readFileSync(file, 'utf8').trim(); } catch { return null; }
      };
      const lastRun = safeRead(paths(root).reconcileLastRun);
      const lastSuccess = safeRead(paths(root).reconcileLastSuccess);
      return { lastRun, lastSuccess, errors: sweep?.errors ?? [] };
    })(),
    paused,
    pausedUntil: pauseEndIso(pause),
    ...(isDispatchOnly(cfg) ? { localExecution: 'refused', ...(activeLocalLanes(cfg).length > 0 ? { localLanes: activeLocalLanes(cfg) } : {}) } : {}),
    ...(pullQueueDownSince(root, cfg) === null ? {} : { pullQueue: { downSince: pullQueueDownSince(root, cfg) } }),
    // BRAIN-651 L1: whether lane CPU grants can be enforced with a systemd quota here (never probes while mode is "off")
    cpuLimit,
    enforcement: enforcementOf(cpuLimit),
    draining,
    ...(claimHold ? { claimHold } : {}),
    remoteDrain,
    drainMarkers,
    exclusiveHold: exclusiveHoldView(queue, held),
    priority: sched.v2 ? { active: true, mode: 'v2', nowEff, reservationOwner: reservationOwnerId } : { active: false, mode: 'legacy', nowEff },
    classes: computeClasses(cfg, root, held, resourceCapacity),
    ...(cfg.allocationShadow ? { allocation: computeAllocation(root, cfg, queue.filter(Boolean), held, resourceCapacity, now) } : {}),
    // BRAIN-249: null unless the queue is genuinely stalled (a conflict-
    // blocked head whose skip allowance is exhausted) — see computeHeadBlock.
    headBlock: computeHeadBlock(root, store, cfg, headReadable ? queue : [], leases, now, effectiveWeightCapacity(cfg, resourceCapacity)),
    // BRAIN-346: the projected-over-budget head's backfill allowance / reservation, if any.
    resourceBlock,
    ...(cfg.idleCreditMode === 'off' ? {} : { idleCredit: computeIdleCredit(cfg, held, queue[0], lastCpuSample, resourceCapacity, now) }),
    ...(configError ? { configError } : {}),
    configWarning: configWarning ? { message: configWarning.message, firstAt: configWarning.firstAt, lastAt: configWarning.lastAt } : null,
    loadGate: {
      closed: gate.closed,
      lastLoad: gate.lastLoad ?? null,
      sampleAgeMs: gate.lastSampleAt ? now - gate.lastSampleAt : null,
      consecutiveUnder: gate.consecutiveUnder || 0,
      loadClose: cfg.loadClose,
      loadOpen: cfg.loadOpen,
      loadOpenSamples: cfg.loadOpenSamples,
      // BRAIN-207: whether a closed gate is actually allowed to deny a
      // start. false means the gate line below is informational only —
      // still sampled and reported, never enforced.
      admission: Boolean(cfg.admissionLoadGate),
    },
    // BRAIN-211: swap/compressor headroom, sampled fresh on every status
    // call. Purely informational — never an admission input; see memory.js.
    // null whenever the sample itself is unavailable (non-macOS host, or a
    // failed probe), never a fabricated reading.
    memory: classifyMemorySample(readMemorySample()),
    // PKG-440: status never opens a CPU sampling window (a 250 ms sleep on every call); the load gate shows the running agent's own recorded reading.
    ...(sampleDeviceGates ? await liveStatusGates(cfg.deviceGates, root, remoteRoot, sampleGates) : {}),
    memoryGate: readMemoryGate(root, cfg.deviceGates),
    running,
    queued,
    remote,
    runners: collectRunnerStates(root, cfg, now),
    lockError,
    readOnly,
  };
}

/** BRAIN-249: how old a load-gate sample can be before `lane status` flags it
 *  as stale rather than current. Fixed, not derived from any one broker's
 *  configured sampleMs (default 5s) — an operator reading "sampled 173m ago"
 *  needs the same stale/fresh call regardless of what sampleMs happens to be
 *  set to on this machine, and a healthy queue samples on essentially every
 *  poll, so anything this many multiples older can only mean nothing has
 *  been selected in that whole span. */
const STALE_SAMPLE_MS = 5 * 60 * 1000;

/**
 * BRAIN-532 step 2: the idle credit admission would grant (shadow: reported, never applied) and whether the queue head,
 * denied by the CPU projection as of the last valid host sample, would admit with it. Same maths as admission (hostCpuLoad, projectBusy).
 */
function computeIdleCredit(cfg, held, head, lastCpuSample, capacity, now) {
  const sample = lastCpuSample ?? { cores: capacity.hostCpuCores, capCores: capacity.cpuCores };
  const credit = idleCreditCores(held, sample, cfg, now);
  let headWouldAdmit = false;
  if (head && lastCpuSample && credit.total > 0) {
    const { externalBusy, budget } = hostCpuLoad(lastCpuSample, held, cfg, now);
    const projected = projectBusy(externalBusy, held, ticketCpuEstimate(head, cfg, now, held.length > 0 ? budget : undefined), now, cfg, budget);
    headWouldAdmit = projected > budget && projected - credit.total <= budget;
  }
  return { mode: cfg.idleCreditMode, total: credit.total, perLease: credit.perLease, headWouldAdmit };
}

/** BRAIN-379 (shadow): per-class CPU used, soft-lock target and queued claim. Report-only; read-only like the rest of status. */
function computeAllocation(root, cfg, queue, held, capacity, now) {
  const B = cpuBudgetCores(capacity, cfg);
  const used = usedByClass(held, now, cfg);
  const queued = queuedClaimsByClass(queue, cfg);
  const lastSimDemandAt = readLastSimDemandAt(root);
  const armed = simArmed({ now, lastSimDemandAt, simQueued: queued.sim > 0, simCharged: held.some((l) => l.class === 'sim'), simArmWindowMs: cfg.simArmWindowMs });
  const target = classLocks({ B, armed });
  return { shadow: true, budgetCores: B, armed, lastSimDemandAt, test: { used: used.test, target: target.L_t, queued: queued.test }, sim: { used: used.sim, target: target.L_s, queued: queued.sim } };
}

/** BRAIN-321: the work-class caps and what is booked against them; null with no `classes` block (or an off one) and nothing wrong. */
function computeClasses(cfg, root, held, host) {
  const classes = resolveClasses(cfg, root);
  if (classes.mode === 'off' && classes.valid) return null;
  const B = cpuBudgetCores(host, cfg);
  const booked = bookedSims(held, cfg);
  const testHeld = held.filter((l) => classOf(l) === 'test');
  const testBooked = testHeld.reduce((sum, l) => sum + (leaseResources(l, cfg).cpuCores || 0), 0);
  return {
    mode: classes.mode,
    valid: classes.valid,
    ...(classes.valid ? {} : { error: classes.error }),
    configHash: classes.configHash,
    sim: { bookedCores: booked.cores, capCores: classes.sim?.capCores ?? null, tickets: booked.count, maxTickets: classes.sim?.maxTickets ?? null, bookedMemoryBytes: booked.memoryBytes, capMemoryBytes: classes.sim?.capMemoryBytes ?? null },
    test: { bookedCores: testBooked, reserveCores: classes.test?.reserveCores ?? null, budgetCores: B },
  };
}

/** BRAIN-695: true when the lease's measured cgroup memory peak exceeds the memory it booked. */
export function memOver(lease, bookedResources) {
  const booked = bookedResources?.memoryBytes;
  return Number.isFinite(lease.observedCgroupMemoryPeakBytes) && Number.isFinite(booked) && lease.observedCgroupMemoryPeakBytes > booked;
}

/** BRAIN-360: shown only when admission granted less CPU than the lane declared; BRAIN-550: `declared\u2192granted` for a right-sized one. */
function elasticNote(r) {
  if (r.rightSized) return `  cpu ${r.declaredCpuCores}\u2192${r.grantedCpuCores} (right-sized)`;
  return r.grantedCpuCores < r.declaredCpuCores ? `  cpu=${r.grantedCpuCores}/${r.declaredCpuCores} (elastic)` : '';
}

/** BRAIN-361: `  cpu 7.80/4` observed vs booked, so an under-booked lease is visible at a glance. */
function observedNote(r) {
  if (!Number.isFinite(r.observedCpuCores) || !Number.isFinite(r.bookedCpuCores)) return '';
  return `  cpu ${r.observedCpuCores.toFixed(2)}/${r.bookedCpuCores}`;
}

/** BRAIN-431: `  no-progress=7m` once a run has been idle for a minute or more. */
function noProgressNote(r) {
  return r.noProgressSinceMs >= 60_000 ? `  no-progress=${fmtMs(r.noProgressSinceMs)}` : '';
}

/** BRAIN-532: `[HUNG? ...]` (silent and CPU-idle), `[SILENT ...]` (silent only), or `idle <dur>` once CPU-idle for `idleCreditAfterMs`. */
function silenceFlag(r) {
  const cpu = Number.isFinite(r.cpu) ? r.cpu.toFixed(2) : '-';
  if (r.hung) return ` [HUNG? silent ${fmtMs(r.silentMs)}, cpu ${cpu} — lane cancel ${r.id}]`;
  if (r.silent) return ` [SILENT ${fmtMs(r.silentMs)}, cpu ${cpu}]`;
  return r.idle ? ` idle ${fmtMs(r.idleMs)}` : '';
}

/** A wall-clock step backwards must not print a negative duration. */
const nonNegative = (ms) => (ms >= 0 ? ms : null);

function fmtMs(ms) {
  if (ms == null) return '-';
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  return `${m}m${s % 60}s`;
}

/** BRAIN-211/BRAIN-273: the memory line is informational-only, always —
 *  there is no admission flag to gate it on like loadGate.admission, since
 *  nothing ever reads this reading back for a start decision. The verdict
 *  (HEALTHY/TIGHT/EXHAUSTED) is driven by actual availability
 *  (classifyMemorySample); swap and compressor are appended only as
 *  footprint context, explicitly labeled as such — see memory.js's
 *  AVAILABLE_TIGHT_PCT comment for why swap can never drive the verdict. */
function renderMemoryLine(memory) {
  if (!memory) {
    return 'memory: unavailable (no vm_stat availability sample — see BRAIN-273) [informational]';
  }
  const swapFootprint =
    memory.swapUsedPct == null
      ? ''
      : ` swap footprint ${fmtMB(memory.swapUsedBytes)}/${fmtMB(memory.swapTotalBytes)} ${memory.swapUsedPct.toFixed(1)}%,`;
  const compressor = memory.compressorBytes == null ? '' : ` compressor ${fmtMB(memory.compressorBytes)}`;
  const context = `${swapFootprint}${compressor}`.trim();
  return (
    `memory: ${memory.level.toUpperCase()} (available ${fmtMB(memory.availableBytes)}/${fmtMB(memory.totalMemoryBytes)}` +
    ` ${memory.availablePct.toFixed(1)}%${context ? `; ${context}` : ''}) [informational]`
  );
}

export const renderMemoryGateLine = ({ consecutiveOk = 0, openSamples }) =>
  `memory gate: CLOSED (memory-pressure) — no new local lane starts beside a running one; reopens after ${openSamples ?? '?'} clean samples (${consecutiveOk} so far)`;

/** BRAIN-1510: external load under the budget still rules out a head larger than what it leaves, so name that, not the load. */
function futileReason(rb) {
  if (rb.futileCause === 'memory') return 'memory alone rules the head out even with every lane drained';
  if (rb.externalBusy > rb.budget) return 'external load alone exceeds budget';
  return `head-of-line ticket (${rb.headCpu.toFixed(2)} cores) larger than remaining capacity (${(rb.budget - rb.externalBusy).toFixed(2)} cores)`;
}

const pad2 = (n) => String(n).padStart(2, '0');

/** PKG-769: a start time in the machine's local time, with the date in front when it is not today. */
function sinceLabel(iso, now = new Date()) {
  const at = new Date(iso);
  if (Number.isNaN(at.getTime())) return undefined;
  const time = `${pad2(at.getHours())}:${pad2(at.getMinutes())}`;
  const day = `${at.getFullYear()}-${pad2(at.getMonth() + 1)}-${pad2(at.getDate())}`;
  const today = `${now.getFullYear()}-${pad2(now.getMonth() + 1)}-${pad2(now.getDate())}`;
  return day === today ? time : `${day} ${time}`;
}

function processText(value) {
  return value?.replace(/[\p{Cc}\p{Zl}\p{Zp}]/gu, ' ').trim();
}

/** `4.10 cores  pid 4821  node vitest.mjs  (tester, since 17:39, cwd /work/tree)`: an unknown part is left out, never guessed. */
function externalTopLine(t) {
  const since = t.startedAt ? sinceLabel(t.startedAt) : undefined;
  const program = processText(t.program);
  const cwd = processText(t.cwd);
  const about = [processText(t.user), since && `since ${since}`, cwd && `cwd ${cwd}`].filter(Boolean);
  return `  ${t.cores.toFixed(2)} cores  pid ${t.pid}${program ? `  ${program}` : ''}${about.length > 0 ? `  (${about.join(', ')})` : ''}`;
}

export function renderStatusText(status) {
  const lines = [];
  lines.push(`capacity: ${status.used}/${status.capacity} used`);
  if (status.resources) {
    lines.push(
      `resources: CPU ${status.resources.reservedCpuCores.toFixed(2)}/${status.resources.cpuBudgetCores.toFixed(2)} cores, ` +
        `memory ${fmtMB(status.resources.reservedMemoryBytes)}/${fmtMB(status.resources.memoryBudgetBytes)} reserved, ` +
        `${fmtMB(status.resources.availableMemoryBytes)} currently available (${status.resources.source}, ${status.resources.mode})`,
    );
    if (status.resources.hostBusyCores != null) {
      lines.push(`host CPU: ${status.resources.hostBusyCores.toFixed(2)} busy cores, ${(status.resources.preemptibleBusyCores ?? 0).toFixed(2)} preemptible`);
    }
  }
  if (status.externalCpu && (status.externalCpu.starvedSinceMs != null || (status.externalCpu.top.length > 0 && (status.externalCpu.busyCores ?? 0) >= 1))) {
    const ex = status.externalCpu;
    lines.push(`external CPU: ${(ex.busyCores ?? 0).toFixed(2)} busy cores outside any lease${ex.top.length > 0 ? ', top process trees:' : ''}`);
    for (const t of ex.top) lines.push(externalTopLine(t));
    if (ex.starvedSinceMs != null) lines.push(`admission starved by external CPU for ${fmtMs(ex.starvedSinceMs)}`);
  }
  const informationalSuffix = status.loadGate.admission ? '' : ' [informational]';
  if (status.loadGate.lastLoad == null && status.loadGate.sampleAgeMs == null) {
    lines.push(`load gate: open (no sample yet — samples are taken when a ticket reaches the queue head)${informationalSuffix}`);
  } else {
    // BRAIN-249: sampleAndUpdateGate only runs once a candidate is actually
    // SELECTED (see tryStart's own comment on why) — a queue that never
    // selects anything (every ticket behind a conflict-blocked, skip-
    // exhausted head) samples nothing, so this reading only gets older.
    // Rendering an hours-old sample as plain "load gate: open" is exactly
    // what made a stalled queue look like a crashed sampler in the BRAIN-249
    // incident; flag it instead, reusing the same "samples are taken when a
    // ticket reaches the queue head" explanation as the no-sample-yet branch
    // above rather than inventing new wording for the same underlying fact.
    const stale = status.loadGate.sampleAgeMs != null && status.loadGate.sampleAgeMs > STALE_SAMPLE_MS;
    const staleNote = stale
      ? ' — STALE: samples are taken when a ticket reaches the queue head, so this means nothing has been selected in that long, not that sampling crashed'
      : '';
    lines.push(
      `load gate: ${status.loadGate.closed ? 'CLOSED' : 'open'}` +
        ` (load ${status.loadGate.lastLoad ?? '?'}, sampled ${fmtMs(status.loadGate.sampleAgeMs)} ago` +
        `, close>${status.loadGate.loadClose}, open<${status.loadGate.loadOpen} x${status.loadGate.loadOpenSamples}` +
        `, consecutive-under ${status.loadGate.consecutiveUnder})${staleNote}${informationalSuffix}`,
    );
  }
  if (status.headBlock) {
    const hb = status.headBlock;
    if (hb.kind === 'capacity') {
      // BRAIN-249 part 2: no grace/refused distinction here — capacity
      // backfill has no time-based resume (see resolveCapacityBlock's doc
      // comment in scheduler.js), so this is always "refused until running
      // work drains", never "refused for N more".
      lines.push(
        `queue stalled: head ${hb.headId} (weight ${hb.headWeight}) does not fit capacity ` +
          `(${hb.runningWeight}/${hb.capacity} running); skip allowance exhausted (${hb.skipCount}/${hb.skipLimit}), ` +
          `backfill refused until running work drains` +
          (hb.oversizedWeight ? `; cause: declared weight ${hb.oversizedWeight} is over this host's queued-weight limit (maxLaneWeight / half the capacity), admitted at ${hb.headWeight} (BRAIN-452: book the real size with cpuCores/memoryBytes)` : ''),
      );
    } else {
      lines.push(
        hb.refused
          ? `queue stalled: head ${hb.headId} is blocked by lease ${hb.blockingLeaseId} (key ${hb.blockingKey}); ` +
              `skip allowance exhausted (${hb.skipCount}/${hb.skipLimit}), backfill refused for ` +
              `${fmtMs(hb.graceMs - hb.blockedMs)} more (grace ${fmtMs(hb.graceMs)})`
          : `queue: head ${hb.headId} is still blocked by lease ${hb.blockingLeaseId} (key ${hb.blockingKey}), but the ` +
              `${fmtMs(hb.graceMs)} grace period has lapsed — backfill resumed past it`,
      );
    }
  }
  if (status.resourceBlock) {
    const rb = status.resourceBlock;
    lines.push(
      `resource-blocked: head ${rb.headId} projects ${rb.projectedBusy.toFixed(2)} > budget ${rb.budget.toFixed(2)} cores ` +
        `(denied ${fmtMs(rb.deniedAgeMs)} ago); backfill ${rb.count}/${rb.limit}` +
        (rb.futile ? ` (futile: ${futileReason(rb)}; backfilling)` : '') +
        (rb.reserved ? ', RESERVED — nothing else is admitted past it' : ''),
    );
  }
  if (status.idleCredit) {
    const ic = status.idleCredit;
    lines.push(`idle credit (${ic.mode}): ${ic.total.toFixed(2)} cores from ${ic.perLease.length} lease(s); head would admit: ${ic.headWouldAdmit ? 'yes' : 'no'}`);
  }
  if (status.queued.length > 0) {
    const head = status.queued[0];
    const id8 = head.id.slice(0, 8);
    const nowMs = Date.now();
    lines.push(
      head.wait
        ? `head ${id8}: waiting on ${head.wait.label} for ${fmtMs(nowMs - head.wait.since)} (checked ${fmtMs(nowMs - head.wait.at)} ago)`
        : `head ${id8}: no recorded wait yet`,
    );
  }
  if (status.allocation) {
    const a = status.allocation;
    const cls = (name, c) => `${name} used ${c.used.toFixed(2)}/target ${c.target.toFixed(2)} queued ${c.queued.toFixed(2)}`;
    lines.push(`allocation (shadow): ${cls('test', a.test)}; ${cls('sim', a.sim)}; sims ${a.armed ? 'armed' : 'unarmed'}`);
  }
  if (status.classes) {
    const c = status.classes;
    lines.push(
      c.valid
        ? `classes (${c.mode}): sim ${c.sim.bookedCores}/${c.sim.capCores} cores, ${c.sim.tickets}/${c.sim.maxTickets} tickets, ${fmtMB(c.sim.bookedMemoryBytes)}/${fmtMB(c.sim.capMemoryBytes)}; test ${c.test.bookedCores}/${c.test.budgetCores.toFixed(2)} cores (${c.test.reserveCores} reserved from sims)`
        : `classes: INVALID (${c.error}); no sim is granted`,
    );
  }
  lines.push(renderMemoryLine(status.memory));
  const gatesLine = status.deviceGates ? renderDeviceGatesLine(status.deviceGates) : null;
  if (gatesLine) lines.push(gatesLine);
  if (status.memoryGate?.closed) lines.push(renderMemoryGateLine(status.memoryGate));
  if (status.priority && !status.priority.active) {
    lines.push('priority: inactive (legacy scheduler; run lane migrate-scheduler)');
  } else if (status.priority) {
    lines.push(`priority: active${status.priority.reservationOwner ? ` (reservation owner ${status.priority.reservationOwner} promoted to the front)` : ''}`);
  }
  if (status.draining?.state === 'live') {
    lines.push(`draining for scheduler migration (pid ${status.draining.pid}, since ${new Date(status.draining.startedAt).toISOString()}): new tickets are refused, queued ones still run`);
  } else if (status.draining?.state === 'unknown') {
    lines.push(`drain marker (the "draining" file in the state root) is unreadable or malformed, so new tickets are refused; if no lane migrate-scheduler --when-idle is running, remove that file`);
  } else if (status.draining) {
    lines.push(`drain marker is stale (pid ${status.draining.pid} is gone); the next lane run or lane migrate-scheduler clears it`);
  }
  if (status.exclusiveHold) {
    const h = status.exclusiveHold;
    lines.push(`HOLD (exclusive) ${h.id} (${h.key}) waiting for ${h.waitingFor} running lane(s)`);
  }
  if (status.localExecution === 'refused') lines.push(status.localLanes ? `local execution: refused, except ${status.localLanes.join(', ')}` : 'local execution: refused (dispatch-only host)');
  if (status.pullQueue) lines.push(`pull queue: unreachable since ${new Date(status.pullQueue.downSince).toTimeString().slice(0, 8)}, local fallback active${status.localLanes ? ` for ${status.localLanes.join(', ')}` : ''}`);
  if (status.claimHold) lines.push(`pull runner: free cores are held for ticket ${status.claimHold.id} since ${new Date(status.claimHold.since).toTimeString().slice(0, 8)}`);
  lines.push(`pause: ${status.paused ? `PAUSED — ${status.paused}${status.pausedUntil ? `, until ${status.pausedUntil}` : ''}` : 'not paused'}`);
  lines.push(renderRemoteDrainLine(status.remoteDrain, { running: status.running.length, queued: status.queued.length }));
  if (status.drainMarkers?.length) lines.push(renderDrainMarkerLines(status.drainMarkers));
  if (status.configError) lines.push(`config: global config unreadable: ${status.configError}`);
  if (status.configWarning) {
    lines.push(
      `config: WARNING — some supervisor(s) cannot read the global config and are running on their last known-good ` +
        `values: ${status.configWarning.message} (since ${fmtMs(Date.now() - status.configWarning.firstAt)} ago)`,
    );
  }
  lines.push('');
  lines.push('RUNNING:');
  if (status.running.length === 0) {
    lines.push('  (none)');
  } else {
    for (const r of status.running) {
      const flag = (r.exclusive ? ` [exclusive${r.exclusivePurpose ? ` ${r.exclusivePurpose}` : ''}${r.exclusiveDeadlineRemainingMs !== undefined ? `, deadline in ${fmtMs(r.exclusiveDeadlineRemainingMs)}` : ''}]` : '') + (r.queueBypass ? ' [bypass]' : '') + (r.state === 'ORPHANED' ? ' [ORPHANED]' : '') + (r.overrun ? ` [OVERRUN peak ${r.overrun.observedPeak} for ${fmtMs(r.overrun.sinceMs)}]` : '') + (r.memOver ? ` [MEM-OVER peak ${fmtMB(r.observedCgroupMemoryPeakBytes)} > booked ${fmtMB(r.resources?.memoryBytes)}]` : '') + silenceFlag(r);
      // BRAIN-255: only shown once it's non-default, so "2 running" reads
      // differently against a maxConcurrent: 8 lane than a plain exclusive
      // one, without cluttering the common (ceiling 1) case.
      const ceiling = r.maxConcurrent > 1 ? `  ceiling=${r.maxConcurrent}` : '';
      const logFlag = r.logAgeMs != null && r.logAgeMs >= LOG_STALE_MS ? `  log file unchanged for ${fmtMs(r.logAgeMs)}` : '';
      lines.push(
        `  ${r.id}  key=${r.key}  pid=${r.pid ?? '-'}  elapsed=${fmtMs(r.elapsedMs)}  ` +
          `heartbeat-age=${fmtMs(r.heartbeatAgeMs)}  log=${r.log}${logFlag}${flag}${ceiling}${elasticNote(r)}${observedNote(r)}${noProgressNote(r)}`,
      );
    }
  }
  lines.push('');
  lines.push(status.priority?.active ? 'QUEUE (priority order):' : 'QUEUE (FIFO):');
  if (status.unreadableQueue > 0) lines.push(`  ${status.unreadableQueue} unreadable queue record(s) blocking the head until the next admission poll quarantines them`);
  if (status.quarantinedQueue > 0) lines.push(`  ${status.quarantinedQueue} queue record(s) in quarantine (queue-quarantine/: unreadable or legacy files removed from the queue)`);
  if (status.queued.length === 0) {
    lines.push('  (none)');
  } else {
    for (const q of status.queued) {
      const tier = q.priority ? `  priority=${q.priority}${q.effectiveRank ? ` (aged to ${q.effectiveRank})` : ''}${q.group ? ` group=${q.group}` : ''}` : '';
      lines.push(`  #${q.position} ${q.id}  key=${q.key}${q.cpuEstimate ? `  cpu~${q.cpuEstimate.cores.toFixed(2)}(${q.cpuEstimate.source})` : ''}  waited=${fmtMs(q.waitedMs)}${tier}${q.reservationOwner ? '  [reservation owner]' : ''}${q.exclusive ? '  [exclusive]' : ''}${q.express ? '  [express]' : ''}${q.wait ? `  waiting: ${q.wait.label}` : ''}`);
    }
  }
  if (status.remote) {
    lines.push('');
    lines.push('REMOTE:');
    if (status.remote.length === 0) {
      lines.push('  (none)');
    } else {
      const sweepErrors = new Map((status.reconcile?.errors ?? []).map(({ id, reason }) => [id, reason]));
      for (const r of status.remote) {
        const sweepError = sweepErrors.get(r.id);
        const orphanDetails = `age ${fmtMs(r.elapsedMs)}${sweepError ? `, last sweep error: ${sweepError}` : ''}`;
        const flag = r.moveInterrupted ? `  [${r.moveInterrupted}] — ${r.reconcilable ? `reconciles automatically once ${r.runner} and the destination answer (or: lane cancel ${r.id})` : `reconcile with: lane cancel ${r.id}`}` : r.awaitingProof ? `  awaiting proof from ${r.awaitingProof.runner} since ${new Date(r.awaitingProof.since).toTimeString().slice(0, 5)} (dropped)` : r.orphaned ? `  [ORPHANED-${r.transport === 'pull' ? 'PULL' : 'REMOTE'}] — ${orphanDetails} (lane cancel ${r.id})` : r.left ? `  [left] — waiting in the queue; settled by lane reconcile or lane wait ${r.id}${sweepError ? ` (last sweep error: ${sweepError})` : ''}` : '';
        const pullWhere = r.transport === 'pull' ? `pull${r.pullHost ? `@${r.pullHost}` : ''}  stage=${r.pullStage ?? '-'}${r.pullUnplaceable ? ` queued (unplaceable: ${r.pullUnplaceable})` : ''}  phase=${r.phase}  elapsed=${fmtMs(r.elapsedMs)}${r.requiredTags?.length > 0 ? `  tags=[${r.requiredTags.join(', ')}]` : ''}` : null;
        const where = pullWhere ?? (r.runnerPhase ? (r.commandStartedAt ? `running@${r.runner}  run=${fmtMs(r.runMs)}  waited=${fmtMs(r.waitedMs)}` : `queued@${r.runner}  waited=${fmtMs(r.waitedMs)}`) : `runner=${r.runner ?? '-'}  phase=${r.phase}  elapsed=${fmtMs(r.elapsedMs)}`);
        lines.push(`  ${r.id}${r.key ? `  ${r.key}` : ''}  ${where}${flag}`);
      }
    }
  }
  const runnerLines = renderRunnersLines(status.runners);
  if (runnerLines.length > 0) lines.push('', ...runnerLines);
  return lines.join('\n');
}

/** Write `text` to `stream` and resolve only once the write has actually
 *  been accepted by the underlying fd. `process.stdout.write` on a pipe is
 *  asynchronous and does not block the event loop on its own — if the
 *  process's exit code is already set and nothing else is keeping the loop
 *  alive, node can exit before a large or slow-draining write reaches the
 *  reader, so a caller under load can walk away with zero bytes written
 *  despite a clean exit code. Awaiting the write's own callback is what
 *  actually orders "reported" after "delivered". */
function writeAndFlush(stream, text) {
  return new Promise((resolve, reject) => {
    stream.write(text, (err) => {
      if (err) reject(err);
      else resolve();
    });
  });
}

/** BRAIN-515: an ORPHANED-REMOTE row means a runner may be able to settle it now. Start `lane reconcile` detached and never wait
 *  on it (status does no ssh itself); the sweep's own 5-minute claim rate-limits it, so every status call may spawn one. */
function spawnReconcileSweep(status) {
  if (process.env.LANE_BROKER_TEST_NO_STATUS_RECONCILE === '1') return;
  if (!status.remote?.some((r) => (r.orphaned || r.left) && (!r.moveInterrupted || r.reconcilable))) return;
  try {
    const child = spawn(process.execPath, [...childExitSafeFlags(), LANE_BIN, 'reconcile'], { detached: true, stdio: 'ignore', env: process.env });
    if (process.env.LANE_BROKER_TEST_RECONCILE_SPAWN_LOG) {
      fs.appendFileSync(process.env.LANE_BROKER_TEST_RECONCILE_SPAWN_LOG, `${process.pid}\n`);
    }
    child.on('error', () => {});
    child.unref();
  } catch {
    // best effort: the next status call tries again
  }
}

export async function statusCommand({ json, reconcile = true, rootAccess, remoteRoot } = {}) {
  const root = paths().root;
  const status = await collectStatus({ scanExternal: true, describeExternal: describeProcesses, sampleDeviceGates: true, ...(rootAccess ? { rootAccess } : {}), ...(remoteRoot ? { remoteRoot } : {}) });
  if (reconcile && !status.readOnly) spawnReconcileSweep(status);

  if (status.readOnly) {
    process.stderr.write(`lane status: state root ${root} is read-only; showing the persisted state without reaping stale leases\n`);
  }

  // The lock diagnostic goes to stderr in BOTH modes, before either branch:
  // a --json caller that only reads stdout still gets `lockError` in the
  // payload, but a human watching the terminal must see the warning too.
  if (status.lockError?.code) {
    process.stderr.write(`lane status: ${status.lockError.message}; showing the persisted state\n`);
  } else if (status.lockError) {
    process.stderr.write(
      `lane status: could not take the broker lock within 5s (held by pid ${status.lockError.holderPid ?? 'unknown'}); ` +
        `showing the last persisted state, which may be stale\n`,
    );
  }

  if (json) {
    const text = `${JSON.stringify(status, null, 2)}\n`;
    if (status.capacity == null) {
      process.stderr.write(`lane status: internal error — rendered an empty report; state root ${root}\n`);
      return { exitCode: 1 };
    }
    await writeAndFlush(process.stdout, text);
    return { exitCode: status.lockError ? 1 : 0 };
  }

  const text = `${renderStatusText(status)}\n`;
  if (!text || !text.includes('capacity:')) {
    process.stderr.write(`lane status: internal error — rendered an empty report; state root ${root}\n`);
    return { exitCode: 1 };
  }
  await writeAndFlush(process.stdout, text);
  return { exitCode: status.lockError ? 1 : 0 };
}
