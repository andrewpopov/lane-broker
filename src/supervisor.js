import crypto from 'node:crypto';
import { overBudgetShadow } from './over-budget.js';
import fs from 'node:fs';
import os from 'node:os';
import { spawn } from 'node:child_process';
import { pathToFileURL, fileURLToPath } from 'node:url';
import path from 'node:path';
import {
  paths,
  ensureStateDirs,
  bootId,
  appendHistory,
  atomicWriteJson,
  readJsonSafe,
  isCancelled,
  isWithdrawn,
  writeCancelMarkerFile,
  readSupersededBy,
  withSupersession,
  ticketMarkerPaths,
  isReleased,
  withLock,
  setLockContentionPolicy,
  MigrationInProgressError,
  testDrainAt,
  testHoldAt,
} from './state.js';
import { enqueue, existingTicket, tryStart, dequeueSync, couldAdmitNow, couldBypassNow, listQueue, HELD_STATES, withdrawQueued, restoreQueued, discardRebinding, readQueuedRecord } from './scheduler.js';
import { touchSimArmFor } from './sim-arm.js';
import { cancelCommand } from './cancel.js';
import { readLease, writeLease, removeLease, listLeases, isGroupAlive, processStartTime } from './lease.js';
import { isPidAlive, isProcessAlive } from './process-liveness.js';
import { selectLeaseTree } from './cpu.js';
import { DescendantTracker, hasLiveMembers, leaderIdentityOf, reapLogLine, cancelGraceMs, REAP_TAG_VAR } from './descendants.js';
import { reloadGlobalConfig, isDispatchOnly, pushRunners, pullRunners, pullQueuedTimeoutMs, pullLocalFallbackEnabled, noPushRunnersReason } from './config.js';
import { evaluateSync } from './agent/facts.js';
import { localFallbackActive } from './queue-health.js';
import { enforceCpuLimitStartup, CpuLimitUnavailableError, resolveExecutionCpuCores, CPU_LIMIT_CAPABILITY, spawnInCpuScope, stopLeaseCpuScope, scopeMemoryPeakReader, scopeMemoryPeakTracker, enforcementLabel } from './cpu-limit.js';
import { stateHome, kernelBootId, RUNNER_SHUTDOWN_REASON, LOST_REASONS } from './state.js';
import { childExitSafeFlags } from './node-exit-safe.js';
import { LOCAL_SETUP_FAILED_EXIT_CODE, readPhase } from './remote-pipeline.js';
import { readHistoryRows, readRecentHistoryRows } from './suggest.js';
import { expectedRunMs } from './estimates-history.js';
import { missingLocalDeps, speedRatio, localRunEstimateMs, localWaitMs, chooseSpeedPlacement, externalCpuSlots, DEFAULT_REMOTE_OVERHEAD_MS, runnerRunEstimateMs, runnerRunEstimatesMs, runnerWaitMs, placementOf, RUN_ESTIMATE_WINDOW_MS } from './speed-placement.js';
import { starvedStaleMs } from './external-cpu.js';
import { effectiveNow } from './priority-clock.js';
import { isPriorityTier, priorityAuditOf, priorityOf, pullQueuePriority, resolveLaneNice, waitedMs } from './priority.js';
import { CLASS_ENFORCEMENT_ENV, CLASSES_CAPABILITY, isEnforcementRequired, classTransport, resolveClasses } from './classes.js';
import { effectiveWeightCapacity, detectResourceCapacity, checkResourceBudget, localSimRefusal, noRunnerRefusal, noRunnerLocallyIneligibleRefusal, dispatchOnlyRefusal, LOCAL_REFUSED_EXIT_CODE, NO_RUNNER_EXIT_CODE, locallyRefusedNow, localWindowAllowing, leaseCpuCores, terminalRowDefaults, sampleAtCapacity } from './resources.js';
import { downRunnerReasons, heartbeatUpRunners, recordReadiness, recordEnforcement } from './runner-unreachable.js';
import { readinessNeeds, hasNeed, isPinnedToHost } from './runner-readiness.js';
import { reconcileRemoteAttempt } from './remote-reconcile.js';
import { placeForPull } from './pull-placement.js';
import { dispatchKeyPullRefusal } from './dispatch-key.js';
import { PLACEMENT_REFUSED_EXIT, PLACEMENT_UNREACHABLE_EXIT, isConstrained, isPlaced, isPullOnly, placementKey, placementPullRefusal, resolvedPlacement } from './placement.js';
import { DISPATCH_KEY_REFUSED_REASON } from './pull-enqueue.js';
import { publicationBindings, publicationOf, refusalExitOf } from './pull-publication.js';
import { pullContextFor } from './pull-services.js';
import { withRepoIdentity } from './pull-snapshot.js';
import { withSubmitterStamp } from './repo-name.js';
import { assertWithdrawCommitted, PrepareAbandoned, PULL_UNREACHABLE_REASON, preparePullTicketWithRetry, proveNeverEnqueued, pullExitCode, runPullTicket, sleepUnlessAborted, withdrawQueued as withdrawPullQueued } from './pull-ticket.js';
import { remoteCpuAllocation, selectRunner, dispatchRemote, remoteCancel, buildExecHeader, needsProtocol2, rebalanceBlocked, hasMeasuredHeadroom, estimatedFinish, haveDeadlineFor, DRAIN_MOVE_REASON, SOURCE_LEAVING_REASONS, QUEUED_TOO_LONG_REASON, REFUSED_MOVE_TARGET } from './remote-client.js';
import { runnerUnavailableReason } from './runner-schedule.js';
import { remoteExcludeWarnings } from './remote-exclude.js';
import { buildManifest, RemoteIneligibleError, validateRemoteDeps } from './remote-manifest.js';
import { ARTIFACTS_CAPABILITY, artifactLimitsOf, installArtifacts } from './remote-artifacts.js';
import { DEPS_KEY_FILES_CAPABILITY, DEPS_KEY_FILES_COVER_CAPABILITY, EXECUTION_CEILING_CAPABILITY, REMOTE_WITHDRAW_CAPABILITY } from './capabilities.js';
import { SNAPSHOT_GZIP_CAPABILITY, TRANSFER_GZIP } from './remote-gzip.js';
import { BLOB_CACHE_CAPABILITY } from './remote-blobs.js';
import { createAttempt, readAttempt, updateAttempt, runnerPhaseRecorder, fallbackToLocal, publishTerminal, remoteCancelledResult, remoteCancelExitDeadlineMs, REMOTE_CANCEL_ABANDONED_EXIT, DUPLICATE_SUBMISSION_EXIT, CANCELLING_LOCK_TIMEOUT_MS } from './attempts.js';
import { writeBrokerLog, hostCpuLoad, ticketCpuEstimate } from './admission.js';
import { relayedUsage, relayedDeps, relayedEvidence, relayedTransfer, snapshotLine } from './remote-relay.js';
import { ranOnLine, ranOnRecord, relayedRanOn } from './ran-on.js';
import { relayedSettlement, DEADLINE_EXCEEDED_REASON } from './reasons.js';
import { RunDeadline, deadlineMessage } from './run-deadline.js';
import { maybeDailyGc, createLeaseTmpDir, retireLeaseTmpDir, tmpEnv } from './gc.js';
import { EXCLUSIVE_DEADLINE_EXIT, EXCLUSIVE_DEADLINE_REASON, exclusiveDeadlineExpiredMessage } from './exclusive.js';
import { NoProgressWatchdog, NO_PROGRESS_EXIT, NO_PROGRESS_REASON, SILENCE_REASON, noProgressMessage, silenceMessage } from './no-progress.js';
import { settleRun, isCleanPass, ranToEnd } from './result-cache.js';
import { scrubCommandEnv } from './scrub-command-env.js';
import { applyHeartbeatObservation, summarizeObservedCpu, sanitizeRssPeak, integratedCpuSeconds } from './observed.js';

const LOG_CAP_BYTES = 50 * 1024 * 1024;
const LOG_TRUNCATION_MARKER = '\n[lane-broker] log truncated at 50MB\n';
const SUPERVISOR_ERROR_EXIT = 70;
const GROUP_REAPED_REASON = 'leader-exited-group-reaped';
const MAX_OMITTED_SYMLINKS_LISTED = 10;

function readTicketFromEnv() {
  const raw = process.env.LANE_BROKER_TICKET;
  if (!raw) throw new Error('lane-broker supervisor: LANE_BROKER_TICKET not set');
  const ticket = JSON.parse(Buffer.from(raw, 'base64').toString('utf8'));
  return ticket.receiptArgv ? { ...ticket, argv: ticket.cmd } : ticket;
}

const QUEUE_POLL_POSITIONS_PER_STEP = 8;
const QUEUE_POLL_MAX_MULTIPLE = 4;
const QUEUE_POLL_JITTER = 0.2;

/** PKG-462: a deep-queued waiter polls admission less often (x1 per 8 positions, up to x4), jittered +-20% so waiters do not synchronise. */
export function queuedPollDelayMs(started, sampleMs, random = Math.random) {
  const position = started.reason === 'not-head' ? started.position : null;
  const multiple = position >= 1 ? Math.min(1 + Math.floor((position - 1) / QUEUE_POLL_POSITIONS_PER_STEP), QUEUE_POLL_MAX_MULTIPLE) : 1;
  return sampleMs * multiple * (1 - QUEUE_POLL_JITTER + 2 * QUEUE_POLL_JITTER * random());
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

let lastConfigErrorMessage = null;

/**
 * Persist a config reload failure so it's visible via `lane status` instead
 * of silently pinning the last known-good thresholds forever — an operator
 * who saved a broken file otherwise believes their new thresholds are live
 * when they are not, which is operationally indistinguishable from the
 * incident this fix exists to prevent. Only the first occurrence of a given
 * message goes to stderr: the shared config staying broken for many
 * `sampleMs` must not spam a line every poll. The persisted record itself is
 * a single overwritten object, never an unbounded log.
 */
function recordConfigReloadError(root, err) {
  const now = Date.now();
  const prev = readJsonSafe(paths(root).configWarning);
  const firstAt = prev && prev.message === err.message ? prev.firstAt : now;
  if (err.message !== lastConfigErrorMessage) {
    lastConfigErrorMessage = err.message;
    process.stderr.write(`lane-broker supervisor: config reload failed, still using last known-good config: ${err.message}\n`);
  }
  try {
    atomicWriteJson(paths(root).configWarning, { message: err.message, firstAt, lastAt: now });
  } catch {
    // best-effort; a failure here must never affect scheduling
  }
}

function noteOverlayWarnings(root, cfg) {
  if (!cfg.overlayWarnings) return false;
  recordConfigReloadError(root, new Error(cfg.overlayWarnings.join('; ')));
  return true;
}

/** Clear a previously recorded config warning once a reload succeeds again. */
function clearConfigReloadWarning(root) {
  if (lastConfigErrorMessage === null) return; // nothing was ever recorded this run
  lastConfigErrorMessage = null;
  try {
    fs.unlinkSync(paths(root).configWarning);
  } catch {
    // already gone
  }
}

function cancelRequested(root, id) {
  return isCancelled(root, id);
}

const PUSH_ABANDONED = 'push-abandoned';
const PUSH_HOLD_POLL_MS = 5000;

/** BRAIN-731: how long this supervisor's ticket sat held behind the same caller's other push, and behind which (the last). */
const pushHold = { heldMs: 0, since: null, behind: null };

function pushHoldFields() {
  const heldMs = pushHold.heldMs + (pushHold.since === null ? 0 : Date.now() - pushHold.since);
  return pushHold.behind === null ? {} : { pushHeldMs: heldMs, heldBehind: pushHold.behind };
}

function endPushHold() {
  if (pushHold.since === null) return;
  pushHold.heldMs += Date.now() - pushHold.since;
  pushHold.since = null;
}

function clearTicketMarkers(root, id) {
  discardRebinding(root, id);
  for (const marker of ticketMarkerPaths(root, id)) {
    try {
      fs.unlinkSync(marker);
    } catch {
      // none pending
    }
  }
}

/** Stop a ticket a repeat push replaced: TERM its live supervisor without waiting, or cancel an orphaned lease whose supervisor is gone. */
export async function stopSupersededTicket({ id, supervisorPid, supervisorStart, orphanedLease }) {
  if (orphanedLease) {
    await cancelCommand(id, { quiet: true });
    return;
  }
  if (!isProcessAlive(supervisorPid, supervisorStart)) return;
  try {
    process.kill(supervisorPid, 'SIGTERM');
  } catch {
    // already gone
  }
}

/** TERM the group, wait a grace period, KILL, verify gone. Returns once the group is confirmed dead. */
async function killGroup(pgid) {
  if (!pgid) return;
  try {
    process.kill(-pgid, 'SIGTERM');
  } catch {
    return; // already gone
  }
  const deadline = Date.now() + cancelGraceMs();
  while (Date.now() < deadline) {
    if (!isGroupAlive(pgid)) return;
    await sleep(100);
  }
  try {
    process.kill(-pgid, 'SIGKILL');
  } catch {
    return;
  }
  while (isGroupAlive(pgid)) {
    await sleep(50);
  }
}

function fileEndsWith(file, text) {
  const tail = Buffer.from(text);
  try {
    const fd = fs.openSync(file, 'r');
    try {
      const { size } = fs.fstatSync(fd);
      if (size < tail.length) return false;
      const got = Buffer.alloc(tail.length);
      fs.readSync(fd, got, 0, tail.length, size - tail.length);
      return got.equals(tail);
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    return false;
  }
}

class CappedLogWriter {
  /** `capBytes` is injectable so a test need not write 50 MB. The existing file is counted as-is: a caller that must discard an
   *  uncommitted tail truncates the file BEFORE constructing the writer, so `bytes` and `truncated` describe what is really there.
   *  `deriveTruncatedFromMarker` (pull only) sets `truncated` only when the file already ends with the marker; push keeps the size-only rule. */
  constructor(logPath, { capBytes = LOG_CAP_BYTES, deriveTruncatedFromMarker = false } = {}) {
    let existingBytes = 0;
    try {
      existingBytes = fs.statSync(logPath).size;
    } catch {
      // new file
    }
    this.capBytes = capBytes;
    // O_NOFOLLOW refuses to open through a symlink; existing bytes count
    // toward the cap so a pre-existing (or re-opened) log can't bypass it.
    const flags = fs.constants.O_CREAT | fs.constants.O_WRONLY | fs.constants.O_APPEND | (fs.constants.O_NOFOLLOW || 0);
    this.failed = false;
    this.pausedSources = new Set();
    this.stream = fs.createWriteStream(logPath, { flags });
    this.stream.on('error', (err) => {
      // Disk-full, a symlink refusal, or any other stream failure must never
      // crash the supervisor or the lane it is running. Switch to discard
      // mode permanently and resume anything paused waiting on this stream's
      // 'drain' — that event will never come once the stream has errored, so
      // without this the child's stdout/stderr pipes stay paused forever and
      // the run hangs instead of failing.
      this.failed = true;
      this.error = err;
      for (const src of this.pausedSources) src.resume();
      this.pausedSources.clear();
    });
    this.bytes = existingBytes;
    this.truncated = existingBytes >= capBytes && (!deriveTruncatedFromMarker || fileEndsWith(logPath, LOG_TRUNCATION_MARKER));
  }

  /** Returns false when the caller should pause its source until 'drain' fires. */
  write(data) {
    if (this.truncated || this.failed) return true;
    const chunk = typeof data === 'string' ? Buffer.from(data) : data;
    if (this.bytes + chunk.length > this.capBytes) {
      const remaining = this.capBytes - this.bytes;
      if (remaining > 0) this.stream.write(chunk.subarray(0, remaining));
      this.stream.write(LOG_TRUNCATION_MARKER);
      this.bytes += Math.max(remaining, 0) + Buffer.byteLength(LOG_TRUNCATION_MARKER);
      this.truncated = true;
      return true;
    }
    this.bytes += chunk.length;
    return this.stream.write(chunk);
  }

  /** Pause `source` until this writer's stream drains. If the writer fails
   *  while `source` is paused, the error handler above resumes it — a
   *  stream error never fires 'drain', so without that, `source` would stay
   *  paused forever. */
  pauseUntilDrain(source) {
    if (this.failed) return;
    source.pause();
    this.pausedSources.add(source);
    this.stream.once('drain', () => {
      this.pausedSources.delete(source);
      source.resume();
    });
  }

  /** Wait for every queued write to reach the file, then fsync it. False when the writer failed: nothing it holds is durable. */
  async durable() {
    if (this.failed) return false;
    await new Promise((resolve) => this.stream.write('', resolve));
    if (this.failed) return false;
    const fd = this.stream.fd;
    await new Promise((resolve) => fs.fsync(fd, (err) => {
      if (err) {
        this.failed = true;
        this.error = err;
      }
      resolve();
    }));
    return !this.failed;
  }

  /** Await the stream fully flushing before the process exits, so the log's tail is never lost. */
  finish() {
    return new Promise((resolve) => {
      if (this.failed) {
        resolve();
        return;
      }
      this.stream.end(resolve);
    });
  }
}

/**
 * Tees child output to the supervisor's OWN stdout/stderr, so a foreground
 * `lane run` caller sees it live alongside the `--log` file (BRAIN-308).
 * Same write()/pauseUntilDrain() contract as CappedLogWriter so both share
 * one gated source (see backpressureGate below) without either knowing the
 * other exists -- this class never touches the log or the cap, only the
 * pipe back to the caller.
 *
 * The caller can vanish out from under this pipe (SIGKILL): its read end
 * closes, and the next write here gets an async EPIPE 'error' (macOS pipes
 * are async). Forwarding must then stop permanently without taking the lane
 * down -- the child keeps running, logging, and finishing normally either
 * way. Unlike CappedLogWriter, this stream (the supervisor's own
 * process.stdout/stderr) is never ours to close, so there is no `finish()`
 * here -- see `drain()`, called instead at exit.
 */
class ForwardWriter {
  constructor(stream) {
    this.stream = stream;
    this.failed = false;
    this.pausedSources = new Set();
    stream.on('error', () => {
      this.failed = true;
      for (const src of this.pausedSources) src.resume();
      this.pausedSources.clear();
    });
  }

  write(chunk) {
    if (this.failed) return true;
    return this.stream.write(chunk);
  }

  pauseUntilDrain(source) {
    if (this.failed) return;
    source.pause();
    this.pausedSources.add(source);
    this.stream.once('drain', () => {
      this.pausedSources.delete(source);
      source.resume();
    });
  }

  /** Await pending writes actually reaching the OS pipe before process.exit()
   *  -- on macOS a pipe write is async, and process.exit() can otherwise drop
   *  its tail. Bounded so a caller that stopped reading (not erroring) can't
   *  wedge the lease release forever. */
  drain(timeoutMs = 2000) {
    if (this.failed || this.stream.writableLength === 0) return Promise.resolve();
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, timeoutMs);
      this.stream.once('drain', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
}

/**
 * The log writer and a ForwardWriter both call pauseUntilDrain(source) on
 * the same child.stdout/child.stderr independently, each unaware of the
 * other. Handed this gate instead of the raw stream, they still just call
 * source.pause()/source.resume() -- but the gate only actually pauses the
 * real stream on the first blocker and only resumes it once every blocker
 * has drained (or failed), so neither writer's backpressure gets silently
 * dropped by the other draining first.
 */
function backpressureGate(source) {
  let blockers = 0;
  return {
    pause() {
      blockers += 1;
      if (blockers === 1) source.pause();
    },
    resume() {
      blockers = Math.max(0, blockers - 1);
      if (blockers === 0) source.resume();
    },
  };
}

/**
 * Pure: resolve a ticket's `cmd` into the actual [cmd, args] a lane's child
 * should be spawned with (BRAIN-207). `nice -n <n> cmd args...` execs `cmd`
 * in place (it doesn't fork+wait), so the spawned process's pid/pgid, exit
 * code, and signal propagation are exactly what a bare spawn of `cmd` would
 * give — the wrapper is a no-op past the initial exec. `nice: 0` (or a
 * missing/invalid `ticket.nice`) spawns the bare command with no wrapper at
 * all, so a niceless lane pays nothing extra. Split out as its own function
 * so the wrapping decision is unit-testable without spawning a real process.
 */
export function resolveNicedSpawn(ticket, currentNice = 0, target = ticket.nice) {
  const nice = Number.isInteger(ticket.nice) && ticket.nice >= 0 ? ticket.nice : 0;
  // `target` is the nice the lane was configured for, before being raised to the supervisor's own: a configured 0 never wraps
  // `nice -n` is an increment on this process's own nice (BRAIN-627): ticket.nice is the absolute value the lane runs at
  // the wrapper stays whenever the target is above 0, even at increment 0: it is what reports a missing command as 127
  if (Number.isInteger(target) && target > 0) return ['/usr/bin/nice', ['-n', String(Math.max(0, nice - currentNice)), ...ticket.cmd]];
  return [ticket.cmd[0], ticket.cmd.slice(1)];
}

const laneBinPath = fileURLToPath(new URL('../bin/lane.js', import.meta.url));

/** BRAIN-769: a ticket that fell back from a remote attempt still owes the tree its declared `remoteDeps` and `remoteSetup`. */
const declaresTreePreparation = (remote) => remote?.remoteDeps?.length > 0 || remote?.remoteSetup?.length > 0;

/**
 * BRAIN-769: the `lane remote-pipeline` ticket dir for a local run that fell back from a remote attempt. The pipeline child prepares the
 * tree (deps reconciled against the lockfile, setup always) and then runs `ticket.cmd` in the lane's own subdirectory. The supervisor
 * holds the per-tree lock (`treeLockPath`) from before the spawn until the group is reaped, so no run can reinstall under a survivor.
 */
function writeLocalPreparation(root, ticket, lockWaitMs) {
  const { worktreeRoot, relCwd, remoteDeps, remoteSetup } = ticket.remote;
  const ticketDir = path.join(root, 'local-prep', ticket.id);
  const treeLockPath = path.join(root, 'tree-locks', crypto.createHash('sha256').update(worktreeRoot).digest('hex').slice(0, 24));
  fs.mkdirSync(ticketDir, { recursive: true });
  atomicWriteJson(path.join(ticketDir, 'pipeline.json'), {
    workDir: worktreeRoot,
    relCwd: relCwd || '',
    remoteDeps: remoteDeps || [],
    remoteSetup: remoteSetup || [],
    argv: ticket.cmd,
    npmCacheDir: path.join(root, 'npm-cache'),
    npmUserConfig: path.join(root, 'npmrc'),
    depsCache: { enabled: false },
    localTree: true,
    pipelineLockPath: `${treeLockPath}.pipeline`,
    pipelineLockWaitMs: lockWaitMs,
  });
  return { ticketDir, treeLockPath, cmd: [process.execPath, ...childExitSafeFlags(), laneBinPath, 'remote-pipeline', ticketDir] };
}

/** Resolves with `{ release }` once the per-tree lock is held (release resolves when it is dropped), or null when `shouldStop()` turned true first. */
function acquireTreeLock(lockPath, shouldStop, pollMs, waitMs) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const poll = setInterval(() => {
      if (settled || !shouldStop()) return;
      settled = true;
      clearInterval(poll);
      resolve(null);
    }, pollMs);
    const done = withLock(
      path.dirname(lockPath),
      () =>
        new Promise((drop) => {
          if (settled) return drop();
          settled = true;
          clearInterval(poll);
          resolve({ release: () => (drop(), done) });
        }),
      { lockPath, group: 'tree', timeoutMs: waitMs },
    );
    done.catch((err) => {
      clearInterval(poll);
      if (!settled) reject(err);
      settled = true;
    });
  });
}

/** Is this process a descendant of a runner's `remote-exec` (it marks its env, see src/remote-runner.js)? */
function isRemoteExecRunner(env = process.env) {
  return env.LANE_BROKER_EXECUTOR === 'remote' && env.LANE_BROKER_LOCAL_REASON === 'remote-exec runner';
}

/**
 * Pure: fold one heartbeat's observed-CPU reading into a lease update
 * (BRAIN-207). A finite `observed` stamps observedCpuCores + observedAt on
 * the SAME write as the heartbeat; a null/non-finite reading (probe failed,
 * or returned nothing usable) leaves whatever was there before untouched —
 * a failed probe must never clobber a good prior observation with
 * "unknown". Split out so both branches are unit-testable without a real
 * process group.
 */
/**
 * The lane child's environment. Besides the lease identity it carries the
 * lane's resource grant, so a test runner inside the lane can size its worker
 * pool to what the broker reserved (BRAIN-318): an unsized vitest spawns
 * cores-1 workers and was measured averaging 4.2 cores on a 2-core lease.
 */
export function childEnv(ticket, baseEnv = process.env, grantedCpuCores = ticket.resources?.cpuCores, classEnforcement = null, tmpDir = null) {
  const env = { ...baseEnv, LANE_BROKER_LEASE: ticket.id, [REAP_TAG_VAR]: ticket.id, LANE_BROKER_KEY: ticket.key, ...(tmpDir ? tmpEnv(tmpDir) : {}) };
  // BRAIN-597: where the command runs. A runner's own `remote-exec` marked itself (src/remote-runner.js) and keeps `remote` (+ the submitter's runner name);
  // every other run is `local`, whatever a caller's shell exported.
  if (isRemoteExecRunner(baseEnv)) env.LANE_BROKER_EXECUTOR = 'remote';
  else {
    env.LANE_BROKER_EXECUTOR = 'local';
    delete env.LANE_BROKER_RUNNER;
    delete env.LANE_BROKER_RUNNER_SPEED_FACTOR;
  }
  const cpuCores = grantedCpuCores;
  const memoryBytes = ticket.resources?.memoryBytes;
  if (Number.isFinite(cpuCores) && cpuCores > 0) env.LANE_BROKER_CPU_CORES = String(cpuCores);
  else delete env.LANE_BROKER_CPU_CORES;
  if (Number.isFinite(memoryBytes) && memoryBytes > 0) env.LANE_BROKER_MEMORY_BYTES = String(memoryBytes);
  else delete env.LANE_BROKER_MEMORY_BYTES;
  // BRAIN-380: nested `lane run` calls inherit the tier this ticket was ADMITTED at, never the caller's own shell value.
  if (isPriorityTier(ticket.priorityAdmitted)) env.LANE_BROKER_PRIORITY = ticket.priorityAdmitted;
  else delete env.LANE_BROKER_PRIORITY;
  // BRAIN-321: a sim lease granted under live caps says so; any other child never inherits the claim.
  if (classEnforcement) env[CLASS_ENFORCEMENT_ENV] = JSON.stringify(classEnforcement);
  else delete env[CLASS_ENFORCEMENT_ENV];
  return scrubCommandEnv(env, ticket.scrubCommandEnv);
}

export { applyHeartbeatObservation };

/** BRAIN-425: the first CPU sample is taken this long after spawn (capped at sampleMs), so a short run is still observed. */
const EARLY_SAMPLE_MS = 1000;

/**
 * BRAIN-425: `remotePhasesMs`, the remote run's phase wall times. The runner's own (`snapshotMs` receive+verify, `depsMs`,
 * `setupMs` (remoteSetup only, since BRAIN-530), `commandMs`, `artifactsMs` collection) ride in its result; the submitter adds
 * `uploadMs` (writing the snapshot to ssh) and `artifactReturnMs` (fetching them back). `queuedMs` is the runner's own admission
 * wait. Each is kept only when a finite non-negative number; an older runner sends fewer, and the others are simply absent.
 */
const REMOTE_PHASE_KEYS = ['snapshotMs', 'depsMs', 'setupMs', 'commandMs', 'artifactsMs'];
export function relayedPhases(dispatch) {
  const own = { uploadMs: dispatch.uploadMs, artifactReturnMs: dispatch.artifactReturnMs, queuedMs: dispatch.result?.queuedMs };
  for (const key of REMOTE_PHASE_KEYS) own[key] = dispatch.result?.phasesMs?.[key];
  const phases = Object.fromEntries(Object.entries(own).filter(([, v]) => Number.isFinite(v) && v >= 0));
  return Object.keys(phases).length > 0 ? { remotePhasesMs: phases } : {};
}

/**
 * BRAIN-398: install the files a confirmed remote run returned into the submitter's worktree and say so. Every outcome
 * short of success is a warning (stderr, the admission log, the history row); the lane's exit code is never touched,
 * and this never throws. Returns the history-row fields.
 */
function returnRemoteArtifacts(root, enriched, dispatch) {
  const declared = enriched.remote.remoteArtifacts;
  const reported = dispatch.result.artifacts;
  const warnings = [];
  let names = [];
  try {
    if (dispatch.artifacts?.ok) {
      const { written, refused } = installArtifacts(enriched.remote.worktreeRoot, dispatch.artifacts.files, declared);
      names = written;
      for (const r of refused) warnings.push(`refused ${r.path}: ${r.reason}`);
    } else if (dispatch.artifacts) {
      warnings.push(`not returned: ${dispatch.artifacts.reason}`);
    } else if (reported?.ok === false) {
      warnings.push(`the runner could not collect them: ${reported.reason}`);
    }
    if (reported?.ok === true) for (const m of reported.missing ?? []) warnings.push(`declared but not produced: ${m}`);
  } catch (err) {
    warnings.push(`not returned: ${err.message}`);
  }
  const lines = [];
  if (dispatch.artifacts?.ok || reported?.ok === true) {
    lines.push(`lane: remote artifacts: ${names.length} file(s) returned${names.length ? `: ${names.join(', ')}` : ''}\n`);
  }
  for (const w of warnings) lines.push(`lane: warning: remote artifacts: ${w}\n`);
  for (const line of lines) {
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }
  return {
    ...(names.length > 0 ? { remoteArtifacts: names } : {}),
    ...(warnings.length > 0 ? { remoteArtifactsWarning: warnings.join('; ') } : {}),
  };
}

/** The exact "requested resources exceed this environment's budget" (checkResourceBudget) or
 *  "this lane is refused for local runs by default" (localSimRefusal) result shape run.js
 *  applies at preflight, re-applied here once a remote-eligible ticket has fallen back to
 *  local -- run.js skipped both checks specifically so a runner could still take an oversized
 *  or local-refused request (BRAIN-319 T3b-1, BRAIN-320). Shared by both refusal reasons since
 *  they carry the same {exitCode, message} shape. */
/** What the envelope records of a placement: the canonical request, without the config aliases that were applied to it. */
const envelopePlacement = ({ capabilityClass, classPlatform, classTags, avoidHosts }) => ({ capabilityClass, classPlatform, classTags, avoidHosts });

function localRefusalResult(ticket, refusal) {
  return { id: ticket.id, exit: refusal.exitCode, signal: null, startedAt: null, endedAt: Date.now(), waitedMs: 0, error: refusal.message.trim(), ...(refusal.failureKind ? { failureKind: refusal.failureKind } : {}) };
}

/**
 * BRAIN-347: the ONE history-row builder every supervisor terminal path goes
 * through. `executor` defaults to 'local' (a remote result overrides it via
 * the `result` spread); `localReason` is the ticket's creation-time reason, or
 * `fallback:<reason>` when a remote attempt fell back to local.
 */
function pushGateRowFields({ worktree, branch, caller, pushArgsHash }) {
  return { worktree, branch, caller, pushArgsHash };
}

/** BRAIN-899 A2: a cleared prediction (`placement: undefined`) writes no key, so a row never claims a placement it lacks. */
function withoutUndefinedPlacement(result) {
  if (!('placement' in result) || result.placement !== undefined) return result;
  const { placement: _cleared, ...rest } = result;
  return rest;
}

export function historyRow(ticket, result, { fallbackReason, lease, contentKey = isCleanPass(result) ? undefined : ticket.contentKey, contentKeyVerified = false } = {}) {
  const executor = result.executor ?? 'local';
  const localReason = executor === 'local' ? (fallbackReason === undefined ? ticket.localReason : `fallback:${fallbackReason}`) : undefined;
  const commandRan = result.remotePhase !== 'deps' && result.remotePhase !== 'setup';
  return {
    id: ticket.id,
    key: ticket.key,
    repo: ticket.repoId,
    lane: ticket.lane,
    ...(ticket.configLane ? { configLane: ticket.configLane } : {}),
    ...(ticket.configFrom ? { configFrom: ticket.configFrom, ...(ticket.configBlob ? { configBlob: ticket.configBlob } : {}) } : {}),
    ...(ticket.localFirst ? { localFirst: true } : {}),
    ...(ticket.exclusive === true ? { exclusive: true } : {}),
    weight: ticket.weight,
    resources: ticket.resources,
    // BRAIN-550: what admission was asked for (right-sized from history), and the declaration it replaced when they differ
    ...(Number.isFinite(ticket.resources?.cpuCores) ? { requestedCpuCores: ticket.resources.cpuCores } : {}),
    ...(ticket.declaredCpuCores !== undefined ? { declaredCpuCores: ticket.declaredCpuCores } : {}),
    command: ticket.command, ...(commandRan && ticket.treeClean === true && ranToEnd(result) ? { argv: ticket.argv, receiptRepo: ticket.receiptRepo, snapshotTree: executor === 'remote' ? ticket.snapshotTree : undefined } : {}),
    ...(ticket.cmdFingerprint ? { cmdFingerprint: ticket.cmdFingerprint } : {}),
    headTree: ticket.headTree, headSha: ticket.headSha, treeClean: ranToEnd(result) ? ticket.treeClean : undefined,
    ...(contentKey ? { contentKey } : {}),
    // BRAIN-700: the tree still hashed to the key when the run ended, so a failure on it is a verdict about that content
    ...(contentKey && contentKeyVerified ? { contentKeyVerified: true } : {}),
    ...(ticket.retryReason ? { retryReason: ticket.retryReason } : {}),
    ...(fallbackReason === PULL_UNREACHABLE_REASON ? { transport: 'local', fallbackReason } : {}),
    ...(ticket.pushGate ? { ...pushGateRowFields(ticket.pushGate), ...pushHoldFields() } : {}),
    ...(ticket.logPath ? { logPath: ticket.logPath } : {}),
    // BRAIN-380 §8: only a ticket that was admitted has a lease, so only its row carries the admission audit
    ...priorityAuditOf(lease),
    ...(lease?.queueBypass ? { queueBypass: lease.queueBypass } : {}),
    ...(lease?.bypassRefused ? { bypassRefused: lease.bypassRefused } : {}),
    // BRAIN-425: every row states what the lane was granted and how it ended; a grant or exit in `result` wins
    ...terminalRowDefaults({ resources: ticket.resources, grantedCpuCores: lease?.grantedCpuCores }),
    ...withoutUndefinedPlacement(result),
    executor,
    ...(executor === 'local' && ticket.configLocal ? { configLocal: true, ...(ticket.configLocalReason ? { configLocalReason: ticket.configLocalReason } : {}), configLocalAccepted: ticket.configLocalAccepted === true } : {}),
    ...(localReason ? { localReason } : {}),
    ...(localReason && localReason === ticket.localReason && ticket.localReasonText ? { localReasonText: ticket.localReasonText } : {}),
  };
}

/** BRAIN-380: what a supervisor publishes when `lane migrate-scheduler` refuses its admission; `lane run` returns the 75. */
function migrationRefusalResult(ticket) {
  return { id: ticket.id, exit: 75, signal: null, startedAt: null, endedAt: Date.now(), waitedMs: null, cancelled: false, reason: 'scheduler-migration' };
}

/** Why this machine can never run the ticket (a refusal result), or null: a `localRefused` lane without --allow-local-sim,
 *  an explicit execution ceiling without usable quotas, or a claim over the local budget. The one definition behind local-first, the queued-runner choice, the fallback and
 *  whether the ticket carries a queue timeout (which exists only to enable a local fallback). */
export function localIneligibilityOf(enriched, globalCfg, cpuLimit, { pullFallback = false } = {}) {
  // BRAIN-634: a dispatch-only host can never run anything; every caller treats that as "no local fallback" (no queue timeout,
  // no local-first, no speed-aware local choice, wait on a busy runner). It wins over a BRAIN-629 localWindow.
  if (isDispatchOnly(globalCfg)) return dispatchOnlyRefusal(enriched.lane);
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
function queueTimeoutFor(enriched, globalCfg, cpuLimit) {
  return localIneligibilityOf(enriched, globalCfg, cpuLimit) ? undefined : globalCfg.remoteQueueTimeoutMs;
}

/** BRAIN-548: history rows and this lane's local run estimate for a speed-aware ticket; null (today's behaviour) without an estimate. */
function speedInputs(root, enriched) {
  if (!enriched.speedAware) return null;
  const rows = readHistoryRows(paths(root).history);
  const estimateMs = localRunEstimateMs(rows, enriched.repoId, enriched.lane);
  return estimateMs === null ? null : { rows, estimateMs };
}

/**
 * BRAIN-596: how many tickets like `enriched` the CPU budget admits beside load outside every lease, from the supervisor's last
 * fresh host sample and the persisted CPU gate (the same files the runner's headroom probe reads); null without a fresh sample.
 */
function externalCpuSlotsFor(root, enriched, globalCfg) {
  const sample = readJsonSafe(paths(root).cpuSample)?.lastValid;
  const fresh = Number.isFinite(sample?.at) && Date.now() - sample.at <= starvedStaleMs(globalCfg) && Number.isFinite(sample.hostBusyCores) && sampleAtCapacity(sample, detectResourceCapacity());
  if (!fresh) return null;
  const held = listLeases(root).filter((l) => HELD_STATES.has(l.state));
  const { externalBusy, budget } = hostCpuLoad(sample, held, globalCfg);
  return externalCpuSlots({ gateClosed: readJsonSafe(paths(root).cpuGate)?.closed === true, budget, externalBusy, claimCores: ticketCpuEstimate(enriched, globalCfg, Date.now(), budget) });
}

/**
 * BRAIN-548: where `enriched` finishes sooner when this machine cannot admit it now: waiting in the local queue (everything ahead
 * of it, from history estimates, spread over the slots of its weight) then running here, or running on `runner` (the run scaled by
 * its measured speed ratio, plus dispatch overhead and, if it too is queued, that queue). One decision, with both estimates.
 * BRAIN-596: host load outside any lease that leaves no admissible slot makes the local wait unbounded, so an unqueued runner wins.
 */
function speedChoice(root, enriched, globalCfg, { rows, estimateMs }, runner, probe, queuedChoice, waitedMs = 0, forceLocalBlocked = false, heldByKey = null, score = null) {
  const queue = listQueue(root).filter(Boolean);
  const own = queue.findIndex((t) => t.id === enriched.id);
  const ahead = own === -1 ? queue : queue.slice(0, own);
  const slots = Math.floor(effectiveWeightCapacity(globalCfg, detectResourceCapacity()) / Math.max(1, enriched.weight));
  const evidence = speedRatio(rows, runner, { job: { command: enriched.command, repo: enriched.repoId, lane: enriched.lane, estimateMs } });
  const ratio = evidence.ratio;
  // BRAIN-899: a score already carries this runner's wait and the overhead, so the queue term survives only as the unscored fallback
  const scoredFinishMs = Number.isFinite(score?.finishMs) ? score.finishMs : null;
  const runnerQueueMs = scoredFinishMs === null && queuedChoice ? probe.queued * estimateMs * ratio : 0;
  const localBlocked = forceLocalBlocked || (!queuedChoice && externalCpuSlotsFor(root, enriched, globalCfg) === 0);
  return {
    ...chooseSpeedPlacement({
      localAdmitsNow: false,
      localWaitMs: localWaitMs({ aheadEstimatesMs: ahead.map((t) => localRunEstimateMs(rows, t.repoId, t.lane) ?? estimateMs), estimateMs, slots, waitedMs }),
      localBlocked,
      localHeldByKey: Boolean(heldByKey),
      estimateMs,
      runnerRatio: ratio,
      overheadMs: DEFAULT_REMOTE_OVERHEAD_MS + runnerQueueMs,
      remoteFinishMs: scoredFinishMs,
    }),
    ratio,
    ratioTier: evidence.tier,
    ratioPairs: evidence.pairs,
    localBlocked,
    heldByKey,
  };
}

/** The decision-log suffix naming why local was written off (host CPU load, or BRAIN-839 a same-key holder). */
const localBlockNote = (decision) => (decision.localBlocked ? ', local blocked by host CPU load' : decision.choice === 'remote' && decision.heldByKey ? `, local held by same-key holder ${decision.heldByKey}` : '');

/** One admission-decisions line per speed-aware decision, timestamped, carrying both estimates. */
function logSpeedDecision(root, enriched, choice, detail) {
  const line = `lane: speed-placement: ts=${new Date().toISOString()} ${enriched.id}: ${choice}: ${detail}\n`;
  process.stderr.write(line);
  writeBrokerLog(root, line);
}

const seconds = (ms) => (ms === null ? 'unbounded' : `${Math.round(ms / 1000)}s`);

/**
 * BRAIN-899 A3: the body of one `finish-placement` line. Every scored candidate carries its queue depth and slot count, every
 * runner left out says why as an EXCLUSION -- a runner merely queued but still in the running for the choice is not one, and
 * neither is the winner -- an unranked decision says `unscored`, and a decision with no runner says `none`. Null when there was
 * no field to judge at all (no runners configured), which is not a decision worth a line.
 */
export function finishPlacementText(picked, prefix = '') {
  const scores = Array.isArray(picked?.scores) ? picked.scores : [];
  const excluded = (picked?.skipped ?? []).filter((s) => s?.candidate !== true && s?.name !== picked?.runner?.name);
  if (scores.length === 0 && excluded.length === 0 && !picked?.runner) return null;
  const scored = scores.map((s) => `${s.name} ${seconds(s.finishMs)} (wait ${seconds(s.waitMs)}, run ${seconds(s.runMs)}, ${s.tier} n=${s.n}, q=${s.queued} slots=${s.slots})`).join(' | ') || 'unscored';
  const excludedNote = excluded.length > 0 ? ` [excluded: ${excluded.map((s) => `${s?.name}: ${s?.reason}`).join('; ')}]` : '';
  const winner = picked?.runner ? `${picked.runner.name}${picked.queuedChoice === true ? ' (queued)' : ''}` : 'none';
  return `${prefix}${scored}${excludedNote} -> ${winner}`;
}

function logFinishPlacement(root, enriched, picked, prefix = '') {
  const text = finishPlacementText(picked, prefix);
  if (text === null) return;
  const line = `lane: finish-placement: ts=${new Date().toISOString()} ${enriched.id}: ${text}\n`;
  process.stderr.write(line);
  writeBrokerLog(root, line);
}

/** The winner's own entry in a scored selection, or null when that call was not ranked by the finish model. */
const scoreOf = (picked, runner) => (Array.isArray(picked?.scores) ? picked.scores.find((s) => s.name === runner?.name) ?? null : null);

function finishModelFor(enriched, globalCfg, rows, { commonTier = true } = {}) {
  const job = { repo: enriched.repoId, lane: enriched.lane, command: enriched.command };
  const runners = globalCfg.runners || [];
  const estimateFor = (runner) => runnerRunEstimateMs(rows, runner, job, runners);
  // rebalance keeps per-runner estimates (BRAIN-899 B4 moves it): its gain gate costs the source with `estimateFor`, so ranking
  // the destinations at a common tier would compare a donor's exact number against the source's own repo-lane one
  return commonTier ? { estimateFor, estimateAll: (candidates) => runnerRunEstimatesMs(rows, candidates, job, runners) } : { estimateFor };
}

const estimateMsOf = (model, runner) => {
  const ms = model?.estimateFor(runner)?.ms;
  return Number.isFinite(ms) ? ms : null;
};

/**
 * The raw-line filter that keeps a windowed history read to one repo: `"repo":"<id>"`, spelled by stringifying the key itself so it
 * is exactly what `appendHistory`'s JSON.stringify writes. The closing quote is what keeps `lane-broker` from matching `lane-broker-x`.
 */
export const historyIncludeFor = (repoId) => JSON.stringify({ repo: repoId }).slice(1, -1);

const historyHasRow = (root, id) => readRecentHistoryRows(paths(root).history, { include: JSON.stringify({ id }).slice(1, -1) }).some((row) => row.id === id);

/**
 * The result file, then its history row (BRAIN-549: settled before the result is published, so a caller that reads history once `lane run`
 * returns finds the row). A pull result `rebuilt` from the ledger replaces one that was lost, so it never counts the ticket twice.
 */
export function recordSettledResult(root, enriched, result, { fsync = false, rebuilt = false, runner = null, placement = null } = {}) {
  const { contentKey, treeClean } = settleRun(enriched);
  atomicWriteJson(enriched.resultPath, result, { fsync });
  if (rebuilt && historyHasRow(root, enriched.id)) return;
  appendHistory(root, historyRow({ ...enriched, treeClean: rebuilt ? undefined : treeClean }, { ...result, ...(runner ? { runner } : {}), ...(placement ? { placement } : {}) }, { contentKey, contentKeyVerified: contentKey !== null }));
}

/** BRAIN-899 B2: the history a placement ranks on -- the run-estimate window of this repo's rows, read once and passed on. */
const placementHistoryRows = (root, enriched, now = Date.now()) =>
  readRecentHistoryRows(paths(root).history, { sinceMs: now - RUN_ESTIMATE_WINDOW_MS, include: historyIncludeFor(enriched.repoId) });

/**
 * BRAIN-533's schedule pre-check on the windowed rows a placement already read. A window that yields no p90 for this repo+lane (no
 * run, or only failed or cancelled ones) falls back to the full history, so the lane keeps the exclusions it has always had.
 */
function expectedRunMsFor(root, windowRows, enriched) {
  const { repoId, lane } = enriched;
  return (Array.isArray(windowRows) ? expectedRunMs(windowRows, repoId, lane) : null) ?? expectedRunMs(readHistoryRows(paths(root).history), repoId, lane);
}

/** What `selectRunner` needs to judge a ticket: its protocol, and its reservation (shared by a first attempt and a rebind). */
export function remoteSelectOptions(enriched, globalCfg, root = stateHome(), cpuLimit, historyRows = null) {
  // BRAIN-533: history is read only when some runner has a schedule that could make the expected run time matter.
  const scheduled = (globalCfg.runners || []).some((r) => r.schedule);
  const expectedMs = scheduled ? expectedRunMsFor(root, historyRows, enriched) : null;
  // BRAIN-597: first placement, rebind and rebalance all select through here, so a down runner is skipped by every one of them.
  const downRunners = downRunnerReasons(root, globalCfg);
  return {
    ...(expectedMs !== null ? { expectedRunMs: expectedMs } : {}),
    ...(Object.keys(downRunners).length > 0 ? { downRunners } : {}),
    deadlineMs: globalCfg.remoteProbeDeadlineMs,
    // BRAIN-602: a lane this machine refuses has nowhere else to go, so a busy-but-up runner's timed-out probe is retried once
    ...(isDispatchOnly(globalCfg) || locallyRefusedNow(enriched, globalCfg) ? { retryTimedOut: heartbeatUpRunners(root, globalCfg) } : {}),
    maxRemoteQueue: globalCfg.maxRemoteQueue,
    requireProtocol2: needsProtocol2(enriched.remote) || Boolean(queueTimeoutFor(enriched, globalCfg, cpuLimit)),
    requireCapabilities: [...(isEnforcementRequired(enriched) ? [CLASSES_CAPABILITY] : []), ...(enriched.maxExecutionCpuCores !== undefined ? [EXECUTION_CEILING_CAPABILITY, CPU_LIMIT_CAPABILITY] : []), ...(enriched.remote?.remoteDepsCacheKeyFiles?.length > 0 ? [DEPS_KEY_FILES_CAPABILITY] : [])],
    readinessNeeds: readinessNeeds(enriched.remote, globalCfg),
    reservation: {
      weight: enriched.weight,
      cpuCores: enriched.resources.cpuCores,
      minCpuCores: enriched.resources.minCpuCores,
      memoryBytes: enriched.resources.memoryBytes,
      niceOverride: enriched.niceOverride,
    },
  };
}

/** BRAIN-888: a non-idle destination must finish the ticket in under this fraction of the time staying put would take. */
const REBALANCE_QUEUED_GAIN = 0.75;

/** BRAIN-899 R5: does a SCORED rebalance destination finish soon enough to be worth the move? Staying put costs the source's own
 *  estimate times `position` (ahead + self, serial, no overhead: the ticket is already there). Today's rules answer whenever the
 *  model cannot -- a drain, the refusal deadline, no destination score, no source estimate, no position. */
export function rebalanceFinishAllows({ destScore, sourceEstimateMs, position, draining, refusalCapElapsed }) {
  if (draining || refusalCapElapsed || destScore === null || destScore === undefined) return true;
  if (!Number.isFinite(sourceEstimateMs) || !(position >= 1)) return true;
  return destScore.finishMs < REBALANCE_QUEUED_GAIN * position * sourceEstimateMs;
}

/**
 * The ONE builder of `selectRunner` options for the three placement paths ('place' a first attempt, 'rebind' a locally queued
 * ticket, 'rebalance' a queued remote one), so what every path must carry (BRAIN-597's `downRunners`) cannot be dropped by one.
 * BRAIN-899: all four rank by predicted finish; only the place path may also queue on a busy runner.
 */
export function selectionOptionsFor(kind, enriched, globalCfg, { root = stateHome(), stuckLocally = false, localBlocked = false, draining = false, cpuLimit, queuedMove = null, ignoreAvoid = false } = {}) {
  // BRAIN-899 B2: ONE windowed, repo-filtered read feeds both the finish model and the schedule pre-check.
  const rows = placementHistoryRows(root, enriched);
  const selected = remoteSelectOptions(enriched, globalCfg, root, cpuLimit, rows);
  const base = ignoreAvoid ? { ...selected, readinessNeeds: { ...selected.readinessNeeds, avoidTags: [] } } : selected;
  const finishModel = finishModelFor(enriched, globalCfg, rows, { commonTier: kind !== 'rebalance' });
  // a move or rebind picks a better home for a ticket that already has one
  if (kind === 'rebind') return { ...base, maxRemoteQueue: stuckLocally ? globalCfg.maxRemoteQueue : 0, allowBusyQueue: localBlocked, finishModel };
  if (kind === 'rebalance' && queuedMove) {
    const stayFinish = estimatedFinish(base.reservation, { queued: queuedMove.position - 1 }, queuedMove.sourceRunner);
    const sourceMs = estimateMsOf(finishModel, queuedMove.sourceRunner);
    const queuedFilter = ({ runner, probe, finish, idle }) => {
      if (
        !(probe.reservationOwner === false &&
          Array.isArray(probe.capabilities) && probe.capabilities.includes(REMOTE_WITHDRAW_CAPABILITY) &&
          hasMeasuredHeadroom(probe) &&
          probe.queued <= globalCfg.remoteRebalanceQueuedMax)
      ) return false;
      const destMs = estimateMsOf(finishModel, runner);
      if (sourceMs === null || destMs === null) return finish < REBALANCE_QUEUED_GAIN * stayFinish;
      return runnerWaitMs({ probe, estimateMs: destMs, room: idle === true }) + destMs + DEFAULT_REMOTE_OVERHEAD_MS < REBALANCE_QUEUED_GAIN * queuedMove.position * sourceMs;
    };
    return { ...base, maxRemoteQueue: globalCfg.remoteRebalanceQueuedMax, allowBusyQueue: true, queuedFilter, finishModel, slotAwareWait: false };
  }
  if (kind === 'rebalance') {
    return { ...base, maxRemoteQueue: 0, requireCapabilities: draining ? [...base.requireCapabilities, REMOTE_WITHDRAW_CAPABILITY] : base.requireCapabilities, finishModel, slotAwareWait: false };
  }
  // BRAIN-976: a ticket this machine can never run has no local alternative, so the cap would only turn waiting into a 76; 0 (never queue) stays 0
  const uncapped = globalCfg.maxRemoteQueue > 0 && localIneligibilityOf(enriched, globalCfg, cpuLimit);
  return { ...base, ...(uncapped ? { maxRemoteQueue: Infinity } : {}), finishModel, busyQueueable: true };
}

/**
 * Attempt a remote runner for a remote-eligible ticket (`ticket.remote`,
 * BRAIN-319 T3b-1's payload), BEFORE the ticket is ever handed to the local
 * scheduler. Resolves to `{ fallback: true, attemptGeneration, fallbackReason }`
 * when the caller must continue into the EXISTING local enqueue+run path
 * below with the same ticket id, or `{ fallback: false }` once the attempt
 * has reached a terminal outcome here (confirmed, cancelled, or refused) --
 * `process.exit()` has already been called on that path, matching every
 * other terminal path in this file.
 *
 * BRAIN-405: `rebind` (`{ generation, runner, probe, score }`) runs the same attempt for a ticket that already fell back and sits in
 * the local queue: the caller has chosen the runner, this withdraws the ticket from the queue (only if it is still queued)
 * right before dispatch, and any failure after that puts it back at its original queue position and resolves
 * `{ fallback: true, rebindFailed: true }` -- a rebind never terminates a ticket by refusing it.
 */
/**
 * BRAIN-850 S3: a cancelled remote dispatch must make this process EXIT within `lane cancel`'s wait even if an await never settles
 * (a hung exec channel, a lock that stays held). The record, binding and cancel marker stay: the state a SIGKILL leaves, which
 * `lane cancel` and reconcile already settle as an orphaned remote. Armed per dispatch (initial and rebind), so no caller can miss it.
 */
async function runRemoteAttempt(root, enriched, globalCfg, abortSignal, rebind = null, cpuLimit) {
  let exitTimer = null;
  const arm = () => {
    if (exitTimer) return;
    exitTimer = setTimeout(() => {
      const line = `lane: remote: ${enriched.id}: cancel did not finish within ${remoteCancelExitDeadlineMs()}ms; exiting ${REMOTE_CANCEL_ABANDONED_EXIT} and leaving the attempt for lane cancel to settle\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
      process.exit(REMOTE_CANCEL_ABANDONED_EXIT);
    }, remoteCancelExitDeadlineMs());
    exitTimer.unref();
  };
  if (abortSignal.aborted) arm();
  else abortSignal.addEventListener('abort', arm, { once: true });
  try {
    return await dispatchRemoteAttempt(root, enriched, globalCfg, abortSignal, rebind, cpuLimit);
  } finally {
    abortSignal.removeEventListener('abort', arm);
    clearTimeout(exitTimer);
  }
}

/**
 * Drain, then publish one attempt's terminal result inside a single `publishTerminal` transaction. Never exits: the caller owns what
 * follows. `resolvePublishOptions` runs AFTER the drain, so a cancel that lands mid-drain still gets the cancelling lock timeout
 * (BRAIN-850). `durable` fsyncs `result.json` (and its directory) before the attempt record is removed. Returns `{published, finalResult}`;
 * `finalResult` is null when nothing was published.
 */
export async function publishAttemptTerminal(root, id, generation, { drain, buildConfirmedResult, buildCancelledResult, writeResult, durable = false, cancelPrecedence, resolvePublishOptions = () => ({}) }) {
  await drain();
  let finalResult = null;
  const published = await publishTerminal(root, id, generation, ({ cancelled }) => {
    finalResult = cancelled ? buildCancelledResult() : buildConfirmedResult();
    writeResult(finalResult, { fsync: durable });
  }, { ...resolvePublishOptions(), ...(cancelPrecedence ? { cancelPrecedence } : {}) });
  return { published, finalResult };
}

/** BRAIN-2074: every `requires` entry (bare name or grammar) holds on this machine, for the local fallback; a grammar-only list is checked, not waved through. */
export function localRequirementsHold(requires, envPath, opts = {}) {
  const required = [...new Set(requires)];
  return evaluateSync(required, { envPath, ...opts }).satisfied.length === required.length;
}

async function dispatchRemoteAttempt(root, enriched, globalCfg, abortSignal, rebind, cpuLimit) {
  const attemptStartedAt = Date.now();
  // BRAIN-850 S3: once cancelled, a lock write fails fast (the process then exits with the attempt kept) instead of retrying contention forever
  const whileCancelling = () => (abortSignal.aborted ? { lockTimeoutMs: CANCELLING_LOCK_TIMEOUT_MS } : {});
  // the attempt generation every fence below acts on: 0 for a first attempt, the fallback's generation for a rebind
  const gen = rebind ? rebind.generation : 0;
  let withdrawn = null;
  // set once this process queues the ticket for a runner's pull; a push attempt is then known not to be one, so its fallbacks read nothing extra
  let viaPull = false;
  const assertPullFallbackAllowed = () => {
    if (viaPull) assertWithdrawCommitted(root, enriched.id);
  };
  if (!rebind) {
    // BRAIN-321: a retried `--id` submission is the same ticket: dedup BEFORE any probe or dispatch, under the attempt's lock.
    const created = await createAttempt(root, enriched.id, { runner: null, resources: enriched.resources, logPath: enriched.logPath, cwd: enriched.cwd, key: enriched.key, ...(enriched.clientId ? { refuseIf: () => existingTicket(root, enriched.id) } : {}) });
    if (created.existing) process.exit(DUPLICATE_SUBMISSION_EXIT);
  }

  // Reuses the SAME two writers a local child's output goes through
  // (CappedLogWriter/ForwardWriter, defined above) -- no second relay.
  // Backpressure is not applied here (unlike the local child path below):
  // `dispatchRemote` hands us plain data chunks, not a pausable stream, so
  // there is no source on our side to gate.
  const logWriter = new CappedLogWriter(enriched.logPath);
  const forwardOutput = enriched.forwardOutput === true;
  const stdoutForward = forwardOutput ? new ForwardWriter(process.stdout) : null;
  const stderrForward = forwardOutput ? new ForwardWriter(process.stderr) : null;
  const onStdout = (chunk) => {
    logWriter.write(chunk);
    if (stdoutForward) stdoutForward.write(chunk);
  };
  const onStderr = (chunk) => {
    logWriter.write(chunk);
    if (stderrForward) stderrForward.write(chunk);
  };

  const finishOutput = async () => {
    await logWriter.finish();
    if (stdoutForward) await stdoutForward.drain();
    if (stderrForward) await stderrForward.drain();
  };

  let selectedRunner = null;
  // BRAIN-899 A2: the prediction of the FINAL dispatch of this attempt, so the history row it publishes can be joined to the wait
  // and run that dispatch actually saw. Every dispatch site sets it; an unranked one clears it.
  let placement = null;
  const placementField = () => (placement ? { placement } : { placement: undefined });
  function writeResultSync(result, { fsync = false, rebuilt = false } = {}) {
    recordSettledResult(root, enriched, result, { fsync, rebuilt, runner: selectedRunner, placement });
  }

  /**
   * Codex pre-merge BLOCKER #2: drain FIRST (async, outside any lock), THEN
   * publish inside ONE synchronous `publishTerminal` transaction. The old
   * shape called an async `finish()` from INSIDE `resultWriterFn` without
   * awaiting it -- `publishTerminal` removed the attempt and released the
   * mutex immediately, before the drain (or even the `atomicWriteJson`) had
   * actually happened, so a SIGINT or crash in that window left neither an
   * attempt record nor a result.json. `buildConfirmedResult` is called only
   * when `publishTerminal` itself decides this was NOT a cancellation
   * (its `isCancelled` check, the single source of truth here) -- it must
   * never assume that outcome on its own.
   */
  async function publishAndExit(generation, buildConfirmedResult) {
    const { published, finalResult } = await publishAttemptTerminal(root, enriched.id, generation, {
      drain: finishOutput,
      buildConfirmedResult,
      buildCancelledResult: () => remoteCancelledResult(enriched.id, attemptStartedAt),
      writeResult: writeResultSync,
      resolvePublishOptions: whileCancelling,
    });
    if (!published.ok) {
      // Generation mismatch: unreachable on every call site below (nothing
      // else advances this attempt's generation while this supervisor is
      // its sole writer), but a real terminal outcome must never be
      // silently dropped -- fail loud rather than hang or exit 0.
      // `alreadyPublished` is the same shape of problem from the other side:
      // another publisher settled the attempt first, so its result stands.
      process.stderr.write(
        published.alreadyPublished
          ? `lane-broker supervisor: ${enriched.id} was already settled by another publisher; not overwriting its result\n`
          : `lane-broker supervisor: could not publish a result for ${enriched.id}\n`,
      );
      process.exit(1);
      return;
    }
    // Cleanup only, AFTER the terminal write above -- never before (BLOCKER #1).
    clearTicketMarkers(root, enriched.id);
    process.exit(Number.isInteger(finalResult.exit) ? finalResult.exit : 1);
  }

  /**
   * A rebind that did not take. Only an outcome that PROVES the runner never began the job (`neverStarted`, or a confirmed
   * preflight refusal) puts the ticket back in the local queue, at its original seq. Anything else after the dispatch may have
   * begun leaves a remote attempt (it keeps its runner and its `running` phase) for the usual reconciliation -- `lane wait`
   * names it ORPHANED-REMOTE and `lane cancel` cancels it on the runner -- because running it locally too could execute it twice.
   */
  async function abandonRebind(runner, reason, { neverStarted = false } = {}) {
    assertPullFallbackAllowed();
    const where = runner ? runner.name : 'no runner';
    if (withdrawn && !neverStarted) {
      const line = `lane: remote-rebind: ${enriched.id}: ${where}: ${reason} — outcome unknown, the job may be running there; not re-running it locally (see lane status, lane cancel)\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
      await updateAttempt(root, enriched.id, gen, { unresolved: reason }, whileCancelling());
      await logWriter.finish();
      process.exit(1);
      return { fallback: false };
    }
    if (withdrawn) {
      await updateAttempt(root, enriched.id, gen, { executor: 'local', phase: 'queued', runner: null });
      await restoreQueued(root, withdrawn);
    }
    const line = `lane: remote-rebind: ${enriched.id}: ${where}: ${reason} — stays in the local queue${withdrawn ? ` at seq ${withdrawn.seq}` : ''}\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    await logWriter.finish();
    return { fallback: true, rebindFailed: true, attemptGeneration: gen };
  }

  const requiredToolsPresent = () => localRequirementsHold(enriched.remote?.requires ?? [], process.env.PATH);
  let movedByPullFallback = false;
  let onPullUnreachablePath = false;
  const pullFallbackNow = () => movedByPullFallback || (onPullUnreachablePath && localFallbackActive(root, globalCfg, enriched) && requiredToolsPresent());
  const fallbackFromPull = (pullUnreachable, runner, reason, options) => {
    onPullUnreachablePath = pullUnreachable;
    return fallbackOrRefuse(runner, reason, options);
  };
  const localIneligibility = () => localIneligibilityOf(enriched, globalCfg, cpuLimit);

  async function refusePullOnly(reason, { exitCode } = {}) {
    const refusal = isPlaced(enriched) ? placementPullRefusal(enriched.lane, reason, exitCode) : dispatchKeyPullRefusal(enriched.lane, reason);
    process.stderr.write(refusal.message);
    await testHoldAt('keyed-refusal');
    await publishAndExit(gen, () => localRefusalResult(enriched, refusal));
    return { fallback: false };
  }

  /** `rebindable`: this fallback is only "no runner had room right now", so a later probe may still find one.
   *  `retryWhenBlocked`: a runner proved it never started the ticket (rejecting it included), so while this machine cannot admit it
   *  either, another runner may take it (BRAIN-727).
   *  `noRunner`: the fallback is "the fleet had no usable runner", which a `localRefused` lane reports as retryable. */
  async function fallbackOrRefuse(runner, reason, { rebindable = false, retryWhenBlocked = false, neverStarted = false, noRunner = false, retryable = noRunner, failureKind } = {}) {
    assertPullFallbackAllowed();
    if (rebind) return abandonRebind(runner, reason, { neverStarted: neverStarted || withdrawn === null });
    // PKG-438: a keyed submission is found again by its key in the pull queue, so it never runs anywhere else. Its refusal is published from the attempt as it
    // is, never after the move to local: a supervisor that died in between would leave an abandoned local attempt, which recovery publishes as 75.
    // PKG-439: so is a placed one, whose placement only the pull queue's claim enforces
    if (isPullOnly(enriched)) return refusePullOnly(reason);
    const fb = movedByPullFallback ? { ok: true, attempt: readAttempt(root, enriched.id) } : await fallbackToLocal(root, enriched.id, reason);
    if (!fb.ok) {
      if (fb.cancelled) {
        await publishAndExit(0, () => {
          throw new Error('unreachable: fallbackToLocal reported cancelled');
        });
        return { fallback: false };
      }
      throw new Error(`lane-broker supervisor: could not fall back to local for ${enriched.id} (attempt record missing)`);
    }

    const dispatchOnly = isDispatchOnly(globalCfg);
    const pullFallback = pullFallbackNow();
    const fallbackIneligibility = () => localIneligibilityOf(enriched, globalCfg, cpuLimit, { pullFallback });
    const refusedHere = dispatchOnly || (!pullFallback && locallyRefusedNow(enriched, globalCfg));
    const otherwiseIneligible = fallbackIneligibility();
    const windowLabel = !refusedHere && !pullFallback && enriched.localRefused && !enriched.allowLocalSim ? localWindowAllowing(enriched, globalCfg) : null;
    const where = dispatchOnly
      ? 'not running locally (localExecution refused)'
      : refusedHere
        ? 'not running locally (localRefused)'
        : otherwiseIneligible
          ? 'not running locally (locally ineligible)'
          : `running locally${windowLabel ? ` (localWindow ${windowLabel})` : ''}`;
    const skipLine = `lane: remote-skip: ${runner ? runner.name : 'none'}: ${reason} — ${where}\n`;
    process.stderr.write(skipLine);
    writeBrokerLog(root, skipLine);
    if (!refusedHere && !otherwiseIneligible && declaresTreePreparation(enriched.remote)) {
      const prepLine = `lane: ${enriched.id}: preparing tree before local run\n`;
      process.stderr.write(prepLine);
      writeBrokerLog(root, prepLine);
    }

    // BRAIN-320: a `localRefused` lane (rouge's `sim`) that was remote-
    // eligible reaches here only once the remote attempt itself has fallen
    // back to local -- run.js's own immediate refusal was skipped for
    // exactly this lane/eligibility combination, so it must be re-applied
    // now, before the resource-budget check below (mirroring run.js's own
    // ordering: local-sim refusal, then budget).
    if (refusedHere) {
      const refusal = dispatchOnly
        ? dispatchOnlyRefusal(enriched.lane, { retryable, reason, failureKind })
        : noRunner
          ? noRunnerRefusal(enriched.lane, reason)
          : localSimRefusal(enriched.lane, enriched.class);
      process.stderr.write(refusal.message);
      await publishAndExit(fb.attempt.generation, () => localRefusalResult(enriched, refusal));
      return { fallback: false };
    }

    const localRefusal = fallbackIneligibility();
    if (localRefusal) {
      // a busy fleet is retryable: a local POLICY refusal (69) becomes 76; a budget refusal (64) and a lane no runner can EVER take keep their codes (TPWR-674)
      const refusal = noRunner && retryable && localRefusal.exitCode === LOCAL_REFUSED_EXIT_CODE ? noRunnerLocallyIneligibleRefusal(enriched.lane, reason, localRefusal.message) : localRefusal;
      process.stderr.write(refusal.message);
      await publishAndExit(fb.attempt.generation, () => localRefusalResult(enriched, refusal));
      return { fallback: false };
    }

    return { fallback: true, attemptGeneration: fb.attempt.generation, fallbackReason: reason, rebindable, retryWhenBlocked };
  }

  // BRAIN-442: a local-first ticket skips the initial dispatch and queues locally; only `tryRebind` may move it, after its wait.
  // A ticket this machine would refuse (local-refused lane, over the local budget) can never run here, so it ignores the policy.
  if (enriched.localFirst && !rebind && !isConstrained(enriched.placementRequest)) {
    const localRefusal = localIneligibility();
    if (localRefusal) {
      enriched.localFirst = false;
      const line = `lane: local-first: not locally eligible (${localRefusal.message.trim()}); dispatching remote\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
    } else {
      return fallbackOrRefuse(null, 'local-first', { rebindable: true });
    }
  }

  // Codex pre-merge finding #5: decide ELIGIBILITY before ever probing a
  // runner. `buildManifest` used to run only inside `dispatchRemote`, AFTER
  // `selectRunner` had already dialed a runner and this function had
  // already printed "running on <runner>" -- an ineligible tree (e.g. a
  // tracked .env) then fell back only after a real probe and a misleading
  // banner. Built once, here; handed to `dispatchRemote` as `manifest` below
  // so it is never rebuilt (one code path, see dispatchRemote's own doc
  // comment).
  let manifest;
  try {
    manifest = buildManifest(enriched.remote.worktreeRoot, { omitEscapingSymlinks: enriched.remote.remoteOmitEscapingSymlinks === true, exclude: enriched.remote.remoteExclude ?? null, withTreeId: Boolean(enriched.argv) }); enriched.snapshotTree = manifest.treeId;
  } catch (err) {
    if (!(err instanceof RemoteIneligibleError)) throw err;
    return fallbackOrRefuse(null, err.message);
  }
  for (const line of remoteExcludeWarnings(manifest.excluded)) {
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }
  const omittedSymlinks = manifest.omittedSymlinks ?? [];
  if (omittedSymlinks.length > 0) {
    const shown = omittedSymlinks.slice(0, MAX_OMITTED_SYMLINKS_LISTED);
    const more = omittedSymlinks.length > shown.length ? `, +${omittedSymlinks.length - shown.length} more` : '';
    const line = `lane: remote snapshot omits ${omittedSymlinks.length} symlink(s) pointing outside the repo: ${shown.join(', ')}${more}\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }

  // BRAIN-320 S1a: client-side remoteDeps eligibility (1c), run right
  // alongside the manifest-build eligibility check above and before any
  // runner is ever probed -- same reasoning as the Codex finding #5 comment
  // above this block.
  if (Array.isArray(enriched.remote.remoteDeps) && enriched.remote.remoteDeps.length > 0) {
    const depsCheck = validateRemoteDeps(manifest, enriched.remote.remoteDeps);
    if (!depsCheck.ok) {
      return fallbackOrRefuse(null, depsCheck.reason);
    }
  }

  // BRAIN-548: a speed-aware ticket this machine can start right now runs here, without probing a (slower) runner.
  let speed = rebind || isConstrained(enriched.placementRequest) || localIneligibility() ? null : speedInputs(root, enriched);
  // BRAIN-663: this tree lacks what the runner would install for the lane's remoteDeps, so a local run would fail: stay remote
  const lackingDeps = speed ? missingLocalDeps(enriched.remote.worktreeRoot, enriched.remote.remoteDeps) : [];
  if (lackingDeps.length > 0) {
    speed = null;
    logSpeedDecision(root, enriched, 'remote', `speed-aware: local skipped (no node_modules for remoteDeps ${lackingDeps.join(', ')})`);
  }
  let heldByKey = null;
  if (speed) {
    const local = await couldAdmitNow(root, globalCfg, enriched);
    heldByKey = local.heldByKey ?? null;
    if (local.admit) {
      logSpeedDecision(root, enriched, 'local', `admits now, local estimate ${seconds(speed.estimateMs)}`);
      return fallbackOrRefuse(null, 'speed-aware: local admits now', { rebindable: true });
    }
  }

  // BRAIN-320 review fix D: runner SELECTION requires protocol 2 whenever
  // the lane itself needs it OR the client has a queue timeout configured
  // (only a 0.7.0+ runner honours `queueTimeoutMs`; a locally-ineligible ticket carries none, BRAIN-509) -- but the exec header's
  // own protocol (inside dispatchRemote) still derives from
  // `needsProtocol2(enriched.remote)` alone, so an optionless lane still
  // sends a protocol-1 header even when this is true.
  // PKG-439: a placed ticket is never offered to a push runner: the pull queue's claim is the only thing that enforces its placement
  const pullOnlyPlacement = isPlaced(enriched);
  const placeOptions = rebind || pullOnlyPlacement ? null : selectionOptionsFor('place', enriched, globalCfg, { root, cpuLimit });
  const placed = rebind
    ? { runner: rebind.runner, skipped: [], queuedChoice: false, probe: rebind.probe }
    : pullOnlyPlacement ? { runner: null, skipped: [], queuedChoice: false } : await selectRunner(pushRunners(globalCfg), placeOptions);
  let { runner, skipped, queuedChoice, probe, busy, readiness, ready } = placed;
  // a rebind's own selection is logged by tryRebind, which holds the scores this synthetic `placed` deliberately drops
  if (!rebind && !pullOnlyPlacement) logFinishPlacement(root, enriched, placed);
  placement = placementOf(rebind?.score);
  // BRAIN-623: `lane status` names a runner that lacked what the lane needs; a runner that passed is ready again
  if (placeOptions && Object.values(placeOptions.readinessNeeds).some(hasNeed)) {
    await recordReadiness(root, readiness ?? {}, ready ?? [], Date.now()).catch(() => {});
  }
  async function exitUnresolved(reason, exitCode = 1) {
    const line = `lane: remote: ${enriched.id}: ${reason} (see lane status, lane cancel)\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    await finishOutput();
    process.exit(exitCode);
    return { fallback: false };
  }

  async function exitSettled(exitCode) {
    await finishOutput();
    clearTicketMarkers(root, enriched.id);
    process.exit(Number.isInteger(exitCode) ? exitCode : 1);
    return { fallback: false };
  }

  /** The ticket waits in the lane queue for a runner to claim it. It only ever leaves by a settled result, an unresolved stop, or a withdraw the queue committed (then the never-started path). */
  async function dispatchViaPull(services, reason) {
    testDrainAt(root, 'dispatch');
    viaPull = true;
    const requiredTags = enriched.remote.requiresTags ?? [];
    try {
      await updateAttempt(root, enriched.id, gen, { transport: 'pull', ...placementField(), ...(requiredTags.length > 0 ? { requiredTags } : {}) }, { refuseWhileMigrating: true });
    } catch (err) {
      if (!(err instanceof MigrationInProgressError)) throw err;
      process.stderr.write(`lane: ${err.message}\n`);
      await publishAndExit(gen, () => migrationRefusalResult(enriched));
      return { fallback: false };
    }
    const line = `lane: queuing for pull dispatch: ${reason}${requiredTags.length > 0 ? `; waiting for a runner with [${requiredTags.join(', ')}]` : ''}\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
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
    const publication = publicationOf(enriched, { placement, attemptStartedAt, refusalExit: refusalExitOf({ dispatchOnly: isDispatchOnly(globalCfg), pullOnly: isPullOnly(enriched) }, NO_RUNNER_EXIT_CODE) });
    const ctx = {
      ...pullContextFor(root, globalCfg, services, { id: enriched.id, generation: gen }),
      ...(isPlaced(enriched) ? { neverEnqueuedExit: PLACEMENT_UNREACHABLE_EXIT } : {}),
      ...publicationBindings(root, publication),
      localFallback: { enabled: !isPullOnly(enriched) && pullLocalFallbackEnabled(globalCfg, enriched) && requiredToolsPresent(), couldAdmitNow: async () => (await couldAdmitNow(root, globalCfg, enriched)).admit },
      prepare: {
        worktreeRoot,
        manifest,
        envelopeFields: {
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
        },
      },
      forward: stdoutForward ?? undefined,
      cancelRequested: () => abortSignal.aborted,
      sleep: (ms) => sleepUnlessAborted(ms, abortSignal),
    };
    try {
      await preparePullTicketWithRetry(ctx);
    } catch (err) {
      return prepareFailed(ctx, err);
    }
    const outcome = await runPullTicket({ ...ctx, prepare: undefined });
    const exitCode = pullExitCode(outcome);
    // a keyed enqueue the queue refused inserted nothing: it settled as a published decision, whose reason is the caller's explanation
    if (outcome.decision?.reason === DISPATCH_KEY_REFUSED_REASON) process.stderr.write(`lane run: ${outcome.decision.detail}\n`);
    if (outcome.outcome === 'unresolved') return exitUnresolved(`pull dispatch unresolved: ${outcome.reason}${outcome.error ? ` (${outcome.error})` : ''}`, exitCode);
    if (exitCode !== undefined) return exitSettled(exitCode);
    if (outcome.outcome === 'local-fallback') {
      movedByPullFallback = true;
      return fallbackFromPull(true, null, PULL_UNREACHABLE_REASON, {});
    }
    if (outcome.outcome === 'withdrawn') {
      const committed = outcome.proof === true || (await withdrawPullQueued(ctx)).proof;
      if (!committed) {
        await updateAttempt(root, enriched.id, gen, { unresolved: 'pull withdraw was not committed by the queue' });
        return exitUnresolved('pull withdraw was not committed by the queue');
      }
      return fallbackOrRefuse(null, outcome.reason ?? 'withdrawn from the pull queue', { neverStarted: true, noRunner: true, retryable: true });
    }
    process.stderr.write(`lane-broker supervisor: could not settle pull ticket ${enriched.id} (${outcome.outcome})\n`);
    await finishOutput();
    process.exit(1);
    return { fallback: false };
  }

  async function prepareFailed(ctx, err) {
    const reason = `pull snapshot could not be prepared: ${err.message}`;
    const cancelled = err instanceof PrepareAbandoned && err.reason === 'cancelled';
    if (!(await proveNeverEnqueued({ ...ctx, ...(cancelled ? { neverEnqueuedCause: 'cancelled' } : {}) })).proof) {
      await updateAttempt(root, enriched.id, gen, { unresolved: reason });
      return exitUnresolved(reason);
    }
    if (cancelled) {
      await publishAndExit(gen, () => remoteCancelledResult(enriched.id, attemptStartedAt));
      return { fallback: false };
    }
    if (isPlaced(enriched)) return refusePullOnly(`${reason}; nothing was enqueued, retry`, { exitCode: PLACEMENT_UNREACHABLE_EXIT });
    return fallbackFromPull(true, null, reason, { neverStarted: true, noRunner: true, retryable: true });
  }

  let pullUnavailable = false;
  const skippedSummary = () => (skipped.length ? skipped.map((s) => `${s.name}: ${s.reason}`).join('; ') : noPushRunnersReason(globalCfg));
  if (!rebind) {
    const route = await placeForPull({
      root,
      pushChosen: Boolean(runner),
      cfg: globalCfg,
      repoKey: enriched.remote.repoKey,
      repoName: enriched.remote.repoName,
      requiresTags: enriched.remote.requiresTags,
      placement: resolvedPlacement(enriched.remote.requiresTags ?? [], enriched.placementRequest),
      aliasesApplied: enriched.aliasesApplied,
      locallyIneligible: () => localIneligibility() || isDispatchOnly(globalCfg),
      couldRunLocally: async () => (await couldAdmitNow(root, globalCfg, enriched)).admit || (await couldBypassNow(root, globalCfg, enriched)).admit,
    });
    // a placed ticket that cannot be queued is refused whole: 76 when the queue decided (no runner fits, an unknown host, a queue too old), 75 when it was not reached, so nothing was enqueued and retrying is safe
    if (pullOnlyPlacement && route.route !== 'pull') {
      return route.route === 'refuse' ? refusePullOnly(route.reason, { exitCode: route.exitCode ?? PLACEMENT_REFUSED_EXIT })
        : refusePullOnly(`${route.reason ?? `route ${route.route}`}; nothing was enqueued, retry`, { exitCode: PLACEMENT_UNREACHABLE_EXIT });
    }
    if (route.reason && route.route === 'legacy' && pushRunners(globalCfg).length === 0) {
      return fallbackOrRefuse(null, route.reason, { rebindable: true, noRunner: true, retryable: true });
    }
    if (route.reason && route.route === 'legacy') {
      pullUnavailable = true;
      const line = `lane: pull-dispatch: ${route.reason}; using the push flow\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
    }
    // a keyed ticket that is not queued for pull (a push runner, local, legacy) would run where its key cannot find it
    if (enriched.dispatchKey && route.route !== 'pull') return fallbackOrRefuse(null, route.reason ?? `route ${route.route}`, { noRunner: true });
    if (route.route === 'refuse') return fallbackOrRefuse(null, `${skippedSummary()}; ${route.reason}`, { rebindable: true, noRunner: true, retryable: true });
    if (route.route === 'local') return fallbackOrRefuse(null, `${skippedSummary()}; local can run it now, not queuing for pull`, { rebindable: true });
    if (route.route === 'pull') return dispatchViaPull(route.services, skippedSummary());
  }
  // A ticket this machine would refuse has no local queue to wait in, so with every runner busy it waits on the best one: that
  // runner's own broker holds the ticket until it has room (what every empty-queue runner did before headroom ranking).
  let busyQueuedAt;
  if (!runner && busy && !rebind && localIneligibility()) {
    ({ runner, probe } = busy);
    busyQueuedAt = `${runner.name}(0)`;
    const line = `lane: waiting on ${runner.name}: every runner is busy and this lane cannot run locally (${skipped.map((s) => `${s.name}: ${s.reason}`).join('; ')})\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }
  if (!runner) {
    const reason = skippedSummary();
    // every configured runner is too small for this ticket for good: no retry will place it
    const neverPlaceable = skipped.length > 0 && skipped.length === pushRunners(globalCfg).length && skipped.every((s) => s.neverFits === true);
    return fallbackFromPull(pullUnavailable, null, reason, { rebindable: true, noRunner: true, retryable: !neverPlaceable });
  }

  if (speed && !busyQueuedAt) {
    const decision = speedChoice(root, enriched, globalCfg, speed, runner, probe, queuedChoice === true, 0, false, heldByKey, scoreOf(placed, runner));
    logSpeedDecision(root, enriched, decision.choice, `local finish ${seconds(decision.localFinishMs)} (estimate ${seconds(speed.estimateMs)}), ${runner.name} finish ${seconds(decision.remoteFinishMs)} (ratio ${decision.ratio.toFixed(2)}, ${decision.ratioTier} n=${decision.ratioPairs}${localBlockNote(decision)})`);
    if (decision.choice === 'local') return fallbackOrRefuse(null, 'speed-aware: local finishes sooner', { rebindable: true });
  }

  // BRAIN-338: every runner has a queue. Queue on the least-loaded one only
  // when this machine could not start the ticket right now either;
  // otherwise run locally, exactly as when no runner was idle. A ticket this machine would refuse queues regardless.
  let queuedAt = busyQueuedAt ?? (rebind?.queued ? `${runner.name}(${probe.queued})` : undefined);
  if (queuedChoice) {
    queuedAt = `${runner.name}(${probe.queued})`;
    const ineligible = localIneligibility();
    const local = ineligible ? null : await couldAdmitNow(root, globalCfg, enriched);
    if (local?.admit) {
      const reason = skipped.map((s) => `${s.name}: ${s.reason}`).join('; ');
      return fallbackOrRefuse(null, `${reason}; local can admit now, not queuing on ${queuedAt}`, { rebindable: true });
    }
    if (!ineligible && (await couldBypassNow(root, globalCfg, enriched)).admit) {
      const line = `lane: queue-bypass: predicted short, local can bypass now, not queuing on ${queuedAt}\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
      return fallbackOrRefuse(null, `queue-bypass: predicted short, not queuing on ${queuedAt}`, { rebindable: true });
    }
    const line = ineligible
      ? `lane: queuing on ${queuedAt}: not locally eligible (${ineligible.message.trim()})\n`
      : `lane: queuing on ${queuedAt}: local cannot admit now (${local.reason})\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }

  // BRAIN-380: remote dispatch is an admission entry point. The marker check and the attempt write are ONE locked step
  // (`refuseWhileMigrating`), so a migration or drain cannot start between them; refuse before anything is sent to a runner.
  testDrainAt(root, 'dispatch');
  if (rebind) {
    // BRAIN-405: the last step before the ticket leaves the local queue. `withdrawQueued` shares tryStart's lock and its
    // dequeue, so either this takes the ticket or the scheduler already did (or it was cancelled): never both, never neither.
    withdrawn = await withdrawQueued(root, enriched.id);
    if (!withdrawn) {
      await logWriter.finish();
      return { fallback: true, rebindLost: true, attemptGeneration: gen };
    }
    // BRAIN-518: `lane priority` re-tiers the queue record; this supervisor's cached copy predates it, and the dispatch header reads the cache
    if (isPriorityTier(withdrawn.priorityRequested)) enriched.priorityRequested = withdrawn.priorityRequested;
    await testHoldAt('rebind-withdrawn');
    const line = `lane: remote-rebind: ${enriched.id}: seq ${withdrawn.seq} -> ${runner.name} (queued locally ${Math.round((Date.now() - withdrawn.createdAt) / 1000)}s${enriched.localFirst ? ', local-first' : ''})\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
  }
  try {
    // Every runner this ticket is ever dispatched to is remembered for good (it survives fallback, restore and rebalance): a runner
    // keeps a ticket dir for this id, so dispatching to it a second time would meet the first dispatch's stale state.
    const dispatchedRunners = [...new Set([...(readAttempt(root, enriched.id)?.dispatchedRunners ?? []), runner.name])];
    // `runner` may be the busy fallback by now, which no score covers: re-read the winner's score against the runner actually dispatched
    if (!rebind) placement = placementOf(scoreOf(placed, runner));
    await updateAttempt(root, enriched.id, gen, { phase: 'running', runner: runner.name, runnerPhase: undefined, commandStartedAt: undefined, dispatchedRunners, ...placementField(), ...(rebind ? { executor: 'remote' } : {}), ...(queuedAt ? { queuedAt } : {}) }, { refuseWhileMigrating: true });
  } catch (err) {
    if (!(err instanceof MigrationInProgressError)) throw err;
    process.stderr.write(`lane: ${err.message}\n`);
    await publishAndExit(gen, () => migrationRefusalResult(enriched));
    return { fallback: false };
  }
  selectedRunner = runner.name;
  // Printed only now that eligibility is settled and a usable runner is
  // about to actually be dialed for the transfer -- see finding #5 above.
  process.stderr.write(`lane: running on ${runner.name} (${enforcementLabel(probe?.enforcement)})\n`);
  await recordEnforcement(root, { [runner.name]: probe?.enforcement ?? null }, Date.now()).catch(() => {});

  const declaredArtifacts = enriched.remote.remoteArtifacts;
  let artifactsSupported = false;
  let artifactsUnsupportedWarning;

  // BRAIN-436: a ticket still QUEUED on its runner past `remoteRebalanceMinQueuedMs` is withdrawn (irreversibly, only if the
  // runner has not started it) and dispatched to a runner that has real room now. Each dispatch is an epoch: output and records
  // from an earlier one are ignored. A runner a ticket has left is never revisited.
  const rebalanceOn = globalCfg.remoteRebalanceMinQueuedMs > 0;
  // A rebind retry continues the ticket's earlier moves (they live on the attempt), so the cap and the no-revisit rule hold across it.
  const priorAttempt = rebind ? readAttempt(root, enriched.id) : null;
  const moves = Array.isArray(priorAttempt?.moves) ? [...priorAttempt.moves] : [];
  // the same durable history tryRebind excludes: a runner this ticket was dispatched to or refused by is not a rebalance target either
  const visited = [...new Set([...moves.flatMap((m) => [m.from, m.to]), ...(priorAttempt?.refusedRunners ?? []), ...(priorAttempt?.dispatchedRunners ?? []), runner.name])];
  let epoch = Number.isInteger(priorAttempt?.dispatchEpoch) ? priorAttempt.dispatchEpoch : 1;
  let priorRemoteQueuedMs = 0;
  let lastMoveAt = moves.length > 0 ? moves.at(-1).at : null;
  // BRAIN-770: when the ticket was first seen queued on a runner (client clock), kept on the attempt so a move or a rebind does not restart the refusal cap
  let firstQueuedAt = Number.isFinite(priorAttempt?.firstQueuedAt) ? priorAttempt.firstQueuedAt : null;
  let refusalHeldLogged = false;
  let movingSet = false;
  const clearMoving = async () => {
    movingSet = false;
    await updateAttempt(root, enriched.id, gen, { moving: undefined });
  };
  /**
   * BRAIN-350 S3: the runner dropped with no proof either way (`mayStillBeRunning`). This supervisor stays alive and asks reconcile (in
   * `self` mode) every `remoteLostPollMs` until the job is proven gone, then hands back a `runnerStopped` dispatch so the S2 branch
   * re-dispatches it; a result the runner turns out to hold is adopted and ends the ticket; `lane cancel` becomes a remote cancel.
   * The `runnerLostAfterMs` bound is not proof: it settles the ticket lost (exit 75) like an orphan, never re-dispatching it. The runner
   * is the object captured at dispatch, so a config reload cannot change the host asked; the reload only supplies the flags and polling.
   * The attempt keeps `unresolved` throughout, so a supervisor killed meanwhile still leaves an ordinary reconcilable orphan.
   */
  const awaitProof = async (dropped) => {
    const since = Date.now();
    await updateAttempt(root, enriched.id, gen, { unresolved: dropped.reason, awaitingProof: { runner: runner.name, since } });
    const line = `lane: remote: ${enriched.id}: ${runner.name} dropped; waiting for proof the job is gone before re-dispatching (see lane status)\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    while (true) {
      if (abortSignal.aborted) {
        const remoteId = readAttempt(root, enriched.id)?.binding?.ticketId ?? enriched.id;
        const remoteCancelConfirmed = await remoteCancel(runner, remoteId, {});
        await updateAttempt(root, enriched.id, gen, { awaitingProof: undefined });
        return { outcome: 'cancelled', remoteCancelConfirmed };
      }
      globalCfg = reloadGlobalConfig(globalCfg, { onError: (err) => recordConfigReloadError(root, err) });
      if (!(globalCfg.remoteLostPollMs > 0)) {
        // polling was switched off meanwhile: leave as the pre-S3 path does, the attempt stays unresolved for `lane status`/`lane cancel`
        const line = `lane: remote: ${enriched.id}: ${runner.name}: ${dropped.reason} (see lane status, lane cancel)\n`;
        process.stderr.write(line);
        writeBrokerLog(root, line);
        await updateAttempt(root, enriched.id, gen, { unresolved: dropped.reason, awaitingProof: undefined });
        await logWriter.finish();
        process.exit(1);
      }
      const settled = await reconcileRemoteAttempt(root, enriched.id, { globalCfg, self: true, runner });
      if (settled.state === 'lost' && settled.settled !== true) {
        await updateAttempt(root, enriched.id, gen, { unresolved: undefined, awaitingProof: undefined });
        return { outcome: 'unconfirmed', reason: settled.lostDetail, runnerStopped: true, lostReason: settled.reason };
      }
      if (settled.settled === true || settled.state === 'skipped') {
        // adopted (the runner held the result, now published), cancelled by `lane cancel` meanwhile, or the attempt is not ours to settle
        await logWriter.finish();
        if (stdoutForward) await stdoutForward.drain();
        if (stderrForward) await stderrForward.drain();
        if (settled.settled === true) clearTicketMarkers(root, enriched.id);
        else process.stderr.write(`lane-broker supervisor: could not settle ${enriched.id} while waiting for proof: ${settled.reason}\n`);
        process.exit(settled.settled === true && Number.isInteger(settled.exit) ? settled.exit : 1);
      }
      if (abortSignal.aborted) continue; // cancelled during the reconcile: take the cancel branch now, not after a full interval
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, globalCfg.remoteLostPollMs);
        abortSignal.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
      });
    }
  };
  const dispatchedAt = Date.now(); // the FIRST dispatch: waitedMs includes the time spent queued on every runner before the last
  let epochDispatchedAt = dispatchedAt; // BRAIN-350: when the current runner got the ticket; a runner that stopped it adds all of it to the wait
  let dispatch;
  let lastTransferStats = null;
  while (true) {
    // BRAIN-398: a runner without `artifacts/1` would run the command and silently return nothing, so say so up front.
    artifactsSupported = Boolean(declaredArtifacts) && Array.isArray(probe?.capabilities) && probe.capabilities.includes(ARTIFACTS_CAPABILITY);
    artifactsUnsupportedWarning = undefined;
    if (declaredArtifacts && !artifactsSupported) {
      artifactsUnsupportedWarning = `runner ${runner.name} does not support ${ARTIFACTS_CAPABILITY}; nothing will be returned`;
      const line = `lane: warning: remote artifacts: ${artifactsUnsupportedWarning}\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
    }
    const thisEpoch = epoch;
    const current = (write) => (chunk) => {
      if (thisEpoch === epoch) write(chunk);
    };
    const canWithdraw = Array.isArray(probe?.capabilities) && probe.capabilities.includes(REMOTE_WITHDRAW_CAPABILITY);
    const refusedMaxQueuedMs = rebalanceOn && localIneligibilityOf(enriched, globalCfg, cpuLimit) ? globalCfg.remoteRefusedMaxQueuedMs : 0;
    if (refusedMaxQueuedMs > 0 && !canWithdraw) {
      const line = `lane: remote-refused: ${enriched.id}: ${runner.name} cannot withdraw (no remote-withdraw/1), so the ${Math.round(refusedMaxQueuedMs / 60_000)} min cap does not apply; waiting until it starts\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
    }
    // BRAIN-642: re-read per dispatch like the artifacts gate, so a rebalance to a runner without it sends the legacy stream.
    const snapshotGzip = Array.isArray(probe?.capabilities) && probe.capabilities.includes(SNAPSHOT_GZIP_CAPABILITY);
    const blobCache = globalCfg.remoteBlobCache === true && Array.isArray(probe?.capabilities) && probe.capabilities.includes(BLOB_CACHE_CAPABILITY);
    // BRAIN-926: re-read per dispatch like those two; a runner without `deps-key-files/2` never gets the assertion and keys the whole tree.
    const keyFilesCoverInstallScripts = enriched.remote.remoteDepsCacheKeyFilesCoverInstallScripts === true && Array.isArray(probe?.capabilities) && probe.capabilities.includes(DEPS_KEY_FILES_COVER_CAPABILITY);
    let target = null;
    let liveCfg = globalCfg;
    const onTransferStats = (stats) => {
      lastTransferStats = stats;
      const line = snapshotLine(runner.name, stats, manifest.excluded);
      process.stderr.write(line);
      writeBrokerLog(root, line);
    };

    // BRAIN-320 S1c: `enriched.remote.remoteDeps`/`remoteSetup` ride along in
    // this spread and are what `dispatchRemote` derives its protocol-2 exec
    // header from (see its own `needsProtocol2` call).
    dispatch = await dispatchRemote({
      ...enriched.remote,
      remoteDepsCacheKeyFilesCoverInstallScripts: keyFilesCoverInstallScripts,
      remoteArtifacts: artifactsSupported ? declaredArtifacts : null,
      transfer: snapshotGzip ? TRANSFER_GZIP : undefined,
      blobCache,
      deadlines: { haveMs: haveDeadlineFor(probe) },
      onTransferStats,
      gzipLevel: globalCfg.remoteSnapshotGzipLevel,
      artifactLimits: artifactLimitsOf(globalCfg),
      manifest,
      runner,
      argv: enriched.cmd,
      lane: enriched.lane,
      ticketId: enriched.id,
      generation: gen,
      // BRAIN-320 S1d: opt-in, from THIS (client) machine's own global config
      // -- never the runner's -- so an unset value here means the header
      // carries no queueTimeoutMs at all (I6). The timeout only exists to enable a local fallback, so a ticket this
      // machine can never run carries none either: it waits in the runner's queue instead of expiring into a refusal (BRAIN-509).
      queueTimeoutMs: queueTimeoutFor(enriched, globalCfg, cpuLimit),
      noProgressTimeoutMs: enriched.noProgressTimeoutMs ?? globalCfg.noProgressTimeoutMs,
      silenceTimeoutMs: enriched.silenceTimeoutMs ?? globalCfg.silenceTimeoutMs,
      deadlineMs: enriched.deadlineMs ?? globalCfg.deadlineMs,
      deadlineSource: enriched.deadlineSource ?? 'global',
      // BRAIN-380 §6: the tier BEFORE any cap, and the wait this ticket has accrued on THIS host's priority clock. The
      // runner re-anchors from the wait, never from our timestamps, so clock skew between hosts cannot matter.
      priorityRequested: enriched.priorityRequested,
      group: enriched.group,
      ...classTransport(enriched, resolveClasses(globalCfg, root)),
      priorityAccruedMs: waitedMs(enriched, effectiveNow(root)),
      resultWaitMs: globalCfg.remoteResultWaitMs,
      channelGraceMs: globalCfg.remoteChannelGraceMs,
      // BRAIN-437: a runner that can withdraw lets a dropped connection prove the job never started; one that cannot leaves it possibly running
      canWithdraw,
      onStdout: current(onStdout),
      onStderr: current(onStderr),
      abortSignal,
      // The second runner holds the job once it has the snapshot: from there the move is no longer in flight.
      onSnapshotSent: moves.length > 0 && movingSet ? clearMoving : undefined,
      // BRAIN-515: every dispatch (a rebalance move's second one too) re-persists which runner the snapshot goes to and the
      // identity a result fetched from it must carry; `lane`'s orphan reconcile trusts a runner record only against this.
      // `ticketId` differs from the lane id only on a cache repair retry (BRAIN-642), whose runner ticket is a fresh one.
      onRunnerPhase: runnerPhaseRecorder(root, enriched.id, gen),
      onBinding: async ({ protocol, ticketId, generation, manifestHash }) =>
        (await updateAttempt(root, enriched.id, gen, { binding: { protocol, generation, manifestHash, runner: runner.name, ...(ticketId === enriched.id ? {} : { ticketId }) } })).ok,
      rebalance: rebalanceOn && canWithdraw && !isPullOnly(enriched) ? {
        minQueuedMs: globalCfg.remoteRebalanceMinQueuedMs,
        intervalMs: globalCfg.remoteRebalanceIntervalMs,
        // BRAIN-770: a ticket with no local fallback is refused (76) after this long queued with no runner to move it to
        refusedMaxQueuedMs,
        // BRAIN-1058: re-read each sample into `liveCfg`, never `globalCfg`, so a window that closes is seen here and by pickTarget
        sourceUnavailable: () => {
          liveCfg = reloadGlobalConfig(liveCfg, { onError: (err) => recordConfigReloadError(root, err) });
          return runnerUnavailableReason(pushRunners(liveCfg).find((r) => r.name === runner.name), Date.now());
        },
        refusedSince: () => firstQueuedAt,
        markQueued: async (at) => {
          if (firstQueuedAt !== null) return;
          // latched only once the write landed: a failed one is retried on the next sample, and the cap meanwhile counts from this runner's queuedSince
          const written = await updateAttempt(root, enriched.id, gen, { firstQueuedAt: at });
          if (written.ok) firstQueuedAt = at;
        },
        // Refusing says "no runner could take it", which is only true when moving was allowed: a pause (cooldown, or a max-moves of 0)
        // is not a lack of capacity. A ticket that has used up its moves has had its chance.
        refusalAllowed: ({ draining } = {}) => {
          const countedMoves = moves.filter((m) => !SOURCE_LEAVING_REASONS.has(m.reason)).length;
          const blocked = draining ? null : rebalanceBlocked({ moves: countedMoves, maxMoves: liveCfg.remoteRebalanceMaxMoves, lastMoveAt, now: Date.now(), cooldownMs: liveCfg.remoteRebalanceCooldownMs });
          if (blocked === null || (blocked === 'max-moves' && countedMoves > 0)) return true;
          if (!refusalHeldLogged) {
            refusalHeldLogged = true;
            const line = `lane: remote-refused: ${enriched.id}: cap elapsed on ${runner.name} but moving is paused (${blocked === 'max-moves' ? 'remoteRebalanceMaxMoves is 0' : 'remoteRebalanceCooldownMs'}), which is not a lack of capacity; waiting\n`;
            process.stderr.write(line);
            writeBrokerLog(root, line);
          }
          return false;
        },
        // BRAIN-520: a drain move is an operator fact, so it skips the cooldown and the max-moves damping (the no-revisit rule still
        // bounds it), and its destination must itself be able to withdraw.
        pickTarget: async ({ draining, sourceFacts, refusalCapElapsed } = {}) => {
          const countedMoves = moves.filter((m) => !SOURCE_LEAVING_REASONS.has(m.reason)).length;
          if (!draining && rebalanceBlocked({ moves: countedMoves, maxMoves: liveCfg.remoteRebalanceMaxMoves, lastMoveAt, now: Date.now(), cooldownMs: liveCfg.remoteRebalanceCooldownMs })) return null;
          const candidates = pushRunners(liveCfg).filter((r) => !visited.includes(r.name) && r.rebalanceTarget !== false);
          if (candidates.length === 0) return null;
          const idleOptions = selectionOptionsFor('rebalance', enriched, liveCfg, { draining, root, cpuLimit });
          const avoiding = idleOptions.readinessNeeds.avoidTags.length > 0;
          const source = avoiding ? pushRunners(liveCfg).filter((r) => r.name === runner.name) : [];
          const observing = (options) => (avoiding ? { ...options, observeOnly: [runner.name] } : options);
          const picked = await selectRunner([...candidates, ...source], observing(idleOptions));
          if (picked.runner) logFinishPlacement(root, enriched, picked, 'rebalance: ');
          // BRAIN-899 R5: a scored destination must also beat staying put by the gain; a drain or the refusal deadline is ungated
          const sourceEstimateMs = estimateMsOf(idleOptions.finishModel, runner);
          const finishAllows = (result) => rebalanceFinishAllows({ destScore: scoreOf(result, result.runner), sourceEstimateMs, position: sourceFacts?.position, draining, refusalCapElapsed: refusalCapElapsed?.() });
          const idleTarget = picked.runner && hasMeasuredHeadroom(picked.probe) ? { runner: picked.runner, probe: picked.probe, score: scoreOf(picked, picked.runner) } : null;
          target = idleTarget && finishAllows(picked) ? idleTarget : null;
          if (target || draining) return target;
          // at the refusal deadline an idle destination the gain gate turned down is taken after all: refusal is the worse outcome
          const rescue = async () => {
            if (idleTarget || !avoiding) return idleTarget;
            const open = await selectRunner(candidates, selectionOptionsFor('rebalance', enriched, liveCfg, { draining, root, cpuLimit, ignoreAvoid: true }));
            return open.runner && hasMeasuredHeadroom(open.probe) ? { runner: open.runner, probe: open.probe, score: scoreOf(open, open.runner) } : null;
          };
          if (refusalCapElapsed?.()) return (target = await rescue());
          // BRAIN-888: behind another ticket's reservation with no idle runner on offer, a short non-idle queue elsewhere can be better
          const stuckBehindOwner = liveCfg.remoteRebalanceQueuedMax > 0 && sourceFacts?.position >= 1 && sourceFacts.behindOtherOwner === true && sourceFacts.reservationOwnerWaitedMs >= liveCfg.remoteRebalanceMinQueuedMs;
          if (!stuckBehindOwner) return null;
          const queued = await selectRunner([...candidates, ...source], observing(selectionOptionsFor('rebalance', enriched, liveCfg, { draining, root, cpuLimit, queuedMove: { position: sourceFacts.position, sourceRunner: runner } })));
          if (queued.runner) logFinishPlacement(root, enriched, queued, 'rebalance: queued: ');
          // the cap may have run out while the probes were out: refusal must stay reachable
          if (refusalCapElapsed?.()) return (target = await rescue());
          if (!queued.runner) return null;
          if (!finishAllows(queued)) return null;
          const viaQueue = queued.queuedChoice === true;
          if (!viaQueue && !hasMeasuredHeadroom(queued.probe)) return null;
          target = { runner: queued.runner, probe: queued.probe, score: scoreOf(queued, queued.runner), ...(viaQueue ? { behindOwnerPosition: sourceFacts.position } : {}) };
          return target;
        },
        // The worktree must still be what was snapshotted, then the intent is made durable BEFORE the irreversible withdraw.
        beforeWithdraw: async ({ from, to }) => {
          let unchanged = false;
          try {
            unchanged = buildManifest(enriched.remote.worktreeRoot, { omitEscapingSymlinks: enriched.remote.remoteOmitEscapingSymlinks === true, exclude: enriched.remote.remoteExclude ?? null }).manifestHash === manifest.manifestHash;
          } catch {
            // ineligible now: it changed
          }
          // a refusal withdraw re-dispatches nothing, so a changed tree does not hold it back
          if (!unchanged && to !== REFUSED_MOVE_TARGET) return false;
          const written = await updateAttempt(root, enriched.id, gen, { moving: { from: from.name, ...(to === REFUSED_MOVE_TARGET ? { kind: 'refuse', lane: enriched.lane } : { to: to.runner.name }), phase: 'withdrawing', at: Date.now() } });
          movingSet = written.ok;
          return written.ok;
        },
        // A withdraw that was refused (the ticket started, was cancelled, ...) ends the move; an unknown reply may have taken effect, so `moving` stays.
        afterWithdraw: async (action) => {
          if (action !== 'unknown' && movingSet) await clearMoving();
        },
      } : null,
    });
    if (dispatch.mayStillBeRunning === true && !rebind && !movingSet && globalCfg.remoteLostPollMs > 0 && !abortSignal.aborted) dispatch = await awaitProof(dispatch);
    if (dispatch.runnerStopped === true) {
      const lostReason = dispatch.lostReason ?? RUNNER_SHUTDOWN_REASON;
      // BRAIN-350: the runner's own record proves its host shut down and the job is dead there, so running it again cannot double-run (BRAIN-437).
      // This is a new placement, not a rebalance: any configured runner this ticket has not been on is a candidate.
      const picked = rebind ? { runner: null } : await selectRunner(pushRunners(globalCfg).filter((r) => !visited.includes(r.name)), selectionOptionsFor('place', enriched, globalCfg, { root, cpuLimit }));
      if (!picked.runner) break;
      logFinishPlacement(root, enriched, picked, 'redispatch: ');
      const from = runner;
      epoch += 1;
      priorRemoteQueuedMs += Math.max(0, Date.now() - epochDispatchedAt);
      epochDispatchedAt = Date.now();
      visited.push(picked.runner.name);
      moves.push({ from: from.name, to: picked.runner.name, at: Date.now(), reason: lostReason });
      runner = picked.runner;
      probe = picked.probe;
      selectedRunner = runner.name;
      placement = placementOf(scoreOf(picked, runner));
      try {
        await updateAttempt(
          root, enriched.id, gen,
          { runner: runner.name, dispatchedRunners: [...new Set([...(readAttempt(root, enriched.id)?.dispatchedRunners ?? []), runner.name])], dispatchEpoch: epoch, moves: [...moves], ...placementField() },
          { refuseWhileMigrating: true },
        );
      } catch (err) {
        if (!(err instanceof MigrationInProgressError)) throw err;
        process.stderr.write(`lane: ${err.message}\n`);
        await publishAndExit(gen, () => migrationRefusalResult(enriched));
        return { fallback: false };
      }
      const line = `lane: remote-redispatch: ${enriched.id}: ${from.name} -> ${runner.name} (${from.name} ${lostReason === RUNNER_SHUTDOWN_REASON ? 'stopped the job' : 'lost the job'}: ${lostReason})\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
      process.stderr.write(`lane: running on ${runner.name} (${enforcementLabel(probe?.enforcement)})\n`);
      await recordEnforcement(root, { [runner.name]: probe?.enforcement ?? null }, Date.now()).catch(() => {});
      continue;
    }
    if (dispatch.outcome === 'moved' && dispatch.to === REFUSED_MOVE_TARGET) {
      // BRAIN-770: the runner's own proof says it never started the ticket and there is nowhere to move it: refuse it, retryably.
      if (movingSet) await clearMoving();
      const line = `lane: remote-refused: ${enriched.id}: no runner could take it within ${Math.round(globalCfg.remoteRefusedMaxQueuedMs / 60_000)} min; withdrawn from ${runner.name}\n`;
      writeBrokerLog(root, line);
      return fallbackOrRefuse(runner, `waited ${Math.max(1, Math.round((Date.now() - (firstQueuedAt ?? Date.now() - dispatch.queuedMs)) / 60_000))} min queued, last on ${runner.name}, withdrawn with no other runner able to take it`, { neverStarted: true, noRunner: true });
    }
    if (dispatch.outcome !== 'moved') break;

    const from = runner;
    const to = dispatch.to;
    epoch += 1;
    visited.push(to.runner.name);
    lastMoveAt = Date.now();
    epochDispatchedAt = lastMoveAt;
    priorRemoteQueuedMs += dispatch.waitedOnRunnerMs;
    const move = { from: from.name, to: to.runner.name, at: lastMoveAt, queuedMs: dispatch.queuedMs, reason: dispatch.reason ?? QUEUED_TOO_LONG_REASON, ...(dispatch.drainReason === undefined ? {} : { drainReason: dispatch.drainReason }) };
    moves.push(move);
    runner = to.runner;
    probe = to.probe;
    selectedRunner = runner.name;
    placement = placementOf(to.score);
    try {
      await updateAttempt(
        root, enriched.id, gen,
        { runner: runner.name, dispatchedRunners: [...new Set([...(readAttempt(root, enriched.id)?.dispatchedRunners ?? []), runner.name])], dispatchEpoch: epoch, moves: [...moves], ...placementField(), moving: { from: from.name, to: runner.name, phase: 'dispatching', at: lastMoveAt } },
        { refuseWhileMigrating: true },
      );
      movingSet = true;
    } catch (err) {
      if (!(err instanceof MigrationInProgressError)) throw err;
      process.stderr.write(`lane: ${err.message}\n`);
      await publishAndExit(gen, () => migrationRefusalResult(enriched));
      return { fallback: false };
    }
    const why = move.reason === DRAIN_MOVE_REASON ? `${from.name} draining: ${move.drainReason}` : SOURCE_LEAVING_REASONS.has(move.reason) ? `${from.name} unavailable: ${move.drainReason}` : `queued ${Math.round(dispatch.queuedMs / 1000)}s on ${from.name}`;
    const destination = to.behindOwnerPosition === undefined && hasMeasuredHeadroom(probe) ? `${probe.headroom.cpuCores} cores free` : `queued ${probe?.queued ?? 'unknown'}`;
    const line = `lane: remote-rebalance: ${enriched.id}: ${from.name} -> ${runner.name} (${why}; ${runner.name} ${destination})\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    if (to.behindOwnerPosition !== undefined) {
      const ownerLine = `lane: rebalance: ${enriched.id} behind another owner on ${from.name} (pos ${to.behindOwnerPosition}) -> ${runner.name} (queued ${probe?.queued ?? 'unknown'})\n`;
      process.stderr.write(ownerLine);
      writeBrokerLog(root, ownerLine);
    }
    process.stderr.write(`lane: running on ${runner.name} (${enforcementLabel(probe?.enforcement)})\n`);
    await recordEnforcement(root, { [runner.name]: probe?.enforcement ?? null }, Date.now()).catch(() => {});
  }
  // A move that never completed (or one whose second dispatch ended before a snapshot went out) must not outlive this attempt's record.
  if (movingSet && !dispatch.mayStillBeRunning) await clearMoving();
  const rebalanceFields = () => (moves.length ? { rebalancedFrom: moves.at(-1).from, rebalancedAt: moves.at(-1).at, rebalanceReason: moves.at(-1).reason === DRAIN_MOVE_REASON ? `${moves.at(-1).from} draining (${moves.at(-1).drainReason})` : SOURCE_LEAVING_REASONS.has(moves.at(-1).reason) ? `${moves.at(-1).from} unavailable (${moves.at(-1).drainReason})` : LOST_REASONS.has(moves.at(-1).reason) ? `${moves.at(-1).from} ${moves.at(-1).reason === RUNNER_SHUTDOWN_REASON ? 'stopped' : 'lost'} the job (${moves.at(-1).reason})` : `queued ${Math.round(moves.at(-1).queuedMs / 1000)}s on ${moves.at(-1).from}`, moves: moves.length } : {});
  const redispatchFields = () => {
    const lost = moves.filter((m) => LOST_REASONS.has(m.reason));
    return lost.length ? { redispatchedFrom: lost.map((m) => m.from), redispatchReason: lost.at(-1).reason } : {};
  };

  // BRAIN-405: a confirmed preflight refusal means the runner never started the job, so a rebound ticket goes back to its place
  if (rebind && dispatch.outcome === 'confirmed' && dispatch.result.kind === 'refused') {
    // BRAIN-321: a runner that refused this ticket (a class mismatch among other preflight refusals) is never picked for it again,
    // durably on the attempt, or the rebind loop would re-dispatch to it forever.
    const refusedRunners = [...new Set([...(readAttempt(root, enriched.id)?.refusedRunners ?? []), runner.name])];
    await updateAttempt(root, enriched.id, gen, { refusedRunners });
    return abandonRebind(runner, `runner refused the job (exit ${dispatch.exitCode})`, { neverStarted: true });
  }

  if (dispatch.outcome === 'confirmed') {
    const endedAt = Date.now();
    // BRAIN-320 S1c (1b/1g): a deps/setup failure is a TERMINAL red -- it is
    // already 'confirmed' here (never 'unconfirmed'), so it can never reach
    // `fallbackOrRefuse` below; falling back could turn this red into a
    // green against stale local deps. Attribute the phase to the human
    // (stderr) and to the durable records (attempt + terminal result/
    // history) before publishing.
    if (dispatch.phase === 'deps' || dispatch.phase === 'setup') {
      const phaseLine = `lane: remote failed during ${dispatch.phase} (exit ${dispatch.exitCode}); this can also be a registry or network failure on ${runner.name}\n`;
      process.stderr.write(phaseLine);
      writeBrokerLog(root, phaseLine);
    }
    // BRAIN-431: the runner killed the command for making no progress; say so, not just "exit 124"
    const noProgress = dispatch.result.reason === NO_PROGRESS_REASON && Number.isFinite(dispatch.result.noProgressTimeoutMs);
    if (noProgress) {
      const message = noProgressMessage(dispatch.result.noProgressTimeoutMs);
      process.stderr.write(message);
      writeBrokerLog(root, message);
    }
    // BRAIN-576: likewise a silence kill
    const silence = dispatch.result.reason === SILENCE_REASON && Number.isFinite(dispatch.result.silenceTimeoutMs);
    if (silence) {
      const message = silenceMessage(dispatch.result.silenceTimeoutMs);
      process.stderr.write(message);
      writeBrokerLog(root, message);
    }
    if (dispatch.result.reason === DEADLINE_EXCEEDED_REASON && Number.isFinite(dispatch.result.deadlineMs)) {
      const message = deadlineMessage(dispatch.result.deadlineMs, dispatch.result.lastOutput);
      process.stderr.write(message);
      writeBrokerLog(root, message);
    }
    await updateAttempt(root, enriched.id, gen, { remotePhase: dispatch.phase ?? null });
    const artifactFields = artifactsSupported
      ? returnRemoteArtifacts(root, enriched, dispatch)
      : artifactsUnsupportedWarning
        ? { remoteArtifactsWarning: artifactsUnsupportedWarning }
        : {};
    // BRAIN-341/363: queue wait = everything before the command started, never the run and never the time the result
    // took to reach us (poll backoff, an ssh-drop recovery). The runner reports its own pre-start wait (`queuedMs`, a
    // duration on its clock); we add the local portion we measured ourselves (enqueue -> handed to the runner), so no
    // cross-host clock is compared. An older runner reports no `queuedMs`: fall back to the BRAIN-341 formula
    // (receipt time - enqueue - runMs), which also counts the result-delivery delay as wait. Known underestimate: the
    // remote-exec protocol sends the client no early signal, so the ssh connect and the runner process's startup (seconds)
    // fall between `dispatchedAt` and the runner's own clock start and are counted as neither wait nor run.
    const { queuedMs, runMs } = dispatch.result;
    let remoteWaitedMs = null;
    if (Number.isFinite(queuedMs) && queuedMs >= 0) {
      remoteWaitedMs = Math.max(0, dispatchedAt - enriched.createdAt) + priorRemoteQueuedMs + queuedMs;
    } else if (Number.isFinite(runMs) && runMs >= 0) {
      remoteWaitedMs = Math.max(0, endedAt - enriched.createdAt - runMs);
    }
    await publishAndExit(gen, () => ({
      id: enriched.id,
      exit: dispatch.exitCode,
      signal: null,
      executor: 'remote',
      runner: runner.name,
      ...(queuedAt ? { queuedAt } : {}),
      ...remoteCpuAllocation(dispatch.result),
      ...relayedUsage(dispatch.result),
      ...relayedDeps(dispatch.result),
      ...relayedRanOn(dispatch.result),
      ...relayedTransfer(lastTransferStats, dispatch.result),
      ...relayedPhases(dispatch),
      ...rebalanceFields(),
      ...redispatchFields(),
      ...artifactFields,
      ...(omittedSymlinks.length > 0 ? { remoteOmittedSymlinks: omittedSymlinks.length, remoteOmittedSymlinkNames: omittedSymlinks.slice(0, MAX_OMITTED_SYMLINKS_LISTED) } : {}),
      ...relayedSettlement(dispatch.result), ...relayedEvidence(dispatch.result),
      remoteKind: dispatch.result.kind,
      remotePhase: dispatch.phase ?? null,
      // BRAIN-700: the client reports a signalled remote child as exit 1, so the runner's own signal is kept to tell it from a test failure
      ...(dispatch.result.signal ? { remoteSignal: dispatch.result.signal } : {}),
      startedAt: remoteWaitedMs === null ? attemptStartedAt : enriched.createdAt + remoteWaitedMs,
      // the runner-measured run duration: endedAt is the local receipt time, so `endedAt - startedAt` also holds the delivery delay
      ...(Number.isFinite(runMs) && runMs >= 0 ? { runMs } : {}),
      endedAt,
      waitedMs: remoteWaitedMs,
    }));
    return { fallback: false };
  }

  if (dispatch.outcome === 'cancelled' && dispatch.remoteCancelConfirmed === false) {
    // The runner did not confirm the cancel, so the command may still be alive: the attempt stays (unresolved, reported), and
    // `lane cancel` fails until a cancel is confirmed -- it is not told the ticket is gone.
    const reason = `remote cancel on ${runner.name} was not confirmed; the command may still be running`;
    const line = `lane: remote: ${enriched.id}: ${reason} (see lane status, lane cancel)\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    await updateAttempt(root, enriched.id, gen, { unresolved: reason }, whileCancelling());
    await logWriter.finish();
    process.exit(1);
    return { fallback: false };
  }

  if (dispatch.outcome === 'cancelled') {
    await publishAndExit(gen, () => {
      throw new Error('unreachable: dispatchRemote reported cancelled');
    });
    return { fallback: false };
  }

  // BRAIN-363: the runner's copy may still be running (its cancel was not confirmed). Running it locally too could execute
  // the job twice, so this ticket ends here as a failure instead of falling back; a rebind is refused the same way by abandonRebind.
  // The attempt is KEPT, marked `unresolved`: the possibly-live ticket stays visible (`lane status`/`wait` report it ORPHANED-REMOTE,
  // or MOVE-INTERRUPTED while a move is recorded) and `lane cancel` can still reach it on the runner.
  if (dispatch.mayStillBeRunning && !rebind) {
    const line = `lane: remote: ${enriched.id}: ${runner.name}: ${dispatch.reason} (see lane status, lane cancel)\n`;
    process.stderr.write(line);
    writeBrokerLog(root, line);
    await updateAttempt(root, enriched.id, gen, { unresolved: dispatch.reason });
    await logWriter.finish();
    process.exit(1);
    return { fallback: false };
  }

  // 'ineligible' or 'unconfirmed'
  // Only a runner that provably never started it AND says nothing about other runners (a queue expiry or withdrawal, an incomplete
  // transfer) leaves the fallback rebindable; ineligible, rejected and possibly-run outcomes stay local for good.
  if (dispatch.runnerStopped === true) return fallbackOrRefuse(runner, dispatch.lostReason ?? RUNNER_SHUTDOWN_REASON, { rebindable: true, neverStarted: true });
  return fallbackOrRefuse(runner, dispatch.reason, { neverStarted: dispatch.neverStarted === true, retryWhenBlocked: dispatch.outcome === 'unconfirmed' && dispatch.neverStarted === true, rebindable: dispatch.outcome === 'unconfirmed' && dispatch.neverStarted === true && dispatch.retryElsewhere === true, retryable: dispatch.outcome === 'unconfirmed' && dispatch.rejected !== true, failureKind: dispatch.failureKind });
}

let crashContext = null;
let supervisorPhase = 'startup';

function enterPhase(phase) {
  supervisorPhase = phase;
  if (process.env.LANE_BROKER_TEST_SUPERVISOR_ERROR_AT === phase) throw new TypeError(`injected supervisor error at ${phase}`);
}

/** BRAIN-730: one diagnostic history row for a supervisor that is about to die; settlement stays with reconcile and the scheduler's reaping. Never throws, never locks. */
function recordSupervisorError(err) {
  try {
    if (crashContext) {
      const { root, ticket } = crashContext;
      appendHistory(root, {
        id: ticket.id,
        key: ticket.key,
        repo: ticket.repoId,
        lane: ticket.lane,
        event: 'supervisor-error',
        reason: 'supervisor-error',
        errorClass: err?.name || err?.constructor?.name,
        errorMessage: String(err?.message ?? err).split('\n')[0],
        phase: supervisorPhase,
        at: Date.now(),
      });
    }
  } catch {
    // the crash recorder must never mask the crash
  }
}

function dieOfSupervisorError(err) {
  recordSupervisorError(err);
  process.stderr.write(`lane-broker supervisor error: ${err?.stack || err?.message || err}\n`);
  process.exit(SUPERVISOR_ERROR_EXIT);
}

async function main() {
  const ticket = readTicketFromEnv();
  const root = ensureStateDirs().root;
  crashContext = { root, ticket };
  setLockContentionPolicy({
    onContention: (err) => writeBrokerLog(root, `lane: lock-timeout: ${ticket.id}: ${err.message} — still waiting, retrying\n`),
  });
  // reloadGlobalConfig(undefined), not loadGlobalConfig(): a supervisor that
  // launches while config.json is missing, mid-write, or invalid must start
  // on defaults rather than crash before it ever reaches the resilient
  // polling loop below — the exact torn-read window this fix exists for.
  let globalCfg = reloadGlobalConfig(undefined, { onError: (err) => recordConfigReloadError(root, err) });
  noteOverlayWarnings(root, globalCfg);
  // BRAIN-438: not awaited, so it never delays the first admission; at most once a day per broker (see maybeDailyGc).
  void maybeDailyGc(root, globalCfg);
  const supervisorStart = processStartTime(process.pid);
  const enriched = {
    ...ticket,
    supervisorPid: process.pid,
    supervisorStart: supervisorStart === undefined ? null : supervisorStart,
    bootId: bootId(),
    ...(kernelBootId() ? { kernelBootId: kernelBootId() } : {}),
  };

  // BRAIN-651 L1: "require" on a host that cannot enforce a CPU quota refuses the ticket by name before it is ever queued;
  // "prefer" warns once. L2: the resolved result also decides whether the lane child is spawned inside a CPUQuota scope.
  let cpuLimit;
  try {
    cpuLimit = enforceCpuLimitStartup(globalCfg, { warn: (line) => process.stderr.write(line) });
  } catch (err) {
    if (!(err instanceof CpuLimitUnavailableError)) throw err;
    if (ticket.remote && ticket.maxExecutionCpuCores !== undefined) {
      cpuLimit = { mode: globalCfg.cpuLimit, available: false, reason: err.reason };
    } else {
      const refusal = { exitCode: LOCAL_REFUSED_EXIT_CODE, message: `lane run: ${err.message}\n` };
      process.stderr.write(refusal.message);
      const result = localRefusalResult(enriched, refusal);
      atomicWriteJson(ticket.resultPath, result);
      appendHistory(root, historyRow(ticket, result, {}));
      await withLock(root, () => clearTicketMarkers(root, ticket.id));
      process.exit(refusal.exitCode);
    }
  }

  let cancelledBeforeStart = false;
  // BRAIN-319 T3b-2: the same SIGTERM/SIGINT this supervisor already reacts
  // to (queued-cancel above, killGroup once running below) also aborts an
  // in-flight remote dispatch, via this AbortController's signal -- no
  // separate remote-specific cancel path.
  const abortController = new AbortController();
  // Codex pre-merge BLOCKER #1: a signal alone used to leave `cancelling`/
  // `cancelledBeforeStart` as in-memory-only state -- nothing durable
  // recorded that a cancellation was ACCEPTED. `publishTerminal`'s cancelled
  // branch (and the queued-cancel check below) both decide purely from the
  // marker, so a caller that signals the supervisor directly (never having
  // gone through `lane cancel`, which already writes it) could have a child
  // that exits 0 on TERM publish a plain green result. Writing the marker
  // HERE, synchronously, in the same tick the signal is accepted, closes
  // that gap for every cancellation source uniformly. These two listeners
  // are never `process.off()`'d, so they stay registered (and keep firing,
  // alongside `onCancelSignal` below once the local child exists) for this
  // supervisor's ENTIRE lifetime -- the single, authoritative marker-write
  // site regardless of which phase (remote-dispatch, queued, or a running
  // local child) the cancellation actually lands in. `onCancelSignal`
  // (below) deliberately does NOT duplicate this write.
  const onFirstCancelSignal = () => {
    cancelledBeforeStart = true;
    writeCancelMarkerFile(root, ticket.id);
    abortController.abort();
  };
  process.on('SIGTERM', onFirstCancelSignal);
  process.on('SIGINT', onFirstCancelSignal);

  let attemptGeneration = null;
  let fallbackReason;
  let rebindable = false;
  let retryWhenBlocked = false;
  // BRAIN-380: createAttempt and enqueue refuse under the lock while `lane migrate-scheduler` runs. The ticket never
  // started, so publish exit 75 (through the attempt, if a fallback one exists) rather than die with no result.
  async function exitMigrating(err) {
    process.stderr.write(`lane: ${err.message}\n`);
    const publish = () => atomicWriteJson(ticket.resultPath, migrationRefusalResult(ticket));
    if (attemptGeneration !== null) await publishTerminal(root, ticket.id, attemptGeneration, publish);
    else publish();
    clearTicketMarkers(root, ticket.id);
    process.exit(75);
  }
  if (ticket.remote) {
    enterPhase('remote');
    let outcome;
    try {
      outcome = await runRemoteAttempt(root, enriched, globalCfg, abortController.signal, null, cpuLimit);
    } catch (err) {
      if (!(err instanceof MigrationInProgressError)) throw err;
      return exitMigrating(err);
    }
    if (!outcome.fallback) return; // terminal outcome: runRemoteAttempt already called process.exit()
    attemptGeneration = outcome.attemptGeneration;
    fallbackReason = outcome.fallbackReason;
    // BRAIN-405: only a fallback for want of a runner with room stays rebindable; the marker rides in the queue record.
    rebindable = outcome.rebindable === true;
    retryWhenBlocked = outcome.retryWhenBlocked === true;
    if (rebindable) enriched.remote = { ...enriched.remote, fallback: { reason: fallbackReason, at: Date.now() } };
  }

  /**
   * Codex pre-merge SHOULD-FIX #4: a post-fallback ticket cancelled while
   * still QUEUED (never leased) used to just `process.exit(0)` at either of
   * the two call sites below, leaving its attempt record neither published
   * nor removed -- `lane wait` (which counts a live attempt record as
   * "found") then polled forever. Both sites are reached only once the
   * marker is already guaranteed durable (this supervisor's own signal
   * handlers write it; `lane cancel`'s queued-dequeue branch already did
   * too before either site can observe the dequeue), so `publishTerminal`'s
   * own `isCancelled` check resolves this correctly on its own.
   */
  /**
   * BRAIN-320 S1d: shared by the queued-cancel exit (unchanged behaviour)
   * and the new queued queue-timeout exit -- both finalize a ticket that was
   * dequeued without ever being leased, through the same publish/exit shape,
   * differing only in the result they publish and the process exit code.
   * `outcome` is `'cancelled'` (default, today's behaviour) or
   * `'queue-timeout'` (BRAIN-320 1f/1g: exit 75, `reason: 'queue-timeout'`).
   *
   * A queue-timeout ticket is never itself a remote attempt fallback
   * (`ticket.remote` is unset for the runner-side pipeline ticket this
   * expires), so `attemptGeneration` is always null on that path -- unlike
   * the cancel path, a queue-timeout result is published UNCONDITIONALLY,
   * or `remote-exec`'s own kind derivation (reading this exact result.json)
   * would never see it and would fall through to a bare, reasonless
   * 'unfinished'.
   *
   * BRAIN-1035: a runner-side ticket also publishes a plain queued cancel, carrying `neverStarted` (set only while no lease
   * exists, under the lock), so `remote-exec` can prove a `lane drain --shutdown` cancel of a ticket that never ran. It never replaces a result already there.
   */
  async function finalizeQueuedAndExit(outcome = 'cancelled', { forcePublish = false } = {}) {
    // BRAIN-436: 'withdrawn' (a submitter took the queued ticket back to move it) finalizes exactly like a queue timeout:
    // a structured, unconditionally published exit-75 result that says the command never started.
    const isTimeout = outcome === 'queue-timeout' || outcome === 'withdrawn' || outcome === PUSH_ABANDONED;
    // Explicit pre-spawn provenance for a pull agent (BRAIN-1035): this ticket was queued, never leased, and no lease exists under the lock.
    // A lock timeout here leaves the flag off (conservative) and still publishes.
    const neverStarted = await withLock(root, () => !readLease(root, ticket.id)).catch(() => false);
    // The one publication that is new in BRAIN-1035 (a plain queued cancel nothing used to publish): remote-exec must not read it as a command result.
    const provenanceOnly = attemptGeneration === null && !isTimeout && !forcePublish && isRemoteExecRunner() && readSupersededBy(root, ticket.id) === null;
    const buildResult = () =>
      isTimeout
        ? {
            id: enriched.id,
            exit: 75,
            signal: null,
            startedAt: null,
            endedAt: Date.now(),
            waitedMs: null,
            cancelled: false,
            reason: outcome,
            ...(neverStarted ? { neverStarted } : {}),
          }
        : withSupersession(root, ticket.id, { ...remoteCancelledResult(enriched.id, null), executor: 'local', fallbackReason, ...(neverStarted ? { neverStarted } : {}), ...(provenanceOnly ? { provenanceOnly } : {}) });
    const publish = (result) => {
      atomicWriteJson(ticket.resultPath, result);
      appendHistory(root, historyRow(ticket, result, { fallbackReason }));
    };
    if (attemptGeneration !== null) {
      await publishTerminal(root, ticket.id, attemptGeneration, () => publish(buildResult()));
    } else if (isTimeout || forcePublish || (provenanceOnly && !fs.existsSync(ticket.resultPath)) || readSupersededBy(root, ticket.id)) {
      // BRAIN-320 review fix B: `forcePublish` is only ever set by the
      // queue-timeout-then-cancel recheck above -- a ticket the queue-
      // timeout branch was ABOUT to publish (unconditionally, since it's
      // never a remote-attempt fallback) still needs a structured result
      // once the outcome flips to 'cancelled', or nothing at all would be
      // recorded here (a plain queued-cancel elsewhere in this function
      // relies on remote-exec's own ticket-local marker instead, but this
      // recheck is reached via a BROKER-level `lane cancel` that never
      // touches that marker).
      publish(buildResult());
    }
    await withLock(root, () => clearTicketMarkers(root, ticket.id));
    process.exit(isTimeout ? 75 : 0);
  }

  /**
   * BRAIN-531: a queued claim that no longer fits the host budget at all (the budget shrank after submit: reserve cores raised,
   * cpuAdmissionPercent lowered) is denied projected-over-budget on every poll even on an idle host. Refuse it with the submit-time
   * refusal (same message prefix, exit 64) naming the lane, rather than leave it queued forever. An exclusive takes the whole budget.
   */
  async function refuseQueuedOverBudgetAndExit(budget) {
    const refusal = { exitCode: budget.exitCode, message: `${budget.message.trim()} Lane "${enriched.lane}" can never start here: the budget shrank while it was queued.\n` };
    process.stderr.write(refusal.message);
    await withLock(root, () => dequeueSync(root, ticket.id));
    const result = localRefusalResult(enriched, refusal);
    const publish = () => {
      atomicWriteJson(ticket.resultPath, result);
      appendHistory(root, historyRow(ticket, result, { fallbackReason }));
    };
    if (attemptGeneration !== null) await publishTerminal(root, ticket.id, attemptGeneration, publish);
    else publish();
    await withLock(root, () => clearTicketMarkers(root, ticket.id));
    process.exit(refusal.exitCode);
  }

  /**
   * BRAIN-634: this host became (or is) dispatch-only while the ticket sits in, or just left, the local queue. Never start it:
   * 76 when it is remote-eligible (retry once a runner has room), else 69. `lease` is true once tryStart has already leased it.
   */
  async function refuseDispatchOnlyAndExit(options = {}) {
    return refuseLocalAndExit(dispatchOnlyRefusal(enriched.lane, { retryable: Boolean(enriched.remote), reason: 'queued locally' }), options);
  }

  async function refuseLocalAndExit(refusal, { lease = false } = {}) {
    process.stderr.write(refusal.message);
    await withLock(root, () => dequeueSync(root, ticket.id));
    if (lease) removeLease(root, ticket.id);
    const result = localRefusalResult(enriched, refusal);
    const publish = () => {
      atomicWriteJson(ticket.resultPath, result);
      appendHistory(root, historyRow(ticket, result, { fallbackReason }));
    };
    if (attemptGeneration !== null) await publishTerminal(root, ticket.id, attemptGeneration, publish);
    else publish();
    await withLock(root, () => clearTicketMarkers(root, ticket.id));
    process.exit(refusal.exitCode);
  }

  enterPhase('queued');
  try {
    const queued = await enqueue(root, enriched, globalCfg, { ownerGeneration: attemptGeneration });
    // BRAIN-321: this id was already submitted (a retried `lane run --detach --id`); its first supervisor owns it.
    if (queued.existing) process.exit(DUPLICATE_SUBMISSION_EXIT);
    for (const target of queued.supersededTargets ?? []) await stopSupersededTicket(target);
    if (queued.priorityDemoted) process.stderr.write('lane run: priority high demoted to medium (repo already has a queued high ticket)\n');
  } catch (err) {
    if (!(err instanceof MigrationInProgressError)) throw err;
    return exitMigrating(err);
  }

  /**
   * BRAIN-405: this ticket fell back to the local queue only because no runner had room then. Re-probe the runners and, if one
   * has real room now, move the ticket there. A runner is chosen BEFORE the ticket leaves the queue, so a probe that finds
   * nothing costs nothing; `runRemoteAttempt` then withdraws it atomically and, on any failure, puts it back where it was. It
   * only returns when the ticket is still queued locally -- a dispatched ticket ends in the process exiting, as ever.
   */
  const LOCAL_LOG_INTERVAL_MS = 10 * 60_000;
  let lastLocalLogAt = 0;
  async function tryRebind(localBlocked = false, heldByKey = null) {
    // A ticket never goes back to a runner it left, was refused by, or was ever dispatched to (nor to one it is on).
    const attempt = readAttempt(root, ticket.id);
    if (attempt?.transport === 'pull' || isPullOnly(enriched)) return;
    const left = new Set([...(attempt?.moves ?? []).flatMap((m) => [m.from, m.to]), ...(attempt?.refusedRunners ?? []), ...(attempt?.dispatchedRunners ?? [])]);
    const candidates = pushRunners(globalCfg).filter((r) => !left.has(r.name));
    if (candidates.length === 0) return;
    // An idle runner is always taken; a runner that is itself queued (up to maxRemoteQueue) only for a ticket stuck locally long enough.
    const waitedMs = Date.now() - (readQueuedRecord(root, ticket.id)?.localSince ?? Date.now());
    const stuckLocally = localBlocked || (globalCfg.remoteRebindMinLocalWaitMs > 0 && waitedMs >= globalCfg.remoteRebindMinLocalWaitMs);
    const rebound = await selectRunner(candidates, selectionOptionsFor('rebind', enriched, globalCfg, { stuckLocally, localBlocked, root, cpuLimit }));
    const { runner, probe, queuedChoice } = rebound;
    if (!runner) return;
    logFinishPlacement(root, enriched, rebound);
    // BRAIN-548: a speed-aware ticket moves only when the runner is now expected to finish it sooner than waiting here does.
    const speed = speedInputs(root, enriched);
    if (speed) {
      const decision = speedChoice(root, enriched, globalCfg, speed, runner, probe, queuedChoice === true, waitedMs, localBlocked, heldByKey, scoreOf(rebound, runner));
      if (decision.choice === 'local') {
        // BRAIN-556: make a ticket that keeps staying local visible, at most once per 10 min
        if (Date.now() - lastLocalLogAt >= LOCAL_LOG_INTERVAL_MS) {
          lastLocalLogAt = Date.now();
          logSpeedDecision(root, enriched, 'local', `rebind: stay local: local finish ${seconds(decision.localFinishMs)} (waited ${seconds(waitedMs)}), ${runner.name} finish ${seconds(decision.remoteFinishMs)} (ratio ${decision.ratio.toFixed(2)}, ${decision.ratioTier} n=${decision.ratioPairs})`);
        }
        return;
      }
      logSpeedDecision(root, enriched, 'remote', `rebind: local finish ${seconds(decision.localFinishMs)} (estimate ${seconds(speed.estimateMs)}), ${runner.name} finish ${seconds(decision.remoteFinishMs)} (ratio ${decision.ratio.toFixed(2)}, ${decision.ratioTier} n=${decision.ratioPairs}${localBlockNote(decision)})`);
    }
    if (localBlocked) {
      const line = `lane: remote-rebind: ${enriched.id}: local blocked: no CPU slot beside external load — moving to ${runner.name}\n`;
      process.stderr.write(line);
      writeBrokerLog(root, line);
    }
    await runRemoteAttempt(root, enriched, globalCfg, abortController.signal, { generation: attemptGeneration, runner, probe, queued: queuedChoice === true, score: scoreOf(rebound, runner) }, cpuLimit);
  }
  let nextRebindAt = Date.now() + (globalCfg.remoteRebindIntervalMs || 0);
  // BRAIN-442: a local-first ticket is not rebind-eligible until it has waited in the local queue this long
  const rebindNotBefore = enriched.localFirst ? enriched.createdAt + (enriched.localFirstWaitMs ?? globalCfg.localFirstWaitMs) : 0;

  // BRAIN-731: a gate whose push (git) or client is gone will never be read by anyone. pid-alive each poll (no fork), the
  // start-time check every 5 s; a released ticket (client gave up at --timeout for `lane wait`) is never reaped.
  const START_CHECK_INTERVAL_MS = 5000;
  let lastStartCheckAt = Date.now();
  function pushAbandoned() {
    const { gitPid, gitStart, clientPid, clientStart } = enriched.pushGate;
    let dead = !isPidAlive(gitPid) || !isPidAlive(clientPid);
    if (!dead && Date.now() - lastStartCheckAt >= START_CHECK_INTERVAL_MS) {
      lastStartCheckAt = Date.now();
      dead = !isProcessAlive(gitPid, gitStart) || !isProcessAlive(clientPid, clientStart);
    }
    return dead && !isReleased(root, ticket.id);
  }

  let holdPollAt = 0;
  let started;
  for (;;) {
    // Re-read the config each iteration rather than reusing the snapshot
    // taken at startup: a supervisor can poll for a long time before it
    // starts (queued behind capacity or a closed load gate), and an operator
    // adjusting thresholds mid-run must take effect within one sampleMs, not
    // never. reloadGlobalConfig() falls back to the last known-good value on
    // a missing/invalid file, so a bad edit can't crash or wedge this loop.
    let reloadFailed = false;
    globalCfg = reloadGlobalConfig(globalCfg, {
      onError: (err) => {
        reloadFailed = true;
        recordConfigReloadError(root, err);
      },
    });
    if (!reloadFailed && noteOverlayWarnings(root, globalCfg)) reloadFailed = true;
    if (!reloadFailed) clearConfigReloadWarning(root);
    if (cancelledBeforeStart || cancelRequested(root, ticket.id)) {
      // BRAIN-436: a withdrawn ticket that is also cancelled must still leave the queue (retrying) and publish its
      // cancelled result BEFORE the withdraw marker goes: that marker is what keeps `tryStart` from admitting it.
      const alsoWithdrawn = isWithdrawn(root, ticket.id);
      if (alsoWithdrawn) while (!(await withLock(root, () => dequeueSync(root, ticket.id)))) await sleep(100);
      else await withLock(root, () => dequeueSync(root, ticket.id));
      touchSimArmFor(root, ticket);
      await finalizeQueuedAndExit('cancelled', { forcePublish: alsoWithdrawn });
    }
    if (enriched.pushGate && pushAbandoned()) {
      const stillQueued = await withLock(root, () => listQueue(root).some((t) => t?.id === ticket.id) && dequeueSync(root, ticket.id));
      if (stillQueued) {
        touchSimArmFor(root, ticket);
        await finalizeQueuedAndExit(PUSH_ABANDONED);
      }
    }
    if (isDispatchOnly(globalCfg)) await refuseDispatchOnlyAndExit();
    if (!enriched.exclusive) {
      const budget = checkResourceBudget({ resources: enriched.resources, globalCfg, host: detectResourceCapacity() });
      if (!budget.ok) await refuseQueuedOverBudgetAndExit(budget);
    }
    if (holdPollAt > Date.now()) {
      await sleep(globalCfg.sampleMs);
      continue;
    }
    // tryStart re-reads the config again inside its lock (BRAIN-182): the
    // outer reload above can be superseded by an edit that lands in the gap
    // between this poll's reload and the lock actually being granted. Reuse
    // the same fallback/warning handling so a reload failure inside the lock
    // degrades exactly like one out here.
    started = await tryStart(root, enriched, globalCfg, undefined, undefined, () => {
      globalCfg = reloadGlobalConfig(globalCfg, {
        onError: (err) => {
          reloadFailed = true;
          recordConfigReloadError(root, err);
        },
      });
      return globalCfg;
    });
    // Test seam: lets a test land a cancel between admission and spawn (BRAIN-364).
    await testHoldAt('local-admitted');
    if (started.started) {
      endPushHold();
      break;
    }
    if (started.reason === 'push-hold') {
      if (pushHold.since === null) {
        pushHold.since = Date.now();
        process.stderr.write(`lane run: waiting behind your other push ${started.behind}${started.behindRepo ? ` (${started.behindRepo})` : ''}\n`);
      }
      pushHold.behind = started.behind;
      holdPollAt = Date.now() + PUSH_HOLD_POLL_MS;
    } else {
      endPushHold();
    }
    // BRAIN-436: the withdraw marker is the commit, but the queue file may still be there (the runner's best-effort
    // dequeue failed, or it crashed after the marker). Dequeue it here -- retrying the unlink -- BEFORE publishing, so the
    // published result never contradicts a ticket that is still queued. A cancel that is already pending wins.
    if (started.reason === 'withdrawn' || (started.reason === 'not-head' && started.position === null && isWithdrawn(root, ticket.id))) {
      while (!(await withLock(root, () => dequeueSync(root, ticket.id)))) await sleep(100);
      // read AFTER the dequeue: the retry above can wait, and a cancel landing meanwhile must still win
      const cancelWon = cancelRequested(root, ticket.id);
      touchSimArmFor(root, ticket);
      await finalizeQueuedAndExit(cancelWon ? 'cancelled' : 'withdrawn', { forcePublish: cancelWon });
    }
    if (started.reason === 'not-head' && started.position === null) {
      // Our own ticket is no longer in the queue without ever having
      // started: it was cancelled out from under us (by `lane cancel`,
      // which dequeues + writes the marker itself before this is ever
      // observed). Same finalize-through-publishTerminal fix as the
      // cancelledBeforeStart branch above -- see finalizeQueuedAndExit.
      await finalizeQueuedAndExit('cancelled');
    }
    if (started.reason === 'queue-timeout') {
      // Test-only seam: holds between tryStart recording the expiry and the cancel recheck below, so a test lands a
      // `lane cancel` marker in that exact window (docs/guides/testing.md "Testing hooks", `LANE_BROKER_TEST_HOLD_AT=queue-timeout`).
      await testHoldAt('queue-timeout');
      // BRAIN-320 review fix B: a runner-side `lane cancel` can land between
      // tryStart recording the expiry and this branch running. Re-check the
      // durable cancel marker here -- if a cancel was ALSO requested, it
      // wins: publish 'cancelled', never let the expiry silently overwrite
      // an explicit cancel that arrived after it.
      // BRAIN-320 S1d: tryStart already wrote the durable expiry marker
      // (distinct from a cancel marker) under its own lock before returning
      // this reason -- dequeue and publish the queue-timeout result the same
      // way a queued cancel is finalized, so `remote-exec`'s own kind
      // derivation (reading this ticket's result.json) sees it. The cancel
      // marker is read INSIDE the lock, after the dequeue: waiting for the
      // lock can take a while, and a cancel landing meanwhile must still win.
      const cancelWon = await withLock(root, () => {
        dequeueSync(root, ticket.id);
        return cancelRequested(root, ticket.id);
      });
      const outcome = cancelWon ? 'cancelled' : 'queue-timeout';
      touchSimArmFor(root, ticket);
      await finalizeQueuedAndExit(outcome, { forcePublish: cancelWon });
    }
    const rebindDue = (rebindable || retryWhenBlocked) && globalCfg.remoteRebindIntervalMs > 0 && Date.now() >= nextRebindAt && pushRunners(globalCfg).length > 0;
    // BRAIN-727: a remote-eligible ticket the host's external load leaves no slot for is blocked, whether or not it is the head
    const localBlocked = rebindDue && Boolean(enriched.remote) && externalCpuSlotsFor(root, enriched, globalCfg) === 0;
    if (rebindDue && (rebindable || localBlocked) && (Date.now() >= rebindNotBefore || localBlocked)) {
      nextRebindAt = Date.now() + globalCfg.remoteRebindIntervalMs;
      try {
        await tryRebind(localBlocked, started.localHeldByKey ?? null);
      } catch (err) {
        if (!(err instanceof MigrationInProgressError)) throw err;
        return exitMigrating(err);
      }
    }
    await sleep(queuedPollDelayMs(started, globalCfg.sampleMs));
  }

  enterPhase('running');
  const startedAt = Date.now();
  // the host may have turned dispatch-only since admission (config flip or marker): re-read it at the last moment, release the lease unused
  if (isDispatchOnly(reloadGlobalConfig(globalCfg))) await refuseDispatchOnlyAndExit({ lease: true });
  const localPreparation = fallbackReason !== undefined && declaresTreePreparation(ticket.remote) ? writeLocalPreparation(root, ticket, globalCfg.localTreeLockWaitMs) : null;
  let treeLock = null;
  let releasedLocalPreparation = false;
  async function releaseLocalPreparation() {
    if (!localPreparation || releasedLocalPreparation) return;
    releasedLocalPreparation = true;
    fs.rmSync(localPreparation.ticketDir, { recursive: true, force: true });
    await treeLock?.release();
  }
  if (localPreparation) {
    try {
      // a cancel that lands while waiting for the tree lock spawns nothing: the no-op below is reaped as a cancel before it matters
      treeLock = await acquireTreeLock(localPreparation.treeLockPath, () => cancelledBeforeStart || cancelRequested(root, ticket.id), globalCfg.sampleMs, globalCfg.localTreeLockWaitMs);
    } catch {
      await releaseLocalPreparation();
      await refuseLocalAndExit({ exitCode: LOCAL_SETUP_FAILED_EXIT_CODE, message: `lane: local-setup failed (tree-lock) — infrastructure, not the command\n` }, { lease: true });
    }
  }
  const spawnTicket = localPreparation ? { ...ticket, cmd: treeLock ? localPreparation.cmd : [process.execPath, '-e', ''] } : ticket;
  const [cmd, args] = resolveNicedSpawn({ ...spawnTicket, nice: started.lease.nice ?? ticket.nice }, os.getPriority(), resolveLaneNice(ticket, priorityOf(started.lease), globalCfg));
  // BRAIN-651 L2: the admitted grant (elastic included) caps the whole tree; a remote protocol-2 pipeline is this same child, so deps, setup and command share it
  let executionCpuCores;
  let scopedChild;
  // a runner's `remote-exec` already made this ticket's one tmp dir and put it in our env
  const leaseTmpDir =
    process.env.LANE_BROKER_LOCAL_REASON === 'remote-exec runner'
      ? null
      : createLeaseTmpDir({ root, id: ticket.id, pid: process.pid, start: enriched.supervisorStart });
  try {
    executionCpuCores = resolveExecutionCpuCores(leaseCpuCores(started.lease), ticket.maxExecutionCpuCores);
    scopedChild = spawnInCpuScope(spawn, {
      resolved: cpuLimit,
      leaseId: ticket.id,
      grantCores: executionCpuCores,
      requireQuota: ticket.maxExecutionCpuCores !== undefined,
      cmd,
      args,
      options: {
        cwd: ticket.cwd,
        detached: true,
        stdio: ['ignore', 'pipe', 'pipe'],
        env: childEnv({ ...ticket, priorityAdmitted: started.lease.priorityAdmitted }, process.env, executionCpuCores, started.lease.classEnforcement, leaseTmpDir),
      },
    });
  } catch (err) {
    if (leaseTmpDir) retireLeaseTmpDir(leaseTmpDir, { root, id: ticket.id });
    await releaseLocalPreparation();
    if (!(err instanceof CpuLimitUnavailableError)) throw err;
    await refuseLocalAndExit({ exitCode: LOCAL_REFUSED_EXIT_CODE, message: `lane run: ${err.message}\n` }, { lease: true });
  }
  const { child, unit: cpuScope } = scopedChild;
  const spawnedAt = Date.now();
  // BRAIN-695: memory is measured through the same scope; without one (cpuLimit off, macOS) there is no cgroup to read
  const memoryReader = cpuScope && cpuLimit?.memory?.available === true ? scopeMemoryPeakReader(cpuScope, { pid: child.pid }) : null;
  // the --collect scope vanishes with its last process, so the peak is also read at leader exit and at finalize, not just on heartbeats
  const memoryPeak = scopeMemoryPeakTracker(memoryReader);
  if (ticket.maxExecutionCpuCores !== undefined) started.lease.executionCpuCores = executionCpuCores;

  const logWriter = new CappedLogWriter(ticket.logPath);
  // ticket.forwardOutput (BRAIN-308) is set explicitly by run.js's foreground
  // path, not inferred from our own fd state -- a --detach caller never even
  // connects a pipe here (see run.js), so there is nothing to guess from.
  const forwardOutput = ticket.forwardOutput === true;
  const stdoutForward = forwardOutput ? new ForwardWriter(process.stdout) : null;
  const stderrForward = forwardOutput ? new ForwardWriter(process.stderr) : null;
  const ranOn = ranOnRecord({ transport: ticket.dispatchedAs?.transport ?? 'local', ticket: ticket.dispatchedAs?.ticket ?? ticket.id, runner: ticket.dispatchedAs?.runner, cpuCores: executionCpuCores, memoryBytes: ticket.resources?.memoryBytes });
  logWriter.write(ranOnLine(ranOn));
  stderrForward?.write(ranOnLine(ranOn));
  const stdoutGate = backpressureGate(child.stdout);
  const stderrGate = backpressureGate(child.stderr);
  // BRAIN-431: bytes the command wrote, one of the progress signals the heartbeat watches; the kill itself is opt-in
  const watchdog = new NoProgressWatchdog({
    timeoutMs: ticket.noProgressTimeoutMs ?? globalCfg.noProgressTimeoutMs,
    silenceTimeoutMs: ticket.silenceTimeoutMs ?? globalCfg.silenceTimeoutMs,
  });
  watchdog.start();
  // BRAIN-940: the test seam lets a test use a deadline under the public minimum
  const deadline = new RunDeadline({ ms: Math.min(Number(process.env.LANE_BROKER_TEST_DEADLINE_MS) || Infinity, ticket.deadlineMs || globalCfg.deadlineMs), source: ticket.deadlineSource ?? 'global', enforce: globalCfg.deadlineEnforcement === 'enforce' });
  child.stdout.on('data', (c) => {
    watchdog.noteOutput(c.length);
    deadline.noteOutput('stdout', c);
    const loggedOk = logWriter.write(c);
    const forwardedOk = stdoutForward ? stdoutForward.write(c) : true;
    if (!loggedOk) logWriter.pauseUntilDrain(stdoutGate);
    if (!forwardedOk) stdoutForward.pauseUntilDrain(stdoutGate);
  });
  child.stderr.on('data', (c) => {
    watchdog.noteOutput(c.length);
    deadline.noteOutput('stderr', c);
    const loggedOk = logWriter.write(c);
    const forwardedOk = stderrForward ? stderrForward.write(c) : true;
    if (!loggedOk) logWriter.pauseUntilDrain(stderrGate);
    if (!forwardedOk) stderrForward.pauseUntilDrain(stderrGate);
  });

  // BRAIN-695: an exclusive's deadline runs from this spawn; the test seam lets a test use a deadline under the public minimum
  const exclusiveDeadlineMs = ticket.exclusive === true ? Number(process.env.LANE_BROKER_TEST_EXCLUSIVE_DEADLINE_MS) || ticket.exclusiveDeadlineMs : undefined;
  writeLease(root, {
    ...runningLease(started.lease, { childPgid: child.pid, cpuScopeUnit: cpuScope, startedAt }),
    leader: leaderIdentityOf(child.pid), // in the same write that names the command's group: a supervisor killed right after still leaves an orphan whose leader is provably the lease's
    ...(leaseTmpDir ? { tmpDir: leaseTmpDir } : {}),
    ...(ticket.exclusivePurpose ? { exclusivePurpose: ticket.exclusivePurpose } : {}),
    ...(exclusiveDeadlineMs ? { exclusiveDeadlineAt: startedAt + exclusiveDeadlineMs } : {}),
  });
  await testHoldAt('spawned');

  let finished = false;
  let cancelling = false;
  let deadlineExpired = false;
  let leaderExited = false; // set on 'exit', before stdio drains: a command that ended on its own is never expired by its deadline
  let leaderExitedBeforeCancel = false; // BRAIN-350: a cancel that lands while a finished command drains its output stopped nothing
  let reapComplete = null; // BRAIN-350: the reap's own verdict (every tracked descendant confirmed gone), null until one ran
  // a cancel after the deadline began the kill does not rewrite it: read as a cancel, a runner's shutdown would run the job again
  const deadlineKilled = () => watchdogKill === DEADLINE_EXCEEDED_REASON;
  let watchdogKill = null; // BRAIN-431/576: the watchdog reason (no-progress | silence) that began the reap; the first one wins
  let watchdogLeaderAlive = false; // BRAIN-1421: the leader was still running when the watchdog fired, so the watchdog's own reap is what stopped it (`leaderExited` alone is also set by the watchdog's signal)
  let killPromise = null;

  // BRAIN-419: processes that left the leader's group (setsid/setpgid) are invisible to killGroup, so track the tree.
  const descendants = new DescendantTracker(child.pid, { leaseId: ticket.id });
  descendants.scan();
  const spawnedLease = readLease(root, ticket.id);
  if (spawnedLease) writeLease(root, { ...spawnedLease, descendants: descendants.snapshot(), leader: descendants.leader() ?? spawnedLease.leader ?? null });
  async function killTree(reason) {
    descendants.scan(); // the leader may still be alive: catches anything spawned since the last heartbeat
    const [, result] = await Promise.all([killGroup(child.pid), descendants.reap({ graceMs: cancelGraceMs() })]);
    reapComplete = result.complete === true;
    // an incomplete reap is logged but never wedges the lease: the lease is still released
    writeBrokerLog(root, reapLogLine(ticket.id, result, reason));
    // BRAIN-651 L3: the group and tracked-descendant signals above cannot reach a setsid'd process the tracker lost; stopping the scope can
    stopLeaseCpuScope({ id: ticket.id, cpuScopeUnit: cpuScope }, { log: (line) => writeBrokerLog(root, line) });
  }

  /** BRAIN-431: ONE reap however many things ask (watchdog, cancel marker, signal, leader exit); the first caller's reason is logged. */
  function reap(reason) {
    killPromise ??= killTree(reason);
  }

  const heartbeatMs = Math.min(globalCfg.sampleMs, globalCfg.activeHeartbeatMs ?? globalCfg.sampleMs);
  // BRAIN-425: one observation, shared by the heartbeat and an early sample, so a run shorter than a heartbeat still gets a
  // CPU reading. Never taken on the exit path: reap and lease release must not wait on telemetry.
  function observeLease() {
    let idleMs = 0;
    try {
      const lease = readLease(root, ticket.id);
      if (lease) {
        // ONE process-table read per heartbeat feeds both the descendant record and the CPU/RSS observation
        const rows = descendants.scan();
        // BRAIN-431: the same scan feeds the progress watchdog; its streak is stamped on the lease for status/monitoring
        try {
          idleMs = watchdog.observe(rows ? [child.pid, ...descendants.live(rows)] : null);
        } catch {
          idleMs = 0; // a watchdog failure is an unobserved interval, never an idle one
        }
        const tree = rows ? selectLeaseTree(rows, child.pid, otherLeaseStops(root, ticket.id)) : null;
        const observed = tree?.cores ?? null;
        const observedMemory = tree?.memoryBytes ?? null;
        const cgroupPeak = memoryPeak.sample();
        const now = Date.now();
        const overBudget = overBudgetShadow(lease, { cores: observed, memoryBytes: observedMemory, now, sampleMs: heartbeatMs });
        if (overBudget.line) writeBrokerLog(root, overBudget.line);
        // a gap of more than two heartbeats between good readings ends an overrun streak
        writeLease(root, {
          ...applyHeartbeatObservation(lease, observed, now, observedMemory, 2 * heartbeatMs, {
            intervalCores: watchdog.lastIntervalCores,
            belowFraction: globalCfg.idleCreditBelowFraction,
            hungCores: globalCfg.hungCpuCores,
          }),
          ...(cgroupPeak === null ? {} : { observedCgroupMemoryPeakBytes: Math.max(lease.observedCgroupMemoryPeakBytes ?? 0, cgroupPeak) }),
          ...overBudget.fields,
          heartbeatMs,
          descendants: descendants.snapshot(),
          leader: descendants.leader() ?? lease.leader ?? null,
          noProgressSinceMs: Math.round(idleMs),
          ...(watchdog.lastOutputAt === null ? {} : { lastOutputAt: watchdog.lastOutputAt }),
        });
      }
    } catch {
      // observation is telemetry: nothing in it may take the supervisor down while its child runs
    }
    return idleMs;
  }

  /** BRAIN-431: opt-in kill once the idle streak reaches the timeout; never after a cancel or another reap has begun. */
  function enforceWatchdogs(idleMs) {
    if (killPromise || cancelling) return;
    // BRAIN-576: silence is checked off the output stamp alone, so it fires even when CPU makes the run look alive
    const reason = watchdog.shouldKill(idleMs) ? NO_PROGRESS_REASON : watchdog.shouldKillSilent() ? SILENCE_REASON : null;
    if (!reason) return;
    watchdogKill = reason;
    watchdogLeaderAlive = !leaderExited;
    reap(reason);
  }
  /** BRAIN-695: the exclusive's deadline ends the run through the same reap as a cancel; an explicit cancel that landed first keeps its 130. */
  const exclusiveDeadlineTimer = exclusiveDeadlineMs
    ? setTimeout(() => {
        if (finished || leaderExited || cancelling || killPromise || cancelRequested(root, ticket.id)) return;
        deadlineExpired = true;
        reap(EXCLUSIVE_DEADLINE_REASON);
      }, Math.max(0, startedAt + exclusiveDeadlineMs - Date.now())) // from the recorded start, not from after the initial scan
    : null;
  // an exclusive run is ended by the deadline it had to name, never by the default
  if (!exclusiveDeadlineMs) deadline.arm(spawnedAt, () => {
    if (finished || leaderExited || cancelling || killPromise || cancelRequested(root, ticket.id)) return;
    watchdogKill = DEADLINE_EXCEEDED_REASON;
    watchdogLeaderAlive = true;
    reap(watchdogKill);
  });
  const earlySample = setTimeout(() => {
    if (!finished) observeLease();
  }, Math.min(EARLY_SAMPLE_MS, heartbeatMs));

  const heartbeat = setInterval(() => {
    if (finished) return;
    enforceWatchdogs(observeLease());
    // Codex pre-merge BLOCKER #1: the marker must survive until AFTER the
    // terminal write below decides on it -- clearing it here (as this used
    // to, the instant it was observed) let a child that exits 0 on TERM
    // race ahead of `finalizeAndExit`'s own check and publish green.
    if (!cancelling && !deadlineKilled() && cancelRequested(root, ticket.id)) {
      cancelling = true;
      reap();
    }
  }, heartbeatMs);

  const onCancelSignal = () => {
    if (!cancelling && !finished && !deadlineKilled()) {
      cancelling = true;
      reap();
    }
  };
  process.on('SIGTERM', onCancelSignal);
  process.on('SIGINT', onCancelSignal);
  // BRAIN-364: no `await` runs between the queue loop's successful `break` and here, so a cancel that landed during admission
  // (`cancelledBeforeStart` from a signal, or the marker) is seen exactly once, now, and handled like any cancel of a
  // running child: reaped, then finalized as 130 by finalizeAndExit. Without it a fast child published success.
  if (cancelledBeforeStart || cancelRequested(root, ticket.id)) {
    cancelling = true;
    reap();
  }

  async function finalizeAndExit(result, exitCode) {
    enterPhase('finalize');
    finished = true;
    memoryPeak.sample(); // before any scope stop
    clearInterval(heartbeat);
    clearTimeout(earlySample);
    clearTimeout(exclusiveDeadlineTimer);
    deadline.disarm();
    // killGroup must be awaited on every path: if the group leader exited
    // but a TERM-resistant descendant is still alive, we must not write the
    // result / release the lease until the whole group is confirmed gone.
    if (killPromise) await killPromise;
    // read before the release removes the dir: a failed deps or setup stage never ran the command
    const commandSkipped = localPreparation !== null && readPhase(localPreparation.ticketDir) !== 'command';
    await releaseLocalPreparation();
    // BRAIN-349: a cancelled run is 'cancelled' (exit 130) whatever the child
    // itself exited with -- a child that traps TERM and exits 0 must not read
    // as success. Same shape as the remote-cancel result (remoteCancelledResult).
    if (deadlineExpired) {
      // a command that traps TERM and exits 0 still did not finish inside its window; a cancel after expiry does not rewrite it
      result = { ...result, exit: EXCLUSIVE_DEADLINE_EXIT, signal: null, reason: EXCLUSIVE_DEADLINE_REASON, exclusiveDeadlineExpired: true, exclusiveDeadlineMs };
      const message = exclusiveDeadlineExpiredMessage(exclusiveDeadlineMs);
      logWriter.write(message);
      stderrForward?.write(message);
      exitCode = EXCLUSIVE_DEADLINE_EXIT;
    } else if (cancelling) {
      // BRAIN-350 `stopProven`: this cancel is what ended the command and the reap confirmed every tracked process gone. A runner
      // turns only such a result into its `runner-shutdown` proof, which lets the submitter run the job again elsewhere.
      const stopProven = !leaderExitedBeforeCancel && reapComplete === true;
      result = withSupersession(root, ticket.id, { ...result, exit: 130, signal: null, cancelled: true, ...(stopProven ? { stopProven: true } : {}) });
      exitCode = 130;
    } else if (watchdogKill) {
      // BRAIN-431: the kill's own signal is not the story; it is `timeout`'s 124, with the window that elapsed
      const silent = watchdogKill === SILENCE_REASON;
      // BRAIN-1421: same proof as a cancel, so a runner does not park its record waiting on a run the watchdog already stopped
      const stopProven = watchdogLeaderAlive && reapComplete === true;
      const { fields, message } = watchdogKill === DEADLINE_EXCEEDED_REASON ? deadline.settlement()
        : silent ? { fields: { silenceTimeoutMs: watchdog.silenceTimeoutMs }, message: silenceMessage(watchdog.silenceTimeoutMs) }
          : { fields: { noProgressTimeoutMs: watchdog.timeoutMs }, message: noProgressMessage(watchdog.timeoutMs) };
      result = { ...result, exit: NO_PROGRESS_EXIT, signal: null, reason: watchdogKill, ...(stopProven ? { stopProven: true } : {}), ...fields };
      logWriter.write(message);
      stderrForward?.write(message);
    }
    await logWriter.finish();
    // Flush the forward pipes before exiting (BRAIN-308) -- process.exit()
    // below can otherwise drop the async tail of a macOS pipe write. Skipped
    // once a writer has failed (dead caller): draining a pipe nobody is
    // reading would just wait out its own bounded timeout for nothing.
    if (stdoutForward) await stdoutForward.drain();
    if (stderrForward) await stderrForward.drain();
    if (leaseTmpDir) retireLeaseTmpDir(leaseTmpDir, { root, id: ticket.id });
    // Test seam: lets a test land a `lane cancel` after the child ended, before the result is written (BRAIN-364).
    await testHoldAt('local-finalize');

    // BRAIN-319 P2 (Codex re-review): `writeResult` only WRITES -- no
    // `process.exit` in here. The old `writeAndExit` called `process.exit`
    // from INSIDE the `publishTerminal` writer below, which runs inside ONE
    // `withLock` transaction -- `process.exit()` terminates the process
    // before that transaction's own `finally` (mutex release) ever runs, and
    // before `publishTerminal` itself gets to `removeAttempt`. A completed
    // fallback run then left both the global lock AND its attempt record
    // stale, so a later `lane cancel` could "reconcile" an orphaned-looking
    // attempt that was actually already done, and overwrite its result.
    // Exactly the shape `publishAndExit` (above, in `runRemoteAttempt`)
    // already gets right: write, let `publishTerminal` return (mutex
    // released, attempt removed), THEN exit.
    const writeResult = (finalResult) => {
      // BRAIN-360: an elastic lease's grant rides on the result (a runner relays it to its submitter)
      if (started.lease.grantedCpuCores !== undefined) finalResult = { ...finalResult, grantedCpuCores: started.lease.grantedCpuCores };
      if (ticket.maxExecutionCpuCores !== undefined) finalResult = { ...finalResult, executionCpuCores };
      // BRAIN-361: what the lease actually used, from the last heartbeat's lease file (absent when no
      // heartbeat ever observed it); additive, and relayed by a runner to its submitter like the grant.
      const finalLease = readLease(root, ticket.id);
      const observedCpu = summarizeObservedCpu(finalLease?.observedCpuStats);
      if (observedCpu) finalResult = { ...finalResult, observedCpu };
      const rssPeak = sanitizeRssPeak(finalLease?.observedRssPeakBytes);
      if (rssPeak !== undefined) finalResult = { ...finalResult, observedRssPeakBytes: rssPeak };
      const leasePeak = sanitizeRssPeak(finalLease?.observedCgroupMemoryPeakBytes);
      const exitPeak = memoryPeak.sample();
      const cgroupPeak = leasePeak === undefined ? (exitPeak ?? undefined) : Math.max(leasePeak, exitPeak ?? 0);
      if (cgroupPeak !== undefined) finalResult = { ...finalResult, observedCgroupMemoryPeakBytes: cgroupPeak };
      const cpuSeconds = integratedCpuSeconds(finalLease?.observedCpuStats, startedAt, finalResult.endedAt);
      if (cpuSeconds !== undefined) finalResult = { ...finalResult, cpuSeconds };
      // BRAIN-431: the longest stretch with no output and no CPU, whether or not the opt-in kill is on (monitoring reads it)
      finalResult = { ...finalResult, maxNoProgressMs: Math.round(watchdog.maxIdleMs), ranOn, ...pushHoldFields() };
      // BRAIN-549: settled before the result is published, so a caller that reads history once `lane run` returns finds the row
      const { contentKey, treeClean } = settleRun(ticket);
      atomicWriteJson(ticket.resultPath, finalResult);
      appendHistory(root, historyRow({ ...ticket, treeClean, ...(commandSkipped ? { argv: undefined, receiptRepo: undefined } : {}) }, finalResult, { fallbackReason, lease: started.lease, contentKey, contentKeyVerified: contentKey !== null }));
      removeLease(root, ticket.id); // release always comes last
      touchSimArmFor(root, ticket); // after the release: the arm stamp's I/O never delays freeing the lease
      // Cleanup only, AFTER the terminal write above -- never before (BLOCKER #1).
      clearTicketMarkers(root, ticket.id);
    };

    // BRAIN-319 T3b-2: this ticket started life as a remote attempt that fell
    // back to local (`attemptGeneration` non-null) -- go through the SAME
    // one terminal writer every remote-side path uses, so the attempt
    // record is removed once this local run's outcome is actually published.
    // BRAIN-364: the outcome follows `cancelling` (folded into `result`/
    // `exitCode` above), exactly as on the plain local path -- NOT
    // `publishTerminal`'s own `cancelled` flag, which is true for a cancel
    // that landed after the child had already ended and was never acted on.
    if (attemptGeneration !== null) {
      const published = await publishTerminal(root, ticket.id, attemptGeneration, () => {
        if (cancelling) {
          writeResult(withSupersession(root, ticket.id, { ...remoteCancelledResult(enriched.id, startedAt), executor: 'local' }));
        } else {
          writeResult({ ...result, executor: 'local', fallbackReason });
        }
      });
      if (published.alreadyPublished) {
        // Another publisher settled this attempt first; its result stands. This lease is still ours to release.
        removeLease(root, ticket.id);
        touchSimArmFor(root, ticket);
        clearTicketMarkers(root, ticket.id);
        process.exit(exitCode);
        return;
      }
      if (published.ok) {
        process.exit(exitCode);
        return;
      }
      // Generation mismatch: unreachable today (this supervisor is the sole
      // writer of its own attempt record past the fallback), but a real
      // local result must never be silently dropped -- write it directly.
    }
    writeResult(result);
    process.exit(exitCode);
  }

  child.on('error', (err) => {
    if (finished) return;
    const endedAt = Date.now();
    finalizeAndExit(
      { id: ticket.id, exit: 1, signal: null, startedAt, endedAt, waitedMs: startedAt - enriched.createdAt || 0, error: err.message },
      1,
    ).catch(dieOfSupervisorError);
  });

  // Listen on 'close' rather than 'exit': 'close' fires only after stdio is
  // fully drained, so a chatty child's buffered tail is never lost.
  child.on('close', (code, signal) => {
    if (finished) return;
    const endedAt = Date.now();
    const result = {
      id: ticket.id,
      exit: code,
      signal,
      startedAt,
      endedAt,
      waitedMs: startedAt - enriched.createdAt || 0, cpuScoped: Boolean(cpuScope),
    };
    if (groupReaped) result.reason = GROUP_REAPED_REASON;
    finalizeAndExit(result, 0).catch(dieOfSupervisorError);
  });

  // ROG-2181 T1b: a leader that exits on its own can leave descendants running unleased once the lease is
  // released. 'close' cannot be the trigger: a survivor holding the stdio pipes delays it until the survivor is
  // gone. So reap on 'exit'; finalizeAndExit awaits killPromise before the result is written or the lease released.
  let groupReaped = false;
  child.on('exit', () => {
    leaderExited = true;
    if (!cancelling) leaderExitedBeforeCancel = true;
    memoryPeak.sample(); // first, while the scope still exists
    if (finished || cancelling || watchdogKill) return;
    if (!isGroupAlive(child.pid) && !hasLiveMembers(descendants)) return;
    groupReaped = true;
    reap();
  });
}

export { CappedLogWriter, LOG_CAP_BYTES, recordConfigReloadError, clearConfigReloadWarning, noteOverlayWarnings };

// Guard so this module can be imported (e.g. by tests exercising
// CappedLogWriter directly) without running the supervisor for real; it only
// runs when invoked as the entrypoint, as run.js spawns it (`node supervisor.js`).
if (import.meta.url === pathToFileURL(process.argv[1] || '').href) {
  process.on('uncaughtException', dieOfSupervisorError);
  process.on('unhandledRejection', dieOfSupervisorError);
  main().catch(dieOfSupervisorError);
}

/** The lease once its child is running. `cpuScopeUnit` (BRAIN-651 L2) is recorded only when the child was wrapped, so L3 can stop that scope. */
export function runningLease(lease, { childPgid, cpuScopeUnit, startedAt }) {
  return { ...lease, childPgid, ...(cpuScopeUnit ? { cpuScopeUnit } : {}), heartbeatAt: Date.now(), startedAt };
}

/** Other held leases' supervisor pids and child groups, so a nested `lane run` is not observed twice (BRAIN-353). */
function otherLeaseStops(root, ownId) {
  const stopPids = new Set();
  const stopPgids = new Set();
  try {
    for (const l of listLeases(root)) {
      if (l.id === ownId) continue;
      if (Number.isFinite(l.supervisorPid)) stopPids.add(l.supervisorPid);
      if (Number.isFinite(l.childPgid)) stopPgids.add(l.childPgid);
    }
  } catch {
    // never let a lease-listing failure break the heartbeat: observe without stops
  }
  return { stopPids, stopPgids };
}
