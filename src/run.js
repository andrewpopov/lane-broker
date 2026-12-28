import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { supervisorNodeFlags } from './supervisor-node-flags.js';
import { spawn, execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { ensureStateDirs, writeReleasedMarkerFile, withLock, paths, stateHome, readJsonSafe, appendHistory, LockTimeoutError, MigrationInProgressError, assertNotMigrating, isUuid, canonicalTicketId } from './state.js';
import { classTransportMismatch } from './classes.js';
import { remoteExcludePreflight } from './remote-exclude.js';
import { MIN_CPU_GRANT_CORES } from './cpu-limit.js';
import { resolveTicketConfig, reloadGlobalConfig, isDispatchOnly, pullConfigured, resolvePriority, assertHostConfigHookless, ConfigError, CONFIG_FROM_ENV, deadlineProblem, resolveDeadline } from './config.js';
import { isPidAlive, readLease, LEASE_STATE, NOT_FOUND_GRACE_MS } from './lease.js';
import { listQueue } from './scheduler.js';
import { writePending } from './pending.js';
import { DISPATCH_KEY_HELD_ELSEWHERE_EXIT, dispatchKeyPullRefusal, heldTicketLine, isDispatchKey, liveHolder } from './dispatch-key.js';
import { aliasShadow, lookupTicketByKey } from './ticket-by-key.js';
import { PLACEMENT_MISMATCH_SQLSTATE, PLACEMENT_REFUSED_EXIT, PLACEMENT_UNREACHABLE_EXIT, PLACEMENT_USAGE_EXIT, PlacementUsageError, adoptsPlacement, canonicalPlacement, canonicalRunTags, hostPinTags, placementKeyOfView, placementPullRefusal, placementRefusal, resolvedPlacement } from './placement.js';
import { timeoutBudget } from './run-budget.js';
import { QUEUE_CONNECT_TIMEOUT_MS, QUEUE_PROBE, QUEUE_QUERY_TIMEOUT_MS } from './queue-client.js';
import { peekLedger } from './pull-ledger.js';
import { enqueueAckFile } from './pull-enqueue.js';
import { DUPLICATE_SUBMISSION_EXIT, readAttempt } from './attempts.js';
import { waitCommand } from './wait.js';
import { stampPriorityOrigin } from './priority-clock.js';
import { isValidGroupId } from './priority.js';
import { NO_RUNNER_EXIT_CODE, detectResourceCapacity, leaseResources, resolveTicketResources, capUnapprovedCpu, checkResourceBudget, localSimRefusal, dispatchOnlyRefusal, locallyRefusedNow } from './resources.js';
import { hostOnlyPaths, hostPathsRefusal } from './host-paths.js';
import { acceptedLocalReason, LOCAL_REASON_CATEGORIES, localReasonRefusal } from './local-reason.js';
import { argvFingerprint } from './cpu-estimates.js';
import { readHistoryRows } from './suggest.js';
import { learnsMemory, rightSizedCpuCores } from './right-size.js';
import { scrubbedGitEnv } from './remote-manifest.js';
import { repoName, originUrlOf } from './repo-name.js';
import { hostLaneDeadline } from './run-deadline.js';
import { isExclusive, oversizedWeight, oversizedWeightMessage, EXCLUSIVE_PURPOSES, exclusiveDeadlineProblem } from './exclusive.js';
import { parseScrubCommandEnv, scrubCommandEnv, SCRUB_COMMAND_ENV_VAR } from './scrub-command-env.js';
import { checkRunnable, effectiveRequiresTags } from './run-tags.js';
import { configIdentityOf, contentState, decideReuse, gitRevParse, gitTreeAndRoot } from './result-cache.js';
export { gitRevParse };
import { detectPushGate, isSuperseded, PUSH_GATE_LANE } from './push-gate.js';
import { receiptArgvFor, receiptRepoOf, sameWords } from './receipt.js';

const SUPERVISOR_EXIT_WAIT_MS = 2000;
const supervisorPath = fileURLToPath(new URL('./supervisor.js', import.meta.url));

export function parseDuration(spec) {
  const m = String(spec).trim().match(/^(\d+(?:\.\d+)?)(ms|s|m|h)?$/);
  if (!m) throw new Error(`invalid duration "${spec}" (expected e.g. 30s, 5m, 500ms)`);
  const n = Number(m[1]);
  const unit = m[2] || 's';
  const mult = { ms: 1, s: 1000, m: 60_000, h: 3_600_000 }[unit];
  return n * mult;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Whether this machine submitted (or has any record of) the ticket: reads only. */
const heldLocally = (root, id) => readAttempt(root, id) !== null || fs.existsSync(path.join(paths(root).results, `${id}.json`)) || peekLedger(root, id) !== null;

// a zero or tiny --timeout never reaches pg as a zero (no deadline) or a few milliseconds
const KEYED_ENQUEUE_POLL_MS = 100;
const KEYED_ENQUEUE_CAP_MS = 60_000;

/**
 * PKG-438: waits for what the keyed supervisor's enqueue came to. The supervisor writes the queue-chosen ticket id to a durable ack file before anything
 * is published, so a ticket that finishes at once still tells us its id. Returns `{id}` (print it), or `{exitCode, note, held?}`: a refusal's exit, 73 when
 * the winner is a ticket this machine did not submit, 1 when the supervisor ended without an answer, 75 when the deadline passed (`--timeout`, else a fixed cap).
 */
export async function awaitKeyedEnqueue({ root, id, resultPath, supervisorEnded, timeoutMs, keyed = true, now = Date.now }) {
  let ended = null;
  supervisorEnded.then((how) => { ended = how ?? {}; });
  const deadline = now() + (timeoutMs ?? KEYED_ENQUEUE_CAP_MS);
  for (;;) {
    // the result is read before the ack: the ack is always written first, so a published result implies an ack that is already there
    const published = readJsonSafe(resultPath);
    const ack = readJsonSafe(enqueueAckFile(root, id));
    if (ack?.ticketId === id) return { id };
    if (ack?.ticketId) {
      return heldLocally(root, ack.ticketId) ? { id: ack.ticketId } : { exitCode: DISPATCH_KEY_HELD_ELSEWHERE_EXIT, held: { id: ack.ticketId, state: ack.state, host: ack.host }, note: `dispatch key is held by ticket ${ack.ticketId}, which this machine did not submit` };
    }
    if (published !== null) return { exitCode: Number.isInteger(published.exit) ? published.exit : 1, note: published.error ?? `${id} ended (exit ${published.exit}) before it was queued` };
    // a duplicate supervisor (exit 78) is the same submission arriving twice: the original one is followed through its ack, refusal or the deadline
    if (ended !== null && ended.code !== DUPLICATE_SUBMISSION_EXIT) return { exitCode: 1, note: `the supervisor of ${id} ended before the queue answered the enqueue` };
    // the read above was the last one at or after the deadline, so an answer that was there on time is never discarded
    const remaining = deadline - now();
    if (remaining <= 0) return { exitCode: 75, timedOut: true, note: `the queue had not answered the enqueue of ${id} within the time left (${timeoutMs ?? KEYED_ENQUEUE_CAP_MS}ms); not failed, ${keyed ? 'retry the same key' : `follow it with: lane wait ${id}`}` };
    await sleep(Math.min(KEYED_ENQUEUE_POLL_MS, remaining));
  }
}

/** Await a readable stream reaching 'end'/'close'. Bounded by IDLE time, not total time: a stream that never ends
 *  (shouldn't happen -- the supervisor has already exited by the time this is called) can't hang `lane run` forever
 *  (BRAIN-308), but one still delivering bytes -- a big tail, a slow reader, a loaded machine -- is never cut off
 *  with output unread in the pipe (BRAIN-453). Only time spent readable and flowing counts as idle: a stream paused by
 *  its destination's backpressure is waiting on the consumer, not quiet. */
export function waitForStreamEnd(stream, idleMs = 2000) {
  if (!stream || stream.readableEnded || stream.destroyed) return Promise.resolve();
  return new Promise((resolve) => {
    const tickMs = Math.max(1, Math.min(50, Math.floor(idleMs / 4)));
    let idle = 0;
    let last = Date.now();
    const done = () => {
      clearInterval(ticker);
      stream.off('data', onData);
      resolve();
    };
    const onData = () => {
      idle = 0;
    };
    const ticker = setInterval(() => {
      const now = Date.now();
      if (stream.readableFlowing === true && stream.readableLength === 0) idle += now - last;
      last = now;
      if (idle >= idleMs) done();
    }, tickMs);
    stream.on('data', onData);
    stream.once('end', done);
    stream.once('close', done);
    stream.once('error', done);
  });
}

/** BRAIN-552: the approval a parsed committed `.lane-broker.json` gives `lane`. An explicit lane with no cpuCores claims its weight, as resolveTicketResources does. */
function laneApprovalFrom(committed, lane) {
  const declared = committed?.lanes && Object.prototype.hasOwnProperty.call(committed.lanes, lane) ? committed.lanes[lane] : null;
  if (declared === null || typeof declared !== 'object') return { ceiling: null, reason: `lane "${lane}" is not declared in the committed .lane-broker.json` };
  const ceiling = declared.cpuCores ?? declared.weight;
  return Number.isFinite(ceiling) ? { ceiling, reason: `the committed .lane-broker.json declares lane "${lane}" at cpu ${ceiling}` } : { ceiling: null, reason: `lane "${lane}" declares no cpu in the committed .lane-broker.json` };
}

/**
 * BRAIN-552: the cpuCores `lane` declares under `lanes` in the COMMITTED `.lane-broker.json`, or why it is not approved. When the config
 * came from the default branch (BRAIN-713) that text is the committed one; otherwise `git show HEAD:` (never the working tree).
 */
function committedLaneApproval(checkoutRoot, lane, configSource) {
  if (configSource.from === 'default-branch') return laneApprovalFrom(JSON.parse(configSource.text), lane);
  if (!checkoutRoot) return { ceiling: null, reason: 'there is no git checkout' };
  let committed;
  try {
    committed = JSON.parse(
      execFileSync('git', ['show', 'HEAD:.lane-broker.json'], { cwd: checkoutRoot, encoding: 'utf8', env: scrubbedGitEnv(), stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 }),
    );
  } catch {
    return { ceiling: null, reason: 'there is no committed .lane-broker.json' };
  }
  return laneApprovalFrom(committed, lane);
}

/** git's toplevel is realpath'd, so the fingerprint's cwd must be too; a vanished cwd keeps its given path. */
function realpathOr(dir) {
  try {
    return fs.realpathSync(dir);
  } catch {
    return dir;
  }
}

function resolveWorktreeRoot(cwd) {
  return gitRevParse(cwd, '--show-toplevel');
}

const HISTORY_COMMAND_MAX = 300;
/** BRAIN-700: the `lane run` exit when byte-identical content already failed (docs/reference/result-cache.md "Known-red refusal"). */
const REFUSED_KNOWN_RED_EXIT = 79;
const RETRY_REASON_MAX = 200;

/** BRAIN-752: a non-push-gate lane this machine runs by its own config (not a runner's intake, not a dispatch) is stamped. */
function configLocalStamp(resolved, { remoteEligible, runnerIntake }) {
  if (resolved.remote === true || remoteEligible || runnerIntake || PUSH_GATE_LANE.test(resolved.lane)) return {};
  const text = resolved.localReason;
  return { configLocal: true, ...(text ? { configLocalReason: text } : {}), configLocalAccepted: text ? acceptedLocalReason(text) : false };
}

function warnConfigLocal(lane, stamp) {
  if (!stamp.configLocal || stamp.configLocalAccepted) return;
  const declared = stamp.configLocalReason ? `declared localReason "${stamp.configLocalReason}" names no need for this machine` : 'it declares no localReason';
  process.stderr.write(
    `lane: warning: lane ${lane} runs on this machine by config and ${declared}. Set remote: true with remoteSetup/remoteDeps, or declare a localReason naming one of: ${LOCAL_REASON_CATEGORIES.map((c) => c.label).join('; ')}.\n`,
  );
}

/** Why a run of a remote-capable lane (`remote: true`) is executing locally,
 *  decided at ticket creation. A remote attempt that later falls back is
 *  recorded by the supervisor as `fallback:<reason>` instead. */
function localReasonFor(resolved, eligible, forced, exclusive) {
  if (resolved.remote !== true || eligible) return undefined;
  if (exclusive) return 'exclusive';
  if (forced) return forced;
  return 'not-eligible';
}

/** BRAIN-547: `--local`/`LANE_BROKER_LOCAL=1` on a lane that would otherwise go remote is honoured only with a
 *  reason (`--local-reason` / `LANE_BROKER_LOCAL_REASON`, either implies local). Returns how local was forced
 *  (`forced-flag` | `forced-env`, undefined when it was not, or was ignored with a stderr line) and the reason text. */
function resolveForcedLocal({ local, localReason, lane, remoteCapable }) {
  const envReason = (process.env.LANE_BROKER_LOCAL_REASON ?? '').trim();
  const flagReason = (localReason ?? '').trim();
  const text = flagReason || envReason || undefined;
  const origin = local || flagReason ? 'forced-flag' : text || process.env.LANE_BROKER_LOCAL === '1' ? 'forced-env' : undefined;
  if (!origin) return {};
  if (text || !remoteCapable) return { forced: origin, text };
  process.stderr.write(
    `lane: --local ignored for remote-eligible lane ${lane}: pass --local-reason "<why>" if this command needs this machine (ssh, gh, lane, paths outside the worktree)\n`,
  );
  return {};
}

function refuseDispatchOnly(lane, details) {
  const refusal = dispatchOnlyRefusal(lane, details);
  process.stderr.write(refusal.message);
  return { exitCode: refusal.exitCode };
}

function fmtAgo(ms) {
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  return `${m}m${s % 60}s`;
}

/** Format a finished command's result the same way at every call site that
 *  reads one, instead of repeating the signal/exit branch three times. */
/** BRAIN-731: leave a timed-out push gate queued for `lane wait`, unless its result landed first. True when it did. */
export async function releaseUnlessSettled(root, id, resultPath) {
  return withLock(root, () => {
    if (readJsonSafe(resultPath)) return true;
    writeReleasedMarkerFile(root, id);
    return false;
  });
}

function resultExit(prefix, result) {
  if (isSuperseded(result)) {
    process.stderr.write(`${prefix}: superseded by ${result.supersededBy}\n`);
    return 130;
  }
  if (result.signal) {
    process.stderr.write(`${prefix}: command terminated by signal ${result.signal}\n`);
    return 1;
  }
  return result.exit ?? 1;
}

/**
 * Precisely name where a still-not-finished lane sits at timeout: queued at
 * a known position, or running since a known time — never the vague "queued
 * or running" that reads as "it's running somewhere" regardless of which.
 *
 * Neither the lease nor the queue is guaranteed to have the id the instant
 * the `--timeout` deadline fires: the supervisor may not have finished
 * enqueueing yet (measured ~200ms after spawn, easily inside a short
 * --timeout), or the id may be sitting in the publication gap `tryStart`
 * (scheduler.js) leaves between dequeuing the queue record and writing the
 * lease. Re-check over NOT_FOUND_GRACE_MS (shared with `lane wait`, see
 * src/lease.js) before concluding "could not be determined" — prefer any
 * positive finding, and keep re-reading the result file too, since a command
 * that finishes and gets reaped during the grace must be reported as
 * finished, not as indeterminate. This is the price of a determinate answer
 * on an already-abnormal path: a `lane run --timeout 300ms` against a lane
 * that genuinely never appears can now take up to ~3.3s to return instead of
 * ~0.3s, bounded and only on this path.
 */
async function describeLaneState(root, id, resultPath) {
  const graceDeadline = Date.now() + NOT_FOUND_GRACE_MS;
  for (;;) {
    const result = readJsonSafe(resultPath);
    if (result) return { finished: true, result };

    const lease = readLease(root, id);
    if (lease && (lease.state === LEASE_STATE.RUNNING || lease.state === LEASE_STATE.ORPHANED)) {
      const startedAgo = lease.startedAt ? fmtAgo(Date.now() - lease.startedAt) : 'an unknown time';
      return { finished: false, text: `${id} is RUNNING (started ${startedAgo} ago); next: lane wait ${id} | lane cancel ${id}` };
    }

    const queue = listQueue(root);
    const idx = queue.findIndex((t) => t.id === id);
    if (idx !== -1) {
      return { finished: false, text: `${id} REMAINS QUEUED at position ${idx + 1} of ${queue.length}; next: lane wait ${id} | lane cancel ${id}` };
    }

    if (Date.now() >= graceDeadline) {
      return { finished: false, text: `${id} status could not be determined; next: lane wait ${id} | lane cancel ${id}` };
    }
    await sleep(50);
  }
}

/** BRAIN-675: the floor a remote header carries. A declared floor that equals the claim is fixed intent, not "no floor". */
export function remoteMinCpuCores(resources, declaredMinCpuCores) {
  if (resources.minCpuCores !== undefined) return resources.minCpuCores;
  return Number.isFinite(declaredMinCpuCores) && declaredMinCpuCores > 0 ? resources.cpuCores : undefined;
}

function refuseForMigration(err) {
  process.stderr.write(`lane run: ${err.message}; try again once \`lane migrate-scheduler\` has finished\n`);
  return { exitCode: 75 };
}

/**
 * `lane run`. Returns { exitCode } — callers (the bin entrypoint) set
 * process.exitCode from it rather than calling process.exit directly, so
 * tests can invoke this in-process.
 */
export async function runCommand({
  repo,
  lane,
  weightOverride,
  cpuOverride,
  minCpuOverride,
  maxExecutionCpuCoresOverride,
  memoryOverride,
  noProgressTimeoutOverride,
  silenceTimeoutOverride,
  // BRAIN-940: `--deadline` (raw text, validated here); the lane's `deadlineMs` and the global are the other ways in
  deadline: deadlineOverride,
  // BRAIN-940: set only by a runner: the submitter's header deadline, null when it sent none
  submittedDeadline,
  // BRAIN-403: `--exclusive`; the lane config's `exclusive` is the other way in
  exclusive: exclusiveOverride,
  // BRAIN-695: `--exclusive-purpose` / `--exclusive-deadline` (raw text, validated here); the lane config's keys are the other way in
  exclusivePurpose: exclusivePurposeOverride,
  exclusiveDeadline: exclusiveDeadlineOverride,
  // BRAIN-549: `--no-cache` (env LANE_BROKER_NO_CACHE=1 is the other way): run even when a cached pass exists
  // PKG-468: `--tag <t>` / `--runner <name>` (= `--tag host:<name>`): tags this one ticket requires of a runner, on top of the lane's `requiresTags`
  runTags,
  noCache,
  // BRAIN-700: `--no-reuse` (answer nothing from history) and `--retry "<why>"` (env LANE_BROKER_RETRY_REASON): re-run content that already failed
  noReuse,
  retryReason: retryReasonFlag,
  detach,
  timeoutMs,
  allowLocalSim,
  // BRAIN-320 S1d: opt-in queue timeout (relative ms) for a runner-side
  // pipeline ticket -- `lane remote-exec` passes this from the exec
  // header's `queueTimeoutMs` field (itself only present when the CLIENT
  // machine's global config set `remoteQueueTimeoutMs`, I6). Stamped into
  // an ABSOLUTE `ticket.startDeadline` at ticket-creation time below, so
  // `scheduler.js`'s `tryStart` can compare it against `Date.now()` under
  // its own lock without re-deriving "relative to when" itself. A plain
  // `lane run` never passes this, so `ticket.startDeadline` stays absent
  // and the whole S1d expiry path is a no-op for every other caller (I6).
  startDeadlineMs,
  // BRAIN-319 T3b-1: force this run local even when the lane opts into
  // `remote: true` and runners are configured. Mirrored by the
  // LANE_BROKER_LOCAL=1 env var below (bin/lane.js's `--local` flag sets
  // this option; the env var lets a nested/scripted caller force it too).
  local,
  // BRAIN-547: why `local` is needed (`--local-reason`); mirrored by LANE_BROKER_LOCAL_REASON. Without one, a remote-eligible lane ignores `local`.
  localReason: localReasonOpt,
  // BRAIN-380: the raw `--priority` value (validated here, exit 64), or the tier a caller that must
  // not read this process's env pins (`lane remote-exec` passes 'medium').
  priority: priorityOverride,
  // BRAIN-894: shards of one job share one slot of the per-repo high cap (validated here, exit 64).
  group,
  // BRAIN-380 §6: wait a submitter already accrued (`lane remote-exec` only; validated there). The origin is anchored
  // on THIS host's priority clock, minus that wait, so the other host's wall clock never enters.
  priorityAccruedMs = 0,
  // BRAIN-321: what a remote SUBMITTER resolved (`{laneClass, classEnforcement}`, `lane remote-exec` only). This runner re-resolves the
  // lane from its own snapshot and refuses when that is laxer, so a changed or gitignored `.lane-broker.json` never runs unenforced.
  expectClass,
  cwd = process.cwd(),
  cmd,
  log,
  spawnSupervisor = spawn,
  // BRAIN-319 (`lane remote-exec`): resolve `.lane-broker.json` from a
  // gitless snapshot work dir without walking above it — see
  // findRepoConfigPath's own doc comment in config.js.
  configRoot,
  // BRAIN-319 T3 (C7): pin the resolved lease key's repo identity to this
  // exact value regardless of what `.git` may exist under `cwd` — see
  // resolveTicketConfig's own doc comment in config.js.
  repoIdentityOverride,
  // BRAIN-319: let a caller that already generated and durably recorded a
  // ticket id (`lane remote-exec`'s remote-id file, written before the
  // child can start) use that same id here, instead of one generated fresh
  // inside this function that the caller could never have learned in time.
  idOverride,
  // BRAIN-321: `lane run --detach --id <id>`: a client-supplied ticket id, so a retried submission is idempotent
  // (the broker's enqueue returns the existing ticket for an id it already knows). Same use as idOverride below.
  ticketId,
  // PKG-438: `lane run --dispatch-key <key>`: a caller-supplied idempotency key (raw text, validated here, exit 64). A key the queue already holds is that ticket, whatever id this call would have made.
  dispatchKey,
  // PKG-438: `lane run --json` prints a held ticket as one JSON object
  json = false,
  // PKG-439: `--class <c>` and repeatable `--avoid-host <h>` (raw text, validated here, exit 64): a hard placement the pull queue enforces at claim time
  capabilityClass,
  avoidHosts = [],
  // PKG-438 test seam: how the key is looked up in the queue
  lookupKey = lookupTicketByKey,
  // PKG-439 test seam: how an applied host alias is checked against the queue's known hosts
  shadowCheck = aliasShadow,
  // BRAIN-319: called with the ticket id as soon as it exists (before the
  // supervisor is spawned, so before any child can start). Returning
  // `false` aborts the run without ever spawning the supervisor.
  onTicketCreated,
  // PKG-402 (`lane remote-exec` only): `{transport, ticket, runner}` of the dispatch that brought this job here, for the ran-on record.
  dispatchedAs,
}) {
  ticketId = canonicalTicketId(ticketId);
  if (!cmd || cmd.length === 0) {
    process.stderr.write('lane run: no command given (pass it after --)\n');
    return { exitCode: 2 };
  }
  if (ticketId !== undefined && (capabilityClass !== undefined || avoidHosts.length > 0)) {
    process.stderr.write('lane run: placement constraints cannot be combined with --id; use --dispatch-key for idempotent resubmission\n');
    return { exitCode: PLACEMENT_USAGE_EXIT };
  }

  let resolved;
  try {
    assertHostConfigHookless();
    resolved = resolveTicketConfig({ cwd, repo, lane, configRoot, repoIdentityOverride });
  } catch (err) {
    if (err instanceof ConfigError) {
      process.stderr.write(`lane run: ${err.message}\n`);
      return { exitCode: 64 };
    }
    throw err;
  }
  const { configSource } = resolved;
  // BRAIN-713: on the ticket and on every history row this invocation writes (the cached-pass and known-red rows included)
  const configProvenance =
    configSource.from === 'default-branch' ? { configFrom: 'default-branch', configBlob: configSource.blob } : configSource.from === 'worktree-override' ? { configFrom: 'worktree-override' } : {};
  if (configRoot === undefined && configSource.from === 'default-branch' && configSource.differs) {
    process.stderr.write(`lane run: using .lane-broker.json from ${configSource.ref} (${configSource.blob.slice(0, 7)}), not this worktree's copy; set ${CONFIG_FROM_ENV}=worktree to test an uncommitted config\n`);
  }
  const maxExecutionCpuCores = maxExecutionCpuCoresOverride !== undefined
    ? maxExecutionCpuCoresOverride : resolved.maxExecutionCpuCores;
  if (maxExecutionCpuCores !== undefined && (!Number.isInteger(maxExecutionCpuCores) || maxExecutionCpuCores <= 0)) {
    process.stderr.write('lane run: maxExecutionCpuCores must be a positive integer\n');
    return { exitCode: 64 };
  }
  const classMismatch = expectClass && classTransportMismatch(expectClass, resolved);
  if (classMismatch) {
    process.stderr.write(`lane run: ${classMismatch}\n`);
    return { exitCode: 64 };
  }
  // BRAIN-403: exclusive lanes are local only. A runner (configRoot is set only by `lane remote-exec`) never honours an
  // exclusive from a snapshot's lane config or a flag.
  const runnerIntake = configRoot !== undefined;
  const exclusive = !runnerIntake && (exclusiveOverride === true || resolved.exclusive === true);
  if (runnerIntake && (exclusiveOverride === true || resolved.exclusive === true)) {
    process.stderr.write('lane run: exclusive ignored on runner intake (exclusive lanes are local only)\n');
  }
  // BRAIN-695: the maintenance class's purpose and deadline; validated here, before the reentrancy check, so a bad value exits 64 on every path.
  let exclusivePurpose = null;
  let exclusiveDeadlineMs = null;
  if (!runnerIntake) {
    const refuse = (message) => {
      process.stderr.write(`lane run: ${message}\n`);
      return { exitCode: 64 };
    };
    exclusivePurpose = exclusivePurposeOverride ?? resolved.exclusivePurpose;
    if (exclusivePurpose !== null && !EXCLUSIVE_PURPOSES.includes(exclusivePurpose)) {
      return refuse(`--exclusive-purpose must be ${EXCLUSIVE_PURPOSES.join(' or ')} (got "${exclusivePurpose}")`);
    }
    if (exclusiveDeadlineOverride !== undefined) {
      try {
        exclusiveDeadlineMs = /^\d+$/.test(String(exclusiveDeadlineOverride).trim()) ? Number(exclusiveDeadlineOverride) : parseDuration(exclusiveDeadlineOverride);
      } catch (err) {
        return refuse(`--exclusive-deadline: ${err.message}`);
      }
      const problem = exclusiveDeadlineProblem(exclusiveDeadlineMs);
      if (problem) return refuse(`--exclusive-deadline ${problem}`);
    } else {
      exclusiveDeadlineMs = resolved.exclusiveDeadlineMs;
    }
    if (exclusive) {
      const missing = [...(exclusivePurpose === null ? ['exclusivePurpose (--exclusive-purpose)'] : []), ...(exclusiveDeadlineMs === null ? ['exclusiveDeadlineMs (--exclusive-deadline)'] : [])];
      if (missing.length > 0) return refuse(`lane "${resolved.lane}": exclusive requires both a purpose and a deadline; missing ${missing.join(' and ')}`);
    } else {
      if (exclusivePurpose !== null) return refuse(`lane "${resolved.lane}": exclusivePurpose is set but the run is not exclusive; it applies only to an exclusive run`);
      if (exclusiveDeadlineMs !== null) return refuse(`lane "${resolved.lane}": exclusiveDeadlineMs is set but the run is not exclusive; it applies only to an exclusive run`);
    }
  }
  let cliDeadlineMs = null;
  if (deadlineOverride !== undefined) {
    try {
      cliDeadlineMs = parseDuration(deadlineOverride);
    } catch (err) {
      process.stderr.write(`lane run: --deadline: ${err.message}\n`);
      return { exitCode: 64 };
    }
    const problem = deadlineProblem(cliDeadlineMs);
    if (problem) {
      process.stderr.write(`lane run: --deadline ${problem}\n`);
      return { exitCode: 64 };
    }
  }
  // BRAIN-380: resolved and validated before the reentrancy check below, so a bad value exits 64 on every path.
  let priority;
  try {
    priority = resolvePriority({ cli: priorityOverride, env: process.env.LANE_BROKER_PRIORITY, configTier: resolved.priority, exclusive });
  } catch (err) {
    if (err instanceof ConfigError) {
      process.stderr.write(`lane run: ${err.message}\n`);
      return { exitCode: 64 };
    }
    throw err;
  }
  if (group !== undefined && !isValidGroupId(group)) {
    process.stderr.write('lane run: --group must be 1-128 characters of A-Z a-z 0-9 . _ : / -\n');
    return { exitCode: 64 };
  }
  const weight = weightOverride ?? resolved.weight;
  // A bad/missing global config must never block enqueueing a lane — it
  // degrades to the default `laneNice`, the same fallback shape
  // reloadGlobalConfig gives the supervisor's own polling loop.
  const globalCfg = reloadGlobalConfig(undefined);
  const nice = resolved.nice ?? globalCfg.laneNice;
  // BRAIN-319 T3b-1: eligible for the supervisor to attempt a remote runner
  // for -- the supervisor itself does not act on this yet (T3b-2). A nested
  // run (LANE_BROKER_LEASE inherited) never goes remote regardless of the
  // lane/config, since it either reuses the ancestor's lease below or is
  // itself the remote-exec child of an already-remote run (I5: a runner
  // never re-dispatches).
  // BRAIN-634: on a dispatch-only host every ticket is remote-only whatever the repo config says (`--local` included).
  const dispatchOnly = isDispatchOnly(globalCfg);
  const remoteCapable =
    (resolved.remote === true || dispatchOnly) &&
    !runnerIntake &&
    Array.isArray(globalCfg.runners) &&
    globalCfg.runners.length > 0 &&
    !exclusive &&
    !process.env.LANE_BROKER_LEASE;
  const { forced, text: localReasonText } = resolveForcedLocal({ local, localReason: localReasonOpt, lane, remoteCapable });
  if (dispatchOnly && forced) process.stderr.write(`lane: --local ignored: localExecution is refused on this host (dispatch-only)\n`);
  // BRAIN-724
  if (forced && localReasonText && remoteCapable && !dispatchOnly && !acceptedLocalReason(localReasonText)) {
    for (const line of localReasonRefusal(resolved.lane, localReasonText)) process.stderr.write(`${line}\n`);
    return { exitCode: 64 };
  }
  const remoteWanted = remoteCapable && (!forced || dispatchOnly);
  // Resolved eagerly (not deferred to ticket construction) so the
  // resource-budget skip below and the ticket payload agree on the exact
  // same eligibility -- a worktree root that fails to resolve must also
  // re-enable the local budget check, not just omit `ticket.remote`.
  const remoteWorktreeRoot = remoteWanted ? resolveWorktreeRoot(cwd) : null;
  const remoteEligible = remoteWanted && remoteWorktreeRoot !== null;
  const submitRepoName = remoteEligible ? repoName(originUrlOf(remoteWorktreeRoot), { baseDir: remoteWorktreeRoot }) : undefined;
  if (remoteEligible) {
    const hostOnly = hostOnlyPaths(cmd, { worktreeRoot: remoteWorktreeRoot, cwd });
    if (hostOnly.length > 0) {
      for (const line of hostPathsRefusal(resolved.lane, hostOnly, { dispatchOnly })) process.stderr.write(`${line}\n`);
      return { exitCode: 64 };
    }
  }
  if (dispatchKey !== undefined) {
    if (!isDispatchKey(dispatchKey)) {
      process.stderr.write('lane run: --dispatch-key must be 1-200 characters of [A-Za-z0-9:._/-]\n');
      return { exitCode: 64 };
    }
    if (ticketId !== undefined) {
      process.stderr.write('lane run: --dispatch-key and --id both name the ticket; pass one\n');
      return { exitCode: 64 };
    }
    // the caller finds the run again by its key, so a run that never reaches the pull queue is refused, not run unkeyed
    if (!remoteEligible || !pullConfigured(globalCfg)) {
      const refusal = dispatchKeyPullRefusal(resolved.lane, remoteEligible ? 'pull dispatch is not configured here' : 'this lane would not be dispatched');
      process.stderr.write(refusal.message);
      return { exitCode: refusal.exitCode };
    }
  }
  // PKG-439: a placement is enforced only by the pull queue's claim, so a ticket that names one (or pins a runner) runs nowhere else. That is decided here, before any nested run, local-first or speed-aware policy, push runner or rebind could move it.
  let placement = null;
  let perRunTags = [];
  let aliasesApplied = [];
  try {
    placement = canonicalPlacement({ capabilityClass, avoidHosts }, globalCfg.hostAliases);
    const pin = canonicalRunTags(runTags ?? [], avoidHosts, globalCfg.hostAliases);
    perRunTags = pin.tags;
    aliasesApplied = [...new Set([...(placement?.aliasesApplied ?? []), ...pin.aliasesApplied])];
  } catch (err) {
    if (!(err instanceof PlacementUsageError)) throw err;
    process.stderr.write(`lane run: ${err.message}\n`);
    return { exitCode: PLACEMENT_USAGE_EXIT };
  }
  if (perRunTags.length > 0) {
    if (!remoteEligible) {
      process.stderr.write(`lane run: --tag/--runner pins a run to a runner, but this run is not remote-eligible (lane "${resolved.lane}" runs here)\n`);
      return { exitCode: 64 };
    }
    resolved = { ...resolved, requiresTags: effectiveRequiresTags(resolved.requiresTags, perRunTags) };
  }
  if (placement !== null && (!remoteEligible || !pullConfigured(globalCfg))) {
    const refusal = placementPullRefusal(resolved.lane, remoteEligible ? 'pull dispatch is not configured here' : 'this lane would not be dispatched');
    process.stderr.write(refusal.message);
    return { exitCode: refusal.exitCode };
  }
  const localReason = localReasonFor(resolved, remoteEligible, forced, exclusive);
  const configLocal = configLocalStamp(resolved, { remoteEligible, runnerIntake });
  const { headSha, headTree, checkoutRoot } = gitTreeAndRoot(cwd);
  // No fingerprint (so no history relief, charge declared) when the checkout root is unknown: falling back to cwd would fold a sub-package into the repo-root workload.
  const fingerprintRoot = checkoutRoot ?? remoteWorktreeRoot;
  const cmdFingerprint = fingerprintRoot
    ? argvFingerprint(cmd, { root: fingerprintRoot, cwd: realpathOr(cwd), tmp: process.env.TMPDIR || os.tmpdir() })
    : undefined;
  // an exclusive claims the whole budget, so an elastic floor means nothing
  const requestedMinCpuCores = exclusive ? undefined : minCpuOverride ?? resolved.minCpuCores ?? undefined;
  // BRAIN-552: client side only. A runner (configRoot) takes the cores the submitting client already capped, from a snapshot with no git;
  // an exclusive claims the whole budget by design, so it is not capped here.
  let requestedCpuCores = cpuOverride ?? resolved.cpuCores ?? weight;
  // an unset cpuCores resolves to weight, so a weight under the minimum grant is a CPU claim no quota can express
  if (!exclusive && requestedCpuCores < MIN_CPU_GRANT_CORES) {
    process.stderr.write(`lane run: --weight must be >= ${MIN_CPU_GRANT_CORES} when it is the CPU claim (no --cpu or cpuCores; got ${weight})\n`);
    return { exitCode: 2 };
  }
  let cappedMinCpuCores = requestedMinCpuCores;
  if (!runnerIntake && !exclusive) {
    const approval = committedLaneApproval(checkoutRoot, resolved.lane, resolved.configSource);
    const cap = capUnapprovedCpu({
      cpuCores: requestedCpuCores,
      minCpuCores: requestedMinCpuCores,
      approvedCeiling: approval.ceiling,
      maxUnapprovedCpuCores: globalCfg.maxUnapprovedCpuCores,
    });
    if (cap.capped) {
      process.stderr.write(
        `lane run: cpu ${requestedCpuCores} -> ${cap.cpuCores} (lane "${resolved.lane}": ${approval.reason}; maxUnapprovedCpuCores ${globalCfg.maxUnapprovedCpuCores})\n`,
      );
      requestedCpuCores = cap.cpuCores;
      cappedMinCpuCores = cap.minCpuCores;
    }
  }
  const declaredResources = resolveTicketResources({
    weight,
    cpuCores: requestedCpuCores,
    minCpuCores: cappedMinCpuCores,
    memoryBytes: memoryOverride ?? resolved.memoryBytes,
    defaultMemoryBytesPerWeight: globalCfg.defaultMemoryBytesPerWeight,
  });
  // BRAIN-550: an explicit --cpu is the caller's own claim, and an exclusive claims the whole budget; neither is right-sized
  const rightSized =
    globalCfg.rightSizeFromHistory && resolved.rightSize && !exclusive && cpuOverride === undefined
      ? rightSizedCpuCores(readHistoryRows(paths(stateHome()).history), {
          repoId: resolved.repoId,
          lane: resolved.configLane ?? resolved.lane,
          declared: declaredResources.cpuCores,
          floor: declaredResources.minCpuCores ?? 1,
        })
      : null;
  const resources =
    rightSized && rightSized.cpuCores < declaredResources.cpuCores
      ? resolveTicketResources({ weight, cpuCores: rightSized.cpuCores, minCpuCores: declaredResources.minCpuCores, memoryBytes: declaredResources.memoryBytes })
      : declaredResources;
  const inheritedLease = process.env.LANE_BROKER_LEASE;
  const inheritedKey = process.env.LANE_BROKER_KEY;
  if (inheritedLease) {
    const root = ensureStateDirs().root;
    const inheritedLeaseRecord = readLease(root, inheritedLease);
    if (inheritedLeaseRecord) {
      if (cliDeadlineMs !== null) {
        process.stderr.write('lane run: --deadline is refused on a run inside a lease (the enclosing run owns the deadline)\n');
        return { exitCode: 64 };
      }
      const inheritedRepoId = inheritedKey && inheritedKey.includes(':') ? inheritedKey.slice(0, inheritedKey.indexOf(':')) : null;
      const sameKey = inheritedKey === resolved.key;
      // BRAIN-403: an exclusive nested under another lane would wait on its own parent forever, and one nested under
      // its own non-exclusive key would run directly under an ordinary lease (no exclusivity at all). Only a run
      // reentering an already-exclusive lease may nest.
      if (exclusive && !(sameKey && isExclusive(inheritedLeaseRecord))) {
        process.stderr.write(
          `lane run: refusing an exclusive lane nested under "${inheritedKey}" (it would wait on its own parent, or run under a non-exclusive lease); run it outside any lane\n`,
        );
        return { exitCode: 64 };
      }
      // Reentrancy allows the exact same key, or a "prepush" lane run under
      // an inherited lease of the same repo (so the pre-push hook works
      // under any lane, not just the one it happens to nest inside).
      const prepushUnderSameRepo = resolved.lane === 'prepush' && inheritedRepoId !== null && inheritedRepoId === resolved.repoId;
      if (sameKey || prepushUnderSameRepo) {
        const inheritedResources = leaseResources({ ...inheritedLeaseRecord, learnedMemoryBytes: undefined }, globalCfg);
        if (weight > inheritedLeaseRecord.weight) {
          process.stderr.write(
            `lane run: refusing to widen the inherited lease's weight (have ${inheritedLeaseRecord.weight}, ` +
              `requested ${weight}). Reentrant runs must not exceed the inherited weight.\n`,
          );
          return { exitCode: 64 };
        }
        if ((resources.minCpuCores ?? resources.cpuCores) > inheritedResources.cpuCores || resources.memoryBytes > inheritedResources.memoryBytes) {
          process.stderr.write(
            `lane run: refusing to widen inherited resources (have ${inheritedResources.cpuCores} CPU / ` +
              `${inheritedResources.memoryBytes} bytes, requested ${resources.cpuCores} CPU / ${resources.memoryBytes} bytes).\n`,
          );
          return { exitCode: 64 };
        }
        if (dispatchOnly) return refuseDispatchOnly(lane, { reason: 'nested run inside a lease' });
        // Reentrant: an ancestor already holds a lease covering this run. Run directly, no new acquisition.
        const child = spawn(cmd[0], cmd.slice(1), { cwd, stdio: 'inherit', env: scrubCommandEnv({ ...process.env, LANE_BROKER_PRIORITY: priority }, parseScrubCommandEnv(process.env[SCRUB_COMMAND_ENV_VAR])) });
        return new Promise((resolve) => {
          child.on('error', (err) => {
            process.stderr.write(`lane run: failed to start command: ${err.message}\n`);
            resolve({ exitCode: 1 });
          });
          child.on('exit', (code, signal) => resolve({ exitCode: code ?? (signal ? 1 : 0) }));
        });
      }
      process.stderr.write(
        `lane run: refusing to widen the inherited lease (have "${inheritedKey}", requested "${resolved.key}"). ` +
          `Reentrant runs must use the exact same lane, or "prepush" under the same repo.\n`,
      );
      return { exitCode: 64 };
    }
    // LANE_BROKER_LEASE is set but no such lease exists on disk (stale/forged
    // env var) -- fall through to normal acquisition rather than trusting it.
  }

  // BRAIN-634: whatever could not become a remote ticket (exclusive, runner intake, a nested run, no runners, a tree that
  // cannot be snapshotted) can never run on a dispatch-only host.
  if (dispatchOnly && !remoteEligible) {
    const reason = runnerIntake
      ? 'this host is not a runner'
      : exclusive
        ? 'exclusive lanes run locally only'
        : process.env.LANE_BROKER_LEASE
          ? 'nested run inside a lease'
          : !(Array.isArray(globalCfg.runners) && globalCfg.runners.length > 0)
            ? 'no runners configured'
            : 'the tree cannot be snapshotted for a runner';
    return refuseDispatchOnly(lane, { reason });
  }

  // BRAIN-320 (local-refused + remote): a `localRefused` lane that is ALSO
  // remote-eligible must try a remote runner first -- only a *fallback to
  // local execution* is refused. The supervisor re-applies this exact check
  // (via `ticket.localRefused`/`ticket.allowLocalSim` below) once/if a
  // remote attempt actually falls back, mirroring how the resource-budget
  // refusal below is skipped here and re-applied on that same fallback path.
  if (locallyRefusedNow({ ...resolved, allowLocalSim }, globalCfg) && !remoteEligible) {
    const refusal = localSimRefusal(resolved.lane, resolved.class);
    process.stderr.write(refusal.message);
    return { exitCode: refusal.exitCode };
  }

  // Shadow mode is observational. In active mode, reject a request that can
  // never fit even on an otherwise idle machine instead of leaving a
  // permanent FIFO head polling forever. Reentrant runs returned above and
  // consume no additional machine reservation.
  //
  // BRAIN-319 T3b-1: skipped here when remoteEligible -- a runner may be
  // larger than this machine, so the local budget is not yet the right
  // refusal to make. The supervisor (T3b-2) re-applies this exact check via
  // `checkResourceBudget` if the run ends up falling back to local.
  const host = detectResourceCapacity();
  // An exclusive is admitted on the whole budget whatever it declares, so its declared size is not a refusal reason.
  if (!remoteEligible && !exclusive) {
    const budget = checkResourceBudget({ resources, globalCfg, host });
    if (!budget.ok) {
      process.stderr.write(budget.message);
      return { exitCode: budget.exitCode };
    }
  }
  // BRAIN-452: every fresh submission is refused over the host-independent `maxLaneWeight`, a runner's intake included, so a weight valid
  // on one host is valid on all of them; clamping is only for tickets an older config already queued.
  if (oversizedWeight(weight, globalCfg.maxLaneWeight, exclusive)) {
    process.stderr.write(`lane run: ${oversizedWeightMessage(weight, globalCfg.maxLaneWeight)}\n`);
    return { exitCode: 64 };
  }

  // one clock for `--timeout` over the alias probe, the lookup, the ack wait and the foreground wait, so no later wait gets a fresh full timeout
  const runStartedAt = Date.now();
  const budget = timeoutBudget(timeoutMs, runStartedAt);
  const timedOut = (what) => {
    process.stderr.write(`lane run: waited ${timeoutMs}ms, not failed: ${what}\n`);
    return { exitCode: 75 };
  };
  const waitWithinBudget = (waitId) => {
    const wait = budget.waitLeft();
    return wait.expired ? timedOut(`the budget ran out before ${waitId} could be followed; next: lane wait ${waitId}`) : waitCommand(waitId, { timeoutMs: wait.timeoutMs });
  };
  let adoptionBlocked = false;
  // a host alias that is itself a known runner is refused before anything can be adopted; a probe that could not reach the queue is not a clean check
  if (aliasesApplied.length > 0 && pullConfigured(globalCfg)) {
    const shadowed = await shadowCheck(globalCfg, aliasesApplied, { options: budget.limits(2_000, 3_000) });
    if (budget.expired()) return timedOut('nothing was submitted');
    if (shadowed?.route === 'legacy') {
      process.stderr.write(`lane run: ${shadowed.reason}; nothing was submitted, retry\n`);
      return { exitCode: PLACEMENT_UNREACHABLE_EXIT };
    }
    if (shadowed?.exitCode === PLACEMENT_USAGE_EXIT) {
      process.stderr.write(`lane run: ${shadowed.reason}\n`);
      return { exitCode: shadowed.exitCode };
    }
    // a queue that cannot answer the alias check (42883) adopts nothing: the supervisor publishes the refusal
    adoptionBlocked = shadowed !== null;
  }
  // PKG-438: a ticket the queue already holds under this key is this submission, so nothing is submitted again. A ticket this machine has a record of
  // is answered from that record (`lane wait` semantics); one it never submitted is reported (id, state, host) and ended with a distinct exit, and
  // the caller follows it through `lane status --dispatch-key` or the status view. This runs before the state directory is created or the priority clock
  // is stamped, and reads only: a hit writes nothing here. The one write before it is the config reload's `classes-configured` marker (config.js
  // `setClassesFence`), made only when a `classes` block comes into or goes out of force, which happens before any run can be told apart. A lookup that fails is not fatal: the enqueue is keyed too, and the queue refuses a second
  // ticket under the key. A withdrawn view holds nothing, so it counts as no holder and the enqueue decides.
  if (dispatchKey !== undefined && !idOverride && !adoptionBlocked) {
    if (budget.expired()) return timedOut('nothing was submitted');
    const probeRoot = stateHome();
    let held = null;
    const pinTags = hostPinTags(resolved.requiresTags);
    const asksPlacement = placement !== null || pinTags.length > 0;
    try {
      held = await lookupKey(globalCfg, undefined, dispatchKey, { options: budget.limits(QUEUE_CONNECT_TIMEOUT_MS, QUEUE_QUERY_TIMEOUT_MS), ...(asksPlacement ? { placement: placement ?? undefined, pinTags } : {}) });
    } catch (err) {
      // a queue that answers the lookup with a placement refusal (a holder placed otherwise, or no placement support at all) has decided: nothing is adopted and nothing is submitted
      // a holder placed otherwise (LK423) is final; a queue without the placement lookup (42883) is left to the supervisor, whose refusal is published and durable
      const refusal = !asksPlacement || err.code !== PLACEMENT_MISMATCH_SQLSTATE ? null : placementRefusal(err);
      if (refusal !== null) {
        process.stderr.write(`lane run: ${refusal.reason}; nothing was submitted\n`);
        return { exitCode: refusal.exitCode };
      }
      process.stderr.write(`lane run: dispatch key lookup failed (${err.message}); the queue will decide at enqueue\n`);
    }
    held = liveHolder(held);
    if (held !== null && !adoptsPlacement(placementKeyOfView(held), placement)) {
      process.stderr.write(`lane run: dispatch key ${dispatchKey} is held by ticket ${held.id} with different placement; use a fresh dispatch key for a placed re-run\n`);
      return { exitCode: PLACEMENT_REFUSED_EXIT };
    }
    if (held !== null) {
      if (!heldLocally(probeRoot, held.id)) {
        process.stderr.write(`lane run: dispatch key ${dispatchKey} is held by ticket ${held.id} (${held.state}), which this machine did not submit; nothing was submitted\n`);
        process.stdout.write(heldTicketLine(dispatchKey, held, json));
        return { exitCode: DISPATCH_KEY_HELD_ELSEWHERE_EXIT };
      }
      process.stderr.write(`lane run: dispatch key ${dispatchKey} is ticket ${held.id} (${held.state}); not submitting again\n`);
      if (detach) {
        process.stdout.write(`${held.id}\n`);
        return { exitCode: 0 };
      }
      return waitWithinBudget(held.id);
    }
  }

  const root = ensureStateDirs().root;
  // BRAIN-549/700: a run gets a content key unless caching is off for it or both TTLs are 0; a runner (snapshot intake) and an exclusive never key.
  const passTtlMs = globalCfg.resultCacheTtlSec * 1000;
  const redTtlMs = globalCfg.knownRedTtlSec * 1000;
  const cacheable = !runnerIntake && !exclusive && resolved.cache && (passTtlMs > 0 || redTtlMs > 0);
  const state = cacheable ? contentState({ cwd, key: resolved.key, cmdFingerprint, configIdentity: configIdentityOf(configProvenance), requiredTags: perRunTags.length > 0 ? resolved.requiresTags : [] }) : null;
  const contentKey = state?.key ?? null;
  // HEAD can move between the two reads, so clean counts only for the tree the row names
  const cleanAtSubmit = cacheable ? state?.clean === true && state.headTree === headTree : undefined;
  // PKG-562: not from a subdirectory, where the same argv can run a different script
  const argv = pullConfigured(globalCfg) && cleanAtSubmit === true && realpathOr(cwd) === checkoutRoot ? receiptArgvFor(checkoutRoot, headTree, cmd) : undefined;
  const receiptRepo = argv ? receiptRepoOf(submitRepoName, checkoutRoot) : undefined;
  const envRetry = (process.env.LANE_BROKER_RETRY_REASON ?? '').trim();
  const retryReason = (retryReasonFlag !== undefined ? retryReasonFlag.trim() : envRetry).slice(0, RETRY_REASON_MAX) || undefined;
  // A client-supplied --id or --dispatch-key may be a resubmission of a ticket that already ran: its idempotent answer is that ticket, never a history verdict.
  // A placed run asks where it runs, so a cached pass or a known-red from another host answers nothing.
  if (contentKey && !noReuse && !retryReason && !ticketId && dispatchKey === undefined && placement === null && !adoptionBlocked) {
    const now = Date.now();
    // A detached caller waits on a ticket id, which a cached answer has none of, so it always runs (and still records its key).
    // `--no-cache` skips only the pass; the known-red refusal also covers detached runs and ignores `--no-cache`.
    const servePass = !detach && !noCache && process.env.LANE_BROKER_NO_CACHE !== '1';
    // a row for a submission that started nothing: a cached pass or a known-red refusal
    const unrunRow = (exit, extra) => ({
      id: crypto.randomUUID(),
      key: resolved.key,
      repo: resolved.repoId,
      lane: resolved.lane,
      ...(resolved.configLane ? { configLane: resolved.configLane } : {}),
      ...configProvenance,
      weight,
      command: cmd.join(' ').slice(0, HISTORY_COMMAND_MAX),
      cmdFingerprint,
      headSha,
      headTree,
      exit,
      signal: null,
      startedAt: now,
      endedAt: now,
      waitedMs: 0,
      runMs: 0,
      executor: 'local',
      ...extra,
    });
    const rows = readHistoryRows(paths(root).history);
    const decision = decideReuse(rows, { contentKey, now, passTtlMs: servePass ? passTtlMs : 0, redTtlMs });
    if (decision.action === 'refuse') {
      const red = decision.row;
      const redLog = [red.logPath, path.join(paths(root).logs, `${red.id}.log`)].find((candidate) => candidate && fs.existsSync(candidate)) ?? 'unavailable';
      process.stderr.write(`lane: identical content failed in ${red.id} at ${new Date(red.endedAt).toISOString()} (exit ${red.exit}, log ${redLog}); fix the cause, or pass --retry "<hypothesis>" to re-run\n`);
      appendHistory(root, unrunRow(REFUSED_KNOWN_RED_EXIT, { refusedFrom: red.id }));
      return { exitCode: REFUSED_KNOWN_RED_EXIT };
    }
    const served = decision.action === 'serve' ? decision.row : null;
    // BRAIN-1204: a caller that passed `--log` reads the output afterwards (a gate looks for its completion line), so a pass whose log is gone is not served.
    const sourceLog = served ? [served.logPath, path.join(paths(root).logs, `${served.id}.log`)].find((candidate) => candidate && fs.existsSync(candidate)) : undefined;
    const hit = served && (!log || sourceLog) ? served : null;
    if (hit) {
      const cachedLine = `lane: cached pass from ${hit.id} at ${new Date(hit.endedAt).toISOString()} (pass --no-cache to re-run)\n`;
      process.stderr.write(cachedLine);
      if (log) {
        fs.mkdirSync(path.dirname(log), { recursive: true });
        fs.appendFileSync(log, cachedLine);
        // The original run may have written to this very path, where its output is already.
        if (path.resolve(sourceLog) !== path.resolve(log)) fs.appendFileSync(log, fs.readFileSync(sourceLog));
      }
      const treeClean = cleanAtSubmit && hit.treeClean === true && hit.headTree === headTree;
      // the key ignores TMPDIR prefixes and origin, so only what the original run recorded is vouched for
      const sameReceipt = Boolean(argv) && hit.receiptRepo === receiptRepo && sameWords(hit.argv, argv);
      appendHistory(root, unrunRow(0, { treeClean, ...(sameReceipt && treeClean && argv ? { argv, receiptRepo } : {}), cachedFrom: hit.id }));
      return { exitCode: 0 };
    }
  }
  // BRAIN-380: the priority origin is `nowEff`, stamped under the broker lock in the same transaction that
  // advances the high-water mark. Under lock contention there is no trustworthy `nowEff` to read: an unlocked read
  // can be BEHIND the mark, which would back-date the origin and invent age. The origin is left null instead, and
  // `enqueue` assigns `nowEff` under the lock, so the ticket starts with zero age. `lane run` must not fail here.
  if (perRunTags.length > 0) {
    const runnable = await checkRunnable({ cfg: globalCfg, root, repoKey: resolved.repoId, repoName: submitRepoName, tags: resolved.requiresTags, placement: resolvedPlacement(resolved.requiresTags, placement), cpuCores: resources.cpuCores, minCpuCores: resources.minCpuCores, options: budget.limits(QUEUE_PROBE.connectTimeoutMs, QUEUE_PROBE.queryTimeoutMs) });
    if (budget.expired()) return timedOut('nothing was submitted');
    if (!runnable.ok) {
      process.stderr.write(`lane run: ${runnable.message}\n`);
      return { exitCode: NO_RUNNER_EXIT_CODE };
    }
  }
  let prioOriginAt = null;
  try {
    prioOriginAt = await stampPriorityOrigin(root);
  } catch (err) {
    if (err instanceof MigrationInProgressError) return refuseForMigration(err);
    if (!(err instanceof LockTimeoutError)) throw err;
    // The migrator holds the lock for its whole run, so contention is the likely moment to see its marker; it can be read without the lock.
    try {
      assertNotMigrating(root);
    } catch (migrating) {
      if (migrating instanceof MigrationInProgressError) return refuseForMigration(migrating);
      throw migrating;
    }
  }
  if (prioOriginAt !== null) prioOriginAt -= priorityAccruedMs;
  // The remote protocol addresses a ticket by UUID (`remote-exec`/`remote-result` refuse anything else), so a client-supplied
  // id on a lane that may dispatch remotely must be one, or the dispatch would hang with no runner-side ticket.
  if (ticketId && remoteEligible && !isUuid(ticketId)) {
    process.stderr.write(`lane run: --id "${ticketId}" must be a UUID for a remote-eligible lane\n`);
    return { exitCode: 64 };
  }
  const id = ticketId || idOverride || crypto.randomUUID();
  if (onTicketCreated) {
    const proceed = await onTicketCreated(id);
    if (proceed === false) {
      return { exitCode: 130 };
    }
  }
  const p = paths(root);
  const logPath = log || path.join(p.logs, `${id}.log`);
  const resultPath = path.join(p.results, `${id}.json`);

  const scrubNames = parseScrubCommandEnv(process.env[SCRUB_COMMAND_ENV_VAR]);
  warnConfigLocal(resolved.lane, configLocal);
  const pushGate = !detach && PUSH_GATE_LANE.test(resolved.lane) ? detectPushGate({ cwd }) : null;
  const ticket = {
    id,
    ...(pushGate ? { pushGate } : {}),
    ...(ticketId ? { clientId: true } : {}),
    ...(dispatchKey !== undefined ? { dispatchKey } : {}),
    ...(placement === null ? {} : { placementRequest: placement }),
    ...(aliasesApplied.length > 0 ? { aliasesApplied } : {}),
    key: resolved.key,
    repoId: resolved.repoId,
    lane: resolved.lane,
    ...(resolved.configLane ? { configLane: resolved.configLane } : {}),
    ...configProvenance,
    weight,
    resources,
    ...(learnsMemory({ cfg: globalCfg, resolved, exclusive, memoryBytes: declaredResources.memoryBytes }) ? { learnMemory: true } : {}),
    ...(maxExecutionCpuCores !== undefined ? { maxExecutionCpuCores } : {}),
    ...(resources !== declaredResources ? { declaredCpuCores: declaredResources.cpuCores } : {}),
    nice,
    // BRAIN-506: only the lane's own override; a remote ticket runs at it, else at the RUNNER's laneNice (never this host's), which the runner-room check needs to know
    ...(resolved.nice !== undefined && resolved.nice !== null ? { niceOverride: resolved.nice } : {}),
    // BRAIN-431: a remote runner's value is the submitter's own resolved one, never this host's config
    noProgressTimeoutMs: noProgressTimeoutOverride ?? resolved.noProgressTimeoutMs ?? globalCfg.noProgressTimeoutMs,
    silenceTimeoutMs: silenceTimeoutOverride ?? resolved.silenceTimeoutMs ?? globalCfg.silenceTimeoutMs,
    ...resolveDeadline({
      cli: cliDeadlineMs,
      submitted: submittedDeadline,
      host: hostLaneDeadline(globalCfg.laneDeadlines, resolved.lane, () => remoteWorktreeRoot ?? resolveWorktreeRoot(cwd) ?? cwd),
      lane: resolved.deadlineMs,
      global: globalCfg.deadlineMs,
    }),
    maxConcurrent: resolved.maxConcurrent,
    class: resolved.class,
    aging: resolved.aging,
    ...(exclusive ? { exclusive: true } : {}),
    ...(exclusive && exclusivePurpose !== null ? { exclusivePurpose } : {}),
    ...(exclusive && exclusiveDeadlineMs !== null ? { exclusiveDeadlineMs } : {}),
    ...(resolved.classEnforcement ? { classEnforcement: resolved.classEnforcement } : {}),
    conflicts: resolved.conflicts,
    // BRAIN-320: carried so the supervisor's remote-fallback path
    // (`fallbackOrRefuse` in supervisor.js) can re-apply the local-sim
    // refusal if/when a remote-eligible localRefused lane falls back to
    // running locally -- see the immediate-refusal comment above.
    localRefused: resolved.localRefused,
    pullLocalFallback: resolved.pullLocalFallback,
    allowLocalSim: Boolean(allowLocalSim),
    cwd,
    cmd,
    // TPWR-674: names only, never values; the supervisor strips them from a locally exec'd command's env
    ...(scrubNames.length ? { scrubCommandEnv: scrubNames } : {}),
    createdAt: Date.now(),
    priorityRequested: priority,
    priorityAdmitted: priority,
    ...(group !== undefined ? { group } : {}),
    prioOriginAt,
    logPath,
    resultPath,
    // Told explicitly rather than inferred from fd state on the supervisor
    // side (BRAIN-308): a `--detach` caller's own stdio is irrelevant to the
    // supervisor, which never even inherits it (stdio stays 'ignore' below).
    forwardOutput: !detach,
    ...(dispatchedAs ? { dispatchedAs } : {}),
    // BRAIN-347: history provenance, stamped once here and read back by the
    // supervisor's single history-row builder. `headTree` is omitted outside
    // a git repo; it must never fail the run.
    command: cmd.join(' ').slice(0, HISTORY_COMMAND_MAX),
    ...(cmdFingerprint ? { cmdFingerprint } : {}),
    ...(headTree ? { headTree } : {}),
    ...(headSha ? { headSha } : {}),
    cleanAtSubmit,
    // a marker, not argv: the ticket already holds `cmd`, and this object travels in one env string
    ...(argv ? { receiptArgv: true, receiptRepo } : {}),
    ...(contentKey ? { contentKey } : {}),
    ...(contentKey && perRunTags.length > 0 ? { contentKeyTags: resolved.requiresTags } : {}),
    ...(retryReason ? { retryReason } : {}),
    ...configLocal,
    ...(localReason ? { localReason } : {}),
    ...(localReason && localReason === forced && localReasonText ? { localReasonText } : {}),
    // BRAIN-442: a local-first lane enqueues locally and only becomes rebind-eligible after its wait (lane value, else global)
    ...(remoteEligible && placement === null && resolved.remotePolicy === 'local-first' ? { localFirst: true, localFirstWaitMs: resolved.localFirstWaitMs ?? globalCfg.localFirstWaitMs } : {}),
    // BRAIN-548: a remote-eligible lane without a stricter policy is placed wherever it is expected to finish soonest
    ...(remoteEligible && placement === null && resolved.remotePolicy === 'speed-aware' ? { speedAware: true } : {}),
  };

  // BRAIN-320 S1d: stamped once, here, from the same Date.now() this
  // function otherwise uses for `createdAt` -- an absolute deadline, so a
  // supervisor that polls for a while before its first tryStart still
  // expires the ticket at the intended wall-clock time, not `startDeadlineMs`
  // after whenever the first poll happens to land.
  if (Number.isFinite(startDeadlineMs) && startDeadlineMs > 0) {
    ticket.startDeadline = ticket.createdAt + startDeadlineMs;
  }

  // BRAIN-319 T3b-1: when eligible, hand the supervisor everything it needs
  // to attempt a remote runner without re-resolving config itself --
  // `worktreeRoot`/`repoKey` in particular must be exactly what this process
  // resolved, not re-derived later against a possibly different cwd.
  // `repoKey` is `resolved.repoId` (config.js): the realpath'd git COMMON
  // dir, which is shared by every worktree of one repo, so the same repo
  // maps to the same key regardless of which worktree dispatched it --
  // `worktreeRoot` stays this specific checkout (what actually gets
  // snapshotted). If the worktree root can't be resolved, this run is not
  // remote-eligible after all: fall through with no `remote` key, exactly
  // today's ticket shape (I6).
  //
  // The supervisor does not act on this field yet -- it always runs the
  // ticket locally regardless of `runners`/`ticket.remote` until T3b-2 wires
  // the remote-dispatch/fallback executor.
  if (remoteEligible) {
    // `remoteWorktreeRoot` is git's own realpath'd toplevel; resolve `cwd`
    // the same way before diffing them, or a symlinked tmp/mount point
    // (e.g. macOS /var -> /private/var) makes an in-root cwd look like it
    // sits many directories outside the root it's actually inside.
    let resolvedCwd;
    try {
      resolvedCwd = fs.realpathSync(cwd);
    } catch {
      resolvedCwd = path.resolve(cwd);
    }
    const relCwd = path.relative(remoteWorktreeRoot, resolvedCwd) || '';
    // BRAIN-642: the lane's working directory is only known here, so the exclude protections that depend on it run now, before any snapshot is built
    const excludeConflict = resolved.remoteExclude
      ? remoteExcludePreflight(resolved.remoteExclude, { worktreeRoot: remoteWorktreeRoot, relCwd, remoteDeps: resolved.remoteDeps })
      : null;
    if (excludeConflict) {
      process.stderr.write(`lane run: remoteExclude ${excludeConflict}\n`);
      return { exitCode: 64 };
    }
    ticket.remote = {
      worktreeRoot: remoteWorktreeRoot,
      relCwd,
      repoKey: resolved.repoId,
      repoName: submitRepoName,
      weight,
      cpuCores: resources.cpuCores,
      ...(maxExecutionCpuCores !== undefined ? { maxExecutionCpuCores } : {}),
      maxConcurrent: resolved.maxConcurrent,
      // BRAIN-360: elastic lanes only. BRAIN-675: an explicit fixed minimum (floor == claim) resolves to no floor locally, but
      // is sent as the claim itself so the runner's own lane default cannot lower it; no declared floor still sends nothing.
      ...(remoteMinCpuCores(resources, cappedMinCpuCores) !== undefined ? { minCpuCores: remoteMinCpuCores(resources, cappedMinCpuCores) } : {}),
      memoryBytes: resources.memoryBytes,
      // BRAIN-320 S1a: carried through so the supervisor's eligibility hook
      // and (later slice) dispatchRemote's protocol-2 header see exactly what
      // this process resolved, not a re-derived value.
      requires: resolved.requires,
      requiresTags: resolved.requiresTags,
      avoidTags: resolved.avoidTags,
      remoteDeps: resolved.remoteDeps,
      remoteSetup: resolved.remoteSetup,
      remoteDepsCache: resolved.remoteDepsCache,
      remoteDepsCacheRootScriptsSafe: resolved.remoteDepsCacheRootScriptsSafe,
      remoteDepsCacheKeyFiles: resolved.remoteDepsCacheKeyFiles,
      remoteDepsCacheKeyFilesCoverInstallScripts: resolved.remoteDepsCacheKeyFilesCoverInstallScripts,
      remoteOmitEscapingSymlinks: resolved.remoteOmitEscapingSymlinks,
      remoteExclude: resolved.remoteExclude,
      remoteArtifacts: resolved.remoteArtifacts,
      remoteArtifactsOn: resolved.remoteArtifactsOn,
    };
  }

  // Create the log file at registration, before the supervisor is spawned,
  // so `--log <path>` exists the instant the id is printed rather than
  // waiting on the supervisor's own CappedLogWriter to open it later — a
  // caller that immediately tails --log right after a --detach id must
  // never find nothing there.
  fs.mkdirSync(path.dirname(logPath), { recursive: true });
  fs.closeSync(fs.openSync(logPath, 'a'));

  let supervisor;
  try {
    supervisor = spawnSupervisor(
      process.execPath,
      [...supervisorNodeFlags(), supervisorPath],
      {
        detached: true,
        // A detached caller must never hold the supervisor's pipes -- `ID=$(lane
        // run --detach ...)` has to return immediately, so only a foreground
        // (waiting) caller gets piped stdio to forward (BRAIN-308).
        stdio: detach ? 'ignore' : ['ignore', 'pipe', 'pipe'],
        env: {
          ...process.env,
          LANE_BROKER_TICKET: Buffer.from(JSON.stringify(ticket)).toString('base64'),
        },
      },
    );
  } catch (err) {
    process.stderr.write(`lane run: failed to start supervisor: ${err.message}\n`);
    return { exitCode: 1 };
  }
  supervisor.unref();
  // how the supervisor really ended, so a missing result is read from its exit and never guessed from what the attempt record happens to hold
  const supervisorEnded = new Promise((resolve) => supervisor.once('exit', (code, signal) => resolve({ code, signal })));
  let spawnFailure = null;
  supervisor.on('error', (err) => {
    spawnFailure = err;
    process.stderr.write(`lane run: failed to start supervisor: ${err.message}\n`);
  });

  if (detach) {
    // Wait for the child to actually report it started (or failed to) before
    // printing an id: printing an id for a supervisor that never started is
    // exactly the silent-success failure mode this fixes.
    await new Promise((resolve) => {
      supervisor.once('spawn', resolve);
      supervisor.once('error', resolve);
    });
    if (spawnFailure) {
      return { exitCode: 1 };
    }
    // BRAIN-494: a durable record must name this id before anyone is told it, or a supervisor that dies before registering leaves an id nothing can find
    try {
      writePending(root, { id, pid: supervisor.pid, logPath, cwd, repo: resolved.repoId, lane: resolved.lane });
    } catch (err) {
      process.stderr.write(`lane run: could not record detached ${id}: ${err.message}\n`);
      return { exitCode: 1 };
    }
    // PKG-438: a keyed caller is told an id only once the queue has answered the enqueue, and the id is the one the queue holds for the key
    // PKG-439: so is a placed one, whose refusal (an unknown host, a queue too old) must reach the caller as an exit, not as an id
    let printedId = id;
    if (dispatchKey !== undefined || placement !== null) {
      const answer = await awaitKeyedEnqueue({ root, id, resultPath, supervisorEnded, keyed: dispatchKey !== undefined, timeoutMs: budget.bounded ? Math.max(0, budget.left()) : undefined });
      if (answer.exitCode !== undefined) {
        if (answer.held) process.stdout.write(heldTicketLine(dispatchKey, answer.held, json));
        // an unkeyed submission that the queue had not answered yet still exists: its id is the only handle on it
        if (answer.timedOut && dispatchKey === undefined) process.stdout.write(json ? `${JSON.stringify({ id, pending: true })}\n` : `${id}\n`);
        process.stderr.write(`lane run: ${answer.note}\n`);
        return { exitCode: answer.exitCode };
      }
      printedId = answer.id;
    }
    process.stdout.write(`${printedId}\n`);
    process.stderr.write(`lane run: detached ${printedId}; log ${logPath}; reattach with: lane wait ${printedId}\n`);
    return { exitCode: 0 };
  }

  // Foreground only, from here on: tee the supervisor's own stdout/stderr
  // (which is where the supervisor tees the child's output -- see
  // src/supervisor.js) straight through to ours, stream-separated, so a
  // waiting caller sees the child's output live instead of only its exit
  // code (BRAIN-308). `--log` keeps writing the same bytes independently.
  // `.pipe(dest, { end: false })` rather than a manual 'data' handler so
  // dest's own backpressure (its 'drain' event) is respected automatically.
  //
  // Our OWN stdout/stderr can itself break mid-run -- `lane run ... | head
  // -1` closes its read end the moment `head` has what it wants, and the
  // next write here gets an async EPIPE 'error' (pipe() does not handle
  // dest errors for you; an unhandled one would crash this process with a
  // stack trace instead of returning the lane's real exit code). On that
  // error: stop forwarding, and destroy the supervisor's read end too, so
  // its own next write EPIPEs and its ForwardWriter (src/supervisor.js)
  // stops on its own -- the lane keeps running and logging regardless.
  const stopForwarding = (readable, dest) => {
    readable.unpipe(dest);
    readable.destroy();
  };
  const onStdoutError = () => stopForwarding(supervisor.stdout, process.stdout);
  const onStderrError = () => stopForwarding(supervisor.stderr, process.stderr);
  process.stdout.on('error', onStdoutError);
  process.stderr.on('error', onStderrError);
  supervisor.stdout.pipe(process.stdout, { end: false });
  supervisor.stderr.pipe(process.stderr, { end: false });

  // Once we've actually found a result, the supervisor is confirmed exited
  // (finalizeAndExit only writes the result then process.exit()s), so its
  // stdout/stderr pipes are closing right about now -- wait (briefly; pipe
  // writes are async and this must never wedge) for the tail to actually
  // arrive before returning, so a caller piping our output never loses it.
  const finishedReturn = async (exitCode) => {
    await Promise.all([waitForStreamEnd(supervisor.stdout), waitForStreamEnd(supervisor.stderr)]);
    return { exitCode };
  };

  // Every other return path leaves the supervisor running (queued, timed
  // out, or cancelled before it ever started) -- destroy the read ends so a
  // still-running supervisor's open pipe doesn't hold our event loop open.
  const abortReturn = (exitCode) => {
    supervisor.stdout.destroy();
    supervisor.stderr.destroy();
    return { exitCode };
  };

  let cancelling = false;
  const forwardCancel = () => {
    if (cancelling) return;
    cancelling = true;
    try {
      process.kill(supervisor.pid, 'SIGTERM');
    } catch {
      // supervisor already gone
    }
  };
  process.on('SIGINT', forwardCancel);
  process.on('SIGTERM', forwardCancel);

  const deadline = timeoutMs ? runStartedAt + timeoutMs : null;
  try {
    for (;;) {
      // PKG-438: another ticket won the key at the enqueue (the supervisor recorded it durably). It is answered as a lookup hit is: this machine's own
      // ticket is waited on, any other is reported and ends 73, never the loser's own refusal.
      // the result is read before the ack, as the detached path does: the ack is written first, so a published refusal implies an ack that is already there
      const result = readJsonSafe(resultPath);
      const collided = dispatchKey === undefined ? null : readJsonSafe(enqueueAckFile(root, id));
      if (collided?.ticketId && collided.ticketId !== id) {
        if (heldLocally(root, collided.ticketId)) {
          // this run is over: its supervisor's signal handlers and pipes go before the wait on the winner takes over the terminal
          process.off('SIGINT', forwardCancel);
          process.off('SIGTERM', forwardCancel);
          supervisor.stdout.unpipe(process.stdout);
          supervisor.stderr.unpipe(process.stderr);
          process.stdout.off('error', onStdoutError);
          process.stderr.off('error', onStderrError);
          supervisor.stdout.destroy();
          supervisor.stderr.destroy();
          return await waitWithinBudget(collided.ticketId);
        }
        process.stdout.write(heldTicketLine(dispatchKey, { id: collided.ticketId, state: collided.state, host: collided.host }, json));
        process.stderr.write(`lane run: dispatch key ${dispatchKey} is held by ticket ${collided.ticketId}, which this machine did not submit\n`);
        return abortReturn(DISPATCH_KEY_HELD_ELSEWHERE_EXIT);
      }
      if (result) {
        return await finishedReturn(resultExit('lane run', result));
      }
      if (deadline && Date.now() > deadline) {
        const state = await describeLaneState(root, id, resultPath);
        if (state.finished) {
          return await finishedReturn(resultExit('lane run', state.result));
        }
        process.stderr.write(`lane run: waited ${timeoutMs}ms, not failed — ${state.text}\n`);
        if (pushGate) {
          if (await releaseUnlessSettled(root, id, resultPath)) return await finishedReturn(resultExit('lane run', readJsonSafe(resultPath)));
        }
        return abortReturn(75);
      }
      if (!isPidAlive(supervisor.pid)) {
        // The supervisor may have written its result and exited in the gap
        // between our last read and this liveness check -- re-read once
        // before concluding it died with nothing to show for it.
        const finalResult = readJsonSafe(resultPath);
        if (finalResult) {
          return await finishedReturn(resultExit('lane run', finalResult));
        }
        // The supervisor exited without ever writing a result: it was cancelled
        // while still queued (or crashed) before the child ever ran.
        // Only a supervisor that accepted the cancel and finished (exit 0 or 130; a signal leaves no exit code) cancelled the lane before it started.
        // The watchdog's 74, any signal, and every other exit with no result is not a proven cancel.
        const ended = await Promise.race([supervisorEnded, sleep(SUPERVISOR_EXIT_WAIT_MS).then(() => null)]);
        if (cancelling && ended !== null && (ended.code === 0 || ended.code === 130)) {
          process.stderr.write(`lane run: cancelled before the lane started (id ${id})\n`);
          return abortReturn(130);
        }
        const how = ended === null ? 'exit unknown' : ended.signal !== null ? `signal ${ended.signal}` : `exit ${ended.code}`;
        process.stderr.write(`lane run: supervisor exited with no result (${how}); the lane is not proven cancelled or finished (id ${id}; see lane status, lane cancel)\n`);
        return abortReturn(1);
      }
      await sleep(200);
    }
  } finally {
    process.off('SIGINT', forwardCancel);
    process.off('SIGTERM', forwardCancel);
    // An in-process caller (e.g. a test calling runCommand() directly) shares
    // the real process.stdout/stderr across every call -- leaving these
    // pipes and error listeners attached past our own return would leak onto
    // whichever caller runs next.
    supervisor.stdout.unpipe(process.stdout);
    supervisor.stderr.unpipe(process.stderr);
    process.stdout.off('error', onStdoutError);
    process.stderr.off('error', onStderrError);
  }
}
