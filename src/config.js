import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { execFileSync } from 'node:child_process';
import { parse as parsePgConnectionString } from 'pg-connection-string';
import { paths, stateHome } from './state.js';
import { scheduleProblem } from './runner-schedule.js';
import { isCanonicalRelPath, scrubbedGitEnv } from './remote-manifest.js';
import { remoteExcludeShapeProblem, remoteExcludeConflict, excludingPattern } from './remote-exclude.js';
import { unsupportedHookKeys, hookRefusalMessage, EXCLUSIVE_PURPOSES, exclusiveDeadlineProblem, remoteExclusiveRefusal } from './exclusive.js';
import { PRIORITY_TIERS, DEFAULT_PRIORITY, isPriorityTier } from './priority.js';
import { DEFAULT_DEPS_CACHE_MAX_BYTES, DEFAULT_DEPS_CACHE_REGISTRIES, registriesProblem } from './deps-cache.js';
import { isValidRequiresShape, isValidRequirementList, VERSION_FLOOR_RE } from './runner-readiness.js';
import { deviceGatesProblem } from './device-gates.js';
import { HOST_ID_RE } from './placement.js';
import { CPU_LIMIT_MODES, MEMORY_LIMIT_MODES, MIN_CPU_GRANT_CORES } from './cpu-limit.js';
import { readOfflineMarks, applyOfflineMarks } from './runner-offline.js';

/** The largest delay Node's setTimeout honours; above it the timer fires after 1 ms. */
const MAX_TIMER_MS = 2_147_483_647;
export const DEADLINE_MIN_MS = 60_000;
export const DEADLINE_MAX_MS = 7_200_000;
export const DEADLINE_ENFORCEMENT_MODES = Object.freeze(['audit', 'enforce']);
export const DEADLINE_SOURCES = Object.freeze(['cli', 'host-lane', 'lane', 'global']);

/** The shape problem with a run deadline in ms, or null. */
export function deadlineProblem(ms) {
  return Number.isInteger(ms) && ms >= DEADLINE_MIN_MS && ms <= DEADLINE_MAX_MS ? null : `must be an integer number of milliseconds from ${DEADLINE_MIN_MS} to ${DEADLINE_MAX_MS}`;
}

/**
 * The host's `laneDeadlines` beats lane beats global; each is ms or null/undefined when absent. The CLI may only shorten that: a longer run is one its lane is named for.
 * A runner-side run passes `submitted` (the header's `{ deadlineMs, deadlineSource }`, null from an older submitter): it then beats everything, and its absence means this host's global.
 */
export function resolveDeadline({ cli, submitted, host, lane, global }) {
  if (submitted !== undefined) return submitted ?? { deadlineMs: global, deadlineSource: 'global' };
  const own = host != null ? { deadlineMs: host, deadlineSource: 'host-lane' } : lane != null ? { deadlineMs: lane, deadlineSource: 'lane' } : { deadlineMs: global, deadlineSource: 'global' };
  return cli != null && cli < own.deadlineMs ? { deadlineMs: cli, deadlineSource: 'cli' } : own;
}

export const DEFAULT_GLOBAL_CONFIG = {
  version: 1,
  capacity: 'auto',
  loadClose: 15,
  loadOpen: 11,
  loadOpenSamples: 3,
  sampleMs: 5000,
  // Phase 1 (ZIRK scheduler project) additions — see src/admission.js. All
  // optional-with-defaults so a version-1 config written before this phase
  // still loads unchanged.
  cpuClosePercent: 90,
  cpuOpenPercent: 70,
  cpuAdmissionPercent: 75,
  cpuOpenSamples: 3,
  admissionCooldownMs: 5000,
  memoryCloseBytes: 4294967296,
  memoryOpenBytes: 8589934592,
  cpuReserveCores: 1,
  // BRAIN-428: processes at nice >= preemptibleNiceMin are preemptible (the kernel runs a nice-0 lane ahead
  // of them), so admission counts preemptibleShare of that load as available. 0 disables the feature.
  preemptibleNiceMin: 1,
  preemptibleShare: 0.8,
  memoryReserveBytes: 2147483648,
  defaultMemoryBytesPerWeight: 1073741824,
  schedulerMode: 'active',
  // BRAIN-354: once a lease is settled, admission charges its measured CPU
  // (trailing-window peak * headroom, floored at floorFraction of its booking
  // and capped at the booking) instead of the full booking. Settled = admitted
  // at least settleMs ago with >= 2 fresh observations in the last windowMs.
  // false restores the pre-BRAIN-354 max(observed, booking) charge.
  settledDemandEnabled: true,
  settledDemandSettleMs: 120_000,
  settledDemandWindowMs: 180_000,
  settledDemandHeadroom: 1.25,
  settledDemandFloorFraction: 0.5,
  // BRAIN-433: charge a lane its history-informed CPU (p90 of its recent runs' mean cores, capped at its
  // declaration) instead of the declaration, once it has historyDemandMinRuns successful runs.
  historyDemandEnabled: true,
  historyDemandMinRuns: 5,
  // BRAIN-454: history may also RAISE a charge for an under-declared lane (p90 above its declaration), capped at the host CPU budget.
  historyDemandRaise: true,
  // BRAIN-550: reserve a lane's CPU from its observed usage (ceil(p90 mean x 1.2), within [floor, declared]) once it has
  // enough finished runs, instead of its declared cpuCores. A lane opts out with `rightSize: false`.
  rightSizeFromHistory: true,
  // BRAIN-552: the most CPU an unapproved request may reserve (an ad-hoc lane, `--cpu` above the committed declaration, a working-tree
  // `.lane-broker.json` raising a lane above HEAD). A lane is approved only at the cpuCores its committed `.lane-broker.json` declares.
  maxUnapprovedCpuCores: 4,
  // BRAIN-452: the heaviest weight a non-exclusive lane may declare; identical on every host so a submission valid on one is valid on all.
  maxLaneWeight: 4,
  // Second, separate body of work (conflict-skip starvation bound — see
  // selectCandidate() in src/scheduler.js): how many times a conflict-blocked
  // FIFO head may be skipped in favor of a later, non-conflicting ticket
  // before the skip is refused and the head is left to block until it can
  // run itself. Without this, three or more conflicting keys can starve a
  // head forever by alternating which other ticket is held.
  conflictSkipLimit: 3,
  // BRAIN-249: conflictSkipLimit bounds how many times a conflict-blocked
  // head may be SKIPPED, but nothing previously bounded how LONG it could
  // then sit blocked once that allowance ran out -- if the lease holding the
  // head's key is a legitimately long-running job (hours, not a crash),
  // skip-exhaustion would refuse backfill forever, turning one blocked
  // ticket into every ticket behind it also blocked, machine-wide. Once the
  // head has been sitting blocked for at least this long, resume
  // backfilling past it even with the skip allowance exhausted -- see
  // headBlockedMs/resolveHeadBlock in src/scheduler.js. A reclaim-by-time
  // that steals the held KEY itself (killing the long-running job) was
  // explicitly rejected for the same incident this exists to fix: it would
  // have killed a genuine multi-hour run just because it outlasted a
  // timer. This only changes who else is allowed to start; it never touches
  // the lease already holding the key.
  headBlockGraceMs: 600_000,
  // BRAIN-355: once a conflict-blocked head has used its skip allowance, still
  // start a later ticket that cannot delay it -- one that conflicts with the
  // head in neither direction and fits capacity, projected CPU and memory
  // together with the head's own claim. Such a start is not counted as a skip.
  // false restores the BRAIN-249 refusal of all backfill for headBlockGraceMs.
  conflictSafeBackfill: true,
  // BRAIN-551: a ticket whose history p50 is under expressMaxMs (0 disables) may start past a waiting head as soon as it
  // fits, uncounted against the skip allowances. At most expressPerMinute such starts per minute per host, and once the head
  // has waited expressHeadMaxWaitMs an express ticket starts only if it provably cannot delay the head (BRAIN-355's test).
  expressMaxMs: 30_000,
  expressPerMinute: 6,
  expressHeadMaxWaitMs: 900_000,
  // BRAIN-756: up to queueBypassCap tickets predicted under queueBypassMaxMs (by command history) start without waiting on
  // the CPU gate, the projection or the cooldown. 0 turns it off.
  queueBypassCap: 0,
  queueBypassMaxMs: 60_000,
  // BRAIN-346: how many tickets may start behind a FIFO head denied only by
  // projected-over-budget CPU before the head is reserved (nothing else is
  // admitted past it). 0 restores strict FIFO for resource denials.
  resourceSkipLimit: 3,
  // BRAIN-346: a reserved head on a fully idle broker may start when its
  // projection overshoots the CPU budget by at most this many cores (ambient
  // load can make a big lane unsatisfiable even with nothing running).
  // 0 disables the exemption.
  resourceIdleOvershootCores: 1,
  // BRAIN-740: how many cores over the CPU budget the lane load (held leases plus the push gate, external CPU excluded, BRAIN-627) may project for the one floor-slot push gate; 0 disables the floor slot.
  floorOvershootCores: 6,
  // BRAIN-338: how many tickets may already be queued on the least-loaded
  // runner for a remote-eligible ticket to be queued there instead of
  // running locally -- only when this machine could not admit it right now
  // either. 0 disables (a runner with any queue is skipped).
  maxRemoteQueue: 2,
  // BRAIN-405: how often a remote-eligible ticket that fell back to this machine's queue (no runner had room) re-probes the
  // runners and moves to one that now has real headroom. 0 disables rebinding.
  remoteRebindIntervalMs: 30_000,
  // BRAIN-769: how long a local run that fell back from a remote attempt waits for another run's hold on the same tree before failing as infrastructure (exit 77).
  localTreeLockWaitMs: 6 * 60 * 60 * 1000,
  // BRAIN-442: a `remotePolicy: "local-first"` lane queues locally and becomes rebind-eligible only after waiting this long
  // there (a lane may override it with its own `localFirstWaitMs`). Rebinding still needs `remoteRebindIntervalMs` > 0.
  localFirstWaitMs: 90_000,
  // A ticket stuck in this machine's queue this long (continuously, since it entered or was last restored to it) may rebind to a
  // runner that is itself queued, up to `maxRemoteQueue` deep (otherwise only an idle runner qualifies). 0 disables that path.
  remoteRebindMinLocalWaitMs: 120_000,
  // BRAIN-594: a runner continuously unreachable this long has its unresolved remote attempts settled as lost (exit 75,
  // `runner-lost`) by reconcile. 0 disables the bound; `runners[].offline: true` settles at once instead.
  runnerLostAfterMs: 7_200_000,
  // BRAIN-350: when a runner drops mid-job with no proof either way, the supervisor stays alive and asks reconcile this often
  // (re-reading the config, so `runners[].offline: true` is seen) until the job is proven gone (offline flag, `runnerLostAfterMs`,
  // a runner record) and then re-dispatches it to another runner. 0 = exit at once, leaving the attempt for a later reconcile.
  remoteLostPollMs: 60_000,
  // BRAIN-623: the oldest lane-broker release a runner may run and still be placed on ("X.Y.Z"); a runner reporting less (or no)
  // version is skipped. null = no floor.
  runnerVersionFloor: null,
  // BRAIN-629: null, or `{ schedule, lanes }`: during `schedule` (a runner-style schedule on this machine's clock) the named
  // remote-eligible `localRefused` lanes may run on THIS machine. Outside it, and for every unlisted lane, nothing changes.
  localWindow: null,
  // BRAIN-649: capability tags THIS runner declares for itself (e.g. ["browser"]); a lane's `requiresTags` is matched against them. A
  // runner whose OS a lane's tooling does not support simply omits the tag.
  runnerTags: [],
  // BRAIN-651 L1: "off" | "prefer" | "require". Whether a lane's CPU grant is to be enforced with a systemd CPUQuota scope (Linux only).
  // "require" refuses to start a supervisor on a host whose probe fails (CPU_LIMIT_UNAVAILABLE); "prefer" (BRAIN-695 default) warns once and continues.
  cpuLimit: 'prefer',
  // BRAIN-695: "off" | "measure" | "enforce". "measure" records each lease's cgroup memory peak (lane status flags MEM-OVER against the booking);
  // "enforce" (a hard MemoryMax) is refused at load until BRAIN-696.
  memoryLimit: 'measure',
  // BRAIN-597: a runner whose first failed contact (runner-unreachable.json, kept fresh by `lane runner watch`) is at least this old is
  // skipped by placement without being probed. 0 disables the skip.
  runnerDownAfterMs: 300_000,
  // BRAIN-602: how long placement waits for one runner's `remote-probe` ssh call before skipping it as "probe timed out".
  remoteProbeDeadlineMs: 10_000,
  // BRAIN-436: a remote ticket that has sat QUEUED on its runner this long is withdrawn and moved to another runner that has
  // real headroom now (needs the runner's `remote-withdraw/1`). 0 disables. The interval is how often the submitter looks, the
  // cooldown is the minimum gap between two moves of one ticket, and the cap is how many times one ticket may move.
  remoteRebalanceMinQueuedMs: 300_000,
  remoteRebalanceIntervalMs: 60_000,
  // BRAIN-770: a ticket with no local fallback (a localRefused lane) that sat queued this long on a runner with nowhere to move to is
  // withdrawn and exits 76 (needs `remote-withdraw/1`, and rebalance on). 0 disables the cap.
  remoteRefusedMaxQueuedMs: 1_800_000,
  // BRAIN-642: zlib level (1-9) of the gzip stream a submitter sends a runner that lists `snapshot-gzip/1`.
  remoteSnapshotGzipLevel: 3,
  // BRAIN-642: the runner's content-addressed blob store (used only for a client that sends --transfer-cache). Soft size target,
  // evicted by age and least-recently-used by the runner's bounded GC.
  remoteBlobCache: true,
  remoteBlobCacheMaxBytes: 10 * 1024 * 1024 * 1024,
  remoteBlobCacheMaxAgeMs: 14 * 24 * 3_600_000,
  remoteRebalanceCooldownMs: 600_000,
  remoteRebalanceMaxMoves: 1,
  // BRAIN-888: a ticket stuck behind another ticket's reservation may move to a runner with at most this many queued tickets (and no
  // reservation owner); 0 turns that branch off, leaving only moves to an idle runner.
  remoteRebalanceQueuedMax: 1,
  // BRAIN-207 (forgiving admission): whether the load gate is allowed to
  // deny a start at all. Default false — the gate is informational-only
  // (still sampled every poll, still logged) until an operator opts back
  // into hard denial. `true` reproduces every byte of the pre-BRAIN-207
  // behaviour, idle-exemption included.
  admissionLoadGate: false,
  // Lanes are spawned under `nice -n <laneNice>` by default so a heavy test
  // run doesn't starve interactive work on a shared machine. 0 disables
  // niceing (spawns the bare command). A `.lane-broker.json` lane's own
  // `nice` overrides this per-lane.
  laneNice: 10,
  // PKG-439: spellings of a runner that `--avoid-host`, `--runner` and `--target-host` accept, mapped to its one canonical id (the runner's `principals.host`); keys are lower-case.
  hostAliases: {},
  // BRAIN-634: `refused` makes this host dispatch-only: no lane payload ever executes here, whatever a repo config says.
  localExecution: 'allowed',
  // BRAIN-627: the nice a lane runs at, by the tier it was ADMITTED at; a tier not named uses laneNice, and a lane's own
  // `nice` wins over both. A human-waiting `high` lane runs ahead of medium/low ones, so admission trusts the kernel to
  // yield them (preemptibleNiceMin / preemptibleShare). `{}` gives every tier laneNice.
  priorityNice: { high: 5 },
  // BRAIN-431: a run idle (no output, no CPU, no process churn) for this long is killed (exit 124, reason 'no-progress').
  // 0 (the default) never kills: quiet work is legitimate, so the kill is opted into per lane (`noProgressTimeoutMs`).
  // The stall is recorded either way.
  noProgressTimeoutMs: 0,
  // BRAIN-940: every run's wall-clock limit, from spawn; a lane (`deadlineMs`), `laneDeadlines` or `--deadline` overrides it. 'audit' never kills;
  // 'enforce' (read on the executing host, never transported) does.
  deadlineMs: 3_600_000,
  deadlineEnforcement: 'enforce',
  // the host's named list of intentionally slow lanes: `{ "<owner>/<repo>/<lane>": <ms> }`
  laneDeadlines: {},
  // BRAIN-576: a run that wrote NO output for this long is killed whatever its CPU does (exit 124, reason 'silence').
  // 0 (the default) never kills; opt a lane in per lane (`silenceTimeoutMs`). Catches a spinning-but-wedged process the
  // no-progress watchdog (which needs CPU idle too) never fires on.
  silenceTimeoutMs: 0,
  // PKG-495: a pull-lane lease admitted but with no command spawned after this long is killed (reason 'spawn-deadline'); 0 disables.
  spawnDeadlineMs: 300_000,
  // BRAIN-532: a run silent AND under `hungCpuCores` for `hungAfterMs` is flagged `HUNG?` in `lane status` (warning only, never a kill);
  // silence alone is flagged `SILENT`. `idleCreditBelowFraction` x grant is the CPU-idle line the idle detector uses.
  // `idleCreditAfterMs` is how long a lease must stay CPU-idle before `lane status` notes `idle` and the credit counts it.
  // `idleCreditMode`: 'shadow' computes, reports and logs the credit without changing any decision; 'off' computes nothing.
  // 'active' is rejected until step 3 (BRAIN-532) applies the credit.
  hungAfterMs: 1_800_000,
  hungCpuCores: 0.05,
  idleCreditBelowFraction: 0.1,
  idleCreditAfterMs: 600_000,
  idleCreditMode: 'shadow',
  // BRAIN-549: a command that already passed on the exact same worktree content within this many seconds is answered from
  // history instead of re-run. 0 turns the result cache off.
  resultCacheTtlSec: 86_400,
  // BRAIN-700: a command that FAILED (a genuine test failure) on byte-identical content within this many seconds is refused (exit 79) unless
  // `--retry "<why>"`. 0 turns the refusal off.
  knownRedTtlSec: 21_600,
  // BRAIN-379 (balancer P2, slice 2): record, in admission-decisions.log and `lane status`, what
  // class-aware test/sim allocation WOULD decide. Never changes a live admission decision.
  allocationShadow: false,
  // BRAIN-379: how long after the last sim demand (a sim ticket queued or a sim lease charged) the
  // sim soft lock stays armed.
  simArmWindowMs: 300_000,
  // BRAIN-380: priority tiers; aging stops at `priorityAgeMaxMs` (default 2 x agingMs, derived at load
  // when unset). Score = min(ceiling, W_tier*tierFactor + W_age*ageFactor). BRAIN-504: the ceiling is
  // W_tier for a high, but W_tier*0.99 for a non-high until it has waited 3 x `priorityAgeMaxMs` (the
  // starvation horizon), so a fresh high strictly outranks an aged medium/low until then.
  // `fairshare` is a reserved slot and must stay 0.
  priorityAgingMs: 600_000,
  priorityAgeMaxMs: 1_200_000,
  priorityWeights: { tier: 2, age: 2, fairshare: 0 },
  // At most this many queued high tickets per repo per broker (0 disables high). Enforced in a later slice.
  maxQueuedHighPerRepo: 1,
  // BRAIN-389: on a remote RUNNER, reuse an installed node_modules tree (keyed by lockfile + environment) instead of
  // a fresh `npm ci` per run, within this many bytes of store (least recently used evicted). A lane's own
  // `remoteDepsCache: false` opts that lane out.
  remoteDepsCache: true,
  remoteDepsCacheMaxBytes: DEFAULT_DEPS_CACHE_MAX_BYTES,
  // BRAIN-1010: registry URL prefixes whose tarballs (with integrity) the deps cache accepts; an eligibility gate, not key material.
  depsCacheRegistries: DEFAULT_DEPS_CACHE_REGISTRIES,
  // BRAIN-398: caps on the files a remote run returns (`remoteArtifacts`), enforced by the runner that collects them and
  // again by the submitter that receives them, each from its own config.
  remoteArtifactMaxFileBytes: 16 * 1024 * 1024,
  remoteArtifactMaxTotalBytes: 64 * 1024 * 1024,
  remoteArtifactMaxCount: 200,
  // BRAIN-438: garbage collection of what a run leaves behind (src/gc.js). A runner's whole ticket directory (and a
  // tombstone) is kept this long, so it also bounds how late a `remote-exec` for a cancelled id can still be refused.
  remoteTicketRetentionMs: 7 * 24 * 3_600_000,
  // At most this many ticket directories are cleaned per run, so `remote-exec` startup stays fast.
  remoteGcMaxTicketsPerRun: 10,
  // ... and at most this many are even examined per run, so the scan under the broker lock stays short.
  remoteGcMaxExaminedPerRun: 50,
  // logs/ and results/ files older than this are pruned (never a live lease's or a queued ticket's), at most
  // logGcMaxFilesPerRun per run.
  logRetentionMs: 14 * 24 * 3_600_000,
  logGcMaxFilesPerRun: 5000,
  // BRAIN-1036: the pull transport (a ticket waits in the lane queue until a runner claims it). Off until `enabled` is set; the
  // connection and storage keys have no default because nothing secret or host-specific belongs here.
  lanePull: {
    enabled: false,
    pollMs: 15_000,
    unprovenCancelLostAfterMs: 600_000,
    queueUnreachableAfterMs: 900_000,
    prepareBudgetMs: 600_000,
    // PKG-401: while the queue is marked unreachable this host runs its own pull tickets locally (opt-in); the mark needs `localFallbackAfterMs` of unreachability before a ticket already in the queue is moved
    localFallbackWhenUnreachable: false,
    localFallbackAfterMs: 600_000,
    blobGc: true,
    budgetEnforce: false,
    blobRefreshAfterDays: 7,
    rowRetentionMs: 7 * 24 * 3_600_000,
    ledgerRetentionMs: 45 * 24 * 3_600_000,
    // no `queuedTimeoutMs` by default: a queued pull ticket waits as long as it takes, like a train/pr lane (BRAIN-509)
    rustfs: { region: 'us-east-1', snapBucket: 'lane-snap', outBucket: 'lane-out' },
  },
};

export const DEFAULT_REPO_CONFIG = {
  version: 1,
  lanes: { default: { weight: 2 } },
  conflicts: [],
};

export const defaultBrokerHome = () => path.join(os.homedir(), '.config', 'lane-broker');

export function brokerHome() {
  return process.env.LANE_BROKER_HOME || defaultBrokerHome();
}

/** Sanitize a repo/lane identifier down to [A-Za-z0-9_.-]. */
export function sanitizeKey(raw) {
  const s = String(raw).replace(/[^A-Za-z0-9_.-]/g, '_');
  return s.length ? s : '_';
}

function assert(cond, msg) {
  if (!cond) throw new ConfigError(msg);
}

export class ConfigError extends Error {}

/** A broken `classes` block (thrown by validateClasses; loadGlobalConfig turns it into `classesInvalid`). */
export class ClassesConfigError extends ConfigError {}

export const CLASS_MODES = ['off', 'shadow', 'active'];
const CLASSES_KEYS = ['mode', 'test', 'sim'];
const CLASSES_TEST_KEYS = ['reserveCores'];
const CLASSES_SIM_KEYS = ['capCores', 'maxTickets', 'capMemoryBytes'];

/**
 * BRAIN-321: the per-machine, per-class reservation caps. Absent = today's behaviour. `shadow` and `active` need every
 * number spelled out: a cap that silently defaults is a cap the operator never chose. Unknown keys are refused (a typo'd
 * cap must not read as "no cap").
 */
export function validateClasses(classes, sourcePath) {
  const fail = (msg) => {
    throw new ClassesConfigError(`${sourcePath}: "classes" ${msg}`);
  };
  const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
  if (!isObject(classes)) fail('must be an object');
  for (const key of Object.keys(classes)) if (!CLASSES_KEYS.includes(key)) fail(`has unknown key "${key}"`);
  if (!CLASS_MODES.includes(classes.mode)) fail(`"mode" must be one of ${CLASS_MODES.join(', ')}`);
  const needed = classes.mode !== 'off';
  const group = (name, allowed, check) => {
    const value = classes[name];
    if (value === undefined) {
      if (needed) fail(`"${name}" is required when mode is "${classes.mode}"`);
      return;
    }
    if (!isObject(value)) fail(`"${name}" must be an object`);
    for (const key of Object.keys(value)) if (!allowed.includes(key)) fail(`"${name}" has unknown key "${key}"`);
    for (const key of allowed) {
      if (value[key] === undefined) {
        if (needed) fail(`"${name}.${key}" is required when mode is "${classes.mode}"`);
      } else check(key, value[key]);
    }
  };
  const nonNegative = (name) => (key, v) => {
    if (!(Number.isFinite(v) && v >= 0)) fail(`"${name}.${key}" must be a non-negative number`);
  };
  group('test', CLASSES_TEST_KEYS, nonNegative('test'));
  group('sim', CLASSES_SIM_KEYS, (key, v) => {
    if (key === 'maxTickets' ? !(Number.isInteger(v) && v >= 0) : !(Number.isFinite(v) && v >= 0)) {
      fail(`"sim.${key}" must be a non-negative ${key === 'maxTickets' ? 'integer' : 'number'}`);
    }
  });
}

// A retention below a day could expire a tombstone while its submitter's dispatch is still in flight (see src/gc.js).
const MIN_RETENTION_MS = 86_400_000;

export function validateHostAliases(aliases, sourcePath) {
  assert(isPlainObject(aliases), `${sourcePath}: "hostAliases" must be an object of alias to runner id`);
  const targets = new Set(Object.values(aliases));
  for (const [alias, id] of Object.entries(aliases)) {
    assert(alias === alias.toLowerCase() && alias.trim() === alias && alias !== '', `${sourcePath}: "hostAliases" key "${alias}" must be lower-case`);
    assert(typeof id === 'string' && HOST_ID_RE.test(id), `${sourcePath}: "hostAliases.${alias}" must be a runner id matching ${HOST_ID_RE}`);
    assert(!targets.has(alias), `${sourcePath}: "hostAliases" key "${alias}" is also a mapped runner id; an alias must never rewrite a canonical id`);
  }
}

function validateGlobalConfig(cfg, sourcePath) {
  assert(cfg && typeof cfg === 'object', `${sourcePath}: config must be an object`);
  assert(Number.isInteger(cfg.version), `${sourcePath}: "version" must be an integer`);
  assert(cfg.capacity === 'auto' || (Number.isFinite(cfg.capacity) && cfg.capacity > 0), `${sourcePath}: "capacity" must be "auto" or a positive number`);
  assert(Number.isFinite(cfg.loadClose) && cfg.loadClose > 0, `${sourcePath}: "loadClose" must be a positive number`);
  assert(Number.isFinite(cfg.loadOpen) && cfg.loadOpen > 0, `${sourcePath}: "loadOpen" must be a positive number`);
  assert(cfg.loadOpen < cfg.loadClose, `${sourcePath}: "loadOpen" must be less than "loadClose"`);
  assert(Number.isInteger(cfg.loadOpenSamples) && cfg.loadOpenSamples > 0, `${sourcePath}: "loadOpenSamples" must be a positive integer`);
  const { activeHeartbeatMs } = cfg;
  assert(activeHeartbeatMs === undefined || (Number.isInteger(activeHeartbeatMs) && activeHeartbeatMs >= 5000 && activeHeartbeatMs <= MAX_TIMER_MS),
    `${sourcePath}: "activeHeartbeatMs" must be an integer from 5000 to ${MAX_TIMER_MS}`);
  assert(Number.isFinite(cfg.sampleMs) && cfg.sampleMs > 0, `${sourcePath}: "sampleMs" must be a positive number`);
  assert(Number.isFinite(cfg.cpuClosePercent) && cfg.cpuClosePercent > 0 && cfg.cpuClosePercent <= 100,
    `${sourcePath}: "cpuClosePercent" must be a number in [0.01, 100]`,
  );
  assert(
    Number.isFinite(cfg.cpuOpenPercent) && cfg.cpuOpenPercent > 0 && cfg.cpuOpenPercent <= 100,
    `${sourcePath}: "cpuOpenPercent" must be a number in [0.01, 100]`,
  );
  assert(cfg.cpuOpenPercent < cfg.cpuClosePercent, `${sourcePath}: "cpuOpenPercent" must be less than "cpuClosePercent"`);
  assert(
    Number.isFinite(cfg.cpuAdmissionPercent) && cfg.cpuAdmissionPercent > 0 && cfg.cpuAdmissionPercent <= 100,
    `${sourcePath}: "cpuAdmissionPercent" must be a number in [0.01, 100]`,
  );
  assert(Number.isInteger(cfg.cpuOpenSamples) && cfg.cpuOpenSamples > 0, `${sourcePath}: "cpuOpenSamples" must be a positive integer`);
  assert(Number.isFinite(cfg.admissionCooldownMs) && cfg.admissionCooldownMs >= 0, `${sourcePath}: "admissionCooldownMs" must be a non-negative number`);
  assert(Number.isFinite(cfg.memoryCloseBytes) && cfg.memoryCloseBytes > 0, `${sourcePath}: "memoryCloseBytes" must be a positive number`);
  assert(Number.isFinite(cfg.memoryOpenBytes) && cfg.memoryOpenBytes > 0, `${sourcePath}: "memoryOpenBytes" must be a positive number`);
  assert(cfg.memoryCloseBytes < cfg.memoryOpenBytes, `${sourcePath}: "memoryCloseBytes" must be less than "memoryOpenBytes"`);
  assert(Number.isFinite(cfg.cpuReserveCores) && cfg.cpuReserveCores >= 0, `${sourcePath}: "cpuReserveCores" must be a non-negative number`);
  assert(Number.isInteger(cfg.preemptibleNiceMin) && cfg.preemptibleNiceMin >= 0 && cfg.preemptibleNiceMin <= 19, `${sourcePath}: "preemptibleNiceMin" must be an integer in [0, 19]`);
  assert(Number.isFinite(cfg.preemptibleShare) && cfg.preemptibleShare >= 0 && cfg.preemptibleShare <= 1, `${sourcePath}: "preemptibleShare" must be a number in [0, 1]`);
  assert(Number.isFinite(cfg.memoryReserveBytes) && cfg.memoryReserveBytes >= 0, `${sourcePath}: "memoryReserveBytes" must be a non-negative number`);
  assert(
    Number.isFinite(cfg.defaultMemoryBytesPerWeight) && cfg.defaultMemoryBytesPerWeight > 0,
    `${sourcePath}: "defaultMemoryBytesPerWeight" must be a positive number`,
  );
  assert(
    cfg.schedulerMode === 'shadow' || cfg.schedulerMode === 'active',
    `${sourcePath}: "schedulerMode" must be "shadow" or "active"`,
  );
  assert(typeof cfg.settledDemandEnabled === 'boolean', `${sourcePath}: "settledDemandEnabled" must be a boolean`);
  assert(Number.isFinite(cfg.settledDemandSettleMs) && cfg.settledDemandSettleMs >= 0, `${sourcePath}: "settledDemandSettleMs" must be a non-negative number`);
  assert(Number.isFinite(cfg.settledDemandWindowMs) && cfg.settledDemandWindowMs > 0, `${sourcePath}: "settledDemandWindowMs" must be a positive number`);
  assert(Number.isFinite(cfg.settledDemandHeadroom) && cfg.settledDemandHeadroom >= 1, `${sourcePath}: "settledDemandHeadroom" must be a number >= 1`);
  assert(
    Number.isFinite(cfg.settledDemandFloorFraction) && cfg.settledDemandFloorFraction >= 0 && cfg.settledDemandFloorFraction <= 1,
    `${sourcePath}: "settledDemandFloorFraction" must be a number in [0, 1]`,
  );
  assert(Number.isInteger(cfg.resultCacheTtlSec) && cfg.resultCacheTtlSec >= 0, `${sourcePath}: "resultCacheTtlSec" must be a non-negative integer (0 disables the result cache)`);
  assert(Number.isInteger(cfg.knownRedTtlSec) && cfg.knownRedTtlSec >= 0, `${sourcePath}: "knownRedTtlSec" must be a non-negative integer (0 disables the known-red refusal)`);
  assert(typeof cfg.historyDemandEnabled === 'boolean', `${sourcePath}: "historyDemandEnabled" must be a boolean`);
  assert(Number.isInteger(cfg.maxLaneWeight) && cfg.maxLaneWeight >= 1, `${sourcePath}: "maxLaneWeight" must be a positive integer`);
  assert(typeof cfg.rightSizeFromHistory === 'boolean', `${sourcePath}: "rightSizeFromHistory" must be a boolean`);
  assert(Number.isFinite(cfg.maxUnapprovedCpuCores) && cfg.maxUnapprovedCpuCores > 0, `${sourcePath}: "maxUnapprovedCpuCores" must be a positive number`);
  assert(typeof cfg.historyDemandRaise === 'boolean', `${sourcePath}: "historyDemandRaise" must be a boolean`);
  assert(Number.isInteger(cfg.historyDemandMinRuns) && cfg.historyDemandMinRuns >= 1, `${sourcePath}: "historyDemandMinRuns" must be a positive integer`);
  assert(
    Number.isInteger(cfg.conflictSkipLimit) && cfg.conflictSkipLimit >= 0,
    `${sourcePath}: "conflictSkipLimit" must be a non-negative integer`,
  );
  assert(
    Number.isInteger(cfg.headBlockGraceMs) && cfg.headBlockGraceMs >= 0,
    `${sourcePath}: "headBlockGraceMs" must be a non-negative integer`,
  );
  assert(typeof cfg.conflictSafeBackfill === 'boolean', `${sourcePath}: "conflictSafeBackfill" must be a boolean`);
  for (const name of ['expressMaxMs', 'expressPerMinute', 'expressHeadMaxWaitMs', 'queueBypassCap', 'queueBypassMaxMs']) {
    assert(Number.isInteger(cfg[name]) && cfg[name] >= 0, `${sourcePath}: "${name}" must be a non-negative integer`);
  }
  assert(
    Number.isInteger(cfg.resourceSkipLimit) && cfg.resourceSkipLimit >= 0,
    `${sourcePath}: "resourceSkipLimit" must be a non-negative integer`,
  );
  assert(
    Number.isFinite(cfg.resourceIdleOvershootCores) && cfg.resourceIdleOvershootCores >= 0,
    `${sourcePath}: "resourceIdleOvershootCores" must be a non-negative number`,
  );
  assert(
    Number.isFinite(cfg.floorOvershootCores) && cfg.floorOvershootCores >= 0,
    `${sourcePath}: "floorOvershootCores" must be a non-negative number`,
  );
  assert(
    Number.isInteger(cfg.maxRemoteQueue) && cfg.maxRemoteQueue >= 0,
    `${sourcePath}: "maxRemoteQueue" must be a non-negative integer`,
  );
  assert(
    Number.isInteger(cfg.localTreeLockWaitMs) && cfg.localTreeLockWaitMs > 0,
    `${sourcePath}: "localTreeLockWaitMs" must be a positive integer`,
  );
  assert(
    Number.isInteger(cfg.remoteRebindIntervalMs) && cfg.remoteRebindIntervalMs >= 0,
    `${sourcePath}: "remoteRebindIntervalMs" must be a non-negative integer`,
  );
  assert(
    Number.isInteger(cfg.localFirstWaitMs) && cfg.localFirstWaitMs >= 0,
    `${sourcePath}: "localFirstWaitMs" must be a non-negative integer`,
  );
  assert(
    Number.isInteger(cfg.remoteRebindMinLocalWaitMs) && cfg.remoteRebindMinLocalWaitMs >= 0,
    `${sourcePath}: "remoteRebindMinLocalWaitMs" must be a non-negative integer`,
  );
  assert(Number.isInteger(cfg.runnerLostAfterMs) && cfg.runnerLostAfterMs >= 0, `${sourcePath}: "runnerLostAfterMs" must be a non-negative integer`);
  assert(Number.isInteger(cfg.remoteLostPollMs) && cfg.remoteLostPollMs >= 0, `${sourcePath}: "remoteLostPollMs" must be a non-negative integer`);
  assert(cfg.runnerVersionFloor === null || (typeof cfg.runnerVersionFloor === 'string' && VERSION_FLOOR_RE.test(cfg.runnerVersionFloor)), `${sourcePath}: "runnerVersionFloor" must be null or a version like "0.49.0"`);
  if (cfg.localWindow !== null) {
    const win = cfg.localWindow;
    assert(win && typeof win === 'object' && !Array.isArray(win), `${sourcePath}: "localWindow" must be null or an object`);
    for (const key of Object.keys(win)) assert(['schedule', 'lanes'].includes(key), `${sourcePath}: "localWindow" has unknown key "${key}"`);
    const problem = scheduleProblem(win.schedule);
    assert(problem === null, `${sourcePath}: "localWindow": ${problem}`);
    assert(
      Array.isArray(win.lanes) && win.lanes.length > 0 && win.lanes.every((l) => typeof l === 'string' && l.length > 0),
      `${sourcePath}: "localWindow.lanes" must be a non-empty array of lane names`,
    );
  }
  assert(isValidRequiresShape(cfg.runnerTags), `${sourcePath}: "runnerTags" must be an array of tag names (letters, digits, "." "_" "+" "-"), e.g. ["browser"]`);
  assert(CPU_LIMIT_MODES.includes(cfg.cpuLimit), `${sourcePath}: "cpuLimit" must be one of ${CPU_LIMIT_MODES.map((m) => `"${m}"`).join(', ')}, got ${JSON.stringify(cfg.cpuLimit)}`);
  assert(MEMORY_LIMIT_MODES.includes(cfg.memoryLimit), `${sourcePath}: "memoryLimit" must be one of ${MEMORY_LIMIT_MODES.map((m) => `"${m}"`).join(', ')}, got ${JSON.stringify(cfg.memoryLimit)}`);
  assert(cfg.memoryLimit !== 'enforce', `${sourcePath}: "memoryLimit": "enforce" is not yet supported (hard memory caps are tracked in BRAIN-696); use "measure" or "off"`);
  assert(Number.isInteger(cfg.runnerDownAfterMs) && cfg.runnerDownAfterMs >= 0, `${sourcePath}: "runnerDownAfterMs" must be a non-negative integer`);
  assert(Number.isInteger(cfg.remoteProbeDeadlineMs) && cfg.remoteProbeDeadlineMs > 0 && cfg.remoteProbeDeadlineMs <= MAX_TIMER_MS, `${sourcePath}: "remoteProbeDeadlineMs" must be a positive integer no larger than ${MAX_TIMER_MS} (a larger Node timer overflows to 1 ms)`);
  for (const field of ['remoteRebalanceMinQueuedMs', 'remoteRebalanceCooldownMs', 'remoteRebalanceMaxMoves', 'remoteRebalanceQueuedMax', 'remoteRefusedMaxQueuedMs']) {
    assert(Number.isInteger(cfg[field]) && cfg[field] >= 0, `${sourcePath}: "${field}" must be a non-negative integer`);
  }
  assert(Number.isInteger(cfg.remoteRebalanceIntervalMs) && cfg.remoteRebalanceIntervalMs > 0, `${sourcePath}: "remoteRebalanceIntervalMs" must be a positive integer`);
  assert(Number.isInteger(cfg.remoteSnapshotGzipLevel) && cfg.remoteSnapshotGzipLevel >= 1 && cfg.remoteSnapshotGzipLevel <= 9, `${sourcePath}: "remoteSnapshotGzipLevel" must be an integer from 1 to 9`);
  assert(typeof cfg.remoteBlobCache === 'boolean', `${sourcePath}: "remoteBlobCache" must be a boolean`);
  for (const field of ['remoteBlobCacheMaxBytes', 'remoteBlobCacheMaxAgeMs']) {
    assert(Number.isInteger(cfg[field]) && cfg[field] > 0, `${sourcePath}: "${field}" must be a positive integer`);
  }
  assert(typeof cfg.admissionLoadGate === 'boolean', `${sourcePath}: "admissionLoadGate" must be a boolean`);
  assert(typeof cfg.allocationShadow === 'boolean', `${sourcePath}: "allocationShadow" must be a boolean`);
  assert(Number.isInteger(cfg.simArmWindowMs) && cfg.simArmWindowMs > 0, `${sourcePath}: "simArmWindowMs" must be a positive integer`);
  assert(
    Number.isInteger(cfg.laneNice) && cfg.laneNice >= 0 && cfg.laneNice <= 19,
    `${sourcePath}: "laneNice" must be an integer in [0, 19]`,
  );
  validateHostAliases(cfg.hostAliases, sourcePath);
  assert(cfg.priorityNice && typeof cfg.priorityNice === 'object' && !Array.isArray(cfg.priorityNice), `${sourcePath}: "priorityNice" must be an object`);
  for (const [tier, value] of Object.entries(cfg.priorityNice)) {
    assert(isPriorityTier(tier), `${sourcePath}: "priorityNice.${tier}" is not a tier (one of ${PRIORITY_TIERS.join(', ')})`);
    assert(Number.isInteger(value) && value >= 0 && value <= 19, `${sourcePath}: "priorityNice.${tier}" must be an integer in [0, 19]`);
  }
  assert(Number.isInteger(cfg.noProgressTimeoutMs) && cfg.noProgressTimeoutMs >= 0, `${sourcePath}: "noProgressTimeoutMs" must be a non-negative integer`);
  assert(Number.isInteger(cfg.silenceTimeoutMs) && cfg.silenceTimeoutMs >= 0, `${sourcePath}: "silenceTimeoutMs" must be a non-negative integer`);
  assert(Number.isInteger(cfg.spawnDeadlineMs) && cfg.spawnDeadlineMs >= 0, `${sourcePath}: "spawnDeadlineMs" must be a non-negative integer`);
  assert(deadlineProblem(cfg.deadlineMs) === null, `${sourcePath}: "deadlineMs" ${deadlineProblem(cfg.deadlineMs)}`);
  assert(isPlainObject(cfg.laneDeadlines), `${sourcePath}: "laneDeadlines" must be an object`);
  for (const [key, ms] of Object.entries(cfg.laneDeadlines)) assert(deadlineProblem(ms) === null, `${sourcePath}: "laneDeadlines.${key}" ${deadlineProblem(ms)}`);
  assert(DEADLINE_ENFORCEMENT_MODES.includes(cfg.deadlineEnforcement), `${sourcePath}: "deadlineEnforcement" must be ${DEADLINE_ENFORCEMENT_MODES.map((m) => `"${m}"`).join(' or ')}`);
  assert(Number.isInteger(cfg.hungAfterMs) && cfg.hungAfterMs > 0, `${sourcePath}: "hungAfterMs" must be a positive integer`);
  assert(Number.isFinite(cfg.hungCpuCores) && cfg.hungCpuCores >= 0, `${sourcePath}: "hungCpuCores" must be a non-negative number`);
  assert(
    Number.isFinite(cfg.idleCreditBelowFraction) && cfg.idleCreditBelowFraction > 0 && cfg.idleCreditBelowFraction <= 1,
    `${sourcePath}: "idleCreditBelowFraction" must be a number in (0, 1]`,
  );
  assert(Number.isInteger(cfg.idleCreditAfterMs) && cfg.idleCreditAfterMs > 0, `${sourcePath}: "idleCreditAfterMs" must be a positive integer`);
  assert(cfg.idleCreditMode !== 'active', `${sourcePath}: "idleCreditMode" "active" is not implemented until BRAIN-532 step 3`);
  assert(['off', 'shadow'].includes(cfg.idleCreditMode), `${sourcePath}: "idleCreditMode" must be "off" or "shadow"`);
  assert(
    cfg.localExecution === 'allowed' || cfg.localExecution === 'refused',
    `${sourcePath}: "localExecution" must be "allowed" or "refused"`,
  );
  // BRAIN-320 S1a: how long a remote ticket may sit queued on the runner
  // before it is cancelled and treated as unconfirmed (fallback to local).
  // Absent by default (not read yet -- that is a later slice) so a config
  // written before this field exists still loads unchanged (I6).
  if (cfg.remoteQueueTimeoutMs !== undefined) {
    assert(
      Number.isInteger(cfg.remoteQueueTimeoutMs) && cfg.remoteQueueTimeoutMs > 0,
      `${sourcePath}: "remoteQueueTimeoutMs" must be a positive integer`,
    );
  }
  // BRAIN-339: how long the client keeps waiting for a remote job's result after its ssh
  // session drops while the runner still reports the job queued/running. Absent means the
  // dispatcher's 3h default.
  if (cfg.remoteResultWaitMs !== undefined) {
    assert(
      Number.isInteger(cfg.remoteResultWaitMs) && cfg.remoteResultWaitMs > 0,
      `${sourcePath}: "remoteResultWaitMs" must be a positive integer`,
    );
  }
  // BRAIN-850: how long an ssh exec channel may stay open after the runner has published a terminal result before the client settles
  // from that result. Absent means the dispatcher's 60s default; 0 turns the fallback off.
  if (cfg.remoteChannelGraceMs !== undefined) {
    assert(
      Number.isInteger(cfg.remoteChannelGraceMs) && cfg.remoteChannelGraceMs >= 0,
      `${sourcePath}: "remoteChannelGraceMs" must be a non-negative integer (0 disables)`,
    );
  }
  assert(typeof cfg.remoteDepsCache === 'boolean', `${sourcePath}: "remoteDepsCache" must be a boolean`);
  assert(
    Number.isInteger(cfg.remoteDepsCacheMaxBytes) && cfg.remoteDepsCacheMaxBytes > 0,
    `${sourcePath}: "remoteDepsCacheMaxBytes" must be a positive integer`,
  );
  const registriesError = registriesProblem(cfg.depsCacheRegistries);
  assert(registriesError === null, `${sourcePath}: "depsCacheRegistries" ${registriesError}`);
  for (const field of ['remoteArtifactMaxFileBytes', 'remoteArtifactMaxTotalBytes', 'remoteArtifactMaxCount']) {
    assert(Number.isInteger(cfg[field]) && cfg[field] > 0, `${sourcePath}: "${field}" must be a positive integer`);
  }
  for (const field of ['remoteTicketRetentionMs', 'logRetentionMs']) {
    assert(Number.isInteger(cfg[field]) && cfg[field] >= MIN_RETENTION_MS, `${sourcePath}: "${field}" must be an integer of at least ${MIN_RETENTION_MS} (one day)`);
  }
  for (const field of ['remoteGcMaxTicketsPerRun', 'remoteGcMaxExaminedPerRun', 'logGcMaxFilesPerRun']) {
    assert(Number.isInteger(cfg[field]) && cfg[field] > 0, `${sourcePath}: "${field}" must be a positive integer`);
  }
  if (cfg.runners !== undefined) validateRunners(cfg.runners, sourcePath);
  validateLanePull(cfg, sourcePath);
  validatePriorityConfig(cfg, sourcePath);
  if (cfg.deviceGates !== undefined) {
    const problem = deviceGatesProblem(cfg.deviceGates);
    assert(problem === null, `${sourcePath}: ${problem}`);
  }
}

const isPlainObject = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

// lane_queue_db is the name after the BRAIN-1098 rename; both are accepted until every host has moved.
export const LANE_QUEUE_DATABASES = Object.freeze(['lane_queue', 'lane_queue_db']);
const LANE_QUEUE_PRIMARY_LABEL = 'pg-primary';

const ROUTING_QUERY_KEYS = new Set(['host', 'hostaddr', 'port', 'dbname', 'database', 'service', 'target_session_attrs']);
const SSL_FILE_QUERY_KEYS = new Set(['sslrootcert', 'sslcert', 'sslkey']);

const decodedQueryKeys = (raw) => {
  const query = raw.includes('?') ? raw.slice(raw.indexOf('?') + 1).split('#')[0] : '';
  return query.split('&').filter(Boolean).map((pair) => decodeURIComponent(pair.split('=')[0]).toLowerCase());
};

/** Why `laneQueueUrl` is not a single direct endpoint of the lane queue database, or null. Checked on what pg connects to (`parse`), not on the raw text. */
export function laneQueueUrlProblem(raw) {
  if (typeof raw !== 'string' || !/^postgres(ql)?:\/\//.test(raw)) return 'must be a postgres:// URL';
  let keys;
  try {
    keys = decodedQueryKeys(raw);
  } catch (err) {
    return `has a malformed query string (${err.message})`;
  }
  const routing = keys.find((k) => ROUTING_QUERY_KEYS.has(k));
  if (routing !== undefined) return `must not set the "${routing}" query parameter (connection routing belongs in the URL authority and path)`;
  const sslFile = keys.find((k) => SSL_FILE_QUERY_KEYS.has(k));
  if (sslFile !== undefined) return `must not set the "${sslFile}" query parameter (TLS files belong in lanePull.caFile)`;
  let parsed;
  try {
    parsed = parsePgConnectionString(raw);
  } catch (err) {
    const authority = raw.replace(/^postgres(ql)?:\/\//, '').split(/[/?#]/)[0];
    return authority.slice(authority.lastIndexOf('@') + 1).startsWith('svc:')
      ? 'must not use a svc: host (a failover name); name the one direct endpoint'
      : `is not a valid single-host postgres:// URL (${err.message})`;
  }
  const host = parsed.host ?? '';
  if (host === '') return 'must name a host';
  if (host.startsWith('svc:')) return 'must not use a svc: host (a failover name); name the one direct endpoint';
  if (host.includes(',')) return 'must name exactly one host (multi-host URLs are refused)';
  if (host.split('.')[0].toLowerCase() === LANE_QUEUE_PRIMARY_LABEL) return `must not use the ${LANE_QUEUE_PRIMARY_LABEL} name (a moving primary); name the one direct endpoint`;
  if (!LANE_QUEUE_DATABASES.includes(parsed.database)) return `must name the lane queue database (${LANE_QUEUE_DATABASES.join(' or ')})`;
  return null;
}

/** A queue URL whose host is a Unix socket directory connects by peer auth: no TLS, no password, no CA. */
export function isSocketQueueUrl(raw) {
  return laneQueueUrlProblem(raw) === null && parsePgConnectionString(raw).host.startsWith('/');
}

const LANE_PULL_NUMBERS = ['pollMs', 'unprovenCancelLostAfterMs', 'queueUnreachableAfterMs', 'prepareBudgetMs', 'localFallbackAfterMs', 'blobRefreshAfterDays', 'rowRetentionMs', 'ledgerRetentionMs'];
// the queue's backup retention: a ledger entry must outlive every backup a restore could return
export const LEDGER_RETENTION_FLOOR_MS = 35 * 24 * 3_600_000;
const LANE_PULL_PATHS = ['passwordFile', 'caFile', 'ledgerDir'];
const RUSTFS_STRINGS = ['region', 'snapBucket', 'outBucket', 'credentialsEnvFile'];

function validateLanePull(cfg, sourcePath) {
  if (cfg.laneQueueUrl !== undefined) {
    const problem = laneQueueUrlProblem(cfg.laneQueueUrl);
    assert(problem === null, `${sourcePath}: "laneQueueUrl" ${problem}`);
  }
  const pull = cfg.lanePull;
  assert(isPlainObject(pull), `${sourcePath}: "lanePull" must be an object`);
  assert(typeof pull.enabled === 'boolean', `${sourcePath}: "lanePull.enabled" must be a boolean`);
  assert(typeof pull.blobGc === 'boolean', `${sourcePath}: "lanePull.blobGc" must be a boolean`);
  assert(typeof pull.budgetEnforce === 'boolean', `${sourcePath}: "lanePull.budgetEnforce" must be a boolean`);
  assert(typeof pull.localFallbackWhenUnreachable === 'boolean', `${sourcePath}: "lanePull.localFallbackWhenUnreachable" must be a boolean`);
  for (const field of LANE_PULL_NUMBERS) assert(Number.isInteger(pull[field]) && pull[field] > 0, `${sourcePath}: "lanePull.${field}" must be a positive integer`);
  assert(pull.ledgerRetentionMs >= LEDGER_RETENTION_FLOOR_MS, `${sourcePath}: "lanePull.ledgerRetentionMs" must be at least ${LEDGER_RETENTION_FLOOR_MS} (35 days, the queue's backup retention)`);
  assert(pull.queuedTimeoutMs === undefined || (Number.isInteger(pull.queuedTimeoutMs) && pull.queuedTimeoutMs > 0), `${sourcePath}: "lanePull.queuedTimeoutMs" must be a positive integer`);
  if (pull.queuedTimeoutMsByLane !== undefined) {
    assert(isPlainObject(pull.queuedTimeoutMsByLane), `${sourcePath}: "lanePull.queuedTimeoutMsByLane" must be an object of lane name to milliseconds`);
    for (const [lane, ms] of Object.entries(pull.queuedTimeoutMsByLane)) assert(Number.isInteger(ms) && ms > 0, `${sourcePath}: "lanePull.queuedTimeoutMsByLane.${lane}" must be a positive integer`);
  }
  for (const field of LANE_PULL_PATHS) {
    if (pull[field] !== undefined) assert(typeof pull[field] === 'string' && pull[field].length > 0, `${sourcePath}: "lanePull.${field}" must be a non-empty string`);
  }
  if (isSocketQueueUrl(cfg.laneQueueUrl)) {
    for (const field of ['passwordFile', 'caFile']) assert(pull[field] === undefined, `${sourcePath}: "lanePull.${field}" must not be set with a Unix socket "laneQueueUrl" (peer auth uses no password and no TLS)`);
  }
  assert(isPlainObject(pull.rustfs), `${sourcePath}: "lanePull.rustfs" must be an object`);
  for (const field of RUSTFS_STRINGS) {
    if (pull.rustfs[field] !== undefined) assert(typeof pull.rustfs[field] === 'string' && pull.rustfs[field].length > 0, `${sourcePath}: "lanePull.rustfs.${field}" must be a non-empty string`);
  }
  if (pull.rustfs.endpoint !== undefined) {
    assert(typeof pull.rustfs.endpoint === 'string' && /^https?:\/\/[^/\s]+\/?$/.test(pull.rustfs.endpoint), `${sourcePath}: "lanePull.rustfs.endpoint" must be an http(s) origin such as https://host:9000`);
  }
  if (pull.enabled) {
    const missing = [
      ['laneQueueUrl', cfg.laneQueueUrl],
      ...(isSocketQueueUrl(cfg.laneQueueUrl) ? [] : [['lanePull.passwordFile', pull.passwordFile], ['lanePull.caFile', pull.caFile]]),
      ['lanePull.rustfs.endpoint', pull.rustfs.endpoint],
      ['lanePull.rustfs.credentialsEnvFile', pull.rustfs.credentialsEnvFile],
    ].filter(([, value]) => value === undefined);
    assert(missing.length === 0, `${sourcePath}: "lanePull.enabled" needs ${missing.map(([name]) => `"${name}"`).join(', ')}`);
  }
}

function validatePriorityConfig(cfg, sourcePath) {
  assert(
    Number.isInteger(cfg.priorityAgingMs) && cfg.priorityAgingMs >= 60_000 && cfg.priorityAgingMs <= 3_600_000,
    `${sourcePath}: "priorityAgingMs" must be an integer in [60000, 3600000]`,
  );
  assert(
    Number.isInteger(cfg.priorityAgeMaxMs) && cfg.priorityAgeMaxMs >= cfg.priorityAgingMs && cfg.priorityAgeMaxMs <= 86_400_000,
    `${sourcePath}: "priorityAgeMaxMs" must be an integer in [priorityAgingMs, 86400000]`,
  );
  const weights = cfg.priorityWeights;
  assert(weights && typeof weights === 'object' && !Array.isArray(weights), `${sourcePath}: "priorityWeights" must be an object`);
  for (const name of ['tier', 'age']) {
    assert(
      Number.isFinite(weights[name]) && weights[name] >= 0.01 && weights[name] <= 100,
      `${sourcePath}: "priorityWeights.${name}" must be a number in [0.01, 100]`,
    );
  }
  assert(weights.age >= weights.tier, `${sourcePath}: "priorityWeights.age" must be >= "priorityWeights.tier" (a low ticket must be able to reach the ceiling)`);
  assert(weights.fairshare === 0, `${sourcePath}: "priorityWeights.fairshare" must be exactly 0 until its factor exists`);
  assert(
    Number.isInteger(cfg.maxQueuedHighPerRepo) && cfg.maxQueuedHighPerRepo >= 0,
    `${sourcePath}: "maxQueuedHighPerRepo" must be a non-negative integer`,
  );
}

export const RUNNER_NAME_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;
const RUNNER_TRANSPORTS = ['push', 'pull'];

/** BRAIN-1036: the runners a dispatcher reaches over ssh. Every placement, rebind, ping and status path that dials a runner reads this list, never `cfg.runners`. */
export const pushRunners = (cfg) => (cfg?.runners ?? []).filter((r) => r.transport !== 'pull');
export const pullRunners = (cfg) => (cfg?.runners ?? []).filter((r) => r.transport === 'pull');
/** Why no push runner was tried. A pull-only fleet is not an empty one: its runners claim from the lane queue (BRAIN-1301). */
export function noPushRunnersReason(cfg) {
  const pull = pullRunners(cfg).map((r) => (r.offline ? `${r.name} (offline)` : r.name));
  return pull.length ? `no push runners; pull runners claim from the lane queue: ${pull.join(', ')}` : 'no runners configured';
}

/** How long a pull ticket may sit unclaimed before the supervisor withdraws it, per lane then globally; undefined is unbounded. */
/** Whether this host may run `ticket` itself while the pull queue is unreachable: opted in per host, not opted out per lane, and never a dispatch-only host. */
export const pullLocalFallbackEnabled = (cfg, ticket) => cfg?.lanePull?.localFallbackWhenUnreachable === true && ticket?.pullLocalFallback !== false && !isDispatchOnly(cfg);

export const pullQueuedTimeoutMs = (cfg, lane) => cfg?.lanePull?.queuedTimeoutMsByLane?.[lane] ?? cfg?.lanePull?.queuedTimeoutMs;

/** Whether the config alone says pull dispatch is usable: enabled, a pull runner, and every connection key present. Reads nothing from disk or the network. */
export function pullConfigured(cfg) {
  const pull = cfg?.lanePull;
  return (
    pull?.enabled === true &&
    pullRunners(cfg).length > 0 &&
    typeof cfg.laneQueueUrl === 'string' &&
    [...(isSocketQueueUrl(cfg.laneQueueUrl) ? [] : [pull.passwordFile, pull.caFile]), pull.rustfs?.endpoint, pull.rustfs?.credentialsEnvFile].every((value) => typeof value === 'string')
  );
}

/**
 * BRAIN-319 T3a: `runners` is optional and absent by default, so a config
 * written before this field exists still loads unchanged (I6). Each entry's
 * `ssh` is a destination string handed to the ssh binary as its OWN argv
 * element (never through a shell) -- rejecting a leading `-` here is the
 * only line of defense against it being read as an ssh option instead of a
 * destination.
 */
function validateRunners(runners, sourcePath) {
  assert(Array.isArray(runners), `${sourcePath}: "runners" must be an array`);
  const seenNames = new Set();
  for (const runner of runners) {
    assert(runner && typeof runner === 'object', `${sourcePath}: each "runners" entry must be an object`);
    assert(
      typeof runner.name === 'string' && RUNNER_NAME_RE.test(runner.name),
      `${sourcePath}: runner "name" must match ${RUNNER_NAME_RE}`,
    );
    assert(!seenNames.has(runner.name), `${sourcePath}: duplicate runner name "${runner.name}"`);
    seenNames.add(runner.name);
    if (runner.transport !== undefined) {
      assert(RUNNER_TRANSPORTS.includes(runner.transport), `${sourcePath}: runner "${runner.name}".transport must be "push" or "pull"`);
    }
    if (runner.transport !== 'pull' || runner.ssh !== undefined) {
      assert(
        typeof runner.ssh === 'string' && runner.ssh.length > 0 && !runner.ssh.startsWith('-'),
        `${sourcePath}: runner "${runner.name}".ssh must be a non-empty string not starting with "-"`,
      );
    }
    if (runner.root !== undefined) {
      assert(typeof runner.root === 'string' && runner.root.length > 0, `${sourcePath}: runner "${runner.name}".root must be a non-empty string`);
    }
    if (runner.shell !== undefined) {
      assert(typeof runner.shell === 'string' && runner.shell.length > 0, `${sourcePath}: runner "${runner.name}".shell must be a non-empty string`);
    }
    // BRAIN-436: whether a ticket withdrawn from another runner may be sent here. Free cores say little about a runner whose
    // other workloads outweigh lanes (e.g. sims running at a higher CPUWeight), so such a runner opts out.
    if (runner.rebalanceTarget !== undefined) {
      assert(typeof runner.rebalanceTarget === 'boolean', `${sourcePath}: runner "${runner.name}".rebalanceTarget must be a boolean`);
    }
    if (runner.speedFactor !== undefined) {
      assert(
        Number.isFinite(runner.speedFactor) && runner.speedFactor > 0 && runner.speedFactor <= 4,
        `${sourcePath}: runner "${runner.name}".speedFactor must be a number in (0, 4]`,
      );
    }
    // BRAIN-548: how many times slower this runner is than this machine, used until history has enough paired runs to measure it.
    if (runner.speedRatio !== undefined) {
      assert(Number.isFinite(runner.speedRatio) && runner.speedRatio >= 1, `${sourcePath}: runner "${runner.name}".speedRatio must be a number >= 1`);
    }
    // BRAIN-594: operator says this runner is down for a while: never chosen, its unresolved attempts settle as lost at once.
    if (runner.offline !== undefined) {
      assert(typeof runner.offline === 'boolean', `${sourcePath}: runner "${runner.name}".offline must be a boolean`);
    }
    // BRAIN-533: when the runner is powered on; absent means always available.
    if (runner.schedule !== undefined) {
      const problem = scheduleProblem(runner.schedule);
      assert(problem === null, `${sourcePath}: runner "${runner.name}": ${problem}`);
    }
  }
}

/**
 * BRAIN-320 S1b: the shape rules for a lane's `remoteDeps` -- non-empty
 * array of "." or a canonical relative path, no duplicates -- shared between
 * `.lane-broker.json` validation (below) and the runner's own re-validation
 * of a protocol-2 header's `remoteDeps` field (remote-runner.js), so the two
 * ends never drift apart on what counts as a valid value.
 */
export function isValidRemoteDepsShape(dirs) {
  if (!Array.isArray(dirs) || dirs.length === 0) return false;
  const seen = new Set();
  for (const dir of dirs) {
    if (dir !== '.' && !(typeof dir === 'string' && isCanonicalRelPath(dir))) return false;
    if (seen.has(dir)) return false;
    seen.add(dir);
  }
  return true;
}

/** PKG-277: `remoteDepsCacheKeyFiles` -- a non-empty array of canonical repo-relative paths, no duplicates, none inside node_modules or .git. Shared with the runner's header check. */
export function isValidDepsKeyFilesShape(files) {
  if (!Array.isArray(files) || files.length === 0) return false;
  const seen = new Set();
  for (const file of files) {
    if (!isCanonicalRelPath(file) || file.split('/').some((seg) => seg === 'node_modules' || seg === '.git') || seen.has(file)) return false;
    seen.add(file);
  }
  return true;
}

/** Same sharing rationale as `isValidRemoteDepsShape` above, for `remoteSetup`. */
export function isValidRemoteSetupShape(setup) {
  if (!Array.isArray(setup) || setup.length === 0) return false;
  return setup.every((argv) => Array.isArray(argv) && argv.length > 0 && argv.every((a) => typeof a === 'string' && a.length > 0));
}

/** Sanity bound on a lane's declared `cpuCores`/`minCpuCores`: no machine has more, and an absurd claim is a typo. */
export const MAX_LANE_CPU_CORES = 1024;

/** BRAIN-398: a glob segment is plain text plus `*` (any run within the segment), or exactly `**` (any number of segments). */
function isValidArtifactSegment(seg) {
  return !seg.includes('**') || seg === '**';
}

/** BRAIN-398: the glob-free directory a pattern lives under (`out/*.json` -> `out`; `*.json` and `**\/x` -> ''). */
export function literalDirPrefix(pattern) {
  const segs = pattern.split('/').slice(0, -1);
  const end = segs.findIndex((seg) => seg.includes('*'));
  return (end === -1 ? segs : segs.slice(0, end)).join('/');
}

export const REMOTE_ARTIFACTS_ON = ['success', 'always'];
const REMOTE_POLICIES = ['remote-first', 'local-first', 'speed-aware'];
export const MAX_REMOTE_ARTIFACT_PATTERNS = 50;

/**
 * BRAIN-398: the shape rules for a lane's `remoteArtifacts` -- a non-empty array of canonical relative paths or simple
 * globs, no duplicates -- shared between `.lane-broker.json` validation and the runner's own re-validation of the
 * dispatch header, same as `isValidRemoteDepsShape`.
 */
export function isValidRemoteArtifactsShape(patterns) {
  if (!Array.isArray(patterns) || patterns.length === 0 || patterns.length > MAX_REMOTE_ARTIFACT_PATTERNS) return false;
  const seen = new Set();
  for (const pattern of patterns) {
    if (typeof pattern !== 'string' || !isCanonicalRelPath(pattern)) return false;
    if (!pattern.split('/').every(isValidArtifactSegment)) return false;
    if (literalDirPrefix(pattern) === '') return false;
    if (seen.has(pattern)) return false;
    seen.add(pattern);
  }
  return true;
}

/** BRAIN-379: a lane's allocation class; an undeclared class is 'test'. */
export const LANE_CLASSES = ['test', 'sim'];


function assertNoHookKeys(config, where) {
  const keys = unsupportedHookKeys(config);
  assert(keys.length === 0, hookRefusalMessage(where, keys));
}

/** BRAIN-623: `requires` names executables a runner must have on PATH for the lane (repo level and lane level); BRAIN-649 `requiresTags` and `runnerTags` share the name shape. */
function assertRequires(requires, where) {
  assert(isValidRequiresShape(requires), `${where} must be an array of executable names (letters, digits, "." "_" "+" "-"; no paths), e.g. ["rg", "poetry"]`);
}

/** BRAIN-2074: `requires` also takes the requirement grammar. */
function assertRequirements(requires, where) {
  assert(isValidRequirementList(requires), `${where} must be an array of executable names (letters, digits, "." "_" "+" "-"; no paths) or requirements tool:<exe>[>=<version>], os:<darwin|linux|win32>, arch:<arm64|x64>, browser:<chromium|webkit|firefox>, repo-read:<repo>, e.g. ["rg", "tool:node>=22", "os:linux"]`);
}

function validateRepoConfig(cfg, sourcePath) {
  assert(cfg && typeof cfg === 'object', `${sourcePath}: config must be an object`);
  assert(Number.isInteger(cfg.version), `${sourcePath}: "version" must be an integer`);
  assert(cfg.lanes && typeof cfg.lanes === 'object' && !Array.isArray(cfg.lanes), `${sourcePath}: "lanes" must be an object`);
  assertNoHookKeys(cfg, sourcePath);
  if (cfg.requires !== undefined) assertRequirements(cfg.requires, `${sourcePath}: "requires"`);
  if (cfg.requiresTags !== undefined) assertRequires(cfg.requiresTags, `${sourcePath}: "requiresTags"`);
  for (const [name, lane] of Object.entries(cfg.lanes)) {
    assert(lane && typeof lane === 'object', `${sourcePath}: lane "${name}" must be an object`);
    assert(Number.isFinite(lane.weight) && lane.weight > 0, `${sourcePath}: lane "${name}".weight must be a positive number`);
    if (lane.cpuCores === undefined) assert(lane.weight >= MIN_CPU_GRANT_CORES, `${sourcePath}: lane "${name}".weight must be >= ${MIN_CPU_GRANT_CORES} (it is the CPU claim when cpuCores is unset)`);
    if (lane.cpuCores !== undefined) {
      assert(Number.isFinite(lane.cpuCores) && lane.cpuCores > 0, `${sourcePath}: lane "${name}".cpuCores must be a positive number`);
      assert(lane.cpuCores >= MIN_CPU_GRANT_CORES, `${sourcePath}: lane "${name}".cpuCores must be >= ${MIN_CPU_GRANT_CORES}`);
      assert(lane.cpuCores <= MAX_LANE_CPU_CORES, `${sourcePath}: lane "${name}".cpuCores must be <= ${MAX_LANE_CPU_CORES}`);
    }
    if (lane.maxExecutionCpuCores !== undefined) {
      assert(Number.isInteger(lane.maxExecutionCpuCores) && lane.maxExecutionCpuCores > 0,
        `${sourcePath}: lane "${name}".maxExecutionCpuCores must be a positive integer`);
    }
    if (lane.minCpuCores !== undefined) {
      assert(Number.isFinite(lane.minCpuCores) && lane.minCpuCores > 0, `${sourcePath}: lane "${name}".minCpuCores must be a positive number`);
      // an unset cpuCores resolves to weight (resolveTicketResources), so that is the claim the floor sits under
      assert(lane.minCpuCores >= MIN_CPU_GRANT_CORES, `${sourcePath}: lane "${name}".minCpuCores must be >= ${MIN_CPU_GRANT_CORES}`);
      assert(lane.minCpuCores <= MAX_LANE_CPU_CORES, `${sourcePath}: lane "${name}".minCpuCores must be <= ${MAX_LANE_CPU_CORES}`);
      const claim = lane.cpuCores ?? lane.weight;
      assert(lane.minCpuCores <= claim, `${sourcePath}: lane "${name}".minCpuCores (${lane.minCpuCores}) must be <= its cpuCores (${claim})`);
    }
    if (lane.memoryBytes !== undefined) {
      assert(Number.isFinite(lane.memoryBytes) && lane.memoryBytes > 0, `${sourcePath}: lane "${name}".memoryBytes must be a positive number`);
    }
    if (lane.localRefused !== undefined) {
      assert(typeof lane.localRefused === 'boolean', `${sourcePath}: lane "${name}".localRefused must be a boolean`);
    }
    if (lane.localReason !== undefined) {
      assert(typeof lane.localReason === 'string', `${sourcePath}: lane "${name}".localReason must be a string`);
    }
    if (lane.pullLocalFallback !== undefined) {
      assert(typeof lane.pullLocalFallback === 'boolean', `${sourcePath}: lane "${name}".pullLocalFallback must be a boolean`);
    }
    if (lane.nice !== undefined) {
      assert(
        Number.isInteger(lane.nice) && lane.nice >= 0 && lane.nice <= 19,
        `${sourcePath}: lane "${name}".nice must be an integer in [0, 19]`,
      );
    }
    if (lane.noProgressTimeoutMs !== undefined) {
      assert(
        Number.isInteger(lane.noProgressTimeoutMs) && lane.noProgressTimeoutMs >= 0,
        `${sourcePath}: lane "${name}".noProgressTimeoutMs must be a non-negative integer (0 disables)`,
      );
    }
    if (lane.deadlineMs !== undefined) {
      assert(deadlineProblem(lane.deadlineMs) === null, `${sourcePath}: lane "${name}".deadlineMs ${deadlineProblem(lane.deadlineMs)} (omit it to use the global value)`);
    }
    if (lane.silenceTimeoutMs !== undefined) {
      assert(
        Number.isInteger(lane.silenceTimeoutMs) && lane.silenceTimeoutMs >= 0,
        `${sourcePath}: lane "${name}".silenceTimeoutMs must be a non-negative integer (0 disables)`,
      );
    }
    if (lane.class !== undefined) {
      assert(LANE_CLASSES.includes(lane.class), `${sourcePath}: lane "${name}".class must be "test" or "sim"`);
    }
    if (lane.priority !== undefined) {
      assert(isPriorityTier(lane.priority), `${sourcePath}: lane "${name}".priority must be one of ${PRIORITY_TIERS.join(', ')}`);
    }
    if (lane.rightSize !== undefined) {
      assert(typeof lane.rightSize === 'boolean', `${sourcePath}: lane "${name}".rightSize must be a boolean`);
    }
    if (lane.aging !== undefined) {
      assert(typeof lane.aging === 'boolean', `${sourcePath}: lane "${name}".aging must be a boolean`);
    }
    if (lane.exclusive !== undefined) {
      assert(typeof lane.exclusive === 'boolean', `${sourcePath}: lane "${name}".exclusive must be a boolean`);
    }
    if (lane.exclusivePurpose !== undefined) {
      assert(EXCLUSIVE_PURPOSES.includes(lane.exclusivePurpose), `${sourcePath}: lane "${name}".exclusivePurpose must be ${EXCLUSIVE_PURPOSES.map((p) => `"${p}"`).join(' or ')}`);
    }
    if (lane.exclusiveDeadlineMs !== undefined) {
      const problem = exclusiveDeadlineProblem(lane.exclusiveDeadlineMs);
      assert(problem === null, `${sourcePath}: lane "${name}".exclusiveDeadlineMs ${problem}`);
    }
    if (lane.cache !== undefined) {
      assert(typeof lane.cache === 'boolean', `${sourcePath}: lane "${name}".cache must be a boolean`);
    }
    // BRAIN-403: hooks are host-only and not supported yet; a lane carrying them is refused rather than silently ignored
    assertNoHookKeys(lane, `${sourcePath}: lane "${name}"`);
    if (lane.classEnforcement !== undefined) {
      assert(lane.classEnforcement === 'required', `${sourcePath}: lane "${name}".classEnforcement must be "required"`);
    }
    if (lane.maxConcurrent !== undefined) {
      assert(
        Number.isInteger(lane.maxConcurrent) && lane.maxConcurrent >= 1,
        `${sourcePath}: lane "${name}".maxConcurrent must be an integer >= 1`,
      );
    }
    if (lane.remote !== undefined) {
      assert(typeof lane.remote === 'boolean', `${sourcePath}: lane "${name}".remote must be a boolean`);
    }
    if (lane.requires !== undefined) assertRequirements(lane.requires, `${sourcePath}: lane "${name}".requires`);
    if (lane.requiresTags !== undefined) assertRequires(lane.requiresTags, `${sourcePath}: lane "${name}".requiresTags`);
    if (lane.avoidTags !== undefined) {
      assertRequires(lane.avoidTags, `${sourcePath}: lane "${name}".avoidTags`);
      const both = lane.avoidTags.filter((tag) => [...(cfg.requiresTags ?? []), ...(lane.requiresTags ?? [])].includes(tag));
      assert(both.length === 0, `${sourcePath}: lane "${name}" both requires and avoids tag ${both.join(', ')}`);
    }
    if (lane.remoteDeps !== undefined) {
      assert(
        isValidRemoteDepsShape(lane.remoteDeps),
        `${sourcePath}: lane "${name}".remoteDeps must be a non-empty array of "." or canonical relative paths, no duplicates`,
      );
    }
    if (lane.remoteSetup !== undefined) {
      assert(
        isValidRemoteSetupShape(lane.remoteSetup),
        `${sourcePath}: lane "${name}".remoteSetup must be a non-empty array of non-empty arrays of non-empty strings`,
      );
    }
    if (lane.remoteArtifacts !== undefined) {
      assert(
        isValidRemoteArtifactsShape(lane.remoteArtifacts),
        `${sourcePath}: lane "${name}".remoteArtifacts must be a non-empty array (at most ${MAX_REMOTE_ARTIFACT_PATTERNS}) of canonical relative paths or globs ("*" within a segment, "**" as a whole segment), each under a literal directory (so "**/*.json" and "*.json" are refused), no duplicates`,
      );
    }
    if (lane.remoteExclude !== undefined) {
      const problem = remoteExcludeShapeProblem(lane.remoteExclude) ?? remoteExcludeConflict(lane.remoteExclude, { remoteDeps: lane.remoteDeps });
      assert(problem === null, `${sourcePath}: lane "${name}".remoteExclude ${problem}`);
    }
    if (lane.remoteArtifactsOn !== undefined) {
      assert(REMOTE_ARTIFACTS_ON.includes(lane.remoteArtifactsOn), `${sourcePath}: lane "${name}".remoteArtifactsOn must be "success" or "always"`);
    }
    if (lane.remotePolicy !== undefined) {
      assert(REMOTE_POLICIES.includes(lane.remotePolicy), `${sourcePath}: lane "${name}".remotePolicy must be "remote-first", "local-first" or "speed-aware"`);
    }
    if (lane.localFirstWaitMs !== undefined) {
      assert(Number.isInteger(lane.localFirstWaitMs) && lane.localFirstWaitMs >= 0, `${sourcePath}: lane "${name}".localFirstWaitMs must be a non-negative integer`);
    }
    assert(lane.remoteExclusive === undefined, `${sourcePath}: ${remoteExclusiveRefusal(name)}`);
    for (const field of ['remoteDepsCache', 'remoteDepsCacheRootScriptsSafe', 'remoteDepsCacheKeyFilesCoverInstallScripts', 'remoteOmitEscapingSymlinks', 'prewarm']) {
      if (lane[field] !== undefined) assert(typeof lane[field] === 'boolean', `${sourcePath}: lane "${name}".${field} must be a boolean`);
    }
    if (lane.remoteDepsCacheKeyFiles !== undefined) {
      assert(
        isValidDepsKeyFilesShape(lane.remoteDepsCacheKeyFiles),
        `${sourcePath}: lane "${name}".remoteDepsCacheKeyFiles must be a non-empty array of canonical relative paths (no "..", "." or empty segments, no backslash, no trailing slash, nothing under node_modules or .git), no duplicates`,
      );
      assert(
        lane.remoteDepsCacheRootScriptsSafe === true,
        `${sourcePath}: lane "${name}".remoteDepsCacheKeyFiles requires remoteDepsCacheRootScriptsSafe: true`,
      );
      const excluded = lane.remoteExclude === undefined ? null : lane.remoteDepsCacheKeyFiles.find((file) => excludingPattern(lane.remoteExclude, file));
      assert(excluded === null || excluded === undefined, `${sourcePath}: lane "${name}".remoteDepsCacheKeyFiles path "${excluded}" is excluded by remoteExclude`);
    }
    if (lane.remoteDepsCacheKeyFilesCoverInstallScripts === true) {
      assert(
        isValidDepsKeyFilesShape(lane.remoteDepsCacheKeyFiles),
        `${sourcePath}: lane "${name}".remoteDepsCacheKeyFilesCoverInstallScripts requires remoteDepsCacheKeyFiles`,
      );
    }
  }
  if (cfg.conflicts !== undefined) {
    assert(Array.isArray(cfg.conflicts), `${sourcePath}: "conflicts" must be an array of pairs`);
    for (const pair of cfg.conflicts) {
      assert(Array.isArray(pair) && pair.length === 2, `${sourcePath}: each "conflicts" entry must be a 2-element array`);
    }
  }
  if (cfg.undeclaredLanes !== undefined) {
    if (cfg.undeclaredLanes === 'allow' || cfg.undeclaredLanes === 'refuse') {
      // valid string forms
    } else if (cfg.undeclaredLanes && typeof cfg.undeclaredLanes === 'object' && !Array.isArray(cfg.undeclaredLanes)) {
      // BRAIN-325: {"as": "<declared lane>"} -- an undeclared lane is allowed
      // and inherits sizing/remote settings from the named declared lane. See
      // resolveTicketConfig's own doc comment for what is/isn't inherited.
      const keys = Object.keys(cfg.undeclaredLanes);
      assert(
        keys.length === 1 && keys[0] === 'as',
        `${sourcePath}: "undeclaredLanes" object must have exactly the key "as"`,
      );
      assert(
        typeof cfg.undeclaredLanes.as === 'string' && cfg.undeclaredLanes.as.length > 0,
        `${sourcePath}: "undeclaredLanes.as" must be a non-empty string`,
      );
      assert(
        Object.prototype.hasOwnProperty.call(cfg.lanes, cfg.undeclaredLanes.as),
        `${sourcePath}: "undeclaredLanes.as" must name a declared lane`,
      );
      assert(
        cfg.lanes[cfg.undeclaredLanes.as].localRefused !== true,
        `${sourcePath}: "undeclaredLanes.as" template lane "${cfg.undeclaredLanes.as}" must not be localRefused`,
      );
    } else {
      assert(
        false,
        `${sourcePath}: "undeclaredLanes" must be "allow" or "refuse" (or an object {"as": "<declared lane>"})`,
      );
    }
  }
}

/**
 * BRAIN-380 precedence: `lane run --priority`, then env `LANE_BROKER_PRIORITY`, then the lane's
 * `.lane-broker.json` tier (the `undeclaredLanes` template is already folded into `configTier`),
 * then medium. A value is validated only when it is the one that applies; an invalid one throws
 * ConfigError, which `lane run` maps to exit 64.
 */
export function resolvePriority({ cli, env, configTier, exclusive = false }) {
  const choose = (value, source) => {
    assert(isPriorityTier(value), `${source} must be one of ${PRIORITY_TIERS.join(', ')} (got "${value}")`);
    return value;
  };
  if (cli !== undefined) return choose(cli, '--priority');
  if (env !== undefined) return choose(env, 'LANE_BROKER_PRIORITY');
  // BRAIN-403: an exclusive defaults to high, still under cli > env > lane config
  return configTier ?? (exclusive ? 'high' : DEFAULT_PRIORITY);
}

export const CONFIG_OVERLAY_DIR = 'config.d';

export const LIVE_RELOAD_KEYS = Object.freeze(['capacity', 'cpuAdmissionPercent', 'cpuReserveCores', 'memoryReserveBytes', 'schedulerMode', 'sampleMs', 'laneNice', 'priorityNice', 'localExecution', 'deviceGates']);

const withoutUnderscoreKeys = (obj) => (isPlainObject(obj) ? Object.fromEntries(Object.entries(obj).filter(([key]) => !key.startsWith('_'))) : obj);

function parseConfigFile(file, text) {
  try {
    return withoutUnderscoreKeys(JSON.parse(text));
  } catch (err) {
    throw new ConfigError(`${file}: invalid JSON (${err.message})`);
  }
}

const overlayNames = (home) => {
  try {
    return fs.readdirSync(path.join(home, CONFIG_OVERLAY_DIR)).filter((name) => name.endsWith('.json')).sort();
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return [];
    throw new ConfigError(`${path.join(home, CONFIG_OVERLAY_DIR)}: unreadable (${err.code ?? err.message})`);
  }
};

function readOverlay(home, name) {
  const file = path.join(home, CONFIG_OVERLAY_DIR, name);
  let text;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch (err) {
    throw new ConfigError(`${file}: unreadable (${err.code ?? err.message})`);
  }
  const parsed = parseConfigFile(file, text);
  if (!isPlainObject(parsed)) throw new ConfigError(`${file}: overlay must be a JSON object`);
  const outside = Object.keys(parsed).find((key) => !LIVE_RELOAD_KEYS.includes(key));
  if (outside !== undefined) throw new ConfigError(`${file}: "${outside}" cannot be set in an overlay (only ${LIVE_RELOAD_KEYS.join(', ')}); keep it in config.json`);
  return { source: `${CONFIG_OVERLAY_DIR}/${name}`, file, parsed };
}

function mergeNestedDefaults(cfg, parsed) {
  // A partial `priorityWeights` overrides only the weights it names; the age cap follows the aging step unless set.
  if (parsed.priorityWeights && typeof parsed.priorityWeights === 'object' && !Array.isArray(parsed.priorityWeights)) {
    cfg.priorityWeights = { ...DEFAULT_GLOBAL_CONFIG.priorityWeights, ...parsed.priorityWeights };
  }
  if (isPlainObject(parsed.lanePull)) {
    cfg.lanePull = {
      ...DEFAULT_GLOBAL_CONFIG.lanePull,
      ...parsed.lanePull,
      rustfs: { ...DEFAULT_GLOBAL_CONFIG.lanePull.rustfs, ...(isPlainObject(parsed.lanePull.rustfs) ? parsed.lanePull.rustfs : {}) },
    };
  }
  if (parsed.priorityAgeMaxMs === undefined && Number.isInteger(cfg.priorityAgingMs)) {
    cfg.priorityAgeMaxMs = 2 * cfg.priorityAgingMs;
  }
}

const overlaysSetting = (message, layers, keySource) => layers.filter((layer) => layer.source !== 'config.json' && Object.entries(keySource).some(([key, source]) => source === layer.source && message.includes(`"${key}`)));

export function loadEffectiveGlobalConfig({ home = brokerHome() } = {}) {
  const file = path.join(home, 'config.json');
  const layers = [];
  const warnings = [];
  let missing = false;
  try {
    layers.push({ source: 'config.json', file, parsed: parseConfigFile(file, fs.readFileSync(file, 'utf8')) });
  } catch (err) {
    if (err instanceof ConfigError) throw err;
    // BRAIN-321: only a genuinely ABSENT file is "no config". An inaccessible one (EACCES, a parent dir we cannot enter, ...) leaves the
    // class policy unknown (`ConfigError`), and a file that disappeared after a `classes` block was in force keeps the fence; either way sims are denied.
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') missing = true;
    // thrown, so `reloadGlobalConfig` keeps the PREVIOUS config's other settings (capacity, reserves, runners) and marks only the class policy invalid
    else throw new ConfigError(`${file}: unreadable (${err.code ?? err.message})`);
  }
  for (const name of overlayNames(home)) {
    try {
      layers.push(readOverlay(home, name));
    } catch (err) {
      if (!(err instanceof ConfigError)) throw err;
      warnings.push(err.message);
    }
  }
  let active = layers;
  let parsed;
  let keySource;
  let cfg;
  for (;;) {
    parsed = {};
    keySource = {};
    for (const layer of active) {
      for (const [key, value] of Object.entries(layer.parsed ?? {})) {
        parsed[key] = value;
        keySource[key] = layer.source;
      }
    }
    cfg = { ...DEFAULT_GLOBAL_CONFIG, ...parsed };
    mergeNestedDefaults(cfg, parsed);
    try {
      validateGlobalConfig(cfg, file);
      break;
    } catch (err) {
      const blamed = err instanceof ConfigError ? overlaysSetting(err.message, active, keySource) : [];
      if (blamed.length === 0) throw err;
      warnings.push(`${blamed.map((layer) => layer.file).join(', ')}${err.message.slice(file.length)}; ignored`);
      active = active.filter((layer) => !blamed.includes(layer));
    }
  }
  // BRAIN-321: a broken `classes` block must not take the whole config (and every lane) down with it, nor read as "no caps":
  // it is set aside and the sim class is ineligible until it is fixed (see resolveClasses).
  if (cfg.classes !== undefined) {
    try {
      validateClasses(cfg.classes, file);
    } catch (err) {
      if (!(err instanceof ClassesConfigError)) throw err;
      delete cfg.classes;
      cfg.classesInvalid = err.message;
    }
  } else if (missing && classesFenceHeld()) {
    cfg.classesInvalid = `${file} is gone but a classes block was in force; restore it (or remove ${paths(stateHome()).classesConfigured})`;
  }
  setClassesFence(cfg.classes !== undefined || cfg.classesInvalid !== undefined);
  const config = applyOfflineMarks(cfg, readOfflineMarks(stateHome()));
  return { config, warnings, sources: Object.fromEntries(Object.keys(config).map((key) => [key, keySource[key] ?? 'default'])), files: active.map((layer) => layer.source) };
}

export function loadGlobalConfig({ home = brokerHome() } = {}) {
  const { config, warnings } = loadEffectiveGlobalConfig({ home });
  return warnings.length ? { ...config, overlayWarnings: warnings } : config;
}

const classesFenceFile = () => paths(stateHome()).classesConfigured;
const classesFenceHeld = () => fs.existsSync(classesFenceFile());

/** Durably record (in the broker's state dir) whether a config with a `classes` block has been loaded; written only on change. */
function setClassesFence(inForce) {
  if (inForce === classesFenceHeld()) return;
  try {
    if (inForce) {
      fs.mkdirSync(path.dirname(classesFenceFile()), { recursive: true });
      fs.writeFileSync(classesFenceFile(), `${new Date().toISOString()}\n`);
    } else fs.rmSync(classesFenceFile(), { force: true });
  } catch {
    // an unwritable state dir cannot hold a fence; admission fails there on its own
  }
}

/**
 * Re-read the global config for a long-running process (the supervisor's
 * polling loop). A supervisor holding a stale snapshot forever is the bug
 * this exists to fix: it must notice a threshold change within one
 * `sampleMs`, not never. But it must also never crash, or silently change
 * behaviour, because someone saved a broken config while it's mid-run — an
 * operator mid-edit, a half-written file, or a typo should degrade to "keep
 * doing what you were doing" rather than take down every running lane. So
 * any read/parse/validation failure here falls back to `previous` (or
 * `DEFAULT_GLOBAL_CONFIG` if there is no previous yet) instead of throwing.
 */
/**
 * `loadGlobalConfig` for a caller that must not die on an unreadable or invalid config: `{config, error}`, where `config` is the
 * defaults (class policy marked unknown only where classes were ever configured) and `error` the reason, else null.
 */
export function loadGlobalConfigOrError() {
  try {
    return { config: loadGlobalConfig(), error: null };
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    return { config: withClassPolicyUnknown({ ...DEFAULT_GLOBAL_CONFIG }, err.message), error: err.message };
  }
}

/** A config that could not be (re)read leaves the class policy unknown ONLY where classes were ever configured; elsewhere it is 0.28.2 behaviour. */
function withClassPolicyUnknown(cfg, reason) {
  return cfg.classes !== undefined || cfg.classesInvalid !== undefined || classesFenceHeld() ? { ...cfg, classesInvalid: reason } : cfg;
}

/** BRAIN-634: file whose mere presence in the broker home keeps this host dispatch-only even when config.json is missing or invalid. */
export const LOCAL_EXECUTION_MARKER = 'local-execution-refused';

/**
 * BRAIN-634: the ONE answer to "may this host execute a lane payload". Refused when the config says so, when the marker file
 * exists in the broker home, or when LANE_BROKER_LOCAL_EXECUTION=refused: the last two do not depend on parsing config.json,
 * so a missing or invalid config (which loads as defaults) cannot silently restore local execution.
 */
export function isDispatchOnly(cfg) {
  return cfg?.localExecution === 'refused' || process.env.LANE_BROKER_LOCAL_EXECUTION === 'refused' || fs.existsSync(path.join(brokerHome(), LOCAL_EXECUTION_MARKER));
}

export function reloadGlobalConfig(previous, { onError } = {}) {
  const fallback = previous === undefined ? { ...DEFAULT_GLOBAL_CONFIG } : previous;
  try {
    return loadGlobalConfig();
  } catch (err) {
    if (onError) onError(err);
    // BRAIN-321: an unreadable or invalid config leaves the class policy UNKNOWN wherever classes were ever configured (the durable
    // marker, or a block in the previous config): a fresh supervisor must not read it as "off" and admit sims, nor keep old caps. The fallback keeps everything else but marks the
    // sim class ineligible until a good reload.
    return withClassPolicyUnknown(fallback, err.message);
  }
}

/**
 * BRAIN-403: `lane run` refuses a host config that carries the unsupported exclusive-hook keys. This reads the file
 * itself rather than going through `reloadGlobalConfig`, whose fallback turns every validation failure into the previous
 * or default configuration and so would swallow the refusal. A missing or unparseable file is not this check's concern.
 */
export function assertHostConfigHookless() {
  const file = path.join(brokerHome(), 'config.json');
  let parsed;
  try {
    parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return;
  }
  const keys = unsupportedHookKeys(parsed);
  if (keys.length > 0) throw new ConfigError(hookRefusalMessage(file, keys));
}

const repoIdentityCache = new Map();

/** Resolve `<gitFileDir>/gitdir: <path>` style pointer contents to an absolute path. */
function resolveGitFilePointer(gitFilePath, gitFileDir) {
  const contents = fs.readFileSync(gitFilePath, 'utf8');
  const match = contents.match(/^gitdir:\s*(.+)$/m);
  if (!match) return null;
  const raw = match[1].trim();
  return path.isAbsolute(raw) ? raw : path.resolve(gitFileDir, raw);
}

/** Walk the filesystem up from `cwd` looking for a `.git` dir or file, no subprocess. */
function repoIdentityFromFilesystem(cwd) {
  let dir = path.resolve(cwd);
  for (;;) {
    const gitPath = path.join(dir, '.git');
    let stat;
    try {
      stat = fs.statSync(gitPath);
    } catch {
      stat = null;
    }
    if (stat) {
      let commonDir;
      if (stat.isDirectory()) {
        commonDir = gitPath;
      } else {
        const gitDir = resolveGitFilePointer(gitPath, dir);
        if (!gitDir) return null;
        commonDir = gitDir;
        try {
          const commondirContents = fs.readFileSync(path.join(gitDir, 'commondir'), 'utf8').trim();
          if (commondirContents) {
            commonDir = path.isAbsolute(commondirContents)
              ? commondirContents
              : path.resolve(gitDir, commondirContents);
          }
        } catch {
          // no commondir file; a linked-worktree gitdir without one is its own common dir.
        }
      }
      try {
        return fs.realpathSync(commonDir);
      } catch {
        return commonDir;
      }
    }
    const parent = path.dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

/** Resolve the repo identity via `git rev-parse`, only as a fallback for the filesystem walk. */
function repoIdentityFromGit(cwd) {
  let commonDir;
  try {
    commonDir = execFileSync('git', ['rev-parse', '--path-format=absolute', '--git-common-dir'], {
      cwd,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
      timeout: 5000,
    }).trim();
  } catch {
    try {
      const rel = execFileSync('git', ['rev-parse', '--git-common-dir'], {
        cwd,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
        timeout: 5000,
      }).trim();
      commonDir = path.isAbsolute(rel) ? rel : path.join(cwd, rel);
    } catch {
      return null;
    }
  }
  try {
    return fs.realpathSync(commonDir);
  } catch {
    return commonDir;
  }
}

/** Resolve the repo identity as the realpath of the git common dir (shared by worktrees). */
export function repoIdentity(cwd) {
  const resolvedCwd = path.resolve(cwd);
  if (repoIdentityCache.has(resolvedCwd)) return repoIdentityCache.get(resolvedCwd);
  const result = repoIdentityFromFilesystem(resolvedCwd) ?? repoIdentityFromGit(resolvedCwd);
  repoIdentityCache.set(resolvedCwd, result);
  return result;
}

/**
 * Walk up from `cwd` looking for .lane-broker.json, stopping at `configRoot`
 * when given (BRAIN-319: a `lane remote-exec` snapshot work dir has no
 * `.git`, so the git-common-dir-derived stop point below is unavailable —
 * without an explicit floor the walk would continue past the snapshot root
 * into whatever happens to sit above it on the runner's filesystem), or
 * otherwise at the git common dir's worktree root, same as before.
 */
export function findRepoConfigPath(cwd, gitCommonDir, configRoot) {
  const stopAt = configRoot ? path.resolve(configRoot) : gitCommonDir ? path.dirname(gitCommonDir) : null;
  let dir = path.resolve(cwd);
  for (;;) {
    const candidate = path.join(dir, '.lane-broker.json');
    if (fs.existsSync(candidate)) return candidate;
    if (stopAt && dir === stopAt) return null;
    const parent = path.dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

/** BRAIN-713: `worktree` makes `lane run` read the submitting worktree's own `.lane-broker.json` instead of the default branch's. */
export const CONFIG_FROM_ENV = 'LANE_BROKER_CONFIG_FROM';

const DEFAULT_BRANCH_REFS = ['refs/remotes/origin/HEAD', 'refs/remotes/origin/main', 'refs/remotes/origin/master', 'refs/heads/main', 'refs/heads/master'];
const blobTextCache = new Map();

/** The directory holding `.git` (file or dir) at or above `cwd`, no subprocess; null outside a checkout. */
function worktreeRootOf(cwd) {
  let dir = path.resolve(cwd);
  for (;;) {
    if (fs.existsSync(path.join(dir, '.git'))) return dir;
    const parent = path.dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

/** Root-relative `.lane-broker.json` paths from `cwd` up to the worktree root, nearest first (the order `findRepoConfigPath` walks). */
function configRelPaths(worktreeRoot, cwd) {
  const relCwd = path.relative(worktreeRoot, path.resolve(cwd)).split(path.sep).join('/');
  const rels = [];
  let dir = relCwd;
  for (;;) {
    rels.push(dir === '' ? '.lane-broker.json' : `${dir}/.lane-broker.json`);
    if (dir === '') return rels;
    dir = dir.includes('/') ? dir.slice(0, dir.lastIndexOf('/')) : '';
  }
}

function gitInCommonDir(commonDir, args, input) {
  return execFileSync('git', ['--git-dir', commonDir, ...args], {
    input,
    encoding: 'utf8',
    env: scrubbedGitEnv(),
    stdio: ['pipe', 'pipe', 'ignore'],
    timeout: 5000,
  });
}

/**
 * BRAIN-713: the nearest `.lane-broker.json` on the repo's default branch, read through the shared git dir so every worktree of a
 * repo resolves the same file. The first existing ref wins even when it lacks the file. Null on any git failure or when the
 * winning ref has no config (the caller then reads the worktree's file, as before).
 */
export function defaultBranchConfig(cwd, commonDir) {
  const root = worktreeRootOf(cwd);
  if (!root || !commonDir) return null;
  const rels = configRelPaths(root, cwd);
  // cat-file's batch protocol is newline-delimited: such a path would misalign every response after it
  if (rels.some((rel) => rel.includes('\n'))) return null;
  try {
    const queries = DEFAULT_BRANCH_REFS.flatMap((ref) => [ref, ...rels.map((rel) => `${ref}:${rel}`)]);
    const lines = gitInCommonDir(commonDir, ['cat-file', '--batch-check=%(objectname) %(objecttype)'], `${queries.join('\n')}\n`).split('\n');
    const stride = 1 + rels.length;
    for (let i = 0; i < DEFAULT_BRANCH_REFS.length; i += 1) {
      if (!lines[i * stride]?.endsWith(' commit')) continue;
      const hit = rels.findIndex((_, j) => lines[i * stride + 1 + j]?.endsWith(' blob'));
      if (hit === -1) return null;
      const ref = DEFAULT_BRANCH_REFS[i];
      const blob = lines[i * stride + 1 + hit].split(' ')[0];
      if (!blobTextCache.has(blob)) blobTextCache.set(blob, gitInCommonDir(commonDir, ['cat-file', 'blob', blob]));
      return { ref, shortRef: ref.replace(/^refs\/(remotes|heads)\//, ''), rel: rels[hit], blob, text: blobTextCache.get(blob) };
    }
    return null;
  } catch {
    return null;
  }
}

function readWorktreeConfig(cwd, commonDir, configRoot) {
  const configPath = findRepoConfigPath(cwd, commonDir, configRoot);
  return configPath ? { label: configPath, text: fs.readFileSync(configPath, 'utf8'), configPath } : { label: undefined, text: undefined, configPath: null };
}

/**
 * BRAIN-713: where this invocation's repo config comes from. A runner snapshot (`configRoot`) and `LANE_BROKER_CONFIG_FROM=worktree`
 * read the checkout's file; otherwise the default branch's file wins whenever the repo has one, and `differs` says the worktree's
 * own copy is another path, absent, or other bytes.
 */
export function repoConfigSource(cwd, configRoot, env = process.env) {
  const commonDir = repoIdentity(cwd);
  const fromWorktree = (from) => {
    const worktree = readWorktreeConfig(cwd, commonDir, configRoot);
    return { from, label: worktree.label, text: worktree.text };
  };
  if (configRoot !== undefined) return fromWorktree('snapshot');
  const mode = env[CONFIG_FROM_ENV] ?? '';
  if (mode !== '' && mode !== 'worktree') throw new ConfigError(`${CONFIG_FROM_ENV}="${mode}" is not valid; use "worktree" or leave it unset`);
  if (mode === 'worktree') return fromWorktree('worktree-override');
  const main = commonDir ? defaultBranchConfig(cwd, commonDir) : null;
  if (!main) return fromWorktree('worktree');
  // read only to report a difference, so an unreadable worktree copy counts as different and never blocks the default branch's
  let worktree = null;
  try {
    worktree = readWorktreeConfig(cwd, commonDir, configRoot);
  } catch {
    worktree = null;
  }
  const root = worktreeRootOf(cwd);
  const differs = !worktree?.configPath || path.relative(root, worktree.configPath).split(path.sep).join('/') !== main.rel || worktree.text !== main.text;
  return { from: 'default-branch', label: `${main.shortRef}:${main.rel}`, text: main.text, ref: main.shortRef, blob: main.blob, differs };
}

export function loadRepoConfig(cwd, configRoot) {
  const source = repoConfigSource(cwd, configRoot);
  if (source.text === undefined) return { ...DEFAULT_REPO_CONFIG, fileLanes: DEFAULT_REPO_CONFIG.lanes, declared: false, source };
  let parsed;
  try {
    parsed = JSON.parse(source.text);
  } catch (err) {
    throw new ConfigError(`${source.label}: invalid JSON (${err.message})`);
  }
  const cfg = {
    version: 1,
    conflicts: [],
    undeclaredLanes: 'refuse',
    ...parsed,
    lanes: { ...DEFAULT_REPO_CONFIG.lanes, ...(parsed.lanes || {}) },
  };
  validateRepoConfig(cfg, source.label);
  // `lanes` has the built-in `default` merged in; `fileLanes` is only what the file itself declared (BRAIN-448).
  return { ...cfg, fileLanes: parsed.lanes || {}, declared: true, source };
}

/** Expand conflict pairs (with `*` wildcard) into a symmetric adjacency map of laneName -> Set<laneName>. */
export function expandConflicts(conflicts, laneNames) {
  const adj = new Map(laneNames.map((n) => [n, new Set()]));
  for (const [a, b] of conflicts) {
    const as = a === '*' ? laneNames : [a];
    const bs = b === '*' ? laneNames : [b];
    for (const x of as) {
      for (const y of bs) {
        if (x === y) continue;
        if (!adj.has(x)) adj.set(x, new Set());
        if (!adj.has(y)) adj.set(y, new Set());
        adj.get(x).add(y);
        adj.get(y).add(x);
      }
    }
  }
  return adj;
}

/**
 * Resolve everything a `lane run` invocation needs: the fully-qualified key,
 * weight, whether this is a refused local sim, and the set of conflicting
 * fully-qualified keys within this repo.
 */
export function resolveTicketConfig({ cwd, repo, lane, configRoot, repoIdentityOverride }) {
  const repoConfig = loadRepoConfig(cwd, configRoot);
  const commonDir = repoIdentity(cwd);
  // The git identity wins whenever it can be determined, so the same repo
  // always resolves to the same key regardless of whether --repo is passed
  // (or passed inconsistently across invocations); --repo is a fallback
  // label for cwds with no git identity to key on.
  //
  // BRAIN-319 T3 (C7): `repoIdentityOverride` pins the key to a caller-given
  // identity unconditionally, bypassing git entirely -- needed once
  // `lane remote-exec`'s snapshot work dir gets its OWN synthetic `.git`
  // (so real consumers can run plain git commands against it): without
  // this, `repoIdentity(cwd)` would find that synthetic repo and derive a
  // key unique to THIS ticket's throwaway `.git`, breaking the invariant
  // that the same repo+lane always maps to the same lease key.
  const repoId = repoIdentityOverride ? sanitizeKey(repoIdentityOverride) : sanitizeKey(commonDir || repo || cwd);
  const laneName = lane || 'default';
  const hasLane = (lanes) => Object.prototype.hasOwnProperty.call(lanes, laneName);
  // BRAIN-325: {"as": "<declared lane>"} is an allow form that additionally
  // names a template lane to inherit sizing/remote settings from.
  const undeclaredTemplateName =
    repoConfig.undeclaredLanes && typeof repoConfig.undeclaredLanes === 'object'
      ? repoConfig.undeclaredLanes.as
      : null;
  const undeclaredAllowed = repoConfig.undeclaredLanes === 'allow' || undeclaredTemplateName !== null;
  // BRAIN-448: the built-in `default` counts as declared unless the file has a (different) template to resolve it through.
  const isDeclaredLane =
    hasLane(repoConfig.fileLanes) ||
    (hasLane(repoConfig.lanes) && (undeclaredTemplateName === null || undeclaredTemplateName === laneName));
  if (repoConfig.declared && !isDeclaredLane && !undeclaredAllowed) {
    const declared = Object.keys(repoConfig.lanes).sort().join(', ');
    throw new ConfigError(`unknown lane "${laneName}"; declared: ${declared}`);
  }
  let laneCfg;
  if (isDeclaredLane) {
    laneCfg = repoConfig.lanes[laneName];
  } else if (undeclaredTemplateName) {
    // Inherit weight/cpuCores/minCpuCores/maxExecutionCpuCores/memoryBytes/nice/noProgressTimeoutMs/silenceTimeoutMs/deadlineMs/remote/remoteDeps/remoteSetup/remoteDepsCache/remoteDepsCacheRootScriptsSafe/remoteDepsCacheKeyFiles/remoteDepsCacheKeyFilesCoverInstallScripts/remoteOmitEscapingSymlinks/remoteExclude/remoteArtifacts/remoteArtifactsOn/class/priority/aging/cache/rightSize
    // from the named declared lane, keeping this lane's OWN key/name. Not
    // inherited: `localRefused` (stays default false), the template's named
    // conflicts (only the `*` wildcard universe below reaches this lane, same
    // as any other undeclared-but-allowed lane), and `maxConcurrent` (stays
    // the default of 1, below).
    const templateCfg = repoConfig.lanes[undeclaredTemplateName];
    laneCfg = {
      weight: templateCfg.weight,
      cpuCores: templateCfg.cpuCores,
      minCpuCores: templateCfg.minCpuCores,
      maxExecutionCpuCores: templateCfg.maxExecutionCpuCores,
      memoryBytes: templateCfg.memoryBytes,
      nice: templateCfg.nice,
      noProgressTimeoutMs: templateCfg.noProgressTimeoutMs,
      silenceTimeoutMs: templateCfg.silenceTimeoutMs,
      deadlineMs: templateCfg.deadlineMs,
      remote: templateCfg.remote,
      localReason: templateCfg.localReason,
      requires: templateCfg.requires,
      requiresTags: templateCfg.requiresTags,
      avoidTags: templateCfg.avoidTags,
      remoteDeps: templateCfg.remoteDeps,
      remoteSetup: templateCfg.remoteSetup,
      remoteDepsCache: templateCfg.remoteDepsCache,
      remotePolicy: templateCfg.remotePolicy,
      localFirstWaitMs: templateCfg.localFirstWaitMs,
      remoteDepsCacheRootScriptsSafe: templateCfg.remoteDepsCacheRootScriptsSafe,
      remoteDepsCacheKeyFiles: templateCfg.remoteDepsCacheKeyFiles,
      remoteDepsCacheKeyFilesCoverInstallScripts: templateCfg.remoteDepsCacheKeyFilesCoverInstallScripts,
      remoteOmitEscapingSymlinks: templateCfg.remoteOmitEscapingSymlinks,
      remoteExclude: templateCfg.remoteExclude,
      remoteArtifacts: templateCfg.remoteArtifacts,
      remoteArtifactsOn: templateCfg.remoteArtifactsOn,
      class: templateCfg.class,
      priority: templateCfg.priority,
      aging: templateCfg.aging,
      cache: templateCfg.cache,
      rightSize: templateCfg.rightSize,
      classEnforcement: templateCfg.classEnforcement,
    };
  } else {
    laneCfg = { weight: DEFAULT_REPO_CONFIG.lanes.default.weight };
  }
  const declaredLaneNames = Object.keys(repoConfig.lanes);
  // BRAIN-319 (undeclaredLanes: "allow"): an allowed undeclared lane resolves
  // like the no-config-file case in every other respect, but a declared
  // lane's `["*", "other"]` conflict must still reach it -- so it joins the
  // conflict-expansion universe (never `repoConfig.lanes` itself, which
  // stays declared-only) purely so `expandConflicts`'s `*` wildcard sees it.
  const laneNames = isDeclaredLane ? declaredLaneNames : [...declaredLaneNames, laneName];
  const adj = expandConflicts(repoConfig.conflicts || [], laneNames);
  const conflictingLaneNames = adj.has(laneName) ? [...adj.get(laneName)] : [];
  const key = `${repoId}:${sanitizeKey(laneName)}`;
  const conflicts = conflictingLaneNames.map((n) => `${repoId}:${sanitizeKey(n)}`);
  const { from, ref, blob, differs, text } = repoConfig.source;
  return {
    repoId,
    lane: laneName,
    // BRAIN-713: where the repo config came from; `text` is for approval only and must never be persisted
    configSource: { from, ...(ref ? { ref } : {}), ...(blob ? { blob } : {}), ...(differs !== undefined ? { differs } : {}), ...(from === 'default-branch' ? { text } : {}) },
    // BRAIN-361: the declared lane an ad-hoc name inherited from; present only when it differs from `lane`
    ...(!isDeclaredLane && undeclaredTemplateName ? { configLane: undeclaredTemplateName } : {}),
    key,
    weight: laneCfg.weight,
    cpuCores: Number.isFinite(laneCfg.cpuCores) ? laneCfg.cpuCores : null,
    minCpuCores: Number.isFinite(laneCfg.minCpuCores) ? laneCfg.minCpuCores : null,
    ...(laneCfg.maxExecutionCpuCores !== undefined ? { maxExecutionCpuCores: laneCfg.maxExecutionCpuCores } : {}),
    memoryBytes: Number.isFinite(laneCfg.memoryBytes) ? laneCfg.memoryBytes : null,
    localRefused: Boolean(laneCfg.localRefused),
    // BRAIN-752: why a lane that runs here by config needs this machine
    localReason: typeof laneCfg.localReason === 'string' && laneCfg.localReason.trim() !== '' ? laneCfg.localReason.trim() : null,
    // PKG-401: false opts this lane out of the local fallback while the pull queue is unreachable
    pullLocalFallback: laneCfg.pullLocalFallback !== false,
    // null (not defaulted here) when the lane doesn't declare its own nice:
    // the caller (run.js) applies the global `laneNice` fallback, the same
    // "per-lane overrides global" shape as everything else in this file.
    nice: Number.isInteger(laneCfg.nice) ? laneCfg.nice : null,
    // BRAIN-431: null falls through to the global `noProgressTimeoutMs`; 0 disables the watchdog for this lane.
    noProgressTimeoutMs: Number.isInteger(laneCfg.noProgressTimeoutMs) ? laneCfg.noProgressTimeoutMs : null,
    // BRAIN-576: same shape for the silence watchdog
    silenceTimeoutMs: Number.isInteger(laneCfg.silenceTimeoutMs) ? laneCfg.silenceTimeoutMs : null,
    // BRAIN-940: null falls through to the global `deadlineMs`; a lane may never turn the deadline off
    deadlineMs: Number.isInteger(laneCfg.deadlineMs) ? laneCfg.deadlineMs : null,
    // BRAIN-255: how many same-key holders may run at once. Defaulted HERE
    // (not left null for a caller fallback like `nice` above) because 1 is
    // the load-bearing compatibility default for every lane that predates
    // this field, not an operator-configurable global — there is no
    // equivalent of `laneNice` to fall back to.
    maxConcurrent: Number.isInteger(laneCfg.maxConcurrent) ? laneCfg.maxConcurrent : 1,
    // BRAIN-379: allocation class; defaulted here so every lane predating the field is a 'test'.
    class: laneCfg.class === 'sim' ? 'sim' : 'test',
    // BRAIN-380: the lane's declared tier (validated above); null lets the caller fall through to the default.
    priority: isPriorityTier(laneCfg.priority) ? laneCfg.priority : null,
    // ROG-2181: false stops this lane's tickets accruing priority age; every lane predating the field ages.
    aging: laneCfg.aging !== false,
    // BRAIN-550: false keeps this lane's declared cpuCores whatever its history says
    rightSize: laneCfg.rightSize !== false,
    // BRAIN-403: never inherited through an undeclaredLanes template (the template literal above does not copy it)
    exclusive: laneCfg.exclusive === true,
    // BRAIN-695: the maintenance class's purpose and hard deadline (validated above); not inherited either
    exclusivePurpose: EXCLUSIVE_PURPOSES.includes(laneCfg.exclusivePurpose) ? laneCfg.exclusivePurpose : null,
    exclusiveDeadlineMs: Number.isInteger(laneCfg.exclusiveDeadlineMs) ? laneCfg.exclusiveDeadlineMs : null,
    // BRAIN-549: false opts this lane out of the result cache; inherited through an undeclaredLanes template
    cache: laneCfg.cache !== false,
    // BRAIN-321: "required" = granted only under live class caps (`classes.mode` active and valid); absent for every other lane
    ...(laneCfg.classEnforcement === 'required' ? { classEnforcement: 'required' } : {}),
    conflicts,
    // BRAIN-319 T3a: opt-in per lane, defaulted false so a repo config
    // written before this field exists resolves identically (I6).
    remote: laneCfg.remote === true,
    // BRAIN-442: "local-first" queues locally and goes remote only after `localFirstWaitMs`; "remote-first" is the pre-BRAIN-548
    // behaviour; anything else is speed-aware (BRAIN-548): wherever the ticket is expected to finish soonest.
    remotePolicy: laneCfg.remotePolicy === 'local-first' || laneCfg.remotePolicy === 'remote-first' ? laneCfg.remotePolicy : 'speed-aware',
    localFirstWaitMs: Number.isInteger(laneCfg.localFirstWaitMs) ? laneCfg.localFirstWaitMs : null,
    // BRAIN-320 S1a: honoured only when this lane runs remotely (1a); a lane
    // with neither declared behaves exactly as in 0.6.0 (I6), including the
    // protocol it speaks (1d).
    // BRAIN-623: executables a runner must have for this lane: the repo's `requires` plus the lane's own
    requires: [...new Set([...(repoConfig.requires ?? []), ...(laneCfg.requires ?? [])])],
    // BRAIN-649: capability tags a runner must declare (`runnerTags` in the runner's own config), merged the same way
    requiresTags: [...new Set([...(repoConfig.requiresTags ?? []), ...(laneCfg.requiresTags ?? [])])],
    avoidTags: [...new Set(laneCfg.avoidTags ?? [])],
    // BRAIN-649: opt this lane's remoteDeps/remoteSetup into `lane runner prewarm`
    prewarm: laneCfg.prewarm === true,
    remoteDeps: Array.isArray(laneCfg.remoteDeps) ? laneCfg.remoteDeps : null,
    remoteSetup: Array.isArray(laneCfg.remoteSetup) ? laneCfg.remoteSetup : null,
    // BRAIN-389: false opts this lane out of the runner's installed-deps cache; anything else leaves it on.
    remoteDepsCache: laneCfg.remoteDepsCache !== false,
    // BRAIN-389: true declares this lane's root install/prepare scripts leave node_modules alone, so a cached tree is safe.
    remoteDepsCacheRootScriptsSafe: laneCfg.remoteDepsCacheRootScriptsSafe === true,
    // PKG-277: repo files a safe-declared non-workspace root script reads; keyed into the deps cache key.
    remoteDepsCacheKeyFiles: Array.isArray(laneCfg.remoteDepsCacheKeyFiles) ? laneCfg.remoteDepsCacheKeyFiles : null,
    // BRAIN-926: true asserts those key files also cover every repo input the dependency install scripts read.
    remoteDepsCacheKeyFilesCoverInstallScripts: laneCfg.remoteDepsCacheKeyFilesCoverInstallScripts === true,
    // BRAIN-334: true leaves a tracked symlink that points outside the repo out of the remote snapshot instead of making the lane ineligible.
    remoteOmitEscapingSymlinks: laneCfg.remoteOmitEscapingSymlinks === true,
    // BRAIN-642: paths left out of the remote snapshot; ignored by a local run.
    remoteExclude: Array.isArray(laneCfg.remoteExclude) ? laneCfg.remoteExclude : null,
    // BRAIN-398: files a remote run returns to the submitter's worktree; ignored by a local run (they are already there).
    remoteArtifacts: Array.isArray(laneCfg.remoteArtifacts) ? laneCfg.remoteArtifacts : null,
    remoteArtifactsOn: laneCfg.remoteArtifactsOn === 'always' ? 'always' : 'success',
  };
}
