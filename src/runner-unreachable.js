import fs from 'node:fs';
import path from 'node:path';
import { paths, atomicWriteJson, readJsonSafe, withLock } from './state.js';
import { runnerAvailability } from './runner-schedule.js';
import { enforcementLabel } from './cpu-limit.js';
import { pushRunners } from './config.js';

/**
 * BRAIN-594/597: the ONE record of "first failed contact" per runner, `runner-unreachable.json`.
 *
 *   { "<runner>": <ms epoch of the first failed contact of the current streak>,
 *     "__heartbeat": { "at": <ms epoch of the last `lane runner watch` tick>, "runners": { "<runner>": { lastOkAt, lastPingAt } } } }
 *
 * Writers: `reconcileRemoteAttempt` (a failed fetch starts the clock, any answer clears it) and `lane runner watch` (a ping does the
 * same), both through `recordContact`/`recordPings` below, under `runner-unreachable.lock` (state.js `withLock`, group `heartbeat`:
 * never taken while holding the broker lock, nor the broker lock while holding this one). The runner entries are the BRAIN-594 shape
 * unchanged, so a reader that only looks up `file[name]` still works; `__heartbeat` is extra.
 */

export const HEARTBEAT_KEY = '__heartbeat';
/** BRAIN-623: `{ "<runner>": { check, missing, at } }`, the last readiness gap placement found on each runner (see src/runner-readiness.js).
 *  A placement clears the runners that passed its probe; a runner it never probes (down, off schedule) would keep its gap forever, so an
 *  entry older than READINESS_TTL_MS is dropped on read and pruned on the next write. */
export const READINESS_KEY = '__readiness';
/** BRAIN-695: `{ "<runner>": { cpu, memory, reason } | null }`, the enforcement each runner's probe last reported at placement (null = a runner older than 0.62.0). */
export const ENFORCEMENT_KEY = '__enforcement';
export const HEARTBEAT_FRESH_MS = 5 * 60_000;
const LOCK_WAIT_MS = 5000;

const emptyHeartbeat = () => ({ at: null, runners: {} });

/** Runner name -> ms epoch of its first failed contact in the current streak. */
export function readUnreachable(root) {
  const raw = readJsonSafe(paths(root).runnerUnreachable) ?? {};
  return Object.fromEntries(Object.entries(raw).filter(([key, value]) => key !== HEARTBEAT_KEY && Number.isFinite(value)));
}

export const READINESS_TTL_MS = 60 * 60_000;

const unexpired = (gaps, now) =>
  Object.fromEntries(Object.entries(gaps).filter(([, gap]) => Number.isFinite(gap?.at) && now - gap.at <= READINESS_TTL_MS));

export function readReadiness(root, now = Date.now()) {
  const gaps = (readJsonSafe(paths(root).runnerUnreachable) ?? {})[READINESS_KEY];
  return gaps && typeof gaps === 'object' ? unexpired(gaps, now) : {};
}

/** Record what a placement found: `gaps` (`{ [runner]: { check, missing } }`) are stored with the time; `clear` names runners now known ready. */
export const recordReadiness = (root, gaps, clear, now) =>
  updateFile(root, (file) => {
    const stored = unexpired(file[READINESS_KEY] ?? {}, now);
    for (const name of clear) delete stored[name];
    for (const [name, gap] of Object.entries(gaps)) stored[name] = { ...gap, at: now };
    if (Object.keys(stored).length > 0) file[READINESS_KEY] = stored;
    else delete file[READINESS_KEY];
  });

export function readEnforcement(root) {
  const seen = (readJsonSafe(paths(root).runnerUnreachable) ?? {})[ENFORCEMENT_KEY];
  return seen && typeof seen === 'object' ? seen : {};
}

/** Record the enforcement placement just saw on the runners it probed (a runner whose probe sent none is stored as null). */
export const recordEnforcement = (root, byRunner) =>
  updateFile(root, (file) => {
    file[ENFORCEMENT_KEY] = { ...(file[ENFORCEMENT_KEY] ?? {}), ...byRunner };
  });

export function readHeartbeat(root) {
  const beat = (readJsonSafe(paths(root).runnerUnreachable) ?? {})[HEARTBEAT_KEY];
  return beat && typeof beat === 'object' ? { ...emptyHeartbeat(), ...beat } : emptyHeartbeat();
}

/** Apply one contact result to the parsed file: the clock keeps its first time on a failure and is removed on an answer. */
function applyContact(file, name, ok, at) {
  if (ok) delete file[name];
  else if (!Number.isFinite(file[name])) file[name] = at;
}

/** Test-only seam (docs/guides/testing.md "Testing hooks"): park inside the critical section, after the read, until `<dir>/go` exists. */
async function pauseInUpdateForTest() {
  const dir = process.env.LANE_BROKER_TEST_PAUSE_IN_UNREACHABLE_UPDATE;
  if (!dir) return;
  fs.writeFileSync(path.join(dir, `ready-${process.pid}`), '');
  while (!fs.existsSync(path.join(dir, 'go'))) await new Promise((resolve) => setTimeout(resolve, 20));
}

/** `deadlineAt` (ms epoch, optional) bounds the wait for the lock; a lock still held then throws `LockTimeoutError`. */
async function updateFile(root, mutate, { deadlineAt } = {}) {
  const timeoutMs = deadlineAt === undefined ? LOCK_WAIT_MS : Math.max(0, Math.min(LOCK_WAIT_MS, deadlineAt - Date.now()));
  return withLock(
    root,
    async () => {
      const file = readJsonSafe(paths(root).runnerUnreachable) ?? {};
      const before = JSON.stringify(file);
      await pauseInUpdateForTest();
      const result = mutate(file);
      if (JSON.stringify(file) !== before) atomicWriteJson(paths(root).runnerUnreachable, file);
      return result;
    },
    { lockPath: paths(root).runnerUnreachableLock, group: 'heartbeat', timeoutMs },
  );
}

/** Reconcile's contact result: a runner answered (`ok`) or gave no usable answer. Returns the first-failed-contact time while it is failing, else null. */
export const recordContact = (root, name, ok, now, opts) =>
  updateFile(
    root,
    (file) => {
      applyContact(file, name, ok, now);
      return ok ? null : file[name];
    },
    opts,
  );

/** One watcher tick's pings, `[{ name, ok }]`, in a single locked write: the same clock, plus the heartbeat (tick time, per-runner last-ok/last-ping). */
export const recordPings = (root, pings, now) =>
  updateFile(root, (file) => {
    const beat = { ...emptyHeartbeat(), ...(file[HEARTBEAT_KEY] ?? {}) };
    const runners = { ...beat.runners };
    for (const { name, ok } of pings) {
      applyContact(file, name, ok, now);
      runners[name] = { lastOkAt: ok ? now : beat.runners?.[name]?.lastOkAt ?? null, lastPingAt: now };
    }
    const kept = Object.fromEntries(Object.entries(runners).filter(([name]) => pings.some((p) => p.name === name) || Number.isFinite(file[name])));
    file[HEARTBEAT_KEY] = { at: now, runners: kept };
  });

export const MIN_PING_INTERVAL_MS = 60_000;
export const PING_SLACK_MS = 5_000;
export const MAX_PING_INTERVAL_MS = 3_600_000;

/** The wait before the next ping of a runner whose clock started at `since`: how long it has already been failing, within [MIN, MAX]. */
export const pingIntervalMs = (since, lastPingAt) => Math.min(MAX_PING_INTERVAL_MS, Math.max(MIN_PING_INTERVAL_MS, lastPingAt - since));

/** When the watcher pings `name` next: null while it has no running clock or no earlier ping (always pinged). */
export function nextPingAt(unreachable, beat, name) {
  const since = unreachable[name];
  const lastPingAt = beat.runners[name]?.lastPingAt;
  return since === undefined || !Number.isFinite(lastPingAt) ? null : lastPingAt + pingIntervalMs(since, lastPingAt);
}

/** The runners the watcher pings this tick: every pushable runner not `offline`, except one backed off. */
export function runnersDueForPing(root, cfg, now) {
  const beat = readHeartbeat(root);
  const unreachable = readUnreachable(root);
  return pushRunners(cfg).filter((r) => !r.offline && now + PING_SLACK_MS >= (nextPingAt(unreachable, beat, r.name) ?? -Infinity));
}

/** HH:MM in the local zone. */
export const clock = (ms) => new Date(ms).toTimeString().slice(0, 5);
const ageOf = (ms) => (ms < 60_000 ? `${Math.round(ms / 1000)}s` : ms < 3_600_000 ? `${Math.round(ms / 60_000)}m` : `${Math.round(ms / 3_600_000)}h`);

/** The heartbeat age in ms, or null when no watcher tick was ever recorded. */
const heartbeatAgeMs = (beat, now) => (Number.isFinite(beat.at) ? Math.max(0, now - beat.at) : null);

/**
 * `{ [runner]: 'unreachable since HH:MM' }` for every runner placement must skip without probing: not `offline` (skipped on its own),
 * first failed contact at least `runnerDownAfterMs` old, and the file fresh (a watcher tick within HEARTBEAT_FRESH_MS), so a dead
 * watcher can never keep a runner out of placement on an old clock.
 */
export function downRunnerReasons(root, cfg, now = Date.now()) {
  const after = cfg?.runnerDownAfterMs;
  if (!(after > 0)) return {};
  const age = heartbeatAgeMs(readHeartbeat(root), now);
  if (age === null || age > HEARTBEAT_FRESH_MS) return {};
  const unreachable = readUnreachable(root);
  const reasons = {};
  for (const runner of pushRunners(cfg)) {
    const since = unreachable[runner.name];
    if (!runner.offline && since !== undefined && now - since >= after) reasons[runner.name] = `unreachable since ${clock(since)}`;
  }
  return reasons;
}

/**
 * BRAIN-602: names of the runners the heartbeat vouches for: the watcher is alive and pinged the runner successfully within
 * HEARTBEAT_FRESH_MS. A probe timeout on one of these is load, not absence. A runner whose last ping failed (its unreachable clock is running) is not vouched for.
 */
export function heartbeatUpRunners(root, cfg, now = Date.now()) {
  const beat = readHeartbeat(root);
  const age = heartbeatAgeMs(beat, now);
  if (age === null || age > HEARTBEAT_FRESH_MS) return [];
  const unreachable = readUnreachable(root); // a running clock means the latest ping failed, whatever lastOkAt says
  return pushRunners(cfg).filter((r) => !r.offline && !Object.hasOwn(unreachable, r.name) && now - (beat.runners[r.name]?.lastOkAt ?? -Infinity) <= HEARTBEAT_FRESH_MS).map((r) => r.name);
}

/** One entry per configured runner, for `lane status`, `lane runner status` and the status JSON. */
export function collectRunnerStates(root, cfg, now = Date.now()) {
  const runners = pushRunners(cfg);
  if (runners.length === 0) return [];
  const beat = readHeartbeat(root);
  const unreachable = readUnreachable(root);
  const down = downRunnerReasons(root, cfg, now);
  const gaps = readReadiness(root, now);
  const enforcement = readEnforcement(root);
  const ageMs = heartbeatAgeMs(beat, now);
  return runners.map((runner) => {
    const since = unreachable[runner.name] ?? null;
    const offSchedule = !runnerAvailability(runner.schedule, now).available;
    const state = runner.offline ? 'offline' : Object.hasOwn(down, runner.name) ? 'down' : since !== null ? 'unreachable' : offSchedule ? 'off-schedule' : 'up';
    return {
      name: runner.name,
      state,
      unreachableSince: since,
      lostSettleAt: since !== null && cfg.runnerLostAfterMs > 0 && !runner.offline ? since + cfg.runnerLostAfterMs : null,
      lastOkAt: beat.runners[runner.name]?.lastOkAt ?? null,
      lastPingAt: beat.runners[runner.name]?.lastPingAt ?? null,
      nextPingAt: runner.offline ? null : nextPingAt(unreachable, beat, runner.name),
      offlineSource: runner.offline ? runner.offlineSource : null,
      offlineSince: runner.offlineSince ?? null,
      offSchedule,
      readinessGap: gaps[runner.name] ?? null,
      enforcement: Object.hasOwn(enforcement, runner.name) ? enforcement[runner.name] : undefined,
      watcherRunning: ageMs !== null && ageMs <= HEARTBEAT_FRESH_MS,
      stateAgeMs: ageMs,
    };
  });
}

const STATE_TEXT = {
  up: () => 'up',
  offline: (r) => (r.offlineSource === 'cli' ? `offline (lane runner offline, since ${clock(r.offlineSince)})` : 'offline (config)'),
  'off-schedule': () => 'off-schedule',
  unreachable: (r) => `unreachable since ${clock(r.unreachableSince)}`,
  down: (r) => `down (placement skips; unreachable since ${clock(r.unreachableSince)})`,
};

/** The RUNNERS block shared by `lane status` and `lane runner status`; empty when no runner is configured. */
export function renderRunnersLines(runners, now = Date.now()) {
  if (!runners || runners.length === 0) return [];
  const lines = ['RUNNERS:'];
  if (!runners[0].watcherRunning) {
    lines.push(`  watcher not running (state ${runners[0].stateAgeMs === null ? 'never written' : `${Math.round(runners[0].stateAgeMs / 60_000)}m old`}); \`lane runner watch\` should run every 60 s`);
  }
  for (const r of runners) {
    const lastOk = r.lastOkAt === null ? 'never' : `${ageOf(Math.max(0, now - r.lastOkAt))} ago`;
    const settle = r.lostSettleAt === null ? '' : `  lost-settle ${clock(r.lostSettleAt)}`;
    const nextCheck = r.nextPingAt === null ? '' : `  next check ${clock(r.nextPingAt)}`;
    const gap = r.readinessGap ? `  not ready: missing ${r.readinessGap.missing.join(', ')} (${ageOf(Math.max(0, now - r.readinessGap.at))} ago)` : '';
    const enforced = r.enforcement === undefined ? '' : `  enforcement: ${enforcementLabel(r.enforcement)}`;
    lines.push(`  ${r.name}  ${STATE_TEXT[r.state](r)}${r.offSchedule && r.state !== 'off-schedule' ? ' (off-schedule)' : ''}  last-ok ${lastOk}${settle}${nextCheck}${gap}${enforced}`);
  }
  return lines;
}
