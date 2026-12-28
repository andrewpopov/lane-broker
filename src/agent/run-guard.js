import fs from 'node:fs';
import { NoProgressWatchdog, NO_PROGRESS_EXIT, NO_PROGRESS_REASON, SILENCE_REASON, formatWindow, noProgressMessage, silenceMessage } from '../no-progress.js';
import { DescendantTracker } from '../descendants.js';
import { readLease } from '../lease.js';
import { RUN_LIMIT_REASON, SPAWN_DEADLINE_REASON } from '../reasons.js';
import { deadlineProblem } from '../config.js';

export { RUN_LIMIT_REASON, SPAWN_DEADLINE_REASON };
export const runLimitMessage = (limitMs) => `lane run: still running after ${formatWindow(limitMs)} — killed (run limit)\n`;
export const spawnDeadlineMessage = (deadlineMs) => `lane run: command not spawned ${formatWindow(deadlineMs)} after admission — killed (spawn deadline)\n`;

/** The terminal record fields of a proven guard kill. A spawn-deadline kill ran nothing, so it settles as `unfinished` (infra, never a command exit); every other guard kill is a completed 124. */
export const guardKillSettlement = (guardKill) => ({
  ...(guardKill.reason === SPAWN_DEADLINE_REASON ? { kind: 'unfinished', exit: null } : { kind: 'completed', exit: NO_PROGRESS_EXIT }),
  signal: null,
  stopProven: true,
  guard: guardKill.reason,
  ...guardKill,
});

/** A header value (absent = undefined) overrides the runner's global, and an explicit 0 is the lane's own "off". */
export const windowOf = (fromHeader, fromConfig) => fromHeader ?? fromConfig ?? 0;

/**
 * The command's own process tree, as the supervisor's watchdog samples it: the command leader the lease names, plus every descendant or
 * lease-marked process recorded BY IDENTITY, so a worker that daemonised and reparented to PID 1 stays in. The supervisor and broker
 * housekeeping are not in it. The supervisor's recorded snapshot is re-read from the lease on every call. Null while the lease is not
 * readable (an unobserved interval, never an idle one). The host table is read once per tick by the caller and shared by every lane.
 */
export class WorkloadTree {
  #tracker = null;

  /** `readLeaseId` is asked until it answers: the lane id is written only once the runner's supervisor has enqueued. */
  constructor({ root, readLeaseId }) {
    Object.assign(this, { root, readLeaseId });
  }

  leaseId() {
    return this.readLeaseId();
  }

  /** One read of the lease: whether the supervisor has spawned the command (the lease names its process group) and when it was admitted (epoch ms). Null while unreadable. */
  admission() {
    const leaseId = this.readLeaseId();
    const lease = leaseId ? readLease(this.root, leaseId) : null;
    return lease ? { spawned: Boolean(lease.childPgid), admittedAt: lease.admittedAt ?? null } : null;
  }

  pids(hostTable) {
    const leaseId = this.readLeaseId();
    const lease = leaseId ? readLease(this.root, leaseId) : null;
    if (!hostTable || !lease?.childPgid) return null;
    if (this.#tracker === null) this.#tracker = DescendantTracker.fromSnapshot(lease.childPgid, lease.descendants, { leaseId });
    else this.#tracker.adopt(lease.descendants);
    const rows = this.#tracker.scan(hostTable.map((row) => ({ ...row, marked: row.markedLeases?.includes(leaseId) ?? false })));
    return [...new Set([this.#tracker.rootPid, ...this.#tracker.live(rows)])];
  }
}

/** How long past a run's own deadline the agent waits for its supervisor to have ended it. */
export const DEADLINE_BACKSTOP_SLACK_MS = 10 * 60_000;

/** The agent's wall-clock limit for the command from the run's deadline; none unless the host enforces deadlines. */
export function deadlineBackstopMs(header, config) {
  if (config.deadlineEnforcement !== 'enforce') return Infinity;
  return (deadlineProblem(header.deadlineMs) === null ? header.deadlineMs : config.deadlineMs) + DEADLINE_BACKSTOP_SLACK_MS;
}

/**
 * PKG-397: the agent's own backstop for a pull lane, beside the runner-side supervisor's watchdog (which a hung supervisor never runs).
 * The shared NoProgressWatchdog watches the workload tree, with growth of the lane's log as its output; `maxRunMs` is a wall-clock cap.
 * `check()` returns the kill to apply, or null. The CPU scan is shared by the caller and taken only when `needsCpu`.
 */
export class RunGuard {
  constructor({ startedAt, now, logFile, maxRunMs, noProgressTimeoutMs, silenceTimeoutMs, spawnDeadlineMs = 0, backstopMs = Infinity, tree }) {
    Object.assign(this, { startedAt, now, logFile, maxRunMs, spawnDeadlineMs, backstopMs, tree });
    this.commandStartedAt = null;
    this.logBytes = 0;
    this.cpuRows = [];
    this.watchdog = new NoProgressWatchdog({ timeoutMs: noProgressTimeoutMs, silenceTimeoutMs, readRows: () => this.cpuRows });
    this.commandStarted = false;
  }

  get needsCpu() {
    return this.watchdog.killEnabled;
  }

  check(cpuRows, hostTable) {
    if (this.now() - this.startedAt >= this.maxRunMs) return this.#runLimitKill(this.maxRunMs);
    if (!this.commandStarted) {
      const admission = this.tree.admission();
      if (!admission?.spawned) return this.#spawnDeadlineKill(admission);
      this.commandStarted = true;
      this.commandStartedAt = admission?.admittedAt ?? this.now();
      this.watchdog.start();
    }
    // counted from the command's admission, so time queued on this host does not count
    if (this.now() - this.commandStartedAt >= this.backstopMs) return this.#runLimitKill(Math.min(this.maxRunMs, this.backstopMs));
    this.#noteOutput();
    const { watchdog } = this;
    if (watchdog.shouldKillSilent()) return { reason: SILENCE_REASON, silenceTimeoutMs: watchdog.silenceTimeoutMs, message: silenceMessage(watchdog.silenceTimeoutMs) };
    if (!this.needsCpu) return null;
    this.cpuRows = cpuRows ?? [];
    const idleMs = watchdog.observe(cpuRows ? this.tree.pids(hostTable) : null);
    return watchdog.shouldKill(idleMs) ? { reason: NO_PROGRESS_REASON, noProgressTimeoutMs: watchdog.timeoutMs, message: noProgressMessage(watchdog.timeoutMs) } : null;
  }

  #runLimitKill(runLimitMs) {
    return { reason: RUN_LIMIT_REASON, runLimitMs, message: runLimitMessage(runLimitMs) };
  }

  /** A supervisor that hung between admission and spawn holds its lease with no `childPgid` while its PID stays alive, so nothing else reaps it. */
  #spawnDeadlineKill(admission) {
    const admittedAt = admission?.admittedAt ?? null;
    if (!(this.spawnDeadlineMs > 0) || admittedAt === null || this.now() - admittedAt < this.spawnDeadlineMs) return null;
    return { reason: SPAWN_DEADLINE_REASON, spawnDeadlineMs: this.spawnDeadlineMs, message: spawnDeadlineMessage(this.spawnDeadlineMs) };
  }

  #noteOutput() {
    let size;
    try {
      size = fs.statSync(this.logFile).size;
    } catch {
      return;
    }
    if (size > this.logBytes) this.watchdog.noteOutput(size - this.logBytes);
    this.logBytes = size;
  }
}
