import fs from 'node:fs';
import { NoProgressWatchdog, NO_PROGRESS_REASON, SILENCE_REASON, formatWindow, noProgressMessage, silenceMessage } from '../no-progress.js';
import { DescendantTracker } from '../descendants.js';
import { readLease } from '../lease.js';
import { RUN_LIMIT_REASON, SPAWN_DEADLINE_REASON } from '../reasons.js';

export { RUN_LIMIT_REASON, SPAWN_DEADLINE_REASON };
export const runLimitMessage = (limitMs) => `lane run: still running after ${formatWindow(limitMs)} — killed (run limit)\n`;
export const spawnDeadlineMessage = (deadlineMs) => `lane run: command not spawned ${formatWindow(deadlineMs)} after admission — killed (spawn deadline)\n`;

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

  /** The runner's supervisor has spawned the command: its lease names the command's process group. */
  commandStarted() {
    const leaseId = this.readLeaseId();
    return Boolean(leaseId && readLease(this.root, leaseId)?.childPgid);
  }

  /** When the lease was admitted (epoch ms), or null while it is not readable. */
  admittedAt() {
    const leaseId = this.readLeaseId();
    return (leaseId && readLease(this.root, leaseId)?.admittedAt) ?? null;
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

/**
 * PKG-397: the agent's own backstop for a pull lane, beside the runner-side supervisor's watchdog (which a hung supervisor never runs).
 * The shared NoProgressWatchdog watches the workload tree, with growth of the lane's log as its output; `maxRunMs` is a wall-clock cap.
 * `check()` returns the kill to apply, or null. The CPU scan is shared by the caller and taken only when `needsCpu`.
 */
export class RunGuard {
  constructor({ startedAt, now, logFile, maxRunMs, noProgressTimeoutMs, silenceTimeoutMs, spawnDeadlineMs = 0, tree }) {
    Object.assign(this, { startedAt, now, logFile, maxRunMs, spawnDeadlineMs, tree });
    this.logBytes = 0;
    this.cpuRows = [];
    this.watchdog = new NoProgressWatchdog({ timeoutMs: noProgressTimeoutMs, silenceTimeoutMs, readRows: () => this.cpuRows });
    this.commandStarted = false;
  }

  get needsCpu() {
    return this.watchdog.killEnabled;
  }

  check(cpuRows, hostTable) {
    if (this.now() - this.startedAt >= this.maxRunMs) return { reason: RUN_LIMIT_REASON, runLimitMs: this.maxRunMs, message: runLimitMessage(this.maxRunMs) };
    if (!this.commandStarted) {
      if (!this.tree.commandStarted()) return this.#spawnDeadlineKill();
      this.commandStarted = true;
      this.watchdog.start();
    }
    this.#noteOutput();
    const { watchdog } = this;
    if (watchdog.shouldKillSilent()) return { reason: SILENCE_REASON, silenceTimeoutMs: watchdog.silenceTimeoutMs, message: silenceMessage(watchdog.silenceTimeoutMs) };
    if (!this.needsCpu) return null;
    this.cpuRows = cpuRows ?? [];
    const idleMs = watchdog.observe(cpuRows ? this.tree.pids(hostTable) : null);
    return watchdog.shouldKill(idleMs) ? { reason: NO_PROGRESS_REASON, noProgressTimeoutMs: watchdog.timeoutMs, message: noProgressMessage(watchdog.timeoutMs) } : null;
  }

  /** A supervisor that hung between admission and spawn holds its lease with no `childPgid` while its PID stays alive, so nothing else reaps it. */
  #spawnDeadlineKill() {
    if (!(this.spawnDeadlineMs > 0)) return null;
    const admittedAt = this.tree.admittedAt();
    if (admittedAt === null || this.now() - admittedAt < this.spawnDeadlineMs) return null;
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
