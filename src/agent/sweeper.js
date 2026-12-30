import { execFile } from 'node:child_process';
import { childExitSafeFlags } from '../node-exit-safe.js';
import { laneBinPath } from '../remote-runner.js';

const STDERR_TAIL = 500;

/**
 * PKG-547: the agent's hourly sweep. `lane gc --root <remoteRoot>` runs in a child process `firstDelayMs` after start, then
 * `intervalMs` after the previous one ended, so no claim, heartbeat or ping ever waits for it and two never overlap. Only the
 * `execFile` callback ends a run and sets the next timer; a failed sweep is one `sweep: ...` log line, never a throw.
 * `stop()` clears the timer and sends SIGTERM to a running sweep without waiting: what a killed sweep leaves (`gc-trash`,
 * `lb-dead-*`) the next one removes. `timers` is for tests.
 */
export function startSweeper({ remoteRoot, laneBin = laneBinPath, env, log = () => {}, firstDelayMs = 60_000, intervalMs = 3_600_000, maxRunMs = 1_800_000, execFileFn = execFile, timers = { setTimeout, clearTimeout } }) {
  let stopped = false;
  let timer = null;
  let child = null;

  const schedule = (ms) => {
    if (stopped) return;
    timer = timers.setTimeout(run, ms);
    timer?.unref?.();
  };

  function run() {
    timer = null;
    if (stopped) return;
    let done = false;
    const finish = (err, stderr) => {
      if (done) return;
      done = true;
      child = null;
      if (err) log(`sweep: ${String(stderr ?? '').trim().slice(-STDERR_TAIL) || err.message}`);
      schedule(intervalMs);
    };
    try {
      const started = execFileFn(process.execPath, [...childExitSafeFlags(), laneBin, 'gc', '--root', remoteRoot], { env, timeout: maxRunMs, maxBuffer: 1024 * 1024 }, (err, _stdout, stderr) => finish(err, stderr));
      if (!done) child = started ?? null;
    } catch (err) {
      finish(err, '');
    }
  }

  schedule(firstDelayMs);
  return {
    stop() {
      stopped = true;
      if (timer) timers.clearTimeout(timer);
      timer = null;
      try {
        child?.kill('SIGTERM');
      } catch {
        // already gone
      }
      child = null;
    },
  };
}
