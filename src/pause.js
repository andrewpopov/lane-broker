import fs from 'node:fs';
import { ensureStateDirs, paths, atomicWriteFile, withLock, LockTimeoutError, readRemoteDrain, readDrainMarkers, writeRemoteDrain, clearRemoteDrain, HUMAN_DRAIN_OWNER, sanitizeDrainReason } from './state.js';
import { pauseText, readPause, untilSuffix } from './pause-file.js';
import { remoteShutdownCommand } from './remote-runner.js';
import { collectStatus, renderRemoteDrainLine, renderDrainMarkerLines } from './status.js';
import { keepDrainId } from './drain-end.js';

/**
 * PKG-756: `reason` (already checked by the caller) until `endsAt` (ms). The end is checked again under the lock, as the lock may be
 * waited for longer than a short pause lasts: a refusal (exit 2) writes nothing, so a pause that was in force stays.
 */
export async function pauseCommand(reason, { endsAt, now = Date.now } = {}) {
  const p = ensureStateDirs();
  const clean = sanitizeDrainReason(reason);
  const written = await withLock(p.root, () => {
    if (now() >= endsAt) return false;
    atomicWriteFile(paths(p.root).pause, pauseText(clean, endsAt));
    return true;
  });
  if (!written) {
    process.stderr.write(`lane pause: the end ${new Date(endsAt).toISOString()} passed while waiting for the lock; nothing was written\n`);
    return { exitCode: 2 };
  }
  process.stdout.write(`lane paused: ${clean}, until ${new Date(endsAt).toISOString()}\n`);
  return { exitCode: 0 };
}

export async function resumeCommand() {
  const p = ensureStateDirs();
  await withLock(p.root, () => {
    try {
      fs.unlinkSync(paths(p.root).pause);
    } catch {
      // wasn't paused
    }
  });
  const drain = readRemoteDrain(p.root);
  process.stdout.write(`lane resumed${drain ? ` (still draining: ${drain.reason}; lane undrain to take remote work again)` : ''}\n`);
  return { exitCode: 0 };
}

/**
 * BRAIN-520: take this host out of remote selection. Local admission, queued tickets and running leases are untouched.
 * PKG-747: `end` (ms, checked by the caller) is the marker's `expiresAt`; with `keep` the marker has none, so it never lifts by itself,
 * and the end is in its `drainId` instead: one marker, one write, one rename.
 */
export async function drainCommand(reason, { owner = HUMAN_DRAIN_OWNER, end, keep = false } = {}) {
  const p = ensureStateDirs();
  let marker;
  try {
    marker = await writeRemoteDrain(p.root, reason, keep ? { owner, drainId: keepDrainId(end) } : { owner, expiresAt: end });
  } catch (err) {
    process.stderr.write(`lane drain: writing the drain marker failed (${err.message}); the drain may be in force: lane hold list shows it\n`);
    return { exitCode: 1 };
  }
  const status = await collectStatus();
  process.stdout.write(`lane draining: no new remote work is sent here; this host still runs its own\n${renderRemoteDrainLine(marker, { running: status.running.length, queued: status.queued.length })}\n${renderDrainMarkerLines(readDrainMarkers(p.root))}\n`);
  return { exitCode: 0 };
}

export async function undrainCommand({ owner = HUMAN_DRAIN_OWNER } = {}) {
  const p = ensureStateDirs();
  try {
    await clearRemoteDrain(p.root, owner);
  } catch (err) {
    process.stderr.write(`lane undrain: ${err.message}\n`);
    return { exitCode: 1 };
  }
  const pause = readPause(p.root);
  const holders = readDrainMarkers(p.root);
  const hints = [
    ...(pause ? [`still paused: ${pause.reason}${untilSuffix(pause)}; lane resume to admit work again`] : []),
    ...(holders.length ? [`still draining: ${holders.map((m) => `${m.owner}: ${m.reason}`).join(', ')}`] : []),
  ];
  process.stdout.write(`lane undrained${hints.length ? ` (${hints.join('; ')})` : ''}\n`);
  return { exitCode: 0 };
}

/**
 * BRAIN-350: drain for a host shutdown: no new remote work, and every in-flight remote ticket stopped with a proof-of-death record.
 * `deadline` (ms epoch, default `waitMs` from now) is the one absolute time everything below must finish by.
 */
export async function drainShutdownCommand(reason = '', { waitMs = 60_000, root, deadline = Date.now() + waitMs } = {}) {
  const p = ensureStateDirs();
  try {
    await writeRemoteDrain(p.root, reason || 'host shutting down', { shutdown: true, timeoutMs: Math.max(0, deadline - Date.now()) });
  } catch (err) {
    process.stderr.write(`lane drain --shutdown: cannot write the drain marker: ${err.message}\n`);
    return { exitCode: err instanceof LockTimeoutError ? 75 : 1 };
  }
  return remoteShutdownCommand({ deadline, ...(root ? { root } : {}) });
}
