import crypto from 'node:crypto';

/**
 * PKG-747: the end of a `lane drain --keep`. Such a marker has no `expiresAt`, so it never lifts by itself; the time it should be
 * lifted at (`askAt`) is in its `drainId`, part of the same marker, so the reason, the drain and its end are one write with one rename.
 */

const KEEP_ID_RE = /^lane-keep:(\d{1,16}):[0-9a-f]{8}$/;

/** The `drainId` of a keep drain whose end is `askAt` (whole milliseconds since the epoch). */
export const keepDrainId = (askAt) => `lane-keep:${askAt}:${crypto.randomBytes(4).toString('hex')}`;

/** The end of a keep drain, in ms; null for any other marker. A marker of bosun's hook (it has `mode` or `applied`) is never one, whatever its id says. */
export function askAtOf(marker) {
  if (!marker || typeof marker !== 'object' || marker.mode !== undefined || marker.applied !== undefined) return null;
  const match = typeof marker.drainId === 'string' ? KEEP_ID_RE.exec(marker.drainId) : null;
  if (!match) return null;
  const at = Number(match[1]);
  return Number.isFinite(new Date(at).getTime()) ? at : null;
}
