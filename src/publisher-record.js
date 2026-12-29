import path from 'node:path';
import { atomicWriteJson, kernelBootId, processStartTime, readJsonSafe } from './state.js';

/**
 * A runner ticket's `publisher.json`: the `remote-exec` process that alone will publish its `result.json` (BRAIN-339), and
 * the kernel boot it ran in (PKG-759), so GC can tell a ticket killed by a restart from one whose processes may live on.
 */
export function publisherFile(ticketDir) {
  return path.join(ticketDir, 'publisher.json');
}

export function writePublisherRecord(ticketDir, pid = process.pid) {
  atomicWriteJson(publisherFile(ticketDir), { pid, start: processStartTime(pid), kernelBootId: kernelBootId() });
}

/** The record, or null when it is missing or unreadable. Never throws. */
export function readPublisherRecord(ticketDir) {
  const record = readJsonSafe(publisherFile(ticketDir));
  return record && typeof record === 'object' ? record : null;
}

/**
 * True only when the publisher provably ran in an earlier boot: its record names a kernel boot id, one is known now, and
 * the two differ. A record without the field (an older runner) or an unknown current boot is never proof.
 */
export function publisherEndedByRestart(ticketDir) {
  const recorded = readPublisherRecord(ticketDir)?.kernelBootId;
  if (typeof recorded !== 'string' || recorded === '') return false;
  const now = kernelBootId();
  return Boolean(now) && now !== recorded;
}
