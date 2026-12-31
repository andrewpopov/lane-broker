import fs from 'node:fs';
import path from 'node:path';
import { isPidAlive, isProcessAlive } from './process-liveness.js';
import { bootTimeMs } from './state.js';

/**
 * PKG-816: where the package store (`src/deps-cache.js`) lives, how far the disk lets it grow, and which of its leftovers are dead.
 * The configured limit (`remoteDepsCacheMaxBytes`) is the upper bound; a small or nearly full disk lowers it, so the store
 * never takes more than DISK_SHARE of its disk nor leaves less than RESERVE_BYTES free.
 */

export const RESERVE_BYTES = 5 * 1024 ** 3;
export const DISK_SHARE = 0.2;

/** Unpublished temp dirs older than this belong to a crashed publisher (for names the store does not write itself). */
export const STALE_TMP_MS = 60 * 60 * 1000;

/** The two temp names the store writes: `.tmp-<pid>-<12 hex>` (a publish) and `.tmp-keyparts-<pid>-<12 hex>` (the key-parts secret). */
const OWN_TMP_RE = /^\.tmp-(?:keyparts-)?(\d+)-[0-9a-f]{12}$/;

const wholeBytes = (n) => Number.isSafeInteger(n) && n >= 0;

function diskOf(freeBytes, totalBytes) {
  return wholeBytes(freeBytes) && wholeBytes(totalBytes) && totalBytes > 0 && freeBytes <= totalBytes ? { freeBytes, totalBytes } : null;
}

/** `{ freeBytes, totalBytes }` of the volume holding `dir`, or null when it cannot be read. `LANE_BROKER_TEST_STORE_DISK=<free>,<total>` replaces the reading (tests). */
export function readDisk(dir) {
  const override = process.env.LANE_BROKER_TEST_STORE_DISK;
  if (override !== undefined) {
    const parts = override.split(',').map((p) => p.trim());
    if (parts.length !== 2 || !parts.every((p) => /^\d+$/.test(p))) return null;
    return diskOf(Number(parts[0]), Number(parts[1]));
  }
  try {
    const st = fs.statfsSync(dir);
    return diskOf(st.bavail * st.bsize, st.blocks * st.bsize);
  } catch {
    return null;
  }
}

/** The bound the store is trimmed to: `maxBytes`, lowered by the disk (`disk` null: unknown, so `maxBytes` alone). */
export function storeLimit(maxBytes, storeBytes, disk) {
  if (!disk) return maxBytes;
  return Math.max(0, Math.min(maxBytes, Math.floor(disk.totalBytes * DISK_SHARE), storeBytes + disk.freeBytes - RESERVE_BYTES));
}

/** True when the disk is known and has less than the reserve free: a trim that removed something should look again. */
export function belowReserve(disk) {
  return disk !== null && disk !== undefined && disk.freeBytes < RESERVE_BYTES;
}

/**
 * The store of the runner at `root`, and `check()`, which throws unless that root still has the real path it had here and its
 * `deps-cache` is absent or a real directory (never a link). Nothing in the store is written or deleted without a passing check.
 */
export function ownStore(root) {
  const rootReal = fs.realpathSync(root);
  const dir = path.join(rootReal, 'deps-cache');
  const check = () => {
    let now = null;
    try {
      now = fs.realpathSync(root);
    } catch {
      // gone or unreadable: refused below
    }
    const st = now === rootReal ? fs.lstatSync(dir, { throwIfNoEntry: false }) : null;
    if (now !== rootReal || (st && !st.isDirectory())) throw new Error(`refusing to use the store at ${dir}`);
  };
  return { dir, check };
}

/** The names in the store; an absent store has none. Any other read error is thrown, so an unreadable store is never taken for an empty one. */
export function storeNames(cacheRoot) {
  try {
    return fs.readdirSync(cacheRoot);
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw err;
  }
}

/** Throws when the entry folder or its `leases` folder is a link or not a folder; absent is fine. */
export function assertEntry(keyDir) {
  for (const p of [keyDir, path.join(keyDir, 'leases')]) {
    const st = fs.lstatSync(p, { throwIfNoEntry: false });
    if (st && !st.isDirectory()) throw new Error(`refusing to use the store entry at ${p}`);
  }
}

/**
 * Live leases on an entry. A dead process's lease is removed as stale; one that cannot be read counts as live. An entry that
 * `assertEntry` refuses, or whose `leases` folder cannot be read, counts as leased, so it stays and nothing in it is deleted.
 */
export function liveLeases(keyDir) {
  const dir = path.join(keyDir, 'leases');
  let names;
  try {
    assertEntry(keyDir);
    names = fs.readdirSync(dir);
  } catch (err) {
    return err.code === 'ENOENT' ? 0 : 1;
  }
  let live = 0;
  for (const name of names) {
    const file = path.join(dir, name);
    let lease;
    try {
      lease = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch {
      live += 1;
      continue;
    }
    if (lease && Number.isInteger(lease.pid) && isProcessAlive(lease.pid, lease.start)) live += 1;
    else if (lease && Number.isInteger(lease.pid)) fs.rmSync(file, { force: true });
    else live += 1;
  }
  return live;
}

/**
 * Is this `.tmp-*` set left by a publisher that cannot finish it? For the store's own two name forms: written before this boot,
 * or its process is gone. Any other name: older than STALE_TMP_MS.
 */
export function isDeadTmp(name, mtimeMs, now = Date.now()) {
  const own = OWN_TMP_RE.exec(name);
  if (!own) return now - mtimeMs > STALE_TMP_MS;
  const boot = bootTimeMs();
  return (boot !== null && mtimeMs < boot) || !isPidAlive(Number(own[1]));
}

/** Rename `from` to `to`; false when it failed. ENOENT means another run was faster; any other error goes into `errors`. */
export function moveAside(from, to, errors) {
  try {
    fs.renameSync(from, to);
    return true;
  } catch (err) {
    if (err.code !== 'ENOENT') errors.push(err);
    return false;
  }
}

/** Move abandoned temporary sets aside under the broker lock so they can be purged outside it. */
export function quarantineDeadTemps(cacheRoot, now, errors) {
  for (const name of storeNames(cacheRoot)) {
    if (!name.startsWith('.tmp-')) continue;
    const full = path.join(cacheRoot, name);
    const st = fs.lstatSync(full, { throwIfNoEntry: false });
    if (st && !st.isSymbolicLink() && isDeadTmp(name, st.mtimeMs, now)) {
      moveAside(full, path.join(cacheRoot, `.trash-${name.slice(1)}`), errors);
    }
  }
}
