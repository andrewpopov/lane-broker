import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { once } from 'node:events';
import { execFileSync, spawn } from 'node:child_process';
import { freshEnv, writeGlobalConfig, laneRun, laneSpawn, waitFor } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { isPidAlive } from '../src/process-liveness.js';
import { paths, readJsonSafe, withLock } from '../src/state.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';

/**
 * PKG-816 slice 1: the package store leaves room on a small disk and drops dead half-finished sets, from a test run and from
 * `lane gc` alike, and never writes or deletes outside the runner's own store. Disk readings are injected; nothing fills a
 * real volume. Every scenario runs against the real tree, then as a canary against a copy with its guard removed.
 */

const GiB = 1024 ** 3;
const BIG_DISK = `${1024 ** 4},${2 * 1024 ** 4}`;
const FULL_DISK = `0,${100 * GiB}`;
const KEY_RE = /^[0-9a-f]{64}$/;
const REAL_NPM = execFileSync('which', ['npm'], { encoding: 'utf8' }).trim();

/** Set `vars` for the length of `fn` (undefined deletes), then put back what was there. */
async function withEnv(vars, fn) {
  const prev = Object.fromEntries(Object.keys(vars).map((k) => [k, process.env[k]]));
  for (const [k, v] of Object.entries(vars)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  try {
    return await fn();
  } finally {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
}

/** Replace `obj[name]` for the length of `fn`. */
async function withMethod(obj, name, impl, fn) {
  const real = obj[name];
  obj[name] = impl(real);
  try {
    return await fn();
  } finally {
    obj[name] = real;
  }
}

const eio = () => Object.assign(new Error('EIO: injected'), { code: 'EIO' });

function runnerRoot({ store = true } = {}) {
  const root = makeTmpDir('deps-disk-runner-');
  const dir = path.join(root, 'deps-cache');
  if (store) fs.mkdirSync(dir);
  return { root, store: dir };
}

/** A store entry as `publishToStore` leaves it, with `bytes` as its recorded size and its last use `ageMs` ago. */
function plantEntry(store, { bytes = GiB, ageMs = 0, key = crypto.randomBytes(32).toString('hex') } = {}) {
  const dir = path.join(store, key);
  fs.mkdirSync(path.join(dir, 'leases'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'meta.json'), JSON.stringify({ bytes, createdAt: Date.now() }));
  fs.writeFileSync(path.join(dir, '.last-used'), '');
  const when = new Date(Date.now() - ageMs);
  fs.utimesSync(path.join(dir, '.last-used'), when, when);
  return key;
}

/** Three 1 GiB entries, oldest first. */
const plantThree = (store) => [3, 2, 1].map((minutes) => plantEntry(store, { ageMs: minutes * 60_000 }));
const namesIn = (store) => (fs.existsSync(store) ? fs.readdirSync(store) : []);
const keysIn = (store) => namesIn(store).filter((n) => KEY_RE.test(n)).sort();
const trashIn = (store) => namesIn(store).filter((n) => n.startsWith('.trash-'));
const listing = (dir) => execFileSync('find', [dir], { encoding: 'utf8' }).split('\n').sort().join('\n');

function makeLock() {
  const lockRoot = makeTmpDir('deps-disk-lock-');
  return (fn) => withLock(lockRoot, fn);
}

async function deadPid() {
  const child = spawn(process.execPath, ['-e', '']);
  await new Promise((resolve) => child.on('close', resolve));
  return child.pid;
}

function staleLease(store, key, pid) {
  const file = path.join(store, key, 'leases', `${pid}-stale`);
  fs.writeFileSync(file, JSON.stringify({ pid, start: null }));
  return file;
}

/** `gcCommand` in this process, as `lane gc --root <root>` runs it, with its own broker state and tmp base. */
async function gcIn(load, root, args = [], { disk = BIG_DISK, lastRun = '1' } = {}) {
  const { gcCommand } = await load('gc.js');
  const f = freshEnv();
  fs.writeFileSync(paths(f.state).gcLastRun, lastRun);
  let out = '';
  const result = await withEnv({ LANE_BROKER_TMP_BASE: makeTmpDir('deps-disk-tmpbase-'), LANE_BROKER_TEST_STORE_DISK: disk }, () =>
    gcCommand(args, { remoteRoot: root, cfg: DEFAULT_GLOBAL_CONFIG, brokerRoot: f.state, pause: async () => {}, out: { write: (s) => (out += s) } }),
  );
  return { exitCode: result.exitCode, out, summary: out ? JSON.parse(out) : null, lastRun: fs.readFileSync(paths(f.state).gcLastRun, 'utf8') };
}

/** `lane gc` as its own process. */
function gcCliEnv(extra = {}) {
  const f = freshEnv();
  writeGlobalConfig(f.home, {});
  fs.writeFileSync(paths(f.state).gcLastRun, '1');
  return { f, env: { ...f.env, LANE_BROKER_TMP_BASE: makeTmpDir('deps-disk-tmpbase-'), ...extra } };
}

// ---- the bound ----

const diskBounds = async (load) => {
  const { evictLeastRecentlyUsed } = await load('deps-cache.js');
  const small = runnerRoot().store;
  const a = plantThree(small);
  assert.deepEqual(evictLeastRecentlyUsed(small, 10 * GiB, { disk: { freeBytes: 8 * GiB, totalBytes: 10 * GiB } }), [a[0]], '20% of a 10 GiB disk holds two of the three');
  const tight = runnerRoot().store;
  const b = plantThree(tight);
  assert.deepEqual(evictLeastRecentlyUsed(tight, 10 * GiB, { disk: { freeBytes: 3.5 * GiB, totalBytes: 1000 * GiB } }), [b[0], b[1]], 'little free space: the store gives back what keeps 5 GiB free');
  const byHand = runnerRoot().store;
  const c = plantThree(byHand);
  assert.deepEqual(evictLeastRecentlyUsed(byHand, GiB, { disk: { freeBytes: 500 * GiB, totalBytes: 1000 * GiB } }), [c[0], c[1]], 'a smaller bound set by hand stays the bound');
};

test('PKG-816: a small disk bounds the store at 20%, little free space lower, and a smaller bound set by hand stays', () => diskBounds(realSrc));
test('canary: the disk ignored', () => assertCanaryFails('deps-cache.js', ['const bound = disk === undefined ? maxBytes : storeLimit(maxBytes, total, disk);', 'const bound = maxBytes;'], diskBounds));

const unreadableDisk = async (load) => {
  const { trimStore } = await load('deps-cache.js');
  for (const value of ['x,100', '5', '-1,100', '200,100', '1,0']) {
    const { store } = runnerRoot();
    const keys = plantThree(store);
    await withEnv({ LANE_BROKER_TEST_STORE_DISK: value }, () => trimStore(store, 10 * GiB, makeLock(), { check() {} }));
    assert.deepEqual(keysIn(store), [...keys].sort(), `override ${value}: the configured bound alone`);
  }
  const { store } = runnerRoot();
  const keys = plantThree(store);
  await withEnv({ LANE_BROKER_TEST_STORE_DISK: undefined }, () =>
    withMethod(fs, 'statfsSync', () => () => { throw eio(); }, () => trimStore(store, 10 * GiB, makeLock(), { check() {} })),
  );
  assert.deepEqual(keysIn(store), [...keys].sort(), 'an unreadable disk: the configured bound alone');
};

test('PKG-816: an unreadable disk or a malformed reading leaves the configured bound, and nothing more is evicted', () => unreadableDisk(realSrc));
test('canary: the check of the two numbers removed', () => assertCanaryFails('deps-store.js', [
  ['if (parts.length !== 2 || !parts.every((p) => /^\\d+$/.test(p))) return null;', ''],
  ['return wholeBytes(freeBytes) && wholeBytes(totalBytes) && totalBytes > 0 && freeBytes <= totalBytes ? { freeBytes, totalBytes } : null;', 'return { freeBytes, totalBytes };'],
], unreadableDisk));

const recheckAfterRemoval = async (load) => {
  const { trimStore } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const keys = plantThree(store);
  // cloned blocks: removing a 1 GiB entry frees only 0.2 GiB, so the disk is still under 5 GiB free after the first removal
  const readings = [4, 4.2, 4.2, 6].map((free) => ({ freeBytes: free * GiB, totalBytes: 1000 * GiB }));
  const evicted = await trimStore(store, 10 * GiB, makeLock(), { check() {}, disk: () => readings.shift() ?? { freeBytes: 6 * GiB, totalBytes: 1000 * GiB } });
  assert.deepEqual(evicted, [keys[0], keys[1]], 'the disk read again after the removal, and the next victim taken');
  assert.deepEqual(keysIn(store), [keys[2]]);
  const many = runnerRoot().store;
  for (let i = 10; i > 0; i -= 1) plantEntry(many, { ageMs: i * 60_000 });
  const stuck = { freeBytes: 4 * GiB, totalBytes: 1000 * GiB };
  assert.equal((await trimStore(many, 10 * GiB, makeLock(), { check() {}, disk: () => stuck })).length, 4, 'a disk that never recovers: four rounds of one, then it stops');
};

test('PKG-816: a removal that frees less than its logical bytes makes the trim read the disk again and go on, a bounded number of rounds', () => recheckAfterRemoval(realSrc));
test('canary: no free-space recheck after the removal', () => assertCanaryFails('deps-cache.js', ['if (keys.length === 0 || !store || !belowReserve(disk())) return evicted;', 'return evicted;'], recheckAfterRemoval));

test('PKG-816: pending trash and dead temporary sets restore the reserve before live entries are evicted', async () => {
  const { trimStore } = await realSrc('deps-cache.js');
  const { store } = runnerRoot();
  const key = plantEntry(store, { bytes: 2 * GiB });
  const trash = path.join(store, '.trash-old');
  const temp = path.join(store, `.tmp-${await deadPid()}-0123456789ab`);
  for (const dir of [trash, temp]) fs.mkdirSync(dir);
  const own = {
    check() {},
    disk() {
      const leftovers = trashIn(store).length + Number(fs.existsSync(temp));
      return { freeBytes: (5.5 - leftovers) * GiB, totalBytes: 1000 * GiB };
    },
  };
  const lock = makeLock();
  for (let run = 0; run < 2; run += 1) {
    assert.deepEqual(await trimStore(store, 10 * GiB, lock, own), []);
    assert.deepEqual(namesIn(store), [key]);
  }
});

test('PKG-816: concurrent trims defer eviction while quarantined entries are being purged', async () => {
  const { trimRounds, purgeTrash } = await realSrc('deps-cache.js');
  const { store } = runnerRoot();
  const [oldest, ...healthy] = plantThree(store);
  const lock = makeLock();
  let freeGiB = 4;
  const own = { check() {}, disk: () => ({ freeBytes: freeGiB * GiB, totalBytes: 1000 * GiB }) };

  let scanned;
  const initialScanDone = new Promise((resolve) => { scanned = resolve; });
  let resume;
  const firstPurgeStarted = new Promise((resolve) => { resume = resolve; });
  let acquisitions = 0;
  const second = trimRounds(store, 10 * GiB, async (fn) => {
    if (++acquisitions === 2) {
      scanned();
      await firstPurgeStarted;
    }
    return lock(fn);
  }, own);
  await initialScanDone;

  const first = await trimRounds(store, 10 * GiB, lock, own, {
    async purge(names) {
      resume();
      await second;
      purgeTrash(store, names);
      freeGiB = 5;
    },
  }).finally(resume);

  assert.deepEqual(first, [oldest]);
  assert.deepEqual(await second, []);
  assert.deepEqual(keysIn(store), healthy.sort());
  assert.deepEqual(trashIn(store), []);
});

const damagedFirst = async (load) => {
  const { trimStore } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const damaged = plantEntry(store);
  fs.writeFileSync(path.join(store, damaged, 'meta.json'), '{');
  const healthy = plantEntry(store);
  // the damaged entry holds 2 GiB on disk until it is purged, not just moved aside
  const disk = () => ({ freeBytes: (namesIn(store).some((n) => n.includes(damaged)) ? 4 : 6) * GiB, totalBytes: 1000 * GiB });
  assert.deepEqual(await trimStore(store, 10 * GiB, makeLock(), { check() {}, disk }), [damaged]);
  assert.deepEqual(namesIn(store), [healthy]);
};

test('PKG-816: a damaged entry is purged before free space decides what healthy entries go', () => damagedFirst(realSrc));
test('canary: damaged entries left for the eviction rounds', () => assertCanaryFails('deps-cache.js', ['quarantineEntries(cacheRoot, maxBytes, { damagedOnly: true, errors: pendingErrors })', '[]'], damagedFirst));

// ---- half-finished sets ----

const deadTmpSets = async (load) => {
  const { evictLeastRecentlyUsed, purgeTrash } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const dead = await deadPid();
  const old = new Date(Date.now() - 2 * 60 * 60 * 1000);
  const set = (name, { dir = true, mtime } = {}) => {
    const p = path.join(store, name);
    if (dir) fs.mkdirSync(path.join(p, 'node_modules'), { recursive: true });
    else fs.writeFileSync(p, 'secret');
    if (mtime) fs.utimesSync(p, mtime, mtime);
    return p;
  };
  const gone = [set(`.tmp-${dead}-0123456789ab`), set(`.tmp-keyparts-${dead}-0123456789ab`, { dir: false })];
  const kept = [set(`.tmp-${process.pid}-0123456789ab`, { mtime: old }), set(`.tmp-keyparts-${process.pid}-0123456789ab`, { dir: false, mtime: old })];
  await withEnv({ LANE_BROKER_BOOT_TIME_MS: String(Date.now() - 10 * 86_400_000) }, () => {
    evictLeastRecentlyUsed(store, 10 * GiB);
    purgeTrash(store);
  });
  for (const p of gone) assert.equal(fs.existsSync(p), false, `a fresh set of a dead process goes: ${path.basename(p)}`);
  for (const p of kept) assert.equal(fs.existsSync(p), true, `an hour-old set of a live process stays: ${path.basename(p)}`);
};

test('PKG-816: a fresh set of a dead process goes and an hour-old set of a live one stays, for both name forms', () => deadTmpSets(realSrc));
test('canary: the age rule still used', () => assertCanaryFails('deps-store.js', ['if (!own) return now - mtimeMs > STALE_TMP_MS;', 'return now - mtimeMs > STALE_TMP_MS;'], deadTmpSets));

const beforeBoot = async (load) => {
  const { evictLeastRecentlyUsed, purgeTrash } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const p = path.join(store, `.tmp-${process.pid}-0123456789ab`);
  fs.mkdirSync(p);
  const old = new Date(Date.now() - 2 * 60 * 60 * 1000);
  fs.utimesSync(p, old, old);
  await withEnv({ LANE_BROKER_BOOT_TIME_MS: String(Date.now() - 60 * 60 * 1000) }, () => {
    evictLeastRecentlyUsed(store, 10 * GiB);
    purgeTrash(store);
  });
  assert.equal(fs.existsSync(p), false, 'written before this boot: its process id belongs to another process now');
};

test('PKG-816: a set from before the boot goes although its process id lives', () => beforeBoot(realSrc));
test('canary: no boot check', () => assertCanaryFails('deps-store.js', ['return (boot !== null && mtimeMs < boot) || !isPidAlive(Number(own[1]));', 'return !isPidAlive(Number(own[1]));'], beforeBoot));

// ---- leases ----

const leasedAtZero = async (load) => {
  const { evictLeastRecentlyUsed, acquireLease } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const [held, free] = [plantEntry(store, { ageMs: 120_000 }), plantEntry(store, { ageMs: 60_000 })];
  const release = await acquireLease(store, held, 10 * GiB, makeLock());
  assert.deepEqual(evictLeastRecentlyUsed(store, 10 * GiB, { disk: { freeBytes: 0, totalBytes: 100 * GiB } }), [free]);
  assert.deepEqual(keysIn(store), [held], 'the leased set stays at a bound of 0');
  await release();
};

test('PKG-816: a leased set stays when the bound is 0', () => leasedAtZero(realSrc));
test('canary: leases ignored', () => assertCanaryFails('deps-cache.js', ['    if (liveLeases(entry.full) > 0) continue;\n', ''], leasedAtZero));

const unreadableLeases = async (load) => {
  const { evictLeastRecentlyUsed, acquireLease } = await load('deps-cache.js');
  const { store } = runnerRoot();
  const key = plantEntry(store);
  const release = await acquireLease(store, key, 10 * GiB, makeLock());
  const leases = path.join(store, key, 'leases');
  await withMethod(fs, 'readdirSync', (real) => (p, ...rest) => (p === leases ? (() => { throw eio(); })() : real(p, ...rest)), () => {
    evictLeastRecentlyUsed(store, 0, { disk: { freeBytes: 0, totalBytes: 100 * GiB } });
  });
  assert.deepEqual(keysIn(store), [key], 'a leases folder that cannot be read counts as a live lease');
  await release();
};

test('PKG-816: an entry whose leases folder cannot be read stays at a bound of 0', () => unreadableLeases(realSrc));
test('canary: the error counted as no lease', () => assertCanaryFails('deps-store.js', ["return err.code === 'ENOENT' ? 0 : 1;", 'return 0;'], unreadableLeases));

// ---- links ----

const ENTRY_GUARD = ['if (st && !st.isDirectory()) throw new Error(`refusing to use the store entry at ${p}`);', ''];

const linkedEntries = async (load) => {
  const { evictLeastRecentlyUsed, acquireLease } = await load('deps-cache.js');
  const dead = await deadPid();

  // a linked entry with oversized metadata beside an in-budget real entry: neither counted nor touched
  const { store } = runnerRoot();
  const real = plantEntry(store, { ageMs: 120_000 });
  const outside = makeTmpDir('deps-disk-outside-');
  const linkedKey = plantEntry(outside, { bytes: 100 * GiB, ageMs: 0 });
  const outsideLease = staleLease(outside, linkedKey, dead);
  fs.symlinkSync(path.join(outside, linkedKey), path.join(store, linkedKey));
  assert.deepEqual(evictLeastRecentlyUsed(store, 10 * GiB, { disk: { freeBytes: 500 * GiB, totalBytes: 1000 * GiB } }), [], 'the link does not inflate the total');
  assert.deepEqual(keysIn(store), [linkedKey, real].sort());
  assert.ok(fs.existsSync(outsideLease), 'the outside lease stays');

  // bound 0 in lane gc: a linked entry and a linked leases folder stay, with the outside files behind them
  const gcRoot = runnerRoot();
  const linkedEntry = plantEntry(outside, { ageMs: 300_000 });
  const entryLease = staleLease(outside, linkedEntry, dead);
  fs.symlinkSync(path.join(outside, linkedEntry), path.join(gcRoot.store, linkedEntry));
  const linkedLeases = plantEntry(gcRoot.store, { ageMs: 200_000 });
  const outsideLeases = makeTmpDir('deps-disk-outside-leases-');
  fs.writeFileSync(path.join(outsideLeases, `${dead}-stale`), JSON.stringify({ pid: dead, start: null }));
  fs.rmdirSync(path.join(gcRoot.store, linkedLeases, 'leases'));
  fs.symlinkSync(outsideLeases, path.join(gcRoot.store, linkedLeases, 'leases'));
  const plain = plantEntry(gcRoot.store, { ageMs: 100_000 });
  const before = listing(outside) + listing(outsideLeases);
  const gc = await gcIn(load, gcRoot.root, [], { disk: FULL_DISK });
  assert.equal(gc.exitCode, 0, gc.out);
  assert.deepEqual(gc.summary.depsCache, { evicted: 1 });
  assert.deepEqual(keysIn(gcRoot.store), [linkedEntry, linkedLeases].sort(), `${plain} went, the two links stayed`);
  assert.equal(listing(outside) + listing(outsideLeases), before, 'nothing outside was deleted');
  assert.ok(fs.existsSync(entryLease));

  // a release whose leases folder was swapped for a link
  const { store: swapStore } = runnerRoot();
  const key = plantEntry(swapStore);
  const release = await acquireLease(swapStore, key, 0, makeLock());
  const [lease] = fs.readdirSync(path.join(swapStore, key, 'leases'));
  const decoy = makeTmpDir('deps-disk-decoy-');
  fs.writeFileSync(path.join(decoy, lease), 'theirs');
  fs.renameSync(path.join(swapStore, key, 'leases'), path.join(swapStore, key, 'leases.moved'));
  fs.symlinkSync(decoy, path.join(swapStore, key, 'leases'));
  await release().catch(() => {});
  assert.equal(fs.readFileSync(path.join(decoy, lease), 'utf8'), 'theirs', 'the file behind the swapped leases folder stays');
};

test('PKG-816: linked entries and linked leases folders are neither counted nor written nor deleted, by eviction, lane gc or a release', () => linkedEntries(realSrc));
test('canary: assertEntry emptied', () => assertCanaryFails('deps-store.js', ENTRY_GUARD, linkedEntries));

test('PKG-816: the diagnostic key lookup skips a linked entry', async () => {
  const { diffAgainstNewestEntry } = await import('../src/deps-cache.js');
  const { store } = runnerRoot();
  const outside = makeTmpDir('deps-disk-outside-');
  const key = plantEntry(outside);
  fs.writeFileSync(path.join(outside, key, 'meta.json'), JSON.stringify({ bytes: 1, createdAt: Date.now(), keyParts: { lock: 'theirs' } }));
  fs.symlinkSync(path.join(outside, key), path.join(store, key));
  assert.equal(diffAgainstNewestEntry(store, { lock: 'ours' }), null);
});

const STORE_GUARD = ['if (now !== rootReal || (st && !st.isDirectory())) throw', 'if (false) throw'];

const linkedStoreGc = async (load) => {
  const { root, store } = runnerRoot({ store: false });
  const outside = makeTmpDir('deps-disk-outside-');
  plantEntry(outside);
  fs.mkdirSync(path.join(outside, '.trash-x'));
  fs.symlinkSync(outside, store);
  const before = listing(outside);
  const { f, env } = gcCliEnv({ LANE_BROKER_TEST_STORE_DISK: FULL_DISK });
  const r = await laneRun(['gc', '--root', root], { env, bin: load.laneBin });
  assert.equal(r.code, 1, r.stdout);
  assert.match(r.stderr, /lane gc: refusing to use the store at /);
  assert.equal(r.stdout, '', 'no summary');
  assert.equal(listing(outside), before, 'the outside tree, its .trash-x included, is untouched');
  assert.equal(fs.readFileSync(paths(f.state).gcLastRun, 'utf8'), '1');
};

test('PKG-816: lane gc refuses a store that is a link, ends 1 and touches nothing behind it', () => linkedStoreGc(realSrc));
test('canary: the store check emptied', () => assertCanaryFails('deps-store.js', STORE_GUARD, linkedStoreGc));

const rootSwapped = async (load) => {
  const { acquireLease } = await load('deps-cache.js');
  const { ownStore } = await load('deps-store.js');
  const base = makeTmpDir('deps-disk-swap-');
  const root = path.join(base, 'runner');
  fs.mkdirSync(path.join(root, 'deps-cache'), { recursive: true });
  const own = ownStore(root);
  const key = plantEntry(own.dir);
  const release = await acquireLease(own.dir, key, 0, makeLock(), { check: own.check, disk: () => null });
  const [lease] = fs.readdirSync(path.join(own.dir, key, 'leases'));
  const outside = path.join(base, 'outside');
  fs.mkdirSync(path.join(outside, 'deps-cache', key, 'leases'), { recursive: true });
  fs.mkdirSync(path.join(outside, 'deps-cache', '.trash-x'));
  fs.writeFileSync(path.join(outside, 'deps-cache', key, 'leases', lease), 'theirs');
  fs.renameSync(root, `${root}.moved`);
  fs.symlinkSync(outside, root);
  await assert.rejects(release(), /refusing to use the store at /);
  assert.equal(fs.readFileSync(path.join(outside, 'deps-cache', key, 'leases', lease), 'utf8'), 'theirs');
  assert.ok(fs.existsSync(path.join(outside, 'deps-cache', '.trash-x')));
};

test('PKG-816: a runner root swapped for a link between a lease and its release: nothing behind the link is deleted', () => rootSwapped(realSrc));
test('canary: the root\'s real path taken again at each check', () => assertCanaryFails('deps-store.js', [
  ['const st = now === rootReal ? fs.lstatSync(dir, { throwIfNoEntry: false }) : null;', 'const st = fs.lstatSync(dir, { throwIfNoEntry: false });'],
  ['if (now !== rootReal || (st && !st.isDirectory())) throw', 'if (now === null || (st && !st.isDirectory())) throw'],
], rootSwapped));

const storeSwappedAtRelease = async (load) => {
  const { acquireLease } = await load('deps-cache.js');
  const { ownStore } = await load('deps-store.js');
  const { root, store } = runnerRoot();
  const own = ownStore(root);
  const key = plantEntry(store);
  const release = await acquireLease(own.dir, key, 0, makeLock(), { check: own.check, disk: () => null });
  const [lease] = fs.readdirSync(path.join(store, key, 'leases'));
  const outside = makeTmpDir('deps-disk-outside-');
  fs.mkdirSync(path.join(outside, key, 'leases'), { recursive: true });
  fs.writeFileSync(path.join(outside, key, 'leases', lease), 'theirs');
  fs.renameSync(store, `${store}.moved`);
  fs.symlinkSync(outside, store);
  await assert.rejects(release(), /refusing to use the store at /);
  assert.ok(fs.existsSync(path.join(outside, key, 'leases', lease)), 'the file at the same lease path behind the link stays');
  assert.equal(fs.readFileSync(path.join(outside, key, 'leases', lease), 'utf8'), 'theirs', 'the file at the same lease path behind the link stays');
};

test('PKG-816: a store that becomes a link between a lease and its release: the release deletes nothing behind it', () => storeSwappedAtRelease(realSrc));
test('canary: check left out of the release', () => assertCanaryFails('deps-cache.js', ['    store?.check();\n    first?.();', '    first?.();'], storeSwappedAtRelease));

// ---- lane gc ----

const gcTrims = async (load) => {
  const { root, store } = runnerRoot();
  const keys = plantThree(store);
  fs.mkdirSync(path.join(store, '.trash-old', 'ro'), { recursive: true });
  fs.writeFileSync(path.join(store, '.trash-old', 'ro', 'f'), 'x');
  fs.chmodSync(path.join(store, '.trash-old', 'ro'), 0o555);
  const gc = await gcIn(load, root, [], { disk: `${8 * GiB},${10 * GiB}` });
  assert.equal(gc.exitCode, 0);
  assert.deepEqual(gc.summary.depsCache, { evicted: 1 });
  assert.deepEqual(keysIn(store), [keys[1], keys[2]].sort(), '20% of a 10 GiB disk: the oldest of three 1 GiB entries goes');
  assert.deepEqual(trashIn(store), [], 'an earlier run\'s trash, read-only tree included, is gone too');
  assert.notEqual(gc.lastRun, '1');
};

test('PKG-816: lane gc trims a store over its bound and removes its trash with no test running', () => gcTrims(realSrc));
test('canary: the sweep removed', () => assertCanaryFails('gc.js', ['const depsCache = await gcDepsStore({ remoteRoot, brokerRoot, cfg, skip: dryRun || max !== Infinity, remove });', 'const depsCache = { evicted: 0 };'], gcTrims));

const gcSkips = async (load) => {
  const dead = await deadPid();
  for (const args of [['--dry-run'], ['--max', '5']]) {
    const { root, store } = runnerRoot();
    const keys = plantThree(store);
    staleLease(store, keys[2], dead);
    fs.mkdirSync(path.join(store, '.trash-x'));
    const before = listing(store);
    const gc = await gcIn(load, root, args, { disk: FULL_DISK });
    assert.equal(gc.exitCode, 0);
    assert.deepEqual(gc.summary.depsCache, { skipped: true }, args.join(' '));
    assert.equal(listing(store), before, `${args.join(' ')}: entries, the stale lease and the trash are as they were`);
  }
};

test('PKG-816: lane gc --dry-run and --max leave the store as it is', () => gcSkips(realSrc));
test('canary: the skip removed', () => assertCanaryFails('gc.js', ['skip: dryRun || max !== Infinity', 'skip: false'], gcSkips));

const gcRenameFails = async (load) => {
  const { root, store } = runnerRoot();
  const keys = plantThree(store);
  const victim = path.join(fs.realpathSync(store), keys[0]);
  const first = await withMethod(fs, 'renameSync', (real) => (from, to) => (from === victim ? (() => { throw eio(); })() : real(from, to)), () => gcIn(load, root, [], { disk: FULL_DISK }));
  assert.equal(first.exitCode, 1, 'a failed move aside ends the sweep with an error');
  assert.equal(first.out, '', 'no summary');
  assert.equal(first.lastRun, '1', 'gc-last-run unchanged');
  assert.deepEqual(keysIn(store), [keys[0]], 'the other entries went');
  const second = await gcIn(load, root, [], { disk: FULL_DISK });
  assert.equal(second.exitCode, 0);
  assert.deepEqual(keysIn(store), [], 'the next run takes it');
};

test('PKG-816: an entry that cannot be moved aside ends lane gc 1 after the others went; the next run takes it', () => gcRenameFails(realSrc));
test('canary: the error swallowed', () => assertCanaryFails('deps-store.js', ["if (err.code !== 'ENOENT') errors.push(err);", ''], gcRenameFails));

const gcUnreadableStore = async (load) => {
  const absent = path.join(makeTmpDir('deps-disk-noroot-'), 'runner');
  const none = await gcIn(load, absent);
  assert.equal(none.exitCode, 0);
  assert.deepEqual(none.summary.depsCache, { evicted: 0 }, 'a host that never ran a remote test');
  assert.equal(fs.existsSync(absent), false, 'the root is not created');
  const bare = runnerRoot({ store: false });
  const empty = await gcIn(load, bare.root);
  assert.deepEqual(empty.summary.depsCache, { evicted: 0 }, 'a root with no store');
  assert.equal(fs.existsSync(bare.store), false, 'the store is not created');

  const { root, store } = runnerRoot();
  plantThree(store);
  const real = path.join(fs.realpathSync(root), 'deps-cache');
  const r = await withMethod(fs, 'readdirSync', (readdir) => (p, ...rest) => (p === real ? (() => { throw eio(); })() : readdir(p, ...rest)), () => gcIn(load, root, [], { disk: FULL_DISK }));
  assert.equal(r.exitCode, 1, 'a store that cannot be read is an error, not an empty store');
  assert.equal(r.out, '');
  assert.equal(r.lastRun, '1');
  assert.equal(keysIn(store).length, 3);
};

test('PKG-816: a store that cannot be read ends lane gc 1; an absent root or store is { evicted: 0 } and is not created', () => gcUnreadableStore(realSrc));
test('canary: every read error taken for an empty store', () => assertCanaryFails('deps-store.js', ["if (err.code === 'ENOENT') return [];", 'return [];'], gcUnreadableStore));

test('PKG-816: lane gc stopped by SIGTERM while it deletes a store entry ends 1, leaves gc-last-run, and the next sweep deletes the rest', async () => {
  const { root, store } = runnerRoot();
  plantEntry(store);
  const shim = makeTmpDir('deps-disk-sh-');
  const pidFile = path.join(shim, 'pid');
  fs.writeFileSync(path.join(shim, 'sh'), '#!/bin/sh\nsleep 60 &\nprintf "%s\\n" "$!" >> "$GC_TEST_PID_FILE"\nwait\n', { mode: 0o755 });
  const { f, env } = gcCliEnv({ LANE_BROKER_TEST_STORE_DISK: FULL_DISK });
  const child = laneSpawn(['gc', '--root', root], { env: { ...env, PATH: `${shim}${path.delimiter}${env.PATH}`, GC_TEST_PID_FILE: pidFile } });
  const closed = once(child, 'close');
  let stdout = '';
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  try {
    const removalPid = await waitFor(() => fs.existsSync(pidFile) && Number(fs.readFileSync(pidFile, 'utf8').split('\n')[0]), { timeoutMs: 10_000 });
    child.kill('SIGTERM');
    assert.deepEqual(await closed, [1, null]);
    assert.equal(stdout, '');
    assert.equal(fs.readFileSync(paths(f.state).gcLastRun, 'utf8'), '1', 'gc-last-run unchanged');
    assert.equal(trashIn(store).length, 1, 'the entry was moved aside and keeps its .trash- name');
    await waitFor(() => !isPidAlive(removalPid), { timeoutMs: 5000 });
  } finally {
    child.kill('SIGKILL');
    for (const pid of (fs.existsSync(pidFile) ? fs.readFileSync(pidFile, 'utf8').trim().split('\n').map(Number) : [])) {
      if (pid <= 0 || !isPidAlive(pid)) continue;
      try {
        process.kill(pid, 'SIGKILL');
      } catch (err) {
        if (err.code !== 'ESRCH') throw err;
      }
    }
    await closed;
  }
  const next = await laneRun(['gc', '--root', root], { env });
  assert.equal(next.code, 0, next.stderr);
  assert.deepEqual(trashIn(store), [], 'the next sweep deletes what was left');
  assert.deepEqual(keysIn(store), []);
});

// ---- through the pipeline ----

/** An app depending on a local tarball, installed with real npm offline: enough for `npm ci` to need no network. */
function appFixture(dir) {
  const npmEnv = { ...process.env, HOME: dir, npm_config_cache: path.join(dir, 'cache'), npm_config_userconfig: path.join(dir, 'userrc') };
  const tool = path.join(dir, 'tool');
  const app = path.join(dir, 'work');
  fs.mkdirSync(path.join(tool, 'bin'), { recursive: true });
  fs.mkdirSync(app);
  fs.writeFileSync(path.join(tool, 'package.json'), JSON.stringify({ name: 'hello-tool', version: '1.0.0', bin: { 'hello-tool': 'bin/hello.js' } }));
  fs.writeFileSync(path.join(tool, 'bin', 'hello.js'), '#!/usr/bin/env node\n', { mode: 0o755 });
  execFileSync(REAL_NPM, ['pack', '--silent', '--pack-destination', app], { cwd: tool, env: npmEnv });
  fs.writeFileSync(path.join(app, 'package.json'), JSON.stringify({ name: 'app', version: '1.0.0', private: true, dependencies: { 'hello-tool': 'file:./hello-tool-1.0.0.tgz' } }));
  execFileSync(REAL_NPM, ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: app, env: npmEnv });
  fs.rmSync(path.join(app, 'node_modules'), { recursive: true });
  fs.writeFileSync(path.join(app, '.npmrc'), 'registry=http://127.0.0.1:9\nfetch-retries=0\nfetch-timeout=2000\n');
  return app;
}

/** One `lane remote-pipeline` in this process, from `<root>/tickets/<id>` as on a runner, with its own broker state. */
async function pipelineIn(load, root, { depsCache = {}, argv = [process.execPath, '-e', ''], env = {} } = {}) {
  const { remotePipelineCommand } = await load('remote-pipeline.js');
  const f = freshEnv();
  writeGlobalConfig(f.home, {});
  const workDir = appFixture(makeTmpDir('deps-disk-app-'));
  const ticketDir = path.join(root, 'tickets', `t-${crypto.randomBytes(4).toString('hex')}`);
  fs.mkdirSync(ticketDir, { recursive: true });
  fs.writeFileSync(path.join(ticketDir, 'pipeline.json'), JSON.stringify({
    workDir, relCwd: '', remoteDeps: ['.'], remoteSetup: [], argv,
    npmCacheDir: path.join(root, 'npm-cache'), npmUserConfig: path.join(root, 'npmrc'),
    depsCache: { enabled: true, rootScriptsSafe: false, maxBytes: 10 * GiB, ...depsCache },
  }));
  const { exitCode } = await withEnv({ LANE_BROKER_HOME: f.home, LANE_BROKER_STATE: f.state, LANE_BROKER_TEST_STORE_DISK: BIG_DISK, ...env }, () => remotePipelineCommand(ticketDir));
  return { exitCode, record: readJsonSafe(path.join(ticketDir, 'deps.json'))?.dirs?.[0] };
}

const pipelineOwnStore = async (load) => {
  const { root, store } = runnerRoot({ store: false });
  const existing = makeTmpDir('deps-disk-named-');
  fs.writeFileSync(path.join(existing, 'marker'), 'x');
  fs.mkdirSync(path.join(existing, '.trash-x'));
  const before = listing(existing);
  const a = await pipelineIn(load, root, { depsCache: { root: existing } });
  assert.equal(a.exitCode, 0);
  assert.equal(a.record.outcome, 'miss', JSON.stringify(a.record));
  assert.equal(keysIn(store).length, 1, 'published into the runner\'s own store');
  assert.equal(listing(existing), before, 'the folder pipeline.json named is untouched');
  const absent = path.join(makeTmpDir('deps-disk-named-'), 'deps-cache');
  const b = await pipelineIn(load, root, { depsCache: { root: absent } });
  assert.equal(b.exitCode, 0);
  assert.equal(fs.existsSync(absent), false, 'a path pipeline.json named is not created');
};

test('PKG-816: a run uses its own runner\'s store, whatever store path pipeline.json names', () => pipelineOwnStore(realSrc));
test('canary: the path read from pipeline.json again', () => assertCanaryFails('remote-pipeline.js', [
  'const depsCache = ownDepsCache(ticketDir, payload.depsCache);',
  'const depsCache = payload.depsCache?.enabled ? { ...payload.depsCache, store: { check() {} } } : payload.depsCache;',
], pipelineOwnStore));

const storeSwappedDuringInstall = async (load, swapAt = 'ci') => {
  const { root, store } = runnerRoot({ store: swapAt !== 'ci' });
  const outside = makeTmpDir('deps-disk-outside-');
  const theirKey = plantEntry(outside);
  fs.writeFileSync(path.join(outside, theirKey, 'meta.json'), JSON.stringify({ bytes: 1, createdAt: Date.now(), keyParts: { lock: 'theirs' } }));
  fs.mkdirSync(path.join(outside, '.trash-x'));
  const before = listing(outside);
  const shim = makeTmpDir('deps-disk-npm-');
  fs.writeFileSync(path.join(shim, 'npm'), '#!/bin/sh\n"$DEPS_TEST_REAL_NPM" "$@"\nstatus=$?\nif [ "$1" = "$DEPS_TEST_SWAP_AT" ]; then mv "$DEPS_TEST_STORE" "$DEPS_TEST_STORE.moved" && ln -s "$DEPS_TEST_OUTSIDE" "$DEPS_TEST_STORE"; fi\nexit $status\n', { mode: 0o755 });
  const reads = [];
  const record = (real) => (p, ...rest) => {
    if (String(p).includes(theirKey)) reads.push(String(p));
    return real(p, ...rest);
  };
  const r = await withMethod(fs, 'readFileSync', record, () => withMethod(fs, 'readdirSync', record, () => pipelineIn(load, root, {
    env: { PATH: `${shim}${path.delimiter}${process.env.PATH}`, DEPS_TEST_REAL_NPM: REAL_NPM, DEPS_TEST_STORE: store, DEPS_TEST_OUTSIDE: outside, DEPS_TEST_SWAP_AT: swapAt },
  })));
  assert.equal(r.exitCode, 0, 'the test run goes on without the store');
  if (swapAt === 'ci') {
    assert.match(r.record.reason, /^publish failed: refusing to use the store at /, JSON.stringify(r.record));
  } else {
    assert.equal(r.record.outcome, 'skip');
    assert.match(r.record.reason, /^key not computed: refusing to use the store at /, JSON.stringify(r.record));
  }
  assert.equal(r.record.keyDiff, undefined);
  assert.deepEqual(reads, [], 'nothing behind the link was read, the diagnostic lookup included');
  assert.equal(listing(outside), before, 'the outside tree is unchanged');
};

test('PKG-816: a store that becomes a link during the install: the run ends 0 with publish failed, and nothing behind it is read or written', () => storeSwappedDuringInstall(realSrc));
for (const command of ['config', '--version']) {
  test(`PKG-816: a store swapped during npm ${command} is refused before the diagnostic key is accessed`, () =>
    storeSwappedDuringInstall(realSrc, command));
}
test('canary: the store unchecked before the diagnostic lookup', () => assertCanaryFails('remote-pipeline.js', ['depsCache.store.check(); // the diagnostic lookup reads the store too\n', ''], storeSwappedDuringInstall));

const pipelineLowSpace = async (load) => {
  const { root, store } = runnerRoot({ store: false });
  const marker = path.join(makeTmpDir('deps-disk-marker-'), 'keys.json');
  const argv = [process.execPath, '-e', `const fs = require('fs'); fs.writeFileSync(${JSON.stringify(marker)}, JSON.stringify(fs.readdirSync(${JSON.stringify(store)}).filter((n) => /^[0-9a-f]{64}$/.test(n))))`];
  const r = await pipelineIn(load, root, { argv, env: { LANE_BROKER_TEST_STORE_DISK: FULL_DISK } });
  assert.equal(r.exitCode, 0);
  assert.equal(r.record.outcome, 'miss', JSON.stringify(r.record));
  assert.equal(JSON.parse(fs.readFileSync(marker, 'utf8')).length, 1, 'while the run holds its lease the entry stays, though the bound is 0');
  assert.deepEqual(keysIn(store), [], 'it goes at the release');
};

test('PKG-816: through the pipeline with no free space, the entry stays while its lease is held and goes at its release', () => pipelineLowSpace(realSrc));
test('canary: the release without the disk', () => assertCanaryFails('deps-cache.js', ['const disk = () => (store ? (store.disk ?? readDisk)(cacheRoot) : undefined);', 'const disk = () => undefined;'], pipelineLowSpace));
