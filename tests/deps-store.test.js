import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';
import { readDisk, storeLimit, ownStore, storeNames, assertEntry, liveLeases, isDeadTmp, belowReserve, RESERVE_BYTES, STALE_TMP_MS } from '../src/deps-store.js';

/** PKG-816: the pure rules of the package store's place and size. The store itself is exercised in deps-cache-disk-limit.test.js. */

const GiB = 1024 ** 3;

function withEnv(t, vars) {
  for (const [name, value] of Object.entries(vars)) {
    const prev = process.env[name];
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
    t.after(() => {
      if (prev === undefined) delete process.env[name];
      else process.env[name] = prev;
    });
  }
}

async function deadPid() {
  const child = spawn(process.execPath, ['-e', '']);
  await new Promise((resolve) => child.on('close', resolve));
  return child.pid;
}

test('storeLimit: the configured bound, lowered to 20% of the disk and to what leaves 5 GiB free, never below 0', () => {
  assert.equal(storeLimit(10 * GiB, 3 * GiB, null), 10 * GiB, 'an unknown disk leaves the configured bound');
  assert.equal(storeLimit(10 * GiB, 0, { freeBytes: 20 * GiB, totalBytes: 30 * GiB }), 6 * GiB, '20% of a 30 GiB disk');
  assert.equal(storeLimit(10 * GiB, 2 * GiB, { freeBytes: 6 * GiB, totalBytes: 1000 * GiB }), 3 * GiB, 'store plus free minus the reserve');
  assert.equal(storeLimit(1 * GiB, 0, { freeBytes: 500 * GiB, totalBytes: 1000 * GiB }), 1 * GiB, 'a smaller bound set by hand stays');
  assert.equal(storeLimit(10 * GiB, 2 * GiB, { freeBytes: 1 * GiB, totalBytes: 1000 * GiB }), 0, 'hardly any free space: 0');
});

test('readDisk: the override counts only as two whole numbers, total above 0 and free not above it; a real volume reads', (t) => {
  withEnv(t, { LANE_BROKER_TEST_STORE_DISK: '40,100' });
  assert.deepEqual(readDisk('/nowhere'), { freeBytes: 40, totalBytes: 100 });
  for (const bad of ['x,100', '5', '-1,100', '200,100', '1,0', '1.5,100', '1,2,3', '']) {
    process.env.LANE_BROKER_TEST_STORE_DISK = bad;
    assert.equal(readDisk('/nowhere'), null, `override ${JSON.stringify(bad)}`);
  }
  delete process.env.LANE_BROKER_TEST_STORE_DISK;
  const real = readDisk(makeTmpDir('deps-store-disk-'));
  assert.ok(real && real.totalBytes > 0 && real.freeBytes <= real.totalBytes, JSON.stringify(real));
  assert.equal(readDisk(path.join(makeTmpDir('deps-store-disk-'), 'absent')), null, 'an unreadable volume is unknown');
});

test('belowReserve is true only for a known disk under 5 GiB free', () => {
  assert.equal(belowReserve(null), false);
  assert.equal(belowReserve({ freeBytes: RESERVE_BYTES - 1, totalBytes: 100 * GiB }), true);
  assert.equal(belowReserve({ freeBytes: RESERVE_BYTES, totalBytes: 100 * GiB }), false);
});

test('ownStore: the store sits under the real root; a linked store, or a root swapped for a link, is refused; absent passes', () => {
  const base = makeTmpDir('deps-store-own-');
  const root = path.join(base, 'runner');
  const outside = path.join(base, 'outside');
  fs.mkdirSync(root);
  fs.mkdirSync(path.join(outside, 'deps-cache'), { recursive: true });
  const store = ownStore(root);
  assert.equal(store.dir, path.join(fs.realpathSync(root), 'deps-cache'));
  store.check(); // absent store
  fs.mkdirSync(store.dir);
  store.check();
  fs.rmdirSync(store.dir);
  fs.symlinkSync(path.join(outside, 'deps-cache'), store.dir);
  assert.throws(() => store.check(), /refusing to use the store at/);
  fs.unlinkSync(store.dir);
  fs.renameSync(root, `${root}.moved`);
  fs.symlinkSync(outside, root);
  assert.throws(() => store.check(), /refusing to use the store at/, 'the root is compared with the real path taken at the start');
  assert.throws(() => ownStore(path.join(base, 'absent')), { code: 'ENOENT' });
});

test('storeNames: an absent store has none; any other read error is thrown', (t) => {
  const dir = makeTmpDir('deps-store-names-');
  assert.deepEqual(storeNames(path.join(dir, 'absent')), []);
  fs.writeFileSync(path.join(dir, 'file'), '');
  assert.throws(() => storeNames(path.join(dir, 'file')), { code: 'ENOTDIR' });
  const real = fs.readdirSync;
  t.mock.method(fs, 'readdirSync', (p, ...rest) => (p === dir ? (() => { throw Object.assign(new Error('EIO'), { code: 'EIO' }); })() : real(p, ...rest)));
  assert.throws(() => storeNames(dir), { code: 'EIO' });
});

test('assertEntry refuses a linked or non-folder entry or leases folder, and passes an absent one', () => {
  const store = makeTmpDir('deps-store-entry-');
  const outside = makeTmpDir('deps-store-outside-');
  assertEntry(path.join(store, 'absent'));
  fs.mkdirSync(path.join(store, 'real', 'leases'), { recursive: true });
  assertEntry(path.join(store, 'real'));
  fs.symlinkSync(outside, path.join(store, 'linked'));
  assert.throws(() => assertEntry(path.join(store, 'linked')), /refusing to use the store entry/);
  fs.mkdirSync(path.join(store, 'linked-leases'));
  fs.symlinkSync(outside, path.join(store, 'linked-leases', 'leases'));
  assert.throws(() => assertEntry(path.join(store, 'linked-leases')), /refusing to use the store entry/);
  fs.writeFileSync(path.join(store, 'file'), '');
  assert.throws(() => assertEntry(path.join(store, 'file')), /refusing to use the store entry/);
});

test('liveLeases: a refused entry or an unreadable leases folder counts as leased, an absent one as free, and nothing in a refused one is touched', async (t) => {
  const store = makeTmpDir('deps-store-leases-');
  const outside = makeTmpDir('deps-store-outside-');
  const dead = await deadPid();
  fs.writeFileSync(path.join(outside, `${dead}-x`), JSON.stringify({ pid: dead, start: null }));
  fs.mkdirSync(path.join(store, 'entry'));
  assert.equal(liveLeases(path.join(store, 'entry')), 0, 'no leases folder');
  fs.symlinkSync(outside, path.join(store, 'entry', 'leases'));
  assert.equal(liveLeases(path.join(store, 'entry')), 1);
  assert.ok(fs.existsSync(path.join(outside, `${dead}-x`)), 'the outside lease stays');
  fs.mkdirSync(path.join(store, 'eio', 'leases'), { recursive: true });
  const leases = path.join(store, 'eio', 'leases');
  const real = fs.readdirSync;
  t.mock.method(fs, 'readdirSync', (p, ...rest) => (p === leases ? (() => { throw Object.assign(new Error('EIO'), { code: 'EIO' }); })() : real(p, ...rest)));
  assert.equal(liveLeases(path.join(store, 'eio')), 1);
});

test('isDeadTmp: the store\'s own two names go when their process is gone or they predate the boot; any other name keeps the hour rule', async (t) => {
  const now = Date.now();
  const dead = await deadPid();
  withEnv(t, { LANE_BROKER_BOOT_TIME_MS: String(now - 10 * 86_400_000) });
  for (const form of ['', 'keyparts-']) {
    assert.equal(isDeadTmp(`.tmp-${form}${dead}-0123456789ab`, now, now), true, `${form || 'publish'}: dead process, fresh`);
    assert.equal(isDeadTmp(`.tmp-${form}${process.pid}-0123456789ab`, now - 2 * STALE_TMP_MS, now), false, `${form || 'publish'}: live process, two hours old`);
  }
  process.env.LANE_BROKER_BOOT_TIME_MS = String(now - STALE_TMP_MS);
  assert.equal(isDeadTmp(`.tmp-${process.pid}-0123456789ab`, now - 2 * STALE_TMP_MS, now), true, 'before the boot, though the pid lives');
  process.env.LANE_BROKER_BOOT_TIME_MS = 'unknown';
  assert.equal(isDeadTmp(`.tmp-${process.pid}-0123456789ab`, 0, now), false, 'an unknown boot proves nothing');
  assert.equal(isDeadTmp('.tmp-1-stale', now - 2 * STALE_TMP_MS, now), true, 'another name: the hour rule');
  assert.equal(isDeadTmp(`.tmp-${dead}-short`, now, now), false, 'another name, fresh: stays');
});
