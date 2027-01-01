import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { freshEnv, writeGlobalConfig, laneRun, laneSpawn, waitFor, BIN, stripLogTimestamps } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { EventEmitter, once } from 'node:events';
import { gcCommand, gcLeaseTmpDirs, gcRemoteTickets, gcLogsAndResults, maybeDailyGc, tmpBase, TMP_OWNER_FILE, removeAndWait, REMOVE_ARGS_MAX } from '../src/gc.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { agentPaths } from '../src/agent/store.js';
import { enqueue } from '../src/scheduler.js';
import { writeLease } from '../src/lease.js';
import { isPidAlive } from '../src/process-liveness.js';
import { paths, atomicWriteFile, processStartTime, tombstonePath, ticketMarkerPaths, writeCancelMarkerFile, writeWithdrawMarkerFile, writeExpireMarkerFile } from '../src/state.js';
import { appendRotatingLog, logAdmissionDecision, ADMISSION_LOG_MAX_BYTES } from '../src/admission.js';
import { DEFAULT_GLOBAL_CONFIG, loadGlobalConfig } from '../src/config.js';
import { serializeHeader, encodeSnapshot } from '../src/remote-stream.js';

/**
 * BRAIN-438: what a finished run leaves behind is collected, what a live one owns never is, and the admission log stops
 * growing per poll. Times are injected (`now`) and file mtimes set explicitly, so nothing here sleeps.
 */

const DAY = 86_400_000;
const RETENTION = DEFAULT_GLOBAL_CONFIG.remoteTicketRetentionMs;
const NOW = Date.now();
const gc = (remoteRoot, state, extra = {}) => gcRemoteTickets({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW, ...extra });

function setup() {
  const f = freshEnv();
  const remoteRoot = makeTmpDir('gc-remote-');
  return { ...f, remoteRoot };
}

function setAge(file, ageMs) {
  const t = new Date(NOW - ageMs);
  fs.utimesSync(file, t, t);
}

// The tmp dir lives under the tmp base (what remote-exec records), outside makeTmpDir's os.tmpdir(); removed at exit even on failure.
const leakedTmpDirs = new Set();
process.on('exit', () => {
  for (const dir of leakedTmpDirs) fs.rmSync(dir, { recursive: true, force: true });
});

/** A pid that existed and is gone. */
function deadPid() {
  const child = spawnSync(process.execPath, ['-e', 'process.exit(0)']);
  return child.pid;
}

/**
 * A ticket directory as `remote-exec` leaves it. `publisher`: 'alive' (this test process), 'dead', or 'none'.
 * `laneId` is the broker-side ticket it enqueued (written as `remote-id`).
 */
function makeTicket(remoteRoot, { id = crypto.randomUUID(), publisher = 'dead', publisherBoot, result = true, laneId, work = true, tmp = false, tmpOwner, ageMs = 0 } = {}) {
  const dir = path.join(remoteRoot, 'tickets', id);
  fs.mkdirSync(dir, { recursive: true });
  if (publisher !== 'none') {
    const pid = publisher === 'alive' ? process.pid : deadPid();
    const record = { pid, start: publisher === 'alive' ? processStartTime(pid) : null };
    if (publisherBoot !== undefined) record.kernelBootId = publisherBoot; // PKG-759: the publisher's kernel boot
    fs.writeFileSync(path.join(dir, 'publisher.json'), JSON.stringify(record));
  }
  if (result) fs.writeFileSync(path.join(dir, 'result.json'), JSON.stringify({ protocol: 1, kind: 'completed', exit: 0 }));
  if (laneId) fs.writeFileSync(path.join(dir, 'remote-id'), laneId);
  if (work) {
    fs.mkdirSync(path.join(dir, 'work'), { recursive: true });
    fs.writeFileSync(path.join(dir, 'work', 'big.bin'), 'x'.repeat(1024));
  }
  let tmpDir = null;
  if (tmp) {
    tmpDir = path.join(tmpBase(), `lb-gctest-${crypto.randomBytes(6).toString('hex')}`);
    fs.mkdirSync(tmpDir);
    leakedTmpDirs.add(tmpDir);
    fs.writeFileSync(path.join(tmpDir, 'scratch'), 'y');
    if (tmpOwner !== null) fs.writeFileSync(path.join(tmpDir, TMP_OWNER_FILE), tmpOwner ?? id);
    fs.writeFileSync(path.join(dir, 'tmp-dir'), tmpDir);
  }
  setAge(dir, ageMs);
  return { id, dir, workDir: path.join(dir, 'work'), tmpDir };
}

const ticketOf = (id) => ({ id, key: `r:${id}`, weight: 1, resources: {}, conflicts: [], supervisorPid: process.pid, supervisorStart: null });

// ---- remote tickets: work dirs ----

test('a dead, finished ticket has its work and tmp dirs removed; its result stays', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { tmp: true });
  const summary = await gc(remoteRoot, state);
  assert.equal(summary.work, 1);
  assert.equal(fs.existsSync(t.workDir), false, 'work/ is gone');
  assert.equal(fs.existsSync(t.tmpDir), false, 'the tmp dir is gone');
  assert.ok(fs.existsSync(path.join(t.dir, 'result.json')), 'the result is kept for the submitter');
  assert.deepEqual(fs.readdirSync(path.join(remoteRoot, 'gc-trash')), [], 'nothing is left in the trash');
});

test('a ticket without a terminal result is not touched while young, even with a dead publisher', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { result: false });
  await gc(remoteRoot, state);
  assert.ok(fs.existsSync(t.workDir));
});

// ---- PKG-759: a ticket killed by a restart ----

const THIS_BOOT = 'boot-now-0000';
const EARLIER_BOOT = 'boot-before-1111';

/** Runs `fn` with this process's kernel boot id set to THIS_BOOT, restoring the previous value after. */
async function inBoot(fn) {
  const saved = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  process.env.LANE_BROKER_KERNEL_BOOT_ID = THIS_BOOT;
  try {
    return await fn();
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = saved;
  }
}

test('PKG-759: no result, publisher of an earlier boot, no lease or queue entry: work/ and tmp dir go, the ticket and its records stay', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { result: false, publisherBoot: EARLIER_BOOT, laneId: crypto.randomUUID(), tmp: true });
  const summary = await inBoot(() => gc(remoteRoot, state));
  assert.equal(summary.work, 1);
  assert.equal(summary.tickets, 0);
  assert.equal(fs.existsSync(t.workDir), false, 'work/ is gone');
  assert.equal(fs.existsSync(t.tmpDir), false, 'the tmp dir is gone');
  assert.ok(fs.existsSync(t.dir), 'the ticket dir stays until the retention');
  assert.ok(fs.existsSync(path.join(t.dir, 'publisher.json')), 'publisher.json stays');
  assert.ok(fs.existsSync(path.join(t.dir, 'remote-id')), 'remote-id stays');
});

test('PKG-759: no result, a dead publisher of this boot: work/ stays', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { result: false, publisherBoot: THIS_BOOT });
  const summary = await inBoot(() => gc(remoteRoot, state));
  assert.equal(summary.work, 0);
  assert.ok(fs.existsSync(t.workDir));
});

test('PKG-759: no result, a publisher.json without kernelBootId: work/ stays', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { result: false });
  const summary = await inBoot(() => gc(remoteRoot, state));
  assert.equal(summary.work, 0);
  assert.ok(fs.existsSync(t.workDir));
});

for (const [why, hold] of Object.entries({
  leased: async (state, laneId) => writeLease(state, { ...ticketOf(laneId), supervisorPid: process.pid }),
  queued: async (state, laneId) => enqueue(state, ticketOf(laneId)),
})) {
  test(`PKG-759: no result, a publisher of an earlier boot, but its remote-id is ${why}: work/ stays`, async () => {
    const { state, remoteRoot } = setup();
    const laneId = crypto.randomUUID();
    await hold(state, laneId);
    const t = makeTicket(remoteRoot, { result: false, publisherBoot: EARLIER_BOOT, laneId });
    const summary = await inBoot(() => gc(remoteRoot, state));
    assert.equal(summary.work, 0);
    assert.equal(summary.skippedLive, 1);
    assert.ok(fs.existsSync(t.workDir));
  });
}

test('PKG-759: a tmp dir whose marker answers EACCES keeps its record, and a later sweep removes it', async (t) => {
  const { state, remoteRoot } = setup();
  const ticket = makeTicket(remoteRoot, { tmp: true });
  const marker = path.join(ticket.tmpDir, TMP_OWNER_FILE);
  const lstat = fs.lstatSync;
  const denied = t.mock.method(fs, 'lstatSync', (file, options) => {
    if (file === marker) throw Object.assign(new Error('EACCES'), { code: 'EACCES' });
    return lstat(file, options);
  });
  const first = await gc(remoteRoot, state);
  denied.mock.restore();
  assert.deepEqual([first.work, first.tmpSkipped], [1, 1]);
  assert.equal(fs.existsSync(ticket.workDir), false);
  assert.ok(fs.existsSync(path.join(ticket.dir, 'tmp-dir')), 'the record stays');
  await gc(remoteRoot, state);
  assert.equal(fs.existsSync(ticket.tmpDir), false, 'the later sweep found it');
  assert.equal(fs.existsSync(path.join(ticket.dir, 'tmp-dir')), false);
});

test('--dry-run reports what it would do and removes nothing', async () => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot);
  const summary = await gc(remoteRoot, state, { dryRun: true });
  assert.equal(summary.work, 1);
  assert.ok(fs.existsSync(t.workDir));
});

// ---- a live ticket is NEVER touched ----

const LIVE_CASES = {
  'its publisher is alive': async () => ({ publisher: 'alive' }),
  'it is leased': async (state) => {
    const laneId = crypto.randomUUID();
    writeLease(state, { ...ticketOf(laneId), supervisorPid: process.pid });
    return { laneId };
  },
  'it is queued': async (state) => {
    const laneId = crypto.randomUUID();
    await enqueue(state, ticketOf(laneId));
    return { laneId };
  },
  'it is tombstoned': async () => ({ tombstone: true }),
};

for (const [why, arrange] of Object.entries(LIVE_CASES)) {
  for (const ageMs of [0, RETENTION + DAY]) {
    test(`a ticket is never touched when ${why} (${ageMs === 0 ? 'fresh' : 'past retention'})`, async () => {
      const { state, remoteRoot } = setup();
      const { tombstone, ...opts } = await arrange(state);
      const t = makeTicket(remoteRoot, { ...opts, ageMs, tmp: true });
      if (tombstone) atomicWriteFile(tombstonePath(remoteRoot, t.id), String(NOW));
      await gc(remoteRoot, state);
      assert.ok(fs.existsSync(t.workDir), 'work/ survives');
      assert.ok(fs.existsSync(t.tmpDir), 'tmp dir survives');
      assert.ok(fs.existsSync(path.join(t.dir, 'result.json')), 'the ticket survives');
      fs.rmSync(t.tmpDir, { recursive: true, force: true });
    });
  }
}

// ---- cancel/withdraw/expire markers hold a ticket only until it is provably finished ----

const MARKERS = { cancel: writeCancelMarkerFile, withdraw: writeWithdrawMarkerFile, expire: writeExpireMarkerFile };
const markerFiles = (state, laneId) => ticketMarkerPaths(state, laneId).filter((f) => fs.existsSync(f));

for (const [kind, writeMarker] of Object.entries(MARKERS)) {
  const markedTicket = (state, remoteRoot, opts) => {
    const laneId = crypto.randomUUID();
    writeMarker(state, laneId);
    return { laneId, t: makeTicket(remoteRoot, { laneId, work: false, ...opts }) };
  };

  test(`PKG-424: an expired, finished, unleased ticket with a ${kind} marker is collected and its markers removed`, async () => {
    const { state, remoteRoot } = setup();
    const { laneId, t } = markedTicket(state, remoteRoot, { ageMs: RETENTION + DAY });
    const summary = await gc(remoteRoot, state);
    assert.equal(summary.tickets, 1);
    assert.equal(summary.skippedLive + summary.skippedMarker, 0);
    assert.equal(fs.existsSync(t.dir), false);
    assert.deepEqual(markerFiles(state, laneId), []);
  });

  test(`PKG-424: a ${kind} marker keeps a ticket still inside retention, and the marker stays`, async () => {
    const { state, remoteRoot } = setup();
    const { laneId, t } = markedTicket(state, remoteRoot, { ageMs: RETENTION - DAY });
    const summary = await gc(remoteRoot, state);
    assert.equal(summary.skippedLive, 1);
    assert.equal(summary.skippedMarker, 0);
    assert.ok(fs.existsSync(t.dir));
    assert.equal(markerFiles(state, laneId).length, 1);
  });

  test(`PKG-424: a ${kind} marker keeps an expired ticket that never published a result, counted as skippedMarker`, async () => {
    const { state, remoteRoot } = setup();
    const { laneId, t } = markedTicket(state, remoteRoot, { ageMs: RETENTION + DAY, result: false });
    const summary = await gc(remoteRoot, state);
    assert.equal(summary.skippedMarker, 1);
    assert.equal(summary.skippedLive, 0);
    assert.equal(summary.tickets, 0);
    assert.ok(fs.existsSync(t.dir));
    assert.equal(markerFiles(state, laneId).length, 1);
  });

  test(`PKG-424: --dry-run counts a collectable ${kind}-marked ticket and changes nothing`, async () => {
    const { state, remoteRoot } = setup();
    const { laneId, t } = markedTicket(state, remoteRoot, { ageMs: RETENTION + DAY });
    const summary = await gc(remoteRoot, state, { dryRun: true });
    assert.equal(summary.tickets, 1);
    assert.ok(fs.existsSync(t.dir));
    assert.equal(markerFiles(state, laneId).length, 1);
  });
}

for (const [how, hold] of Object.entries({
  leased: async (state, laneId) => writeLease(state, { ...ticketOf(laneId), supervisorPid: process.pid }),
  queued: async (state, laneId) => enqueue(state, ticketOf(laneId)),
})) {
  test(`PKG-424: an expired, finished ticket with a cancel marker is kept while its id is ${how}`, async () => {
    const { state, remoteRoot } = setup();
    const laneId = crypto.randomUUID();
    await hold(state, laneId);
    writeCancelMarkerFile(state, laneId);
    const t = makeTicket(remoteRoot, { laneId, work: false, ageMs: RETENTION + DAY });
    const summary = await gc(remoteRoot, state);
    assert.equal(summary.skippedLive, 1);
    assert.ok(fs.existsSync(t.dir));
    assert.equal(markerFiles(state, laneId).length, 1);
  });
}

test('PKG-424: collecting a finished, expired ticket removes all five of its markers', async () => {
  const { state, remoteRoot } = setup();
  const laneId = crypto.randomUUID();
  for (const marker of ticketMarkerPaths(state, laneId)) {
    fs.mkdirSync(path.dirname(marker), { recursive: true });
    atomicWriteFile(marker, String(NOW));
  }
  const t = makeTicket(remoteRoot, { laneId, work: false, ageMs: RETENTION + DAY });
  await gc(remoteRoot, state);
  assert.equal(fs.existsSync(t.dir), false);
  assert.deepEqual(markerFiles(state, laneId), []);
});

test('PKG-424: an unreadable remote-id keeps the ticket and its markers', async () => {
  const { state, remoteRoot } = setup();
  const laneId = crypto.randomUUID();
  writeCancelMarkerFile(state, laneId);
  const t = makeTicket(remoteRoot, { work: false, ageMs: RETENTION + DAY });
  fs.mkdirSync(path.join(t.dir, 'remote-id'));
  setAge(t.dir, RETENTION + DAY);
  const summary = await gc(remoteRoot, state);
  assert.equal(summary.skippedLive, 1);
  assert.ok(fs.existsSync(t.dir));
  assert.equal(markerFiles(state, laneId).length, 1);
});

// ---- whole ticket dirs past retention ----

test('a dead ticket directory older than the retention is removed whole; a younger one is kept', async () => {
  const { state, remoteRoot } = setup();
  const old = makeTicket(remoteRoot, { ageMs: RETENTION + DAY, work: false });
  const young = makeTicket(remoteRoot, { ageMs: RETENTION - DAY, work: false });
  const noResult = makeTicket(remoteRoot, { ageMs: RETENTION + DAY, result: false, publisher: 'none', work: false });
  const summary = await gc(remoteRoot, state);
  assert.equal(summary.tickets, 2);
  assert.equal(fs.existsSync(old.dir), false);
  assert.equal(fs.existsSync(noResult.dir), false, 'a crashed exec that never published is collected too');
  assert.ok(fs.existsSync(young.dir));
});

// ---- tombstones outlive any possible late remote-exec ----

function execHeaderOnly(env, remoteRoot, ticketId) {
  const header = { ticketId, generation: 0, repoKey: 'gc-test', lane: 'default', argv: [process.execPath, '-e', ''], relCwd: '' };
  const child = spawn(process.execPath, [BIN, 'remote-exec', '--root', remoteRoot], { env });
  let stderr = '';
  child.stderr.on('data', (d) => {
    stderr += d;
  });
  child.stdin.on('error', () => {});
  child.stdin.end(serializeHeader(header, [], undefined));
  return new Promise((resolve) => child.on('close', (code) => resolve({ code, stderr })));
}

test('a tombstone older than every retention value survives GC, and a late exec is still refused', async () => {
  const f = setup();
  writeGlobalConfig(f.home, {});
  const id = crypto.randomUUID();
  atomicWriteFile(tombstonePath(f.remoteRoot, id), String(NOW));
  setAge(tombstonePath(f.remoteRoot, id), 10 * RETENTION);
  await gc(f.remoteRoot, f.state);
  await gc(f.remoteRoot, f.state, { retentionMs: DAY });
  assert.ok(fs.existsSync(tombstonePath(f.remoteRoot, id)), 'never pruned');
  const { code, stderr } = await execHeaderOnly(f.env, f.remoteRoot, id);
  assert.equal(code, 1, stderr);
  assert.match(stderr, /was cancelled before it arrived/);
});

// ---- GC never deletes outside its root ----

test('a gc-trash that is a symlink to an outside directory is refused and the outside files survive', async () => {
  const { state, remoteRoot } = setup();
  const outside = makeTmpDir('gc-outside-');
  fs.mkdirSync(path.join(outside, 'victim'));
  fs.writeFileSync(path.join(outside, 'victim', 'sentinel'), 'keep');
  fs.symlinkSync(outside, path.join(remoteRoot, 'gc-trash'));
  makeTicket(remoteRoot);
  await assert.rejects(() => gc(remoteRoot, state), /refusing to collect/);
  await assert.rejects(() => gc(remoteRoot, state, { maxTickets: 1 }), /refusing to collect/);
  assert.equal(fs.readFileSync(path.join(outside, 'victim', 'sentinel'), 'utf8'), 'keep');
});

test('a symlinked tickets directory is refused, and symlinks inside gc-trash are never followed', async () => {
  const a = setup();
  const outside = makeTmpDir('gc-outside-');
  fs.writeFileSync(path.join(outside, 'sentinel'), 'keep');
  fs.symlinkSync(outside, path.join(a.remoteRoot, 'tickets'));
  await assert.rejects(() => gc(a.remoteRoot, a.state), /refusing to collect/);
  const b = setup();
  fs.mkdirSync(path.join(b.remoteRoot, 'gc-trash'));
  fs.symlinkSync(outside, path.join(b.remoteRoot, 'gc-trash', 'link'));
  makeTicket(b.remoteRoot);
  await gc(b.remoteRoot, b.state);
  assert.equal(fs.readFileSync(path.join(outside, 'sentinel'), 'utf8'), 'keep');
});

// ---- the per-run bound ----

test('at most maxTickets ticket directories are acted on per run, and repeated runs finish the job', async () => {
  const { state, remoteRoot } = setup();
  const all = Array.from({ length: 5 }, () => makeTicket(remoteRoot));
  const first = await gc(remoteRoot, state, { maxTickets: 2 });
  assert.equal(first.work, 2);
  assert.equal(first.bounded, true);
  assert.equal(all.filter((t) => !fs.existsSync(t.workDir)).length, 2);
  await gc(remoteRoot, state, { maxTickets: 2 });
  const last = await gc(remoteRoot, state, { maxTickets: 2 });
  assert.equal(last.bounded, false);
  assert.equal(all.filter((t) => fs.existsSync(t.workDir)).length, 0);
});

test('at most maxExamined directories are examined per run, and repeated runs cover all of them', async () => {
  const { state, remoteRoot } = setup();
  const all = Array.from({ length: 500 }, () => makeTicket(remoteRoot));
  let runs = 0;
  for (; runs < 20 && all.some((t) => fs.existsSync(t.workDir)); runs += 1) {
    const summary = await gc(remoteRoot, state, { maxExamined: 50 });
    assert.ok(summary.examined <= 50, `examined ${summary.examined}`);
  }
  assert.equal(all.filter((t) => fs.existsSync(t.workDir)).length, 0);
  assert.ok(runs >= 10, 'it took at least ten bounded runs');
});

// ---- logs and results ----

test('logs and results older than the retention are pruned; a live lease or queued ticket keeps its files', async () => {
  const { state } = setup();
  const p = paths(state);
  fs.mkdirSync(p.logs, { recursive: true });
  fs.mkdirSync(p.results, { recursive: true });
  const old = 15 * DAY;
  const make = (id, ageMs) => {
    for (const file of [path.join(p.logs, `${id}.log`), path.join(p.results, `${id}.json`)]) {
      fs.writeFileSync(file, 'x');
      setAge(file, ageMs);
    }
  };
  const [stale, young, leased, queued] = [crypto.randomUUID(), crypto.randomUUID(), crypto.randomUUID(), crypto.randomUUID()];
  make(stale, old);
  make(young, DAY);
  make(leased, old);
  make(queued, old);
  writeLease(state, ticketOf(leased));
  await enqueue(state, ticketOf(queued));
  const summary = await gcLogsAndResults(state, { retentionMs: DEFAULT_GLOBAL_CONFIG.logRetentionMs, now: NOW });
  assert.deepEqual([summary.logs, summary.results], [1, 1]);
  assert.equal(fs.existsSync(path.join(p.logs, `${stale}.log`)), false);
  assert.equal(fs.existsSync(path.join(p.results, `${stale}.json`)), false);
  for (const id of [young, leased, queued]) {
    assert.ok(fs.existsSync(path.join(p.logs, `${id}.log`)), `${id} log kept`);
    assert.ok(fs.existsSync(path.join(p.results, `${id}.json`)), `${id} result kept`);
  }
});

test('a custom-named old log is never deleted, live or not; a generated name with no live ticket is', async () => {
  const { state } = setup();
  const p = paths(state);
  fs.mkdirSync(p.logs, { recursive: true });
  const custom = [path.join(p.logs, 'shared.log'), path.join(p.logs, 'queued-custom.log'), path.join(p.logs, 'orphan.log')];
  const generated = path.join(p.logs, `${crypto.randomUUID()}.log`);
  for (const f of [...custom, generated]) {
    fs.writeFileSync(f, 'x');
    setAge(f, 30 * DAY);
  }
  writeLease(state, { ...ticketOf(crypto.randomUUID()), logPath: custom[0] });
  const summary = await gcLogsAndResults(state, { retentionMs: DEFAULT_GLOBAL_CONFIG.logRetentionMs, now: NOW });
  assert.equal(summary.logs, 1);
  for (const f of custom) assert.ok(fs.existsSync(f), `${path.basename(f)} kept`);
  assert.equal(fs.existsSync(generated), false);
});

test('a symlinked logs/ or results/ directory is skipped with a warning and the outside files survive', async () => {
  const { state } = setup();
  const p = paths(state);
  const outside = makeTmpDir('gc-outside-');
  const victim = path.join(outside, `${crypto.randomUUID()}.log`);
  const victimResult = path.join(outside, `${crypto.randomUUID()}.json`);
  for (const f of [victim, victimResult]) {
    fs.writeFileSync(f, 'keep');
    setAge(f, 30 * DAY);
  }
  fs.rmSync(p.logs, { recursive: true, force: true });
  fs.rmSync(p.results, { recursive: true, force: true });
  fs.symlinkSync(outside, p.logs);
  fs.symlinkSync(outside, p.results);
  const summary = await gcLogsAndResults(state, { retentionMs: DEFAULT_GLOBAL_CONFIG.logRetentionMs, now: NOW });
  assert.deepEqual([summary.logs, summary.results], [0, 0]);
  assert.ok(fs.existsSync(victim) && fs.existsSync(victimResult));
  assert.match(fs.readFileSync(p.admissionLog, 'utf8'), /lane-broker-gc warning: .*logs/);
});

test('a recorded tmp dir is deleted only with this ticket\'s owner marker', async () => {
  const { state, remoteRoot } = setup();
  const owned = makeTicket(remoteRoot, { tmp: true });
  const noMarker = makeTicket(remoteRoot, { tmp: true, tmpOwner: null });
  const otherMarker = makeTicket(remoteRoot, { tmp: true, tmpOwner: crypto.randomUUID() });
  const summary = await gc(remoteRoot, state);
  assert.equal(fs.existsSync(owned.tmpDir), false, 'owned tmp removed');
  assert.ok(fs.existsSync(noMarker.tmpDir), 'legacy tmp without a marker is kept');
  assert.ok(fs.existsSync(otherMarker.tmpDir), "another ticket's tmp is kept");
  assert.equal(summary.tmpSkipped, 2);
  for (const t of [noMarker, otherMarker]) assert.equal(fs.existsSync(t.workDir), false, 'its work dir still goes');
});

// ---- remote-exec never waits on GC ----

test('remote-exec does not wait on GC: a GC held open does not delay the ticket or its result', async () => {
  const f = setup();
  writeGlobalConfig(f.home, {});
  const ready = path.join(f.base, 'gc-ready');
  const go = path.join(f.base, 'gc-go');
  const src = makeTmpDir('gc-src-');
  const body = Buffer.from('hello');
  fs.writeFileSync(path.join(src, 'a.txt'), body);
  const entries = [{ path: 'a.txt', type: 'file', exec: false, size: body.length, sha256: crypto.createHash('sha256').update(body).digest('hex') }];
  const ticketId = crypto.randomUUID();
  const header = { ticketId, generation: 0, repoKey: 'gc-test', lane: 'default', argv: [process.execPath, '-e', 'process.exit(0)'], relCwd: '' };
  const env = { ...f.env, LANE_BROKER_TEST_HOLD_AT: 'remote-gc', LANE_BROKER_TEST_HOLD_READY: ready, LANE_BROKER_TEST_HOLD_GO: go };
  const child = spawn(process.execPath, [BIN, 'remote-exec', '--root', f.remoteRoot], { env });
  const closed = new Promise((resolve) => child.on('close', resolve));
  encodeSnapshot(src, header, entries).pipe(child.stdin);
  const result = path.join(f.remoteRoot, 'tickets', ticketId, 'result.json');
  const deadline = Date.now() + 45_000;
  while (!fs.existsSync(result) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 100));
  const published = fs.existsSync(result);
  fs.writeFileSync(go, 'x');
  await closed;
  assert.ok(published, 'the result was published while GC was still held');
});

test('the daily sweep runs once, is not due again within a day, and is due after one', async () => {
  const { state } = setup();
  const p = paths(state);
  fs.mkdirSync(p.logs, { recursive: true });
  const stale = path.join(p.logs, `${crypto.randomUUID()}.log`);
  fs.writeFileSync(stale, 'x');
  setAge(stale, 30 * DAY);
  const cfg = { ...DEFAULT_GLOBAL_CONFIG };
  assert.equal((await maybeDailyGc(state, cfg, NOW)).logs, 1);
  assert.equal(fs.existsSync(stale), false);
  assert.equal(await maybeDailyGc(state, cfg, NOW + DAY - 1000), null, 'not due within a day');
  assert.notEqual(await maybeDailyGc(state, cfg, NOW + DAY + 1000), null, 'due after a day');
});

test('a sweep that hits its bound leaves the daily marker unclaimed so the next supervisor continues', async () => {
  const { state } = setup();
  const p = paths(state);
  fs.mkdirSync(p.logs, { recursive: true });
  for (let i = 0; i < 3; i += 1) {
    const f = path.join(p.logs, `${crypto.randomUUID()}.log`);
    fs.writeFileSync(f, 'x');
    setAge(f, 30 * DAY);
  }
  const summary = await maybeDailyGc(state, { ...DEFAULT_GLOBAL_CONFIG, logGcMaxFilesPerRun: 2 }, NOW);
  assert.equal(summary.bounded, true);
  assert.equal(fs.readdirSync(p.logs).length, 1);
  assert.notEqual(await maybeDailyGc(state, { ...DEFAULT_GLOBAL_CONFIG, logGcMaxFilesPerRun: 2 }, NOW + 1), null);
  assert.equal(fs.readdirSync(p.logs).length, 0);
});

// ---- the admission log ----

const decision = (candidateId, over = {}) => ({
  candidateId,
  mode: 'active',
  currentDecision: 'start',
  currentReason: 'ok',
  admit: false,
  reason: 'projected-over-budget',
  ...over,
});
const logLines = (state) => stripLogTimestamps(fs.readFileSync(paths(state).admissionLog, 'utf8')).split('\n').filter(Boolean);

test('the admission log writes a candidate only when its decision changes, and prefixes an ISO timestamp', () => {
  const { state } = setup();
  for (let poll = 0; poll < 50; poll += 1) logAdmissionDecision(state, decision('a'));
  assert.equal(logLines(state).length, 1, 'fifty identical polls write one line');
  logAdmissionDecision(state, decision('b'));
  assert.equal(logLines(state).length, 2, 'another candidate is its own pair');
  logAdmissionDecision(state, decision('a', { reason: 'memory' }));
  assert.equal(logLines(state).length, 3, 'a changed reason is written');
  logAdmissionDecision(state, decision('a'));
  assert.equal(logLines(state).length, 4, 'and so is a change back');
  const raw = fs.readFileSync(paths(state).admissionLog, 'utf8').split('\n').filter(Boolean);
  for (const l of raw) assert.match(l, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z lane-broker-admission candidate=/);
});

test('an unchanged decision is suppressed within the 60 s refresh window and written again after', () => {
  const { state } = setup();
  logAdmissionDecision(state, decision('a'), NOW);
  logAdmissionDecision(state, decision('a'), NOW + 59_000);
  assert.equal(logLines(state).length, 1);
  logAdmissionDecision(state, decision('a'), NOW + 61_000);
  assert.equal(logLines(state).length, 2);
  logAdmissionDecision(state, decision('a'), NOW + 62_000);
  assert.equal(logLines(state).length, 2, 'the refresh restarts the window');
});

test('an admitted candidate is forgotten, so a later denial of the same id is written again', () => {
  const { state } = setup();
  logAdmissionDecision(state, decision('a'));
  logAdmissionDecision(state, decision('a', { admit: true, reason: 'ok' }));
  logAdmissionDecision(state, decision('a'));
  assert.equal(logLines(state).length, 3);
});

test('the admission log rotates to .1 at the size limit and keeps exactly one old file', () => {
  const dir = makeTmpDir('gc-rotate-');
  const file = path.join(dir, 'admission-decisions.log');
  const line = `${'x'.repeat(40)}\n`;
  for (let i = 0; i < 10; i += 1) appendRotatingLog(file, line, { maxBytes: 200, now: NOW });
  assert.ok(fs.existsSync(`${file}.1`), 'rotated');
  assert.ok(fs.statSync(file).size < 200 + line.length + 30, 'the live file restarted small');
  assert.ok(fs.statSync(`${file}.1`).size >= 200, 'the old file holds what filled it');
  assert.deepEqual(fs.readdirSync(dir).sort(), ['admission-decisions.log', 'admission-decisions.log.1'], 'only one old file is kept');
  assert.equal(ADMISSION_LOG_MAX_BYTES, 10 * 1024 * 1024);
});

// ---- config and CLI ----

test('the retention and bound keys are validated', () => {
  const f = freshEnv();
  const saved = process.env.LANE_BROKER_HOME;
  process.env.LANE_BROKER_HOME = f.home;
  try {
    for (const bad of [{ remoteTicketRetentionMs: 3_600_000 }, { logRetentionMs: 'soon' }, { remoteGcMaxTicketsPerRun: 0 }, { remoteGcMaxExaminedPerRun: 0 }, { logGcMaxFilesPerRun: 1.5 }]) {
      writeGlobalConfig(f.home, bad);
      assert.throws(() => loadGlobalConfig(), new RegExp(Object.keys(bad)[0]), JSON.stringify(bad));
    }
    writeGlobalConfig(f.home, { remoteTicketRetentionMs: 2 * DAY, logRetentionMs: 3 * DAY });
    assert.equal(loadGlobalConfig().remoteTicketRetentionMs, 2 * DAY);
    assert.equal(loadGlobalConfig().remoteGcMaxTicketsPerRun, 10);
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_HOME;
    else process.env.LANE_BROKER_HOME = saved;
  }
});

test('lane gc --dry-run prints a summary and changes nothing', async () => {
  const f = setup();
  writeGlobalConfig(f.home, {});
  const t = makeTicket(f.remoteRoot);
  const { code, stdout, stderr } = await laneRun(['gc', '--dry-run', '--root', f.remoteRoot], { env: f.env });
  assert.equal(code, 0, stderr);
  const out = JSON.parse(stdout);
  assert.equal(out.dryRun, true);
  assert.equal(out.remote.work, 1);
  assert.ok(fs.existsSync(t.workDir));
  const real = await laneRun(['gc', '--root', f.remoteRoot], { env: f.env });
  assert.equal(real.code, 0, real.stderr);
  assert.equal(fs.existsSync(t.workDir), false);
});

// ---- PKG-547: lane gc walks one list in batches (the agent runs it hourly) ----

const noPause = async () => {};
const inBatches = (load, remoteRoot, state, extra = {}) => load('gc.js').then(({ gcRemoteTicketsInBatches }) => gcRemoteTicketsInBatches({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, batch: 50, pause: noPause, ...extra }));
const cancelMarked = (state) => {
  const laneId = crypto.randomUUID();
  writeCancelMarkerFile(state, laneId);
  return laneId;
};

test('PKG-547: lane gc removes a backlog larger than one batch', async () => {
  const f = setup();
  writeGlobalConfig(f.home, { remoteGcMaxExaminedPerRun: 10 });
  for (let i = 0; i < 100; i += 1) makeTicket(f.remoteRoot, { publisher: 'none', work: false, ageMs: RETENTION + DAY });
  const { code, stdout, stderr } = await laneRun(['gc', '--root', f.remoteRoot], { env: f.env });
  assert.equal(code, 0, stderr);
  const { remote } = JSON.parse(stdout);
  assert.deepEqual([remote.tickets, remote.examined], [100, 100]);
  assert.deepEqual(fs.readdirSync(path.join(f.remoteRoot, 'tickets')), [], 'none is left');
});

const LAST_ID = 'ffffffff-ffff-4fff-8fff-ffffffffffff';
const NEW_ID = '00000000-0000-4000-8000-000000000000';
const PLANTED_CURSOR = 'fffffffe-ffff-4fff-8fff-ffffffffffff';

const eachFolderOnce = async (load) => {
  const { state, remoteRoot } = setup();
  for (let i = 0; i < 51; i += 1) makeTicket(remoteRoot, { publisher: 'alive', work: false });
  const last = makeTicket(remoteRoot, { id: LAST_ID, publisher: 'none', work: false, ageMs: RETENTION + DAY });
  let planted = null;
  const pause = async () => {
    if (planted) return;
    planted = makeTicket(remoteRoot, { id: NEW_ID, publisher: 'none', work: false, ageMs: RETENTION + DAY });
    fs.writeFileSync(path.join(remoteRoot, 'gc-cursor'), PLANTED_CURSOR);
  };
  const summary = await inBatches(load, remoteRoot, state, { pause });
  assert.ok(planted, 'there were two batches');
  assert.deepEqual([summary.examined, summary.skippedLive, summary.tickets], [52, 51, 1]);
  assert.equal(fs.existsSync(last.dir), false, 'the expired folder last in the list is gone');
  assert.ok(fs.existsSync(planted.dir), 'a folder added meanwhile waits for the next sweep');
  assert.equal(fs.readFileSync(path.join(remoteRoot, 'gc-cursor'), 'utf8'), PLANTED_CURSOR, 'the cursor is as planted');
};

test('PKG-547: lane gc looks at each folder once: 51 live folders, 50 per batch, one expired folder last', () => eachFolderOnce(realSrc));

test('canary: reading the folder names again for each batch looks at a folder twice', async () => {
  await assertCanaryFails('gc.js', ['names: names.slice(start, start + batch) });', "names: fs.readdirSync(path.join(remoteRoot, 'tickets')).filter(isExecutionId).sort().slice(start, start + batch) });"], eachFolderOnce);
});

const readOnlyTreeGoes = async (load) => {
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { publisher: 'none', ageMs: RETENTION + DAY });
  const ro = path.join(t.workDir, 'ro');
  fs.mkdirSync(ro);
  fs.writeFileSync(path.join(ro, 'locked.bin'), 'z');
  fs.chmodSync(ro, 0o555);
  setAge(t.dir, RETENTION + DAY);
  try {
    const summary = await inBatches(load, remoteRoot, state);
    assert.equal(summary.tickets, 1);
    assert.equal(fs.existsSync(t.dir), false);
    assert.deepEqual(fs.readdirSync(path.join(remoteRoot, 'gc-trash')), [], 'the read-only tree is gone from gc-trash');
  } finally {
    spawnSync('chmod', ['-R', 'u+rwX', remoteRoot]);
  }
};

test('PKG-547: lane gc empties a read-only work tree from gc-trash', () => readOnlyTreeGoes(realSrc));

test('canary: removing with removeNow leaves a read-only tree (as any user but root)', async () => {
  // root may unlink inside a read-only directory, so there the scenario cannot tell the two removals apart
  if (process.getuid?.() === 0) return;
  await assertCanaryFails('gc.js', ['remove = removeAndWait }) {', 'remove = removeNow }) {'], readOnlyTreeGoes);
});

const unrenamableTmpDir = async (load, ctx) => {
  const { gcRemoteTickets: sweep } = await load('gc.js');
  const { state, remoteRoot } = setup();
  const laneId = cancelMarked(state);
  const t = makeTicket(remoteRoot, { laneId, tmp: true, ageMs: RETENTION + DAY });
  const rename = fs.renameSync;
  const refused = ctx.mock.method(fs, 'renameSync', (from, to) => {
    if (from === t.tmpDir) throw Object.assign(new Error('EBUSY'), { code: 'EBUSY' });
    return rename(from, to);
  });
  let first;
  try {
    first = await sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW });
  } finally {
    refused.mock.restore();
  }
  assert.deepEqual([first.tickets, first.work, first.tmpSkipped], [0, 0, 1], 'counted only as skipped');
  assert.ok(fs.existsSync(path.join(t.dir, 'result.json')), 'the ticket stays whole');
  assert.ok(fs.existsSync(path.join(t.dir, 'tmp-dir')), 'its tmp-dir record stays');
  assert.ok(fs.existsSync(t.tmpDir));
  assert.equal(markerFiles(state, laneId).length, 1, 'its marker stays');
  const second = await sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW });
  assert.equal(second.tickets, 1);
  assert.equal(fs.existsSync(t.dir), false);
  assert.equal(fs.existsSync(t.tmpDir), false, 'the next sweep takes it');
  assert.deepEqual(markerFiles(state, laneId), []);
};

test('PKG-547: a tmp dir that cannot be renamed keeps its ticket and markers, is counted only as skipped, and the next sweep takes it', (ctx) => unrenamableTmpDir(realSrc, ctx));

test('canary: counting before the rename counts a ticket that stayed', async (ctx) => {
  await assertCanaryFails('gc.js', [
    ['        if (dryRun) {\n          count();\n          continue;\n        }', '        count();\n        if (dryRun) continue;'],
    ['        count();\n        fs.mkdirSync(trashDir, { recursive: true });', '        fs.mkdirSync(trashDir, { recursive: true });'],
  ], (load) => unrenamableTmpDir(load, ctx));
});

const MARKER_RULE = 'expired && (isTerminal(ticketDir) || publisherEndedByRestart(ticketDir))';

const earlierBootMarked = async (load) => {
  const { state, remoteRoot } = setup();
  const laneId = cancelMarked(state);
  const t = makeTicket(remoteRoot, { laneId, result: false, publisherBoot: EARLIER_BOOT, work: false, ageMs: RETENTION + DAY });
  const summary = await inBoot(() => load('gc.js').then(({ gcRemoteTickets: sweep }) => sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW })));
  assert.deepEqual([summary.tickets, summary.skippedMarker], [1, 0]);
  assert.equal(fs.existsSync(t.dir), false, 'the folder goes');
  assert.deepEqual(markerFiles(state, laneId), [], 'and its markers');
};

test('PKG-547: past retention, earlier boot, marker, no result: the folder and its markers go', () => earlierBootMarked(realSrc));

test('canary: without publisherEndedByRestart in the marker rule, a run killed by a restart is held for good', async () => {
  await assertCanaryFails('gc.js', [MARKER_RULE, 'expired && isTerminal(ticketDir)'], earlierBootMarked);
});

const thisBootMarked = async (load) => {
  const { state, remoteRoot } = setup();
  const laneId = cancelMarked(state);
  const t = makeTicket(remoteRoot, { laneId, result: false, publisherBoot: THIS_BOOT, work: false, ageMs: RETENTION + DAY });
  const summary = await inBoot(() => load('gc.js').then(({ gcRemoteTickets: sweep }) => sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW })));
  assert.deepEqual([summary.tickets, summary.skippedMarker], [0, 1]);
  assert.ok(fs.existsSync(t.dir), 'the folder stays');
  assert.equal(markerFiles(state, laneId).length, 1);
};

test('PKG-547: past retention, this boot, marker, no result: the folder stays', () => thisBootMarked(realSrc));

test('canary: treating any dead publisher past retention as over frees a marked run of this boot', async () => {
  await assertCanaryFails('gc.js', [MARKER_RULE, 'expired && (isTerminal(ticketDir) || readPublisherRecord(ticketDir) !== null)'], thisBootMarked);
});

const removalNeverRan = async (load) => {
  const { gcRemoteTickets: sweep } = await load('gc.js');
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { tmp: true });
  const summary = await sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW, remove: () => {} });
  assert.equal(summary.work, 1);
  const ownerOf = (dir) => {
    try {
      return fs.readFileSync(path.join(dir, TMP_OWNER_FILE), 'utf8');
    } catch {
      return null;
    }
  };
  const dead = fs.readdirSync(tmpBase()).filter((n) => n.startsWith('lb-dead-')).map((n) => path.join(tmpBase(), n)).filter((dir) => ownerOf(dir) === t.id);
  for (const dir of dead) leakedTmpDirs.add(dir);
  assert.equal(fs.existsSync(t.tmpDir), false, 'the tmp dir left its place inside the lock');
  assert.equal(dead.length, 1, 'it waits as lb-dead-* for the lease tmp sweep');
};

test('PKG-547: a removal that never ran leaves the tmp dir as lb-dead-*', () => removalNeverRan(realSrc));

test('canary: pushing the tmp dir without renameToDead leaves it in place when the removal never runs', async () => {
  await assertCanaryFails('gc.js', ['doomedTmpDirs.push(renameToDead(tmpDir, brokerRoot));', 'doomedTmpDirs.push(tmpDir);'], removalNeverRan);
});

// ---- PKG-547 review: an expired ticket whose tmp dir's owner cannot be looked at now ----

const expiredUnverifiedTmp = async (load, ctx) => {
  const { gcRemoteTickets: sweep } = await load('gc.js');
  const { state, remoteRoot } = setup();
  const t = makeTicket(remoteRoot, { tmp: true, ageMs: RETENTION + DAY });
  const marker = path.join(t.tmpDir, TMP_OWNER_FILE);
  const lstat = fs.lstatSync;
  const denied = ctx.mock.method(fs, 'lstatSync', (file, options) => {
    if (file === marker) throw Object.assign(new Error('EACCES'), { code: 'EACCES' });
    return lstat(file, options);
  });
  let first;
  try {
    first = await sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW });
  } finally {
    denied.mock.restore();
  }
  assert.deepEqual([first.tickets, first.tmpSkipped], [0, 1]);
  assert.ok(fs.existsSync(path.join(t.dir, 'tmp-dir')), 'the only record of the tmp dir stays');
  assert.ok(fs.existsSync(t.tmpDir));
  const second = await sweep({ remoteRoot, brokerRoot: state, retentionMs: RETENTION, now: NOW });
  assert.equal(second.tickets, 1, 'collected once access returns');
  assert.equal(fs.existsSync(t.dir), false);
  assert.equal(fs.existsSync(t.tmpDir), false);
};

test('PKG-547: an expired ticket whose tmp dir marker answers EACCES stays whole, and is collected once access returns', (ctx) => expiredUnverifiedTmp(realSrc, ctx));

test('canary: without the hold, an expired ticket loses the only record of a tmp dir it could not verify', async (ctx) => {
  await assertCanaryFails('gc.js', ['if (expired && owned.unverified) {', 'if (false) {'], (load) => expiredUnverifiedTmp(load, ctx));
});

// ---- PKG-547 review: removal argv is bounded; the lease tmp sweep holds the lock one batch at a time ----

const boundedRemoval = async (load) => {
  const { removeAndWait: removeWith } = await load('gc.js');
  const calls = [];
  const spawnFn = (command, argv) => {
    calls.push(argv.slice(3));
    const child = new EventEmitter();
    setImmediate(() => child.emit('close', 0));
    return child;
  };
  const targets = Array.from({ length: 2 * REMOVE_ARGS_MAX + 50 }, (_, i) => `/nowhere/gc-trash/${i}`);
  await removeWith(targets, { spawnFn });
  assert.equal(calls.length, 3);
  for (const call of calls) assert.ok(call.length <= REMOVE_ARGS_MAX, `${call.length} paths in one sh`);
  assert.deepEqual(calls.flat(), targets);
};

test('PKG-547: removal starts one sh per at most REMOVE_ARGS_MAX paths, so a large backlog never meets the argument limit', () => boundedRemoval(realSrc));

test('canary: one sh for every path of a backlog', async () => {
  await assertCanaryFails('gc.js', ['export const REMOVE_ARGS_MAX = 100;', 'export const REMOVE_ARGS_MAX = Infinity;'], boundedRemoval);
});

test('PKG-547: removal keeps a failed retirement marker and clears the rest of the batch', async () => {
  const base = makeTmpDir('gc-remove-');
  const retired = path.join(base, 'lb-dead-blocked');
  const normal = path.join(base, 'normal');
  const marker = path.join(retired, '.lane-broker-retired');
  fs.mkdirSync(retired);
  fs.mkdirSync(normal);
  fs.writeFileSync(marker, 'proof');
  fs.writeFileSync(path.join(retired, 'blocked'), 'data');

  // Fail the inner deletion even as root, while leaving the final rm functional.
  fs.writeFileSync(path.join(base, 'rm'), '#!/bin/sh\nfor arg do\n  [ "$arg" != ./blocked ] || exit 1\ndone\nexec /bin/rm "$@"\n', { mode: 0o700 });
  const spawnFn = (command, args, options) => spawn(command, args, {
    ...options,
    env: { ...process.env, PATH: `${base}${path.delimiter}${process.env.PATH}` },
  });
  await assert.rejects(removeAndWait([retired, normal], { spawnFn }), /GC removal failed \(exit 1\)/);
  assert.equal(fs.existsSync(normal), false);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'proof');
  await removeAndWait([retired]);
  assert.equal(fs.existsSync(retired), false);
});

test('PKG-547 review: removal refuses relative paths with CDPATH set', async () => {
  const cwd = makeTmpDir('gc-remove-cwd-');
  const cdpath = makeTmpDir('gc-remove-cdpath-');
  const relative = 'sub/lb-dead-relative';
  for (const base of [cwd, cdpath]) {
    const dir = path.join(base, relative);
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, '.lane-broker-retired'), 'proof');
    fs.writeFileSync(path.join(dir, 'data'), 'keep');
  }
  const absolute = path.join(cwd, 'absolute');
  fs.mkdirSync(absolute);
  const spawnFn = (command, args, options) => spawn(command, args, {
    ...options, cwd, env: { ...process.env, CDPATH: cdpath },
  });

  await assert.rejects(removeAndWait([relative, absolute], { spawnFn }), /GC removal failed \(exit 1\)/);
  for (const base of [cwd, cdpath]) {
    assert.equal(fs.readFileSync(path.join(base, relative, 'data'), 'utf8'), 'keep');
  }
  assert.equal(fs.existsSync(absolute), false);
});

test('PKG-547: removal unlinks a retired-directory symlink and preserves its target files', async () => {
  const base = makeTmpDir('gc-remove-link-');
  const target = path.join(base, 'target');
  const link = path.join(base, 'lb-dead-link');
  const marker = path.join(target, '.lane-broker-retired');
  const data = path.join(target, 'data');
  fs.mkdirSync(target);
  fs.writeFileSync(marker, 'proof');
  fs.writeFileSync(data, 'keep');
  fs.symlinkSync(target, link);

  await removeAndWait([link]);
  assert.throws(() => fs.lstatSync(link), { code: 'ENOENT' });
  assert.equal(fs.readFileSync(marker, 'utf8'), 'proof');
  assert.equal(fs.readFileSync(data, 'utf8'), 'keep');
});

test('PKG-547: lane gc empties a gc-trash backlog larger than one removal child', async () => {
  const { state, remoteRoot } = setup();
  const trash = path.join(remoteRoot, 'gc-trash');
  for (let i = 0; i < 2 * REMOVE_ARGS_MAX + 50; i += 1) {
    fs.mkdirSync(path.join(trash, `left-${i}`), { recursive: true });
    fs.writeFileSync(path.join(trash, `left-${i}`, 'big.bin'), 'x');
  }
  const summary = await inBatches(realSrc, remoteRoot, state);
  assert.equal(summary.examined, 0);
  assert.deepEqual(fs.readdirSync(trash), []);
});

const leaseTmpPerHold = async (load, ctx) => {
  const { gcCommand } = await load('gc.js');
  const { state, remoteRoot } = setup();
  const root = fs.realpathSync(state);
  const pid = deadPid();
  const dirs = [];
  for (let i = 0; i < 120; i += 1) {
    const dir = path.join(tmpBase(), `lb-gctest-${crypto.randomUUID()}`);
    fs.mkdirSync(dir);
    leakedTmpDirs.add(dir);
    const marker = path.join(dir, TMP_OWNER_FILE);
    fs.writeFileSync(marker, JSON.stringify({ kind: 'lease', root, id: crypto.randomUUID(), pid, start: null }));
    setAge(marker, 2 * 3_600_000);
    dirs.push(dir);
  }
  const doomed = new Set(dirs);
  const perHold = new Map();
  const ownerFile = path.join(paths(state).lock, 'owner.json');
  const rename = fs.renameSync;
  const watched = ctx.mock.method(fs, 'renameSync', (from, to) => {
    if (doomed.has(from)) {
      const { token } = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
      perHold.set(token, (perHold.get(token) ?? 0) + 1);
    }
    return rename(from, to);
  });
  const lines = [];
  let result;
  try {
    result = await gcCommand([], { remoteRoot, cfg: { ...DEFAULT_GLOBAL_CONFIG, remoteGcMaxExaminedPerRun: 50 }, brokerRoot: state, pause: noPause, out: { write: (line) => lines.push(line) } });
  } finally {
    watched.mock.restore();
  }
  assert.equal(result.exitCode, 0);
  assert.equal(JSON.parse(lines[0]).tmp.tmpDirs, 120);
  assert.deepEqual([...perHold.values()], [50, 50, 20], 'at most one batch per lock hold, so a claim\'s 500 ms lock wait is never kept out by the whole sweep');
};

test('PKG-547: lane gc holds the broker lock for at most one batch of lease tmp dirs at a time', (ctx) => leaseTmpPerHold(realSrc, ctx));

test('canary: an unbatched lease tmp sweep renames every dir under one lock hold', async (ctx) => {
  await assertCanaryFails('gc.js', ['dryRun, remove, ...(max === Infinity ? { batch, pause } : {}) });', 'dryRun, remove });'], (load) => leaseTmpPerHold(load, ctx));
});

// ---- PKG-547 review: one combined JSON object, after all three sweeps ----

test('PKG-547: lane gc prints one JSON object with dryRun, remote, logs and tmp after all three sweeps, and nothing on a failure', async () => {
  const f = setup();
  writeGlobalConfig(f.home, {});
  const t = makeTicket(f.remoteRoot, { publisher: 'none' });
  const p = paths(f.state);
  fs.mkdirSync(p.logs, { recursive: true });
  const staleLog = path.join(p.logs, `${crypto.randomUUID()}.log`);
  fs.writeFileSync(staleLog, 'x');
  setAge(staleLog, 30 * DAY);
  const ok = await laneRun(['gc', '--root', f.remoteRoot], { env: f.env });
  assert.equal(ok.code, 0, ok.stderr);
  const lines = ok.stdout.trim().split('\n');
  assert.equal(lines.length, 1, 'one line');
  const out = JSON.parse(lines[0]);
  assert.deepEqual(Object.keys(out), ['dryRun', 'remote', 'logs', 'tmp', 'depsCache']);
  assert.deepEqual(out.depsCache, { evicted: 0 }, 'PKG-816: a runner with no package store has nothing to trim');
  assert.deepEqual(Object.keys(out.remote).sort(), ['bounded', 'examined', 'skippedLive', 'skippedMarker', 'tickets', 'tmpSkipped', 'work']);
  assert.deepEqual(Object.keys(out.logs).sort(), ['bounded', 'logs', 'pending', 'results', 'skippedLive']);
  assert.deepEqual(Object.keys(out.tmp).sort(), ['bounded', 'tmpDead', 'tmpDirs', 'tmpSkippedLive']);
  assert.deepEqual([out.dryRun, out.remote.work, out.remote.examined, out.remote.bounded, out.logs.logs], [false, 1, 1, false, 1]);
  assert.equal(fs.existsSync(t.workDir), false);
  assert.equal(fs.existsSync(staleLog), false);

  fs.rmSync(path.join(f.remoteRoot, 'gc-trash'), { recursive: true, force: true });
  fs.symlinkSync(makeTmpDir('gc-outside-'), path.join(f.remoteRoot, 'gc-trash'));
  const bad = await laneRun(['gc', '--root', f.remoteRoot], { env: f.env });
  assert.equal(bad.code, 1);
  assert.equal(bad.stdout, '', 'no summary on a failure');
  assert.match(bad.stderr, /lane gc: .*refusing to collect/);
});

function reviewSetup(ctx) {
  const f = setup();
  const base = makeTmpDir('gc-review-tmp-');
  const previous = process.env.LANE_BROKER_TMP_BASE;
  process.env.LANE_BROKER_TMP_BASE = base;
  ctx.after(() => {
    if (previous === undefined) delete process.env.LANE_BROKER_TMP_BASE;
    else process.env.LANE_BROKER_TMP_BASE = previous;
  });
  return { ...f, base, env: { ...f.env, LANE_BROKER_TMP_BASE: base } };
}

function writeLeaseTmpOwner(dir, state, pid = 2147483647) {
  const marker = path.join(dir, TMP_OWNER_FILE);
  fs.writeFileSync(marker, JSON.stringify({ kind: 'lease', root: fs.realpathSync(state), id: crypto.randomUUID(), pid }));
  setAge(marker, DAY);
}

test('PKG-547 review: lease batches skip vanished dirs, replacement owners and refreshed markers', async (ctx) => {
  const { state, base } = reviewSetup(ctx);
  const dirs = ['lb-a', 'lb-b', 'lb-c', 'lb-d', 'lb-e', 'lb-f'].map((name) => path.join(base, name));
  const [, reused, vanished, changed, refreshed, replacedMarker] = dirs;
  for (const dir of dirs) {
    fs.mkdirSync(dir);
    writeLeaseTmpOwner(dir, state);
  }
  let paused = false;
  const pause = async () => {
    if (paused) return;
    paused = true;
    fs.renameSync(reused, path.join(base, 'former-lease'));
    fs.mkdirSync(reused);
    writeLeaseTmpOwner(reused, state, process.pid);
    fs.rmSync(vanished, { recursive: true });
    writeLeaseTmpOwner(changed, state, process.pid);
    setAge(path.join(refreshed, TMP_OWNER_FILE), 0);
    const marker = path.join(replacedMarker, TMP_OWNER_FILE);
    fs.renameSync(marker, `${marker}.old`);
    fs.copyFileSync(`${marker}.old`, marker);
    setAge(marker, DAY);
  };
  const summary = await gcLeaseTmpDirs(state, { now: NOW, batch: 1, pause, remove: removeAndWait });
  assert.deepEqual([summary.tmpDirs, summary.tmpSkippedLive], [1, 5]);
  assert.deepEqual(fs.readdirSync(base).sort(), ['former-lease', 'lb-b', 'lb-d', 'lb-e', 'lb-f']);
  for (const dir of [reused, changed, refreshed, replacedMarker]) {
    assert.equal(fs.existsSync(path.join(dir, '.lane-broker-retired')), false);
  }
});

test('PKG-547 review: an owned mode 0555 tmp root can be retired and removed', async (ctx) => {
  const { state, remoteRoot, base } = reviewSetup(ctx);
  const ticket = makeTicket(remoteRoot, { publisher: 'none', tmp: true, ageMs: RETENTION + DAY });
  fs.chmodSync(ticket.tmpDir, 0o555);
  const remove = async (targets) => {
    const retired = targets.find((target) => path.dirname(target) === base);
    assert.ok(retired);
    assert.ok(fs.statSync(retired).mode & 0o200, 'owner can write the retired tmp root');
    await removeAndWait(targets);
  };
  try {
    if (process.getuid() !== 0) assert.throws(() => fs.accessSync(ticket.tmpDir, fs.constants.W_OK), { code: 'EACCES' });
    const summary = await gc(remoteRoot, state, { remove });
    assert.deepEqual([summary.tickets, summary.tmpSkipped], [1, 0]);
    assert.equal(fs.existsSync(ticket.dir), false);
    assert.deepEqual(fs.readdirSync(base), []);
  } finally {
    if (fs.existsSync(ticket.tmpDir)) fs.chmodSync(ticket.tmpDir, 0o755);
  }
});

test('PKG-547 review: a tmp path with a symlink followed by dot-dot is skipped', async (ctx) => {
  const { state, remoteRoot, base } = reviewSetup(ctx);
  const ticket = makeTicket(remoteRoot, { publisher: 'none', tmp: true });
  const other = path.join(base, 'other');
  const child = path.join(other, 'child');
  const name = path.basename(ticket.tmpDir);
  const actual = path.join(other, name);
  fs.mkdirSync(child, { recursive: true });
  fs.mkdirSync(actual);
  fs.writeFileSync(path.join(actual, 'data'), 'keep');
  fs.symlinkSync(child, path.join(base, 'alias'));
  const recorded = `${base}/alias/../${name}`;
  fs.writeFileSync(path.join(ticket.dir, 'tmp-dir'), recorded);

  const summary = await gc(remoteRoot, state, { remove: removeAndWait });
  assert.equal(summary.tmpSkipped, 1);
  assert.equal(fs.readFileSync(path.join(ticket.dir, 'tmp-dir'), 'utf8'), recorded);
  assert.equal(fs.readFileSync(path.join(actual, 'data'), 'utf8'), 'keep');
  assert.deepEqual(fs.readdirSync(actual), ['data']);
  assert.equal(fs.readFileSync(path.join(ticket.tmpDir, TMP_OWNER_FILE), 'utf8'), ticket.id);
});

test('PKG-547 review: an owned mode 0100 tmp root can be retired', async (ctx) => {
  const { state, remoteRoot, base } = reviewSetup(ctx);
  const ticket = makeTicket(remoteRoot, { publisher: 'none', tmp: true });
  fs.chmodSync(ticket.tmpDir, 0o100);
  try {
    const summary = await gc(remoteRoot, state, { remove: async () => {} });
    assert.equal(summary.tmpSkipped, 0);
    const retired = fs.readdirSync(base).find((name) => name.startsWith('lb-dead-'));
    assert.ok(retired);
    assert.equal(fs.statSync(path.join(base, retired)).mode & 0o700, 0o700);
    assert.equal(fs.existsSync(ticket.tmpDir), false);
  } finally {
    if (fs.existsSync(ticket.tmpDir)) fs.chmodSync(ticket.tmpDir, 0o700);
  }
});

test('PKG-547 review: retired tmp cleanup requires proof for this broker root', async (ctx) => {
  const { state, remoteRoot, base } = reviewSetup(ctx);
  const unrelated = path.join(base, 'lb-dead-backup');
  fs.mkdirSync(unrelated);
  setAge(unrelated, DAY);
  const other = path.join(base, 'lb-dead-0123456789ab');
  fs.mkdirSync(other);
  fs.writeFileSync(path.join(other, '.lane-broker-retired'), remoteRoot);
  setAge(other, DAY);
  const ticket = makeTicket(remoteRoot, { publisher: 'none', work: false, tmp: true });
  const retired = [];
  await gc(remoteRoot, state, { remove: (targets) => retired.push(...targets) });
  assert.equal(retired.length, 1);
  setAge(retired[0], DAY);
  const summary = await gcLeaseTmpDirs(state, { now: NOW, remove: removeAndWait });
  assert.deepEqual([summary.tmpDead, summary.tmpSkippedLive], [1, 2]);
  assert.deepEqual(fs.readdirSync(base).sort(), [other, unrelated].map((dir) => path.basename(dir)).sort());
  assert.equal(fs.existsSync(ticket.tmpDir), false);
});

test('PKG-547 review: outstanding or unreadable agent records hold expired results until settlement', async () => {
  const { state, remoteRoot } = setup();
  const ticket = makeTicket(remoteRoot, { id: `${crypto.randomUUID()}.e2`, publisher: 'none', ageMs: RETENTION + DAY });
  const executions = agentPaths(remoteRoot).executions;
  fs.mkdirSync(path.dirname(executions));
  fs.writeFileSync(executions, 'cannot list');
  assert.equal((await gc(remoteRoot, state)).skippedLive, 1);
  fs.unlinkSync(executions);
  fs.mkdirSync(executions);
  const record = path.join(executions, `${ticket.id}.json`);
  fs.writeFileSync(record, JSON.stringify({ subphase: 'RUNNING' }));
  assert.equal((await gc(remoteRoot, state)).skippedLive, 1);
  assert.ok(fs.existsSync(path.join(ticket.dir, 'result.json')));
  fs.unlinkSync(record);
  assert.equal((await gc(remoteRoot, state)).tickets, 1);
  assert.equal(fs.existsSync(ticket.dir), false);
});

test('PKG-547 review: a transient tmp realpath error preserves the record for retry', async (ctx) => {
  const { state, remoteRoot } = reviewSetup(ctx);
  const ticket = makeTicket(remoteRoot, { publisher: 'none', tmp: true, ageMs: RETENTION + DAY });
  const realpath = fs.realpathSync;
  const fault = ctx.mock.method(fs, 'realpathSync', (file, ...args) => {
    if (file === ticket.tmpDir) throw Object.assign(new Error('EIO'), { code: 'EIO' });
    return realpath(file, ...args);
  });
  const first = await gc(remoteRoot, state);
  fault.mock.restore();
  assert.deepEqual([first.tickets, first.tmpSkipped], [0, 1]);
  assert.equal(fs.readFileSync(path.join(ticket.dir, 'tmp-dir'), 'utf8'), ticket.tmpDir);
  assert.equal((await gc(remoteRoot, state)).tickets, 1);
  assert.equal(fs.existsSync(ticket.tmpDir), false);
});

test('PKG-547 review: CLI waits between lease removal batches and stops the active removal', async (ctx) => {
  const { state, remoteRoot, base, env, home } = reviewSetup(ctx);
  writeGlobalConfig(home, { remoteGcMaxExaminedPerRun: 1 });
  for (const name of ['lb-a', 'lb-b']) {
    const dir = path.join(base, name);
    fs.mkdirSync(dir);
    const marker = path.join(dir, TMP_OWNER_FILE);
    fs.writeFileSync(marker, JSON.stringify({ kind: 'lease', root: fs.realpathSync(state), id: name, pid: 2147483647 }));
    setAge(marker, DAY);
  }
  const shim = makeTmpDir('gc-review-sh-');
  const pidFile = path.join(shim, 'pid');
  fs.writeFileSync(path.join(shim, 'sh'), '#!/bin/sh\nsleep 60 &\nprintf "%s\\n" "$!" >> "$GC_TEST_PID_FILE"\nwait\n', { mode: 0o755 });
  const child = laneSpawn(['gc', '--root', remoteRoot], { env: { ...env, PATH: `${shim}:${env.PATH}`, GC_TEST_PID_FILE: pidFile } });
  const closed = once(child, 'close');
  let stdout = '';
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  try {
    const removalPid = await waitFor(() => fs.existsSync(pidFile) && Number(fs.readFileSync(pidFile, 'utf8').split('\n')[0]), { timeoutMs: 5000 });
    assert.ok(fs.existsSync(path.join(base, 'lb-b')), 'the next batch waits for the active removal');
    child.kill('SIGTERM');
    await waitFor(() => child.exitCode !== null || child.signalCode !== null, { timeoutMs: 5000 });
    assert.deepEqual(await closed, [1, null]);
    assert.equal(stdout, '');
    assert.ok(fs.existsSync(path.join(base, 'lb-b')), 'interruption leaves later batches untouched');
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
});

test('PKG-547 review: persistent removal failures leave later batches and sweeps running', async (ctx) => {
  const { state, remoteRoot, base } = reviewSetup(ctx);
  const first = makeTicket(remoteRoot, { id: NEW_ID, publisher: 'none', tmp: true, ageMs: RETENTION + DAY });
  const last = makeTicket(remoteRoot, { id: LAST_ID, publisher: 'none', ageMs: RETENTION + DAY });
  const trash = path.join(remoteRoot, 'gc-trash');
  const blocked = path.join(trash, 'blocked');
  fs.mkdirSync(blocked, { recursive: true });
  for (let i = 0; i < REMOVE_ARGS_MAX - 2; i += 1) fs.mkdirSync(path.join(trash, `left-${i}`));
  const { logs, gcLastRun } = paths(state);
  const log = path.join(logs, `${crypto.randomUUID()}.log`);
  fs.mkdirSync(logs, { recursive: true });
  fs.writeFileSync(log, 'old');
  setAge(log, DEFAULT_GLOBAL_CONFIG.logRetentionMs + DAY);
  atomicWriteFile(gcLastRun, '123');
  for (const name of ['lb-a', 'lb-b']) {
    const dir = path.join(base, name);
    fs.mkdirSync(dir);
    writeLeaseTmpOwner(dir, state);
  }
  const blockedLease = fs.readFileSync(path.join(base, 'lb-a', TMP_OWNER_FILE), 'utf8');
  const blockedTargets = [];
  const remove = (targets) => removeAndWait(targets, { spawnFn: (_cmd, args) => {
    const child = new EventEmitter();
    queueMicrotask(() => {
      let code = 0;
      for (const target of args.slice(3)) {
        const leaseMarker = path.join(target, TMP_OWNER_FILE);
        if (target === blocked || (fs.existsSync(leaseMarker) && fs.readFileSync(leaseMarker, 'utf8') === blockedLease)) {
          blockedTargets.push(target);
          code = 1;
        } else {
          fs.rmSync(target, { recursive: true, force: true });
        }
      }
      child.emit('close', code);
    });
    return child;
  } });
  const lines = [];
  const result = await gcCommand([], {
    remoteRoot, brokerRoot: state, cfg: { ...DEFAULT_GLOBAL_CONFIG, remoteGcMaxExaminedPerRun: 1 },
    pause: noPause, remove, out: { write: (line) => lines.push(line) },
  });
  assert.equal(result.exitCode, 1);
  assert.deepEqual(lines, []);
  assert.equal(fs.readFileSync(gcLastRun, 'utf8'), '123');
  assert.equal(fs.existsSync(first.dir), false);
  assert.equal(fs.existsSync(last.dir), false);
  assert.equal(fs.existsSync(log), false);
  assert.ok(blockedTargets.includes(blocked));
  assert.deepEqual(fs.readdirSync(trash), ['blocked']);
  const retiredLease = blockedTargets.find((target) => path.dirname(target) === base);
  assert.ok(retiredLease);
  assert.deepEqual(fs.readdirSync(base), [path.basename(retiredLease)]);
});

test('PKG-547 review: failed removals leave trash and emit no CLI success summary', async (ctx) => {
  const { state, remoteRoot } = reviewSetup(ctx);
  const leftover = path.join(remoteRoot, 'gc-trash', 'leftover');
  fs.mkdirSync(leftover, { recursive: true });
  const lastRun = paths(state).gcLastRun;
  atomicWriteFile(lastRun, '123');
  const lines = [];
  for (const [event, ...args] of [
    ['error', new Error('cannot spawn sh')],
    ['close', 1, null],
    ['close', null, 'SIGKILL'],
  ]) {
    const remove = (targets) => removeAndWait(targets, { spawnFn: () => {
      const child = new EventEmitter();
      queueMicrotask(() => child.emit(event, ...args));
      return child;
    } });
    const result = await gcCommand([], { remoteRoot, brokerRoot: state, cfg: DEFAULT_GLOBAL_CONFIG, remove, out: { write: (line) => lines.push(line) } });
    assert.equal(result.exitCode, 1);
    assert.deepEqual(lines, []);
    assert.equal(fs.readFileSync(lastRun, 'utf8'), '123');
    assert.ok(fs.existsSync(leftover));
  }
  const retry = await gcCommand([], { remoteRoot, brokerRoot: state, cfg: DEFAULT_GLOBAL_CONFIG, out: { write: (line) => lines.push(line) } });
  assert.equal(retry.exitCode, 0);
  assert.equal(lines.length, 1);
  assert.equal(fs.existsSync(leftover), false);
});
