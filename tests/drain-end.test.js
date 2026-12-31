import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, laneRun } from './helpers.js';
import { askAtOf, keepDrainId } from '../src/drain-end.js';
import { drainCommand } from '../src/pause.js';
import { runnerBlockCommand } from '../src/runner-block.js';
import { drainHookCommand } from '../src/agent/drain-hook.js';
import { holdRows } from '../src/hold.js';
import { paths, readDrainMarkers } from '../src/state.js';
import { operator } from '../ops/runner/runner-block-admin.js';

/**
 * PKG-747: a machine pause (`lane drain`, `lane runner block-tests`) needs a reason and an end; `lane drain --keep` keeps its end in
 * the marker's own `drainId`. Every test has its own state root and its own hold settings file (`HOLD_SETTINGS`), written or not.
 */

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
const QUEUE = 'postgres://lane_submit_s1@pitelite:5432/lane_queue_db?sslmode=verify-full';
const MACHINE = { kinds: { machine: { default: '4h', longest: '7d' } } };

function setup({ settings = MACHINE } = {}) {
  const ctx = freshEnv();
  const file = path.join(ctx.base, 'hold-settings.json');
  if (settings) fs.writeFileSync(file, JSON.stringify(settings));
  ctx.env.HOLD_SETTINGS = file;
  return ctx;
}

const markerFile = (ctx) => path.resolve(paths(ctx.state).remoteDrain);
const rawMarker = (ctx) => (fs.existsSync(markerFile(ctx)) ? fs.readFileSync(markerFile(ctx), 'utf8') : null);
const lane = (ctx, ...args) => laneRun(args, { env: ctx.env });
const machineRows = (ctx, now = Date.now()) => holdRows({ home: ctx.home, root: ctx.state, now }).filter((row) => row.kind === 'machine');
const humanAskAt = (ctx) => askAtOf(JSON.parse(rawMarker(ctx)));

async function captured(fn) {
  const seen = { stdout: '', stderr: '' };
  const real = { stdout: process.stdout.write, stderr: process.stderr.write };
  // The node test runner writes its own events to this stdout as buffers; swallowing one loses a test result.
  for (const stream of ['stdout', 'stderr']) {
    process[stream].write = (text, ...rest) => {
      if (typeof text !== 'string') return real[stream].call(process[stream], text, ...rest);
      seen[stream] += text;
      return true;
    };
  }
  try {
    const result = await fn();
    return { result, ...seen };
  } finally {
    for (const stream of ['stdout', 'stderr']) process[stream].write = real[stream];
  }
}

/** Runs `fn` in this process with the test's state root, broker home and hold settings, as the CLI would have them. */
async function inProcess(ctx, fn, extra = {}) {
  const vars = { LANE_BROKER_STATE: ctx.env.LANE_BROKER_STATE, LANE_BROKER_HOME: ctx.env.LANE_BROKER_HOME, HOLD_SETTINGS: ctx.env.HOLD_SETTINGS, ...extra };
  const saved = Object.fromEntries(Object.keys(vars).map((key) => [key, process.env[key]]));
  Object.assign(process.env, vars);
  try {
    return await fn();
  } finally {
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

/** A queue that answers every block it is sent; `calls` holds the SQL. */
function queue() {
  const calls = [];
  const exec = async (_cmd, _args, { input }) => {
    calls.push(input);
    return { code: 0, stdout: JSON.stringify({ host: 'a2', drain_until: '2030-01-01T06:00:00+00:00', reason: 'why', by: operator(), since: '2030-01-01T00:00:00+00:00', leases: 0 }), stderr: '' };
  };
  return { calls, exec };
}

const block = (ctx, q, ...args) => captured(() => runnerBlockCommand('block-tests', ['a2', '--reason', 'why', ...args], { exec: q.exec, config: { laneQueueUrl: QUEUE }, env: ctx.env }));

/** Wraps the fs calls `atomicWriteFile` makes; `stop()` restores them. */
function wrapFs({ afterRename, beforeRename, fsync } = {}) {
  const original = { openSync: fs.openSync, closeSync: fs.closeSync, fsyncSync: fs.fsyncSync, renameSync: fs.renameSync };
  const pathOfFd = new Map();
  fs.openSync = (target, ...rest) => {
    const fd = original.openSync(target, ...rest);
    pathOfFd.set(fd, path.resolve(String(target)));
    return fd;
  };
  fs.closeSync = (fd) => {
    pathOfFd.delete(fd);
    return original.closeSync(fd);
  };
  fs.renameSync = (from, to) => {
    beforeRename?.(path.resolve(String(to)));
    original.renameSync(from, to);
    afterRename?.(path.resolve(String(to)));
  };
  fs.fsyncSync = (fd) => {
    fsync?.(pathOfFd.get(fd));
    return original.fsyncSync(fd);
  };
  return { stop: () => Object.assign(fs, original) };
}

const ioError = () => Object.assign(new Error('EIO: i/o error (planted)'), { code: 'EIO' });

// ---- the id ----

test('keepDrainId and askAtOf: the end round-trips; any other id, a date that cannot be, or a marker of bosun reads as no keep drain', () => {
  const at = Date.parse('2027-01-02T03:04:05.678Z');
  const id = keepDrainId(at);
  assert.match(id, /^lane-keep:\d+:[0-9a-f]{8}$/);
  assert.equal(askAtOf({ drainId: id }), at);
  assert.notEqual(keepDrainId(at), id, 'each id has its own random part');
  for (const drainId of [undefined, 'd1', `lane-keep:${at}`, `lane-keep:${at}.5:00000000`, `lane-keep:${at}:0000000g`, 'lane-keep:99999999999999999:00000000', 'lane-keep:9999999999999999:00000000']) {
    assert.equal(askAtOf({ drainId }), null, String(drainId));
  }
  assert.equal(askAtOf({ drainId: id, mode: 'wait' }), null);
  assert.equal(askAtOf({ drainId: id, applied: 'x' }), null);
  assert.equal(askAtOf(null), null);
});

// ---- a reason and an end are required ----

test('lane drain "x" with no end exits 2, writes no marker, and names the default end', async () => {
  const ctx = setup();
  const r = await lane(ctx, 'drain', 'x');
  assert.equal(r.code, 2, r.stdout + r.stderr);
  assert.match(r.stderr, /a drain needs an end: --expires .*for example lane drain x --expires 4h/);
  assert.equal(rawMarker(ctx), null);
  assert.deepEqual(readDrainMarkers(ctx.state), []);
});

test('lane drain --expires 1h with no reason exits 2 and writes no marker', async () => {
  const ctx = setup();
  const r = await lane(ctx, 'drain', '--expires', '1h');
  assert.equal(r.code, 2, r.stdout + r.stderr);
  assert.match(r.stderr, /a drain needs a reason/);
  assert.equal(rawMarker(ctx), null);
});

test('a reason of spaces or of control characters only is no reason, positional and --reason: exit 2, no marker', async () => {
  const ctx = setup();
  for (const reason of ['   ', '\u0007\u0001', ' \t\u001b[0m ']) {
    for (const args of [['drain', reason, '--expires', '1h'], ['drain', '--reason', reason, '--expires', '1h'], ['drain', '--owner', 'tool', '--reason', reason, '--expires', '1h', '--keep']]) {
      const r = await laneRun(args, { env: ctx.env });
      assert.equal(r.code, 2, `${JSON.stringify(args)}: ${r.stderr}`);
    }
  }
  assert.equal(rawMarker(ctx), null);
  assert.deepEqual(readDrainMarkers(ctx.state), []);
});

test('block-tests with no --for is a usage error and never calls the queue', async () => {
  const ctx = setup();
  const q = queue();
  const out = await block(ctx, q);
  assert.match(out.result.usage, /needs --for <duration>.*for example lane runner block-tests a2 --reason why --for 4h/);
  assert.deepEqual([out.stdout, q.calls], ['', []]);
  const { env } = ctx;
  const r = await laneRun(['runner', 'block-tests', 'a2', '--reason', 'why'], { env: { ...env, PATH: '/nonexistent' } });
  assert.deepEqual([r.code, r.stdout], [2, ''], r.stderr);
});

test('an option without its value, or with the next option as its value, is refused and changes nothing', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'drain', 'first', '--expires', '1h')).code, 0);
  const before = rawMarker(ctx);
  for (const args of [['--reason', '--keep', '--expires', '1h'], ['x', '--expires', '--keep'], ['x', '--expires'], ['--reason'], ['x', '--expires', '1h', '--expires', '2h']]) {
    const r = await laneRun(['drain', ...args], { env: ctx.env });
    assert.equal(r.code, 2, `${args.join(' ')}: ${r.stderr}`);
  }
  assert.equal(rawMarker(ctx), before);
});

// ---- the longest length ----

test('longest 7d: 168h works and 169h is refused, for both commands and for every owner', async () => {
  const ctx = setup();
  const ok = await lane(ctx, 'drain', 'x', '--expires', '168h');
  assert.equal(ok.code, 0, ok.stderr);
  assert.doesNotMatch(ok.stdout, /no longest length was checked/);
  const before = rawMarker(ctx);
  for (const args of [['x', '--expires', '169h'], ['x', '--expires', '169h', '--keep'], ['--owner', 'bosun', '--reason', 'x', '--expires', '169h'], ['x', '--expires', `${7 * DAY + 1}ms`]]) {
    const r = await laneRun(['drain', ...args], { env: ctx.env });
    assert.equal(r.code, 2, `${args.join(' ')}: ${r.stderr}`);
    assert.match(r.stderr, /a machine pause lasts at most 7d \(.*hold-settings\.json\).*for example lane drain .*--expires 4h/);
  }
  assert.equal(rawMarker(ctx), before);
  assert.deepEqual(readDrainMarkers(ctx.state).map((m) => m.owner), ['human']);

  const q = queue();
  assert.deepEqual((await block(ctx, q, '--for', '168h')).result, { exitCode: 0 });
  for (const length of ['169h', `${7 * DAY + 1}ms`]) {
    const out = await block(ctx, q, '--for', length);
    assert.match(out.result.usage ?? '', /a machine pause lasts at most 7d.*for example lane runner block-tests a2 --reason why --for 4h/, length);
  }
  assert.equal(q.calls.length, 1);
});

test('an end that is not a valid date, or a length that is not finite, is refused with no settings file too; a valid one works and says nothing was checked', async () => {
  const ctx = setup({ settings: null });
  for (const spec of ['9'.repeat(400), '9999999999999h', '275760-09-14T00:00:00Z', '2099-13-01T00:00:00Z', '1.5.5h']) {
    for (const extra of [[], ['--keep']]) {
      const r = await lane(ctx, 'drain', 'x', '--expires', spec, ...extra);
      assert.equal(r.code, 2, `${spec} ${extra}: ${r.stderr}`);
    }
  }
  assert.equal(rawMarker(ctx), null);
  const q = queue();
  for (const length of ['9'.repeat(400), `${'9'.repeat(400)}h`]) {
    const out = await block(ctx, q, '--for', length);
    assert.equal(typeof out.result.usage, 'string', length);
  }
  assert.deepEqual(q.calls, []);

  const ok = await lane(ctx, 'drain', 'x', '--expires', `${30 * DAY / HOUR}h`);
  assert.equal(ok.code, 0, ok.stderr);
  assert.match(ok.stdout, /lane drain: no longest length was checked: \S+ gives none for a machine pause/);
  const blocked = await block(ctx, q, '--for', '1h');
  assert.match(blocked.stdout, /lane runner block-tests: no longest length was checked/);
});

test('block-tests sends the queue a length, as before: --for 60000ms is 60 seconds', async () => {
  const ctx = setup();
  const q = queue();
  assert.deepEqual((await block(ctx, q, '--for', '60000ms')).result, { exitCode: 0 });
  assert.equal(q.calls.length, 1);
  assert.match(q.calls[0], /'60 seconds'::interval/);
});

// ---- --keep ----

test('--keep: no expiresAt, still draining after its end, listed overdue; the command prints the end it set; undrain lifts it', async () => {
  const ctx = setup();
  const before = Date.now();
  const r = await lane(ctx, 'drain', 'graphics check', '--expires', '1h', '--keep');
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /drain marker: human: graphics check \(keep: ends \d{4}-.*Z, stays in force after it\)/);
  assert.doesNotMatch(r.stdout, /no expiry/);
  const raw = JSON.parse(rawMarker(ctx));
  assert.equal(raw.expiresAt, undefined);
  const askAt = askAtOf(raw);
  assert.ok(askAt >= before + HOUR && askAt <= Date.now() + HOUR, String(askAt));

  const later = askAt + HOUR;
  assert.deepEqual(readDrainMarkers(ctx.state, later).map((m) => m.reason), ['graphics check'], 'a keep drain never lifts by itself');
  const [row] = machineRows(ctx, later);
  assert.deepEqual(row, {
    kind: 'machine', source: paths(ctx.state).remoteDrain, hold: { owner: 'human', reason: 'graphics check', since: new Date(raw.since).toISOString(), keep: true },
    end: new Date(askAt).toISOString(), expired: false, overdue: true,
  });
  assert.equal(machineRows(ctx, askAt - 1)[0].overdue, false);

  const listed = await lane(ctx, 'hold', 'list', '--json');
  assert.equal(listed.code, 0, listed.stderr);
  const machine = JSON.parse(listed.stdout).filter((x) => x.kind === 'machine');
  assert.deepEqual(machine.map((x) => [x.hold.keep, x.end, x.overdue]), [[true, new Date(askAt).toISOString(), false]]);
  assert.match((await lane(ctx, 'hold', 'list')).stdout, /DRAINED \S+ in force, ends \d{4}-.*Z \(keep\); human: graphics check/);

  assert.equal((await lane(ctx, 'undrain')).code, 0);
  assert.deepEqual(machineRows(ctx), []);
});

test('a second drain of the same owner after --keep, with an end: the row has the new end and keep: false', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'drain', '--owner', 'tool', '--reason', 'first', '--expires', '1h', '--keep')).code, 0);
  assert.equal((await lane(ctx, 'drain', '--owner', 'tool', '--reason', 'second', '--expires', '2h')).code, 0);
  const [marker] = readDrainMarkers(ctx.state);
  assert.equal(marker.drainId, undefined, 'the old drainId is not carried over');
  const [row] = machineRows(ctx);
  assert.deepEqual([row.hold.reason, row.hold.keep, row.end, row.overdue], ['second', false, new Date(marker.expiresAt).toISOString(), false]);
});

test('--keep --expires 60000.5ms: the end is in whole milliseconds, listed, and overdue once it has passed', async () => {
  const ctx = setup();
  const r = await lane(ctx, 'drain', 'x', '--keep', '--expires', '60000.5ms');
  assert.equal(r.code, 0, r.stderr);
  const raw = JSON.parse(rawMarker(ctx));
  assert.match(raw.drainId, /^lane-keep:\d+:[0-9a-f]{8}$/);
  const askAt = askAtOf(raw);
  assert.ok(Number.isInteger(askAt), String(askAt));
  const [row] = machineRows(ctx);
  assert.deepEqual([row.hold.keep, row.end, row.overdue], [true, new Date(askAt).toISOString(), false]);
  assert.equal(machineRows(ctx, askAt)[0].overdue, true);
});

// ---- one marker, one write ----

test('a keep drain in force, then a second --keep whose folder sync fails after the rename: exit 1, the new drain is in force with its own end', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'drain', 'first', '--expires', '1h', '--keep')).code, 0);
  const file = markerFile(ctx);
  const end = Date.now() + 2 * HOUR;
  let renamed = false;
  let failed = false;
  const wrap = wrapFs({
    afterRename: (to) => { if (to === file) renamed = true; },
    fsync: (target) => { if (renamed && !failed && target === path.dirname(file)) { failed = true; throw ioError(); } },
  });
  let out;
  try {
    out = await inProcess(ctx, () => captured(() => drainCommand('second', { end, keep: true })));
  } finally {
    wrap.stop();
  }
  assert.equal(failed, true, 'the planted fault was hit');
  assert.deepEqual(out.result, { exitCode: 1 });
  assert.match(out.stderr, /^lane drain: writing the drain marker failed \(.*EIO.*\); the drain may be in force: lane hold list shows it\n$/);
  const [marker] = readDrainMarkers(ctx.state);
  assert.deepEqual([marker.reason, askAtOf(marker)], ['second', end]);
});

test('the same with a failure before the rename: exit 1, the first drain and its end are as before', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'drain', 'first', '--expires', '1h', '--keep')).code, 0);
  const before = rawMarker(ctx);
  const askAt = humanAskAt(ctx);
  const file = markerFile(ctx);
  let failed = false;
  const wrap = wrapFs({ beforeRename: (to) => { if (to === file) { failed = true; throw ioError(); } } });
  let out;
  try {
    out = await inProcess(ctx, () => captured(() => drainCommand('second', { end: Date.now() + 2 * HOUR, keep: true })));
  } finally {
    wrap.stop();
  }
  assert.equal(failed, true);
  assert.deepEqual(out.result, { exitCode: 1 });
  assert.match(out.stderr, /the drain may be in force: lane hold list shows it/);
  assert.equal(rawMarker(ctx), before);
  const [marker] = readDrainMarkers(ctx.state);
  assert.deepEqual([marker.reason, askAtOf(marker)], ['first', askAt]);
});

test('at the moment of its rename the marker already holds the new reason and its own end, for a first and a second --keep', async () => {
  const ctx = setup();
  const file = markerFile(ctx);
  const seen = [];
  const wrap = wrapFs({ afterRename: (to) => { if (to === file) seen.push(JSON.parse(fs.readFileSync(file, 'utf8'))); } });
  const ends = [Date.now() + HOUR, Date.now() + 2 * HOUR];
  try {
    await inProcess(ctx, async () => {
      for (const [i, end] of ends.entries()) {
        const out = await captured(() => drainCommand(`keep ${i}`, { end, keep: true }));
        assert.deepEqual(out.result, { exitCode: 0 }, out.stderr);
      }
    });
  } finally {
    wrap.stop();
  }
  assert.deepEqual(seen.map((m) => [m.reason, askAtOf(m), m.expiresAt]), [['keep 0', ends[0], undefined], ['keep 1', ends[1], undefined]]);
});

// ---- shutdown drains and bosun's hook ----

test('the Windows shutdown form, lane drain --shutdown windows-shutdown --root <dir> --wait-ms 500, still works with no end', async () => {
  const ctx = setup();
  const root = path.join(ctx.base, 'remote');
  fs.mkdirSync(root, { recursive: true });
  const r = await lane(ctx, 'drain', '--shutdown', 'windows-shutdown', '--root', root, '--wait-ms', '500');
  assert.equal(r.code, 0, r.stderr);
  assert.equal(JSON.parse(rawMarker(ctx)).shutdown, true);
});

test('keep drain, then a shutdown drain, then another boot: the keep drain is in force with its end', async () => {
  const ctx = setup();
  const boot1 = { ...ctx.env, LANE_BROKER_KERNEL_BOOT_ID: 'boot-1' };
  assert.equal((await laneRun(['drain', 'graphics check', '--expires', '1h', '--keep'], { env: boot1 })).code, 0);
  const askAt = humanAskAt(ctx);
  const root = path.join(ctx.base, 'remote');
  fs.mkdirSync(root, { recursive: true });
  const down = await laneRun(['drain', '--shutdown', 'windows-shutdown', '--root', root, '--wait-ms', '500'], { env: boot1 });
  assert.equal(down.code, 0, down.stderr);
  await inProcess(ctx, () => {
    const [marker] = readDrainMarkers(ctx.state);
    assert.deepEqual([marker.reason, marker.shutdown], ['windows-shutdown', true], 'the same boot: the shutdown drain');
  }, { LANE_BROKER_KERNEL_BOOT_ID: 'boot-1' });
  await inProcess(ctx, () => {
    const [marker] = readDrainMarkers(ctx.state);
    assert.deepEqual([marker.reason, askAtOf(marker)], ['graphics check', askAt]);
    assert.deepEqual(machineRows(ctx).map((row) => [row.hold.keep, row.end]), [[true, new Date(askAt).toISOString()]]);
  }, { LANE_BROKER_KERNEL_BOOT_ID: 'boot-2' });
});

const hook = (ctx, vars) => drainHookCommand(['--apply'], {
  remoteRoot: path.join(ctx.base, 'remote'), env: vars, loadConfig: () => ({ stateDir: ctx.state, brokerHome: ctx.home }), err: { write: () => true },
});

test('a marker of drain-hook --apply with a lane-keep id beside a keep drain of another owner: the first is no keep drain, the second keeps its end', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'drain', 'graphics check', '--expires', '1h', '--keep')).code, 0);
  const askAt = humanAskAt(ctx);
  const expires = '2099-01-01T00:00:00.000Z';
  const r = await hook(ctx, { BOSUN_DRAIN_ID: 'lane-keep:1:00000000', BOSUN_DRAIN_MODE: 'wait', BOSUN_DRAIN_REASON: 'deploy', BOSUN_DRAIN_EXPIRES_AT: expires });
  assert.equal(r.exitCode, 0);
  const rows = machineRows(ctx);
  assert.deepEqual(rows.map((row) => [row.hold.owner, row.hold.keep, row.end, row.overdue]), [['human', true, new Date(askAt).toISOString(), false], ['bosun', false, expires, false]]);
});

test('drain-hook --apply with no expiry still works, and its marker is listed with no end', async () => {
  const ctx = setup();
  const r = await hook(ctx, { BOSUN_DRAIN_ID: 'd1', BOSUN_DRAIN_MODE: 'interrupt', BOSUN_DRAIN_REASON: 'deploy' });
  assert.equal(r.exitCode, 0);
  assert.deepEqual(readDrainMarkers(ctx.state).map((m) => [m.owner, m.reason, m.expiresAt]), [['bosun', 'deploy', undefined]]);
  assert.deepEqual(machineRows(ctx).map((row) => [row.hold.owner, row.hold.keep, row.end]), [['bosun', false, null]]);
});

// ---- old markers ----

test('hold list includes a legacy drain with an out-of-range expiry and the other holds', async () => {
  const ctx = setup();
  fs.writeFileSync(markerFile(ctx), JSON.stringify({ version: 1, reason: 'legacy drain', since: 1, host: 'h', expiresAt: 9e15 }));
  fs.writeFileSync(paths(ctx.state).pause, 'local pause');

  const json = await lane(ctx, 'hold', 'list', '--json');
  assert.equal(json.code, 0, json.stderr);
  assert.deepEqual(JSON.parse(json.stdout).map((row) => [row.kind, row.hold?.reason ?? row.reason, row.end]), [
    ['pause', 'local pause', null],
    ['machine', 'legacy drain', null],
  ]);

  const plain = await lane(ctx, 'hold', 'list');
  assert.equal(plain.code, 0, plain.stderr);
  assert.match(plain.stdout, /PAUSED .*local pause/);
  assert.match(plain.stdout, /DRAINED .*no end.*legacy drain/);
});

test('a marker with no end and no drainId, written straight into the store, is listed with end: null', async () => {
  const ctx = setup();
  fs.writeFileSync(paths(ctx.state).remoteDrain, JSON.stringify({ version: 1, reason: 'from before ends', since: 1, host: 'h' }));
  assert.deepEqual(machineRows(ctx), [{
    kind: 'machine', source: paths(ctx.state).remoteDrain, hold: { owner: 'human', reason: 'from before ends', since: new Date(1).toISOString(), keep: false }, end: null, expired: false, overdue: false,
  }]);
  fs.writeFileSync(paths(ctx.state).remoteDrain, '{not json');
  assert.deepEqual(machineRows(ctx).map((row) => [row.hold.reason, row.end]), [['drain marker unreadable', null]], 'an unreadable marker is listed too');
});
