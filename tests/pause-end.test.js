import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { pauseText, parsePause, readPause } from '../src/pause-file.js';
import { holdRows } from '../src/hold.js';
import { couldAdmitNow, enqueue } from '../src/scheduler.js';
import { migrateSchedulerCommand, drainMigrateScheduler } from '../src/migrate.js';
import { writeLease, LEASE_STATE } from '../src/lease.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { bootId, drainPauseReason, paths, withLock } from '../src/state.js';

/**
 * PKG-756: the local `lane pause` needs a reason and an end, as `lane drain` does (PKG-747), and a pause whose end has passed stops
 * no test. Every test has its own state root and its own hold settings file (`HOLD_SETTINGS`), written or not. "Passed" is a file
 * written with an end in the past.
 */

const HOUR = 3_600_000;
const GIB = 1024 ** 3;
const MACHINE = { kinds: { machine: { default: '4h', longest: '7d' } } };
const SRC = fileURLToPath(new URL('../src/', import.meta.url));
const iso = (ms) => new Date(ms).toISOString();

function setup({ settings = null } = {}) {
  const ctx = freshEnv();
  const file = path.join(ctx.base, 'hold-settings.json');
  if (settings) fs.writeFileSync(file, JSON.stringify(settings));
  ctx.env.HOLD_SETTINGS = file;
  return ctx;
}

const pauseFile = (ctx) => paths(ctx.state).pause;
const rawPause = (ctx) => (fs.existsSync(pauseFile(ctx)) ? fs.readFileSync(pauseFile(ctx)) : null);
const lane = (ctx, ...args) => laneRun(args, { env: ctx.env });
const writePassed = (ctx, reason = 'upgrade') => fs.writeFileSync(pauseFile(ctx), pauseText(reason, Date.now() - 60_000));
const writeInForce = (ctx, reason = 'upgrade', endsAt = Date.now() + HOUR) => {
  fs.writeFileSync(pauseFile(ctx), pauseText(reason, endsAt));
  return endsAt;
};

/** A repo whose `default` lane any test can take, with a broker config that never waits on the host's load. */
function repo(ctx) {
  writeGlobalConfig(ctx.home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const dir = path.join(ctx.base, 'repo');
  writeRepoConfig(dir, { version: 1, lanes: { default: { weight: 1 } } });
  return dir;
}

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

const noProcesses = () => [];
const ticket = (id) => ({ id, key: `r:${id}`, repoId: 'r', weight: 1, cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null' });
const lease = (id) => ({ id, key: `r:${id}`, bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 1, state: LEASE_STATE.RUNNING });
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// ---- refusals: exit 2 and nothing written ----

for (const [name, args] of [
  ['no end', ['pause', 'upgrade']],
  ['no reason', ['pause', '--expires', '1h']],
  ['a reason of spaces', ['pause', '   ', '--expires', '1h']],
]) {
  test(`lane pause with ${name} exits 2 and writes no file`, async () => {
    const ctx = setup({ settings: MACHINE });
    const r = await lane(ctx, ...args);
    assert.equal(r.code, 2, r.stdout + r.stderr);
    assert.match(r.stderr, /^lane pause: a pause needs (a reason|an end)/);
    assert.equal(rawPause(ctx), null);
  });
}

test('lane pause with no end says so in the words of lane drain, with the settings default as an example', async () => {
  const ctx = setup({ settings: MACHINE });
  const r = await lane(ctx, 'pause', 'upgrade');
  assert.match(r.stderr, /^lane pause: a pause needs an end: --expires <iso\|duration>; for example lane pause upgrade --expires 4h$/m);
  assert.doesNotMatch(r.stderr.split('\n')[0], /--keep/);
});

for (const word of ['list', 'status', 'show', 'help', 'resume', 'clear']) {
  test(`a reason of only "${word}" is refused with how to see and end a pause`, async () => {
    const ctx = setup();
    const r = await lane(ctx, 'pause', word, '--expires', '1h');
    assert.equal(r.code, 2, r.stdout + r.stderr);
    assert.match(r.stderr, /lane status shows a pause and lane resume ends it/);
    assert.equal(rawPause(ctx), null);
  });
}

test('lane drain refuses a reason of only "list" too, and writes no marker', async () => {
  const ctx = setup();
  const r = await lane(ctx, 'drain', 'list', '--expires', '1h');
  assert.equal(r.code, 2, r.stdout + r.stderr);
  assert.match(r.stderr, /^lane drain: "list" is a command word, not a reason: lane status shows a pause and lane resume ends it/);
  assert.equal(fs.existsSync(paths(ctx.state).remoteDrain), false);
});

test('a refused lane pause over a pause in force leaves its file byte for byte', async () => {
  const ctx = setup({ settings: MACHINE });
  writeInForce(ctx, 'first');
  const before = rawPause(ctx);
  for (const args of [['pause', 'second'], ['pause', 'list', '--expires', '1h'], ['pause', 'second', '--expires', '8d'], ['pause', 'second', '--expires', 'soon']]) {
    const r = await lane(ctx, ...args);
    assert.equal(r.code, 2, `${args.join(' ')}: ${r.stderr}`);
    assert.deepEqual(rawPause(ctx), before, args.join(' '));
  }
});

test('an impossible calendar date cannot overwrite a pause in force', async () => {
  const ctx = setup();
  writeInForce(ctx, 'first');
  const before = rawPause(ctx);
  const r = await lane(ctx, 'pause', 'second', '--expires', '2099-02-30T12:00:00Z');
  assert.equal(r.code, 2, r.stdout + r.stderr);
  assert.match(r.stderr, /--expires needs an ISO time or a duration/);
  assert.deepEqual(rawPause(ctx), before);
});

for (const extra of [['--help'], ['--owner', 'x'], ['--keep']]) {
  test(`lane pause ${extra.join(' ')} is an unknown option: exit 2, no file`, async () => {
    const ctx = setup();
    const r = await lane(ctx, 'pause', 'upgrade', '--expires', '1h', ...extra);
    assert.equal(r.code, 2, r.stdout + r.stderr);
    assert.match(r.stderr, new RegExp(`^lane pause: unknown option "${extra[0]}"`));
    assert.equal(rawPause(ctx), null);
  });
}

test('the longest length of kind machine bounds a pause, and a length in days is understood', async () => {
  const ctx = setup({ settings: MACHINE });
  for (const [length, code] of [['168h', 0], ['169h', 2], ['7d', 0], ['8d', 2]]) {
    fs.rmSync(pauseFile(ctx), { force: true });
    const r = await lane(ctx, 'pause', 'upgrade', '--expires', length);
    assert.equal(r.code, code, `${length}: ${r.stdout}${r.stderr}`);
    assert.equal(rawPause(ctx) !== null, code === 0, length);
    if (code === 2) assert.match(r.stderr, /a machine pause lasts at most 7d/);
  }
});

test('with no settings file a pause is written, and says no longest length was checked', async () => {
  const ctx = setup();
  const before = Date.now();
  const r = await lane(ctx, 'pause', '--reason', 'disk swap', '--expires', '30m');
  assert.equal(r.code, 0, r.stderr);
  const pause = readPause(ctx.state);
  assert.equal(pause.reason, 'disk swap');
  assert.ok(pause.endsAt >= before + 30 * 60_000 && pause.endsAt <= Date.now() + 30 * 60_000, JSON.stringify(pause));
  assert.equal(r.stdout, `lane paused: disk swap, until ${iso(pause.endsAt)}\nlane pause: no longest length was checked: ${ctx.env.HOLD_SETTINGS} gives none for a machine pause\n`);
});

test('the end is checked again under the lock: a pause whose end passes while it waits writes nothing', async () => {
  const ctx = setup();
  fs.writeFileSync(pauseFile(ctx), 'old pause');
  let r;
  await withLock(ctx.state, async () => {
    const child = lane(ctx, 'pause', 'new', '--expires', '1s');
    await sleep(5000);
    r = child;
  });
  const done = await r;
  assert.equal(done.code, 2, done.stdout + done.stderr);
  assert.match(done.stderr, /^lane pause: the end \S+Z passed while waiting for the lock; nothing was written$/m);
  assert.equal(fs.readFileSync(pauseFile(ctx), 'utf8'), 'old pause');
});

test('lane resume removes a timed pause as before', async () => {
  const ctx = setup();
  assert.equal((await lane(ctx, 'pause', 'upgrade', '--expires', '1h')).code, 0);
  assert.notEqual(readPause(ctx.state), null);
  const r = await lane(ctx, 'resume');
  assert.equal(r.code, 0, r.stderr);
  assert.equal(rawPause(ctx), null);
});

// ---- what stops tests ----

test('a pause in force: lane run --timeout 2s exits 75 and its command did not run', async () => {
  const ctx = setup();
  const dir = repo(ctx);
  assert.equal((await lane(ctx, 'pause', 'upgrade', '--expires', '1h')).code, 0);
  const marker = path.join(ctx.base, 'ran');
  const r = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--timeout', '2s', '--', 'touch', marker], { env: ctx.env, cwd: dir });
  assert.equal(r.code, 75, r.stdout + r.stderr);
  assert.equal(fs.existsSync(marker), false);
});

test('a passed pause: lane run starts and exits 0', async () => {
  const ctx = setup();
  const dir = repo(ctx);
  writePassed(ctx);
  const marker = path.join(ctx.base, 'ran');
  const r = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--timeout', '60s', '--', 'touch', marker], { env: ctx.env, cwd: dir });
  assert.equal(r.code, 0, r.stdout + r.stderr);
  assert.equal(fs.existsSync(marker), true);
});

test('a ticket waiting on a pause starts after its end with no lane resume', async () => {
  const ctx = setup();
  const dir = repo(ctx);
  assert.equal((await lane(ctx, 'pause', 'short', '--expires', '3s')).code, 0);
  const { endsAt } = readPause(ctx.state);
  const marker = path.join(ctx.base, 'ran');
  const r = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--timeout', '90s', '--', 'touch', marker], { env: ctx.env, cwd: dir });
  assert.equal(r.code, 0, r.stdout + r.stderr);
  assert.ok(fs.statSync(marker).mtimeMs >= endsAt - 1000, 'it waited for the end');
  assert.notEqual(rawPause(ctx), null, 'nothing removed the file');
});

test('a passed pause: couldAdmitNow does not answer paused; one in force does', async () => {
  const ctx = setup();
  const cfg = { ...DEFAULT_GLOBAL_CONFIG, schedulerMode: 'shadow', capacity: 10, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1 };
  const memory = () => ({ availableBytes: 64 * GIB, totalBytes: 64 * GIB, macPressure: 'normal', source: 'test' });
  writePassed(ctx);
  assert.notEqual((await couldAdmitNow(ctx.state, cfg, ticket('new'), memory)).reason, 'paused');
  writeInForce(ctx);
  assert.deepEqual(await couldAdmitNow(ctx.state, cfg, ticket('new'), memory), { admit: false, reason: 'paused' });
});

// ---- what shows a pause ----

test('lane status: a passed pause is paused: null and pausedUntil: null; one in force is the reason alone and its end', async () => {
  const ctx = setup();
  writePassed(ctx);
  const passed = await lane(ctx, 'status', '--json', '--no-reconcile');
  assert.equal(passed.code, 0, passed.stderr);
  assert.deepEqual([JSON.parse(passed.stdout).paused, JSON.parse(passed.stdout).pausedUntil], [null, null]);
  assert.match((await lane(ctx, 'status', '--no-reconcile')).stdout, /^pause: not paused$/m);

  const endsAt = writeInForce(ctx, 'upgrade');
  const inForce = JSON.parse((await lane(ctx, 'status', '--json', '--no-reconcile')).stdout);
  assert.deepEqual([inForce.paused, inForce.pausedUntil], ['upgrade', iso(endsAt)]);
  assert.match((await lane(ctx, 'status', '--no-reconcile')).stdout, new RegExp(`^pause: PAUSED — upgrade, until ${iso(endsAt).replace(/\./g, '\\.')}$`, 'm'));

  fs.writeFileSync(pauseFile(ctx), 'plain\n');
  const plain = JSON.parse((await lane(ctx, 'status', '--json', '--no-reconcile')).stdout);
  assert.deepEqual([plain.paused, plain.pausedUntil], ['plain', null]);
});

test('a passed pause: lane undrain gives no "still paused" hint', async () => {
  const ctx = setup();
  writePassed(ctx);
  const r = await lane(ctx, 'undrain');
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.stdout, 'lane undrained\n');
});

test('a passed pause: the manual lane migrate-scheduler is refused as not paused, and says the broker is not paused', async () => {
  const ctx = setup();
  writePassed(ctx);
  const { result, stdout, stderr } = await captured(() => migrateSchedulerCommand({ root: ctx.state, readProcesses: noProcesses }));
  assert.equal(result.exitCode, 1);
  assert.equal(stdout, '');
  assert.equal(stderr, [
    'lane migrate-scheduler: refused: the broker is not paused; run `lane pause "<why>" --expires <iso|duration>` first',
    'lane migrate-scheduler: not migrated; the broker is not paused and the migrating marker is removed',
    '',
  ].join('\n'));
});

test('a timed pause in force: the manual migration names its end, refused or migrated', async () => {
  const ctx = setup();
  const endsAt = writeInForce(ctx);
  writeLease(ctx.state, lease('held'));
  const refused = await captured(() => migrateSchedulerCommand({ root: ctx.state, readProcesses: noProcesses }));
  assert.equal(refused.result.exitCode, 1);
  assert.equal(refused.stdout, '');
  assert.equal(refused.stderr, [
    `lane migrate-scheduler: refused: lease held is ${LEASE_STATE.RUNNING}`,
    `lane migrate-scheduler: not migrated; the broker is still paused until ${iso(endsAt)} and the migrating marker is removed`,
    '',
  ].join('\n'));

  const other = setup();
  const otherEnd = writeInForce(other);
  const migrated = await captured(() => migrateSchedulerCommand({ root: other.state, readProcesses: noProcesses }));
  assert.equal(migrated.result.exitCode, 0, migrated.stderr);
  assert.equal(migrated.stderr, '');
  assert.match(migrated.stdout, new RegExp(`^lane migrate-scheduler: migrated; \\d+ legacy skip file\\(s\\) archived\\. The broker is still paused until ${iso(otherEnd).replace(/\./g, '\\.')}: run \`lane resume\`\\n$`));
});

test('a passed pause: --when-idle on an idle broker pauses with its own text, migrates, and leaves no file', async () => {
  const ctx = setup();
  writePassed(ctx);
  let seen = null;
  const result = await drainMigrateScheduler(ctx.state, { pollMs: 10, timeoutMs: 10_000, readProcesses: noProcesses, afterFence: () => { seen = fs.readFileSync(pauseFile(ctx), 'utf8'); } });
  assert.equal(result.status, 'migrated');
  assert.equal(result.resumed, true);
  assert.equal(seen, drainPauseReason(process.pid));
  assert.equal(rawPause(ctx), null);
});

test('a timed pause in force: --when-idle warns that queued tickets wait for its end or lane resume', async () => {
  const ctx = setup();
  const endsAt = writeInForce(ctx);
  await enqueue(ctx.state, ticket('stuck'));
  const lines = [];
  const result = await drainMigrateScheduler(ctx.state, { pollMs: 20, timeoutMs: 100, readProcesses: noProcesses, log: (line) => lines.push(line) });
  assert.equal(result.status, 'timeout');
  assert.deepEqual(lines.filter((line) => /paused, so queued/.test(line)), [`lane migrate-scheduler: the broker is paused, so queued tickets will not start until its end ${iso(endsAt)} or \`lane resume\`; waiting`]);
});

test('lane hold list: a pause in force has its end; a passed one has no row', async () => {
  const ctx = setup();
  const endsAt = writeInForce(ctx);
  const rows = (now) => holdRows({ home: ctx.home, root: ctx.state, now }).filter((row) => row.kind === 'pause');
  assert.deepEqual(rows(Date.now()), [{ kind: 'pause', source: pauseFile(ctx), reason: 'upgrade', end: iso(endsAt) }]);
  assert.deepEqual(rows(endsAt), []);
  const plain = await lane(ctx, 'hold', 'list');
  assert.match(plain.stdout, /^PAUSED \S+: upgrade \(ends \S+Z\)$/m);
});

// ---- the file ----

test('old files and ends that cannot be read pause with endsAt: null', () => {
  const ctx = setup();
  for (const text of [
    'maintenance',
    'maintenance [until 2020-01-01T00:00:00.000Z]',
    'maintenance [until tomorrow]\0',
    'maintenance [until 2026-99-99T00:00:00.000Z]\0',
    'maintenance [until 2026-12-29T01:00:00Z]\0',
  ]) {
    fs.writeFileSync(pauseFile(ctx), text);
    const pause = readPause(ctx.state);
    assert.equal(pause?.endsAt, null, JSON.stringify(text));
    assert.equal(pause.reason, text.replace('\0', '').trim(), JSON.stringify(text));
  }
  fs.writeFileSync(pauseFile(ctx), '');
  assert.deepEqual(readPause(ctx.state), { reason: 'paused by operator', endsAt: null });
  fs.rmSync(pauseFile(ctx));
  assert.equal(readPause(ctx.state), null);
});

test('the legacy file "maintenance [until 2020-01-01T00:00:00.000Z]" still stops tests and shows in status', async () => {
  const ctx = setup();
  fs.writeFileSync(pauseFile(ctx), 'maintenance [until 2020-01-01T00:00:00.000Z]');
  const status = JSON.parse((await lane(ctx, 'status', '--json', '--no-reconcile')).stdout);
  assert.deepEqual([status.paused, status.pausedUntil], ['maintenance [until 2020-01-01T00:00:00.000Z]', null]);
});

test('a pause file that cannot be read (a folder) pauses', () => {
  const ctx = setup();
  fs.mkdirSync(pauseFile(ctx));
  const pause = readPause(ctx.state);
  assert.equal(pause.endsAt, null);
  assert.match(pause.reason, /^unreadable pause file \(E[A-Z]+\)$/);
});

test('a reason that itself ends in [until <past time>] is paused until the end it was given', async () => {
  const ctx = setup();
  const before = Date.now();
  const r = await lane(ctx, 'pause', 'x [until 2020-01-01T00:00:00.000Z]', '--expires', '1h');
  assert.equal(r.code, 0, r.stderr);
  const pause = readPause(ctx.state);
  assert.equal(pause.reason, 'x [until 2020-01-01T00:00:00.000Z]');
  assert.ok(pause.endsAt >= before + HOUR && pause.endsAt <= Date.now() + HOUR, JSON.stringify(pause));
});

test('parsePause reads what pauseText writes, and no text an older lane pause could write is timed', () => {
  const endsAt = Date.parse('2026-12-29T01:00:00.000Z');
  assert.deepEqual(parsePause(pauseText('upgrade', endsAt)), { reason: 'upgrade', endsAt });
  assert.equal(pauseText('upgrade'), 'upgrade');
  assert.equal(parsePause('upgrade [until 2026-12-29T01:00:00.000Z]').endsAt, null);
  assert.equal(parsePause('upgrade [until 2026-12-29T01:00:00.000Z]\n').endsAt, null);
});

test('only src/pause-file.js reads the pause file', () => {
  const pattern = /(existsSync|readFileSync)\((paths\([^)]*\)|p)\.pause\b/;
  const offenders = [];
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.name.endsWith('.js') && path.relative(SRC, full) !== 'pause-file.js' && pattern.test(fs.readFileSync(full, 'utf8'))) offenders.push(path.relative(SRC, full));
    }
  };
  walk(SRC);
  assert.deepEqual(offenders, []);
});
