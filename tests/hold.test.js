import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { loadEffectiveGlobalConfig, CONFIG_OVERLAY_DIR, DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { holdCommand } from '../src/hold.js';
import { holdProblem, holdsFile, readHolds } from '../src/hold-store.js';
import { parseLength } from '../src/hold-settings.js';
import { paths, withLock } from '../src/state.js';
import { freshEnv, writeGlobalConfig, laneRun } from './helpers.js';
import { recordFsyncs } from './helpers/fsync-recorder.js';

/**
 * PKG-746: `lane hold` and `holds.json`. Every command and config load gets its broker home and state root from `freshEnv()` (the
 * test runner keeps only the state root apart), and its clock from the test. Each test points `HOLD_SETTINGS` at a file of its own,
 * written or not.
 */

const T0 = Date.parse('2026-12-28T20:00:00.000Z');
const HOUR = 3_600_000;
const GB = 1_000_000_000;
const iso = (ms) => new Date(ms).toISOString();

function setup({ settings } = {}) {
  const env = freshEnv();
  const settingsFile = path.join(env.base, 'hold-settings.json');
  if (settings) fs.writeFileSync(settingsFile, JSON.stringify(settings));
  env.env.HOLD_SETTINGS = settingsFile;
  return env;
}

const sink = () => {
  const stream = { text: '', write(chunk) { stream.text += chunk; return true; } };
  return stream;
};

async function hold(env, args, { now = T0, write } = {}) {
  const out = sink();
  const err = sink();
  const { exitCode } = await holdCommand(args, { now, out, err, home: env.home, root: env.state, env: env.env, ...(write ? { write } : {}) });
  return { exitCode, stdout: out.text, stderr: err.text };
}

const set = (name, ...rest) => ['set', name, '--owner', 'fleet-head', '--reason', 'TowerPower check', ...rest];
const effective = (env, now = T0) => loadEffectiveGlobalConfig({ home: env.home, now, readOnly: true });
const listRows = async (env, now = T0) => {
  const r = await hold(env, ['list', '--json'], { now });
  assert.equal(r.exitCode, 0, r.stderr);
  return JSON.parse(r.stdout);
};
const fileHolds = (env) => JSON.parse(fs.readFileSync(holdsFile(env.home), 'utf8')).holds;
const entry = (over = {}) => ({
  limits: { memoryReserveBytes: 6 * GB }, owner: 'fleet-head', reason: 'graphics check', since: iso(T0), end: iso(T0 + HOUR), keep: false, ticket: null, renewals: 0, ...over,
});
const writeHolds = (env, holds) => fs.writeFileSync(holdsFile(env.home), JSON.stringify({ holds }, null, 2));
const writeOverlay = (env, name, body) => {
  fs.mkdirSync(path.join(env.home, CONFIG_OVERLAY_DIR), { recursive: true });
  fs.writeFileSync(path.join(env.home, CONFIG_OVERLAY_DIR, name), JSON.stringify(body));
};

async function setOk(env, args, opts) {
  const r = await hold(env, args, opts);
  assert.equal(r.exitCode, 0, r.stderr);
  return r;
}

test('a memory hold for 1h is in force now and lifts after the hour', async () => {
  const env = setup();
  await setOk(env, set('graphics', '--memory-reserve', '12250000000', '--for', '1h'));
  const during = effective(env, T0 + 1000);
  assert.equal(during.config.memoryReserveBytes, 12250000000);
  assert.equal(during.sources.memoryReserveBytes, 'holds.json: graphics');
  assert.deepEqual(during.expires, { 'holds.json: graphics': iso(T0 + HOUR) });
  assert.ok(during.files.includes('holds.json: graphics'));
  const after = effective(env, T0 + HOUR);
  assert.equal(after.config.memoryReserveBytes, DEFAULT_GLOBAL_CONFIG.memoryReserveBytes);
  assert.equal(after.sources.memoryReserveBytes, 'default');
  assert.deepEqual(after.expired, [{ source: 'holds.json: graphics', expiresAt: iso(T0 + HOUR) }]);
});

for (const [label, args] of [
  ['no end', ['set', 'graphics', '--memory-reserve', '1000', '--owner', 'o', '--reason', 'why']],
  ['no owner', ['set', 'graphics', '--memory-reserve', '1000', '--reason', 'why', '--for', '1h']],
  ['a blank reason', ['set', 'graphics', '--memory-reserve', '1000', '--owner', 'o', '--reason', '   ', '--for', '1h']],
  ['an end in the past', ['set', 'graphics', '--memory-reserve', '1000', '--owner', 'o', '--reason', 'why', '--until', '2026-12-28T19:00:00Z']],
  ['no limit', ['set', 'graphics', '--owner', 'o', '--reason', 'why', '--for', '1h']],
  ['the name ../config', ['set', '../config', '--memory-reserve', '1000', '--owner', 'o', '--reason', 'why', '--for', '1h']],
]) {
  test(`set refuses ${label}: exit 2 and no file`, async () => {
    const env = setup();
    const r = await hold(env, args);
    assert.equal(r.exitCode, 2, r.stderr);
    assert.match(r.stderr, /nothing was written/);
    assert.equal(fs.existsSync(holdsFile(env.home)), false);
    assert.equal(fs.existsSync(path.join(env.base, 'config')), false);
  });
}

test('a name on the settings file\'s standing list still needs an end, and the refusal shows the default length', async () => {
  const env = setup({ settings: { standing: ['graphics'], kinds: { memory: { default: '8h', longest: '7d' } } } });
  const r = await hold(env, ['set', 'graphics', '--memory-reserve', '1000', '--owner', 'o', '--reason', 'why']);
  assert.equal(r.exitCode, 2);
  assert.match(r.stderr, /no end/);
  assert.match(r.stderr, /--for 8h/);
  assert.equal(fs.existsSync(holdsFile(env.home)), false);
});

test('the longest length 7d allows --for 7d and 168h and refuses 169h; with no settings 169h works and says nothing was checked', async () => {
  assert.equal(parseLength('7d'), 7 * 24 * HOUR);
  assert.equal(parseLength('7 d'), null);
  const env = setup({ settings: { kinds: { memory: { default: '8h', longest: '7d' } } } });
  await setOk(env, set('a', '--memory-reserve', '1000', '--for', '7d'));
  const b = await setOk(env, set('b', '--memory-reserve', '1000', '--for', '168h'));
  assert.doesNotMatch(b.stdout, /no longest length/);
  const c = await hold(env, set('c', '--memory-reserve', '1000', '--for', '169h'));
  assert.equal(c.exitCode, 2);
  assert.match(c.stderr, /at most 7d/);
  assert.deepEqual(Object.keys(fileHolds(env)).sort(), ['a', 'b']);
  const bare = setup();
  const r = await setOk(bare, set('c', '--memory-reserve', '1000', '--for', '169h'));
  assert.match(r.stdout, /no longest length was checked/);
});

for (const [label, args] of [
  ['--for 99999999999d', set('g', '--memory-reserve', '1000', '--for', '99999999999d')],
  ['--for 9999999d', set('g', '--memory-reserve', '1000', '--for', '9999999d')],
  ['--memory-reserve ""', set('g', '--memory-reserve', '', '--for', '1h')],
  ['--memory-reserve 0x10', set('g', '--memory-reserve', '0x10', '--for', '1h')],
  ['--reason --keep', ['set', 'g', '--memory-reserve', '1000', '--owner', 'o', '--reason', '--keep', '--for', '1h']],
  ['a fractional --memory-reserve', set('g', '--memory-reserve', '1.5', '--for', '1h')],
  ['--cpu-percent 0', set('g', '--cpu-percent', '0', '--for', '1h')],
  ['a second word', set('g', 'extra', '--memory-reserve', '1000', '--for', '1h')],
  ['an unknown option', set('g', '--memory-reserve', '1000', '--for', '1h', '--forever')],
  ['both --for and --until', set('g', '--memory-reserve', '1000', '--for', '1h', '--until', '2026-12-29T00:00:00Z')],
  ['a blank --ticket', set('g', '--memory-reserve', '1000', '--for', '1h', '--ticket', '  ')],
]) {
  test(`set refuses ${label}: exit 2 and no file`, async () => {
    const env = setup();
    const r = await hold(env, args);
    assert.equal(r.exitCode, 2, r.stderr);
    assert.equal(fs.existsSync(holdsFile(env.home)), false);
  });
}

test('a --keep hold stays in force after its end and is listed overdue, not expired', async () => {
  const env = setup();
  await setOk(env, set('graphics', '--memory-reserve', '12000000000', '--for', '1h', '--keep'));
  const after = effective(env, T0 + 2 * HOUR);
  assert.equal(after.config.memoryReserveBytes, 12 * GB);
  assert.deepEqual(after.expired, []);
  const [row] = await listRows(env, T0 + 2 * HOUR);
  assert.equal(row.overdue, true);
  assert.equal(row.expired, false);
  assert.equal(row.hold.keep, true);
  assert.equal(row.hold.askAt, iso(T0 + HOUR));
});

test('a renewal an hour later needs a new reason, keeps since and counts renewals', async () => {
  const env = setup();
  await setOk(env, set('graphics', '--memory-reserve', '1000', '--for', '2h'));
  const same = await hold(env, set('graphics', '--memory-reserve', '1000', '--for', '2h'), { now: T0 + HOUR });
  assert.equal(same.exitCode, 2);
  assert.equal(fileHolds(env).graphics.renewals, 0);
  await setOk(env, ['set', 'graphics', '--memory-reserve', '2000', '--owner', 'fleet-head', '--reason', 'still checking', '--for', '2h'], { now: T0 + HOUR });
  const renewed = fileHolds(env).graphics;
  assert.equal(renewed.renewals, 1);
  assert.equal(renewed.since, iso(T0));
  assert.equal(renewed.end, iso(T0 + 3 * HOUR));
  assert.equal(renewed.reason, 'still checking');
  assert.deepEqual(renewed.limits, { memoryReserveBytes: 2000 });
});

test('a lifted hold set again with the same reason starts new, and a --keep hold past its end is still a renewal', async () => {
  const env = setup();
  await setOk(env, set('graphics', '--memory-reserve', '12250000000', '--for', '1h'));
  await setOk(env, set('graphics', '--memory-reserve', '12250000000', '--for', '1h'), { now: T0 + HOUR });
  const again = fileHolds(env).graphics;
  assert.deepEqual([again.since, again.end, again.renewals], [iso(T0 + HOUR), iso(T0 + 2 * HOUR), 0]);
  assert.equal(effective(env, T0 + HOUR).config.memoryReserveBytes, 12250000000);
  await setOk(env, set('kept', '--memory-reserve', '1000', '--for', '1h', '--keep'));
  const kept = await hold(env, set('kept', '--memory-reserve', '1000', '--for', '1h', '--keep'), { now: T0 + 2 * HOUR });
  assert.equal(kept.exitCode, 2);
});

test('a hold weaker than config.json changes nothing: 8 GB from config.json beside a 4 GB hold', async () => {
  const env = setup();
  writeGlobalConfig(env.home, { memoryReserveBytes: 8 * GB });
  await setOk(env, set('small', '--memory-reserve', String(4 * GB), '--for', '1h'));
  const cfg = effective(env);
  assert.equal(cfg.config.memoryReserveBytes, 8 * GB);
  assert.equal(cfg.sources.memoryReserveBytes, 'config.json');
});

test('processor holds: a larger percent changes nothing, a smaller one applies, the smallest wins until its end, and a cpu reserve applies', async () => {
  const env = setup();
  await setOk(env, set('p90', '--cpu-percent', '90', '--for', '2h'));
  assert.equal(effective(env).config.cpuAdmissionPercent, 75);
  assert.equal(effective(env).sources.cpuAdmissionPercent, 'default');
  await setOk(env, set('p50', '--cpu-percent', '50', '--for', '2h'));
  assert.equal(effective(env).config.cpuAdmissionPercent, 50);
  assert.equal(effective(env).sources.cpuAdmissionPercent, 'holds.json: p50');
  await setOk(env, set('p40', '--cpu-percent', '40', '--for', '1h'));
  assert.equal(effective(env, T0 + 1000).config.cpuAdmissionPercent, 40);
  assert.equal(effective(env, T0 + HOUR).config.cpuAdmissionPercent, 50);
  assert.equal(effective(env, T0 + HOUR).sources.cpuAdmissionPercent, 'holds.json: p50');
  assert.equal(effective(env).config.cpuReserveCores, 1);
  await setOk(env, set('cores', '--cpu-reserve', '2.5', '--for', '1h'));
  assert.equal(effective(env).config.cpuReserveCores, 2.5);
  assert.equal(effective(env).sources.cpuReserveCores, 'holds.json: cores');
});

test('two holds: the stronger applies, files names both, and the other applies when it is cleared, then config.json when that ends', async () => {
  const env = setup();
  writeGlobalConfig(env.home, { memoryReserveBytes: 1 * GB });
  await setOk(env, set('a', '--memory-reserve', String(12 * GB), '--for', '2h', '--keep'));
  await setOk(env, set('b', '--memory-reserve', String(4 * GB), '--for', '1h'));
  const both = effective(env, T0 + 1000);
  assert.equal(both.config.memoryReserveBytes, 12 * GB);
  assert.equal(both.sources.memoryReserveBytes, 'holds.json: a');
  assert.ok(both.files.includes('holds.json: a') && both.files.includes('holds.json: b'), both.files.join(', '));
  await setOk(env, ['clear', 'a']);
  const onlyB = effective(env, T0 + 1000);
  assert.equal(onlyB.config.memoryReserveBytes, 4 * GB);
  assert.equal(onlyB.sources.memoryReserveBytes, 'holds.json: b');
  const none = effective(env, T0 + HOUR);
  assert.equal(none.config.memoryReserveBytes, 1 * GB);
  assert.equal(none.sources.memoryReserveBytes, 'config.json');
});

test('a bad overlay is dropped by the check before holds apply: 12 GB in force and one fault naming 60-bad.json', async () => {
  const env = setup();
  writeGlobalConfig(env.home, { memoryReserveBytes: 8 * GB });
  writeOverlay(env, '60-bad.json', { memoryReserveBytes: -1 });
  await setOk(env, set('graphics', '--memory-reserve', String(12 * GB), '--for', '1h'));
  const cfg = effective(env);
  assert.equal(cfg.config.memoryReserveBytes, 12 * GB);
  assert.equal(cfg.faults.length, 1, cfg.faults.join('\n'));
  assert.match(cfg.faults[0], /60-bad\.json/);
});

test('two ordinary overlays: the later one still wins, also when it is lower', () => {
  const env = setup();
  writeGlobalConfig(env.home, { memoryReserveBytes: 2 * GB });
  writeOverlay(env, '50-a.json', { memoryReserveBytes: 8 * GB, cpuAdmissionPercent: 40 });
  writeOverlay(env, '70-b.json', { memoryReserveBytes: 3 * GB, cpuAdmissionPercent: 60 });
  const cfg = effective(env);
  assert.equal(cfg.config.memoryReserveBytes, 3 * GB);
  assert.equal(cfg.config.cpuAdmissionPercent, 60);
  assert.equal(cfg.sources.memoryReserveBytes, 'config.d/70-b.json');
});

test('a broken entry is one fault and the others apply; setting another name keeps it, and clear removes it', async () => {
  const env = setup();
  const bad = entry({ limits: { memoryReserveBytes: -1 } });
  writeHolds(env, { bad, good: entry() });
  const cfg = effective(env);
  assert.equal(cfg.config.memoryReserveBytes, 6 * GB);
  assert.equal(cfg.sources.memoryReserveBytes, 'holds.json: good');
  assert.equal(cfg.faults.length, 1);
  assert.match(cfg.faults[0], /holds\.json: hold "bad"/);
  await setOk(env, set('other', '--cpu-percent', '50', '--for', '1h'));
  assert.deepEqual(fileHolds(env).bad, bad);
  assert.deepEqual(fileHolds(env).good, entry());
  await setOk(env, ['clear', 'bad']);
  assert.deepEqual(Object.keys(fileHolds(env)).sort(), ['good', 'other']);
  assert.equal(effective(env).config.memoryReserveBytes, 6 * GB);
  assert.deepEqual(readHolds(env.home).faults, []);
  const unknown = await hold(env, ['clear', 'nobody']);
  assert.equal(unknown.exitCode, 2);
  assert.match(unknown.stderr, /no such hold/);
});

test('holdProblem takes a ticket of null or text, and the list row shows both', async () => {
  assert.equal(holdProblem('g', entry()), null);
  assert.equal(holdProblem('g', entry({ ticket: 'PKG-746' })), null);
  assert.match(holdProblem('g', entry({ ticket: '  ' })), /ticket/);
  assert.match(holdProblem('g', entry({ ticket: 7 })), /ticket/);
  assert.match(holdProblem('g', entry({ end: '2026-12-29' })), /end/);
  assert.match(holdProblem('g', entry({ limits: { memoryReserveBytes: 1, capacity: 2 } })), /unknown limit/);
  const env = setup();
  await setOk(env, set('with', '--memory-reserve', '1000', '--for', '1h', '--ticket', ' PKG-746 '));
  await setOk(env, set('without', '--memory-reserve', '1000', '--for', '1h'));
  const rows = await listRows(env);
  assert.equal(rows.find((row) => row.source === 'holds.json: with').hold.ticket, 'PKG-746');
  assert.equal(rows.find((row) => row.source === 'holds.json: without').hold.ticket, null);
});

test('a holds.json that is not JSON applies no hold, is one fault, is never overwritten and is listed as unreadable', async () => {
  const env = setup();
  writeGlobalConfig(env.home, { memoryReserveBytes: 3 * GB });
  fs.writeFileSync(holdsFile(env.home), '{"holds": {oops');
  const before = fs.readFileSync(holdsFile(env.home));
  const cfg = effective(env);
  assert.equal(cfg.config.memoryReserveBytes, 3 * GB);
  assert.equal(cfg.faults.length, 1);
  assert.ok(cfg.faults[0].includes(holdsFile(env.home)));
  const s = await hold(env, set('graphics', '--memory-reserve', String(12 * GB), '--for', '1h'));
  assert.equal(s.exitCode, 1);
  const c = await hold(env, ['clear', 'graphics']);
  assert.equal(c.exitCode, 1);
  assert.deepEqual(fs.readFileSync(holdsFile(env.home)), before);
  const rows = await listRows(env);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].kind, 'unreadable');
  assert.equal(rows[0].source, holdsFile(env.home));
});

test('list --json shows a lifted hold as expired, the pause, and the row of an overlay a person wrote in config.d', async () => {
  const env = setup();
  writeOverlay(env, '91-graphics-hold.json', { memoryReserveBytes: 5 * GB });
  await setOk(env, set('short', '--memory-reserve', '1000', '--for', '1h'));
  fs.writeFileSync(paths(env.state).pause, 'upgrade\n');
  const rows = await listRows(env, T0 + 2 * HOUR);
  assert.equal(rows.length, 3, JSON.stringify(rows));
  const [held, overlay, pause] = rows;
  assert.deepEqual(held, {
    kind: 'overlay', source: 'holds.json: short', limits: { memoryReserveBytes: 1000 },
    hold: { owner: 'fleet-head', reason: 'TowerPower check', since: iso(T0), keep: false, askAt: null, ticket: null, renewals: 0 },
    end: iso(T0 + HOUR), expired: true, overdue: false,
  });
  assert.deepEqual(overlay, { kind: 'overlay', source: 'config.d/91-graphics-hold.json', limits: { memoryReserveBytes: 5 * GB }, hold: null, end: null, expired: false, overdue: false });
  assert.deepEqual(pause, { kind: 'pause', source: paths(env.state).pause, reason: 'upgrade', end: null });
});

test('hold list distinguishes overridden overlay limits from those in force', async () => {
  const env = setup();
  writeOverlay(env, '10-shadowed.json', { capacity: -1 });
  writeOverlay(env, '20-mixed.json', { capacity: 2, cpuReserveCores: 1 });
  writeOverlay(env, '30-winner.json', { capacity: 4, expiresAt: iso(T0 + HOUR) });

  const rows = await listRows(env);
  assert.deepEqual(rows.map(({ source, limits, overriddenLimits }) => [source, limits, overriddenLimits]), [
    ['config.d/10-shadowed.json', {}, { capacity: -1 }],
    ['config.d/20-mixed.json', { cpuReserveCores: 1 }, { capacity: 2 }],
    ['config.d/30-winner.json', { capacity: 4 }, undefined],
  ]);
  const plain = await hold(env, ['list']);
  assert.deepEqual(plain, {
    exitCode: 0,
    stdout: [
      'config.d/10-shadowed.json {"capacity":-1} overridden, no end; written by hand',
      'config.d/20-mixed.json {"cpuReserveCores":1} in force, {"capacity":2} overridden, no end; written by hand',
      `config.d/30-winner.json {"capacity":4} in force, ends ${iso(T0 + HOUR)}; written by hand`,
      '',
    ].join('\n'),
    stderr: '',
  });

  const [, mixed, expired] = await listRows(env, T0 + HOUR);
  assert.deepEqual(mixed.limits, { cpuReserveCores: 1, capacity: 2 });
  assert.equal(mixed.overriddenLimits, undefined);
  assert.equal(expired.expired, true);
});

for (const [description, name, config] of [
  ['bosun limits', '50-bosun.json', { capacity: 1 }],
  ['unrelated overlays', '90-nice.json', { laneNice: 5 }],
]) {
  test(`hold list omits ${description} before and after expiry`, async () => {
    const env = setup();
    writeOverlay(env, name, { ...config, expiresAt: iso(T0 + HOUR) });
    for (const now of [T0, T0 + HOUR]) {
      assert.deepEqual(await listRows(env, now), []);
      assert.deepEqual(await hold(env, ['list'], { now }), { exitCode: 0, stdout: 'no holds\n', stderr: '' });
    }
  });
}

test('hold list reports overlay limits as unreadable when the effective config fails', async () => {
  const env = setup();
  fs.writeFileSync(path.join(env.home, 'config.json'), '{');
  writeOverlay(env, '90-invalid.json', { memoryReserveBytes: -1 });
  const rows = await listRows(env);
  assert.deepEqual(rows.map(({ kind, source }) => [kind, path.basename(source)]), [
    ['unreadable', 'config.json'],
    ['unreadable', '90-invalid.json'],
  ]);
  const plain = await hold(env, ['list']);
  assert.equal(plain.exitCode, 0, plain.stderr);
  assert.match(plain.stdout, /^UNREADABLE .*90-invalid\.json: limits could not be verified/m);
  assert.doesNotMatch(plain.stdout, /in force/);
});

test('PKG-756: an expired, an unreadable and a -1 overlay beside a good one each keep their own row, and the config does not change', async () => {
  const env = setup();
  writeOverlay(env, '10-good.json', { cpuReserveCores: 2, expiresAt: iso(T0 + HOUR) });
  writeOverlay(env, '20-gone.json', { capacity: 1, expiresAt: iso(T0 - HOUR) });
  writeOverlay(env, '30-bad.json', { memoryReserveBytes: -1 });
  writeOverlay(env, '40-other.json', { laneNice: 5 });
  const unreadable = path.join(env.home, CONFIG_OVERLAY_DIR, '50-folder.json');
  fs.mkdirSync(unreadable);
  const before = effective(env);
  const rows = await listRows(env);
  assert.deepEqual(effective(env), before);
  assert.deepEqual(rows.find((row) => row.source === 'config.d/10-good.json'), { kind: 'overlay', source: 'config.d/10-good.json', limits: { cpuReserveCores: 2 }, hold: null, end: iso(T0 + HOUR), expired: false, overdue: false });
  assert.deepEqual(rows.find((row) => row.source === 'config.d/20-gone.json'), { kind: 'overlay', source: 'config.d/20-gone.json', limits: null, hold: null, end: iso(T0 - HOUR), expired: true, overdue: false });
  const bad = rows.find((row) => row.source.endsWith('30-bad.json'));
  assert.equal(bad.kind, 'unreadable', JSON.stringify(rows));
  assert.match(bad.error, /memoryReserveBytes/);
  const folder = rows.find((row) => row.source === unreadable);
  assert.equal(folder.kind, 'unreadable', JSON.stringify(rows));
  assert.equal(rows.some((row) => row.source.includes('40-other')), false, 'an overlay that keeps no room free is no hold');
  assert.equal(rows.length, 4, JSON.stringify(rows));

  const plain = await hold(env, ['list']);
  assert.equal(plain.exitCode, 0, plain.stderr);
  assert.match(plain.stdout, /^config\.d\/10-good\.json \{"cpuReserveCores":2\} in force, ends \S+Z; written by hand$/m);
  assert.match(plain.stdout, /^config\.d\/20-gone\.json \(limits not read\) lifted, ends \S+Z; written by hand$/m);
  assert.match(plain.stdout, /^UNREADABLE \S+30-bad\.json: /m);
});

test('PKG-756: a config.d that cannot be read is one unreadable row, and plain list shows a timed pause with its end', async () => {
  const env = setup();
  fs.writeFileSync(path.join(env.home, CONFIG_OVERLAY_DIR), 'not a folder');
  fs.writeFileSync(paths(env.state).pause, `upgrade [until ${iso(T0 + HOUR)}]\0`);
  const rows = await listRows(env);
  assert.deepEqual(rows.map((row) => [row.kind, row.end ?? null]), [['pause', iso(T0 + HOUR)]], 'a file in place of the folder is read as no overlays, as the config does');
  fs.rmSync(path.join(env.home, CONFIG_OVERLAY_DIR));
  fs.mkdirSync(path.join(env.home, CONFIG_OVERLAY_DIR), { mode: 0o000 });
  try {
    const locked = await listRows(env);
    if (process.getuid?.() !== 0) assert.deepEqual(locked.map((row) => row.kind), ['unreadable', 'pause'], JSON.stringify(locked));
  } finally {
    fs.chmodSync(path.join(env.home, CONFIG_OVERLAY_DIR), 0o755);
  }
  const plain = await hold(env, ['list']);
  assert.equal(plain.exitCode, 0, plain.stderr);
  assert.match(plain.stdout, new RegExp(`^PAUSED \\S+: upgrade \\(ends ${iso(T0 + HOUR).replace(/\./g, '\\.')}\\)$`, 'm'));
  assert.deepEqual(await listRows(env, T0 + 2 * HOUR), [], 'a passed pause has no row');
});

test('set syncs holds.json before the rename and its folder after it', async () => {
  const env = setup();
  const file = holdsFile(env.home);
  const rec = recordFsyncs();
  try {
    await setOk(env, set('graphics', '--memory-reserve', '1000', '--for', '1h'));
  } finally {
    rec.stop();
  }
  const renamed = rec.indexOf('rename', file);
  assert.ok(renamed >= 0, JSON.stringify(rec.events));
  assert.ok(rec.events.slice(0, renamed).some((e) => e.op === 'fsync' && e.path && path.dirname(e.path) === env.home && path.basename(e.path).startsWith('.tmp-')), JSON.stringify(rec.events));
  assert.ok(rec.events.slice(renamed + 1).some((e) => e.op === 'fsync' && e.path === env.home), JSON.stringify(rec.events));
});

test('a write that throws exits 1 and says the change may be in force', async () => {
  const env = setup();
  const r = await hold(env, set('graphics', '--memory-reserve', '1000', '--for', '1h'), {
    write: () => {
      throw Object.assign(new Error('no space left on device'), { code: 'ENOSPC' });
    },
  });
  assert.equal(r.exitCode, 1);
  assert.match(r.stderr, /may be in force/);
  assert.match(r.stderr, /lane hold list/);
  assert.doesNotMatch(r.stderr, /nothing was (changed|written)/);
});

test('set refuses while config.json is not JSON, naming it; clear still works', async () => {
  const env = setup();
  await setOk(env, set('a', '--memory-reserve', '1000', '--for', '1h'));
  const configFile = path.join(env.home, 'config.json');
  fs.writeFileSync(configFile, '{oops');
  const r = await hold(env, set('b', '--memory-reserve', '1000', '--for', '1h'));
  assert.equal(r.exitCode, 1);
  assert.ok(r.stderr.includes(configFile), r.stderr);
  assert.deepEqual(Object.keys(fileHolds(env)), ['a']);
  await setOk(env, ['clear', 'a']);
  assert.deepEqual(fileHolds(env), {});
});

test('set refuses, with no file, a broken classes block and a config.json that fails its own check under an overlay', async () => {
  const classes = setup();
  writeGlobalConfig(classes.home, { classes: { mode: 'bogus' } });
  const c = await hold(classes, set('graphics', '--memory-reserve', '1000', '--for', '1h'));
  assert.equal(c.exitCode, 1);
  assert.match(c.stderr, /classes/);
  assert.equal(fs.existsSync(holdsFile(classes.home)), false);
  const hidden = setup();
  writeGlobalConfig(hidden.home, { memoryReserveBytes: -1 });
  writeOverlay(hidden, '50-fix.json', { memoryReserveBytes: 4 * GB });
  assert.equal(effective(hidden).config.memoryReserveBytes, 4 * GB);
  const h = await hold(hidden, set('graphics', '--memory-reserve', String(12 * GB), '--for', '1h'));
  assert.equal(h.exitCode, 1);
  assert.match(h.stderr, /memoryReserveBytes/);
  assert.equal(fs.existsSync(holdsFile(hidden.home)), false);
});

test('a started lane hold set that cannot take the lock in time exits 1 and writes nothing', async () => {
  const env = setup();
  const r = await withLock(env.state, () => laneRun(['hold', ...set('graphics', '--memory-reserve', '1000', '--for', '1h')], {
    env: { ...env.env, LANE_BROKER_TEST_LOCK_TIMEOUT_MS: '300' },
  }));
  assert.equal(r.code, 1, r.stderr);
  assert.match(r.stderr, /lock/);
  assert.equal(fs.existsSync(holdsFile(env.home)), false);
});

test('a hold written while set waits for the lock is not lost', async () => {
  const env = setup();
  let pending;
  await withLock(env.state, async () => {
    pending = hold(env, set('b', '--memory-reserve', '3000', '--for', '1h'));
    // holdCommand runs with no await until the wait for this lock, so it is waiting now and has written nothing.
    let settled = false;
    pending.then(() => {
      settled = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(settled, false);
    assert.equal(fs.existsSync(holdsFile(env.home)), false);
    writeHolds(env, { a: entry() });
  });
  const r = await pending;
  assert.equal(r.exitCode, 0, r.stderr);
  assert.deepEqual(Object.keys(fileHolds(env)).sort(), ['a', 'b']);
  assert.deepEqual(fileHolds(env).a, entry());
});
