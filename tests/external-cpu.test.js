import test from 'node:test';
import fs from 'node:fs';
import assert from 'node:assert/strict';
import { freshEnv, writeGlobalConfig } from './helpers.js';
import { topExternalCpu, readCommands, windowExternalCores, recordExternalDenial, programOf, describeProcesses } from '../src/external-cpu.js';
import { sampleHostCpu } from '../src/cpu.js';
import { enqueue, tryStart } from '../src/scheduler.js';
import { collectStatus, renderStatusText } from '../src/status.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { writeLease, removeLease, LEASE_STATE } from '../src/lease.js';
import { bootId, paths, atomicWriteJson } from '../src/state.js';

// BRAIN-463: name the process trees burning CPU outside any lease.

const row = (pid, ppid, deltaSec, pgid = pid) => ({ pid, ppid, pgid, nice: 0, token: `t${pid}`, deltaSec });
const COMMANDS = new Map([
  [100, '-zsh'],
  [101, 'xargs -P4 -n1 node --test'],
  [102, 'timeout 600 node --test'],
  [103, 'node --test src/'],
  [104, 'node --test worker'],
  [105, 'node --test worker'],
  [106, 'node --test worker'],
  [107, 'node --test worker'],
  [500, 'lane run -- npm test'],
  [501, 'node vitest'],
  [900, 'cc1plus big.cc'],
]);
const readCmds = (pids) => new Map(pids.filter((p) => COMMANDS.has(p)).map((p) => [p, COMMANDS.get(p)]));
const describe = (rows) => new Map(rows.filter((r) => r.pid === 101).map((r) => [r.pid, { program: 'xargs', cwd: '/work/tree' }]));

/** The incident: zsh -> xargs -> timeout -> node --test with 4 workers at ~100% each, 1s window. */
const incidentRows = () => [row(1, 0, 0), row(100, 1, 0), row(101, 100, 0), row(102, 101, 0), row(103, 102, 0.1), row(104, 103, 1), row(105, 103, 1), row(106, 103, 1), row(107, 103, 1)];
const procWindow = (rows) => ({ rows, windowMs: 1000 });

test('an unlaned 4-worker tree is one entry: summed cores, topmost non-shell ancestor, its description', () => {
  const top = topExternalCpu({ procWindow: procWindow(incidentRows()), readCmds, describe });
  assert.deepEqual(top, [{ pid: 101, cores: 4.1, program: 'xargs', cwd: '/work/tree' }]);
});

test('lease-owned processes are excluded, however much CPU they burn', () => {
  const rows = [...incidentRows(), row(500, 1, 0, 500), row(501, 500, 3, 500)];
  const lease = { id: 'lease-1', childPgid: 500, supervisorPid: 499, descendants: [] };
  const top = topExternalCpu({ procWindow: procWindow(rows), heldLeases: [lease], readCmds, describe, readMarkers: () => new Map() });
  assert.deepEqual(top.map((t) => t.pid), [101]);
  assert.ok(!top.some((t) => t.pid === 500 || t.pid === 501));
});

test('a lease whose tree is not known yet makes the answer null, not a guess', () => {
  const lease = { id: 'lease-1', childPgid: null };
  assert.equal(topExternalCpu({ procWindow: procWindow(incidentRows()), heldLeases: [lease], readCmds, describe }), null);
});

test('ranks by cores, caps at the limit, skips kernel threads and this process', () => {
  const rows = [row(2, 0, 9), row(3, 2, 9), row(1, 0, 0), row(900, 1, 2), row(77, 1, 5), row(104, 1, 1), row(105, 1, 0.5)];
  const top = topExternalCpu({ procWindow: procWindow(rows), readCmds, describe, selfPid: 77, limit: 2 });
  assert.deepEqual(top.map((t) => [t.pid, t.cores]), [[900, 2], [104, 1]]);
});

test('readCommands: macOS path parses one ps listing', () => {
  const exec = (cmd, args) => (args.includes('-p') ? ' 101 xargs -P4\n 103 node --test\n' : '');
  assert.deepEqual([...readCommands([101, 103], { platform: 'darwin', exec })], [[101, 'xargs -P4'], [103, 'node --test']]);
});

// ---- PKG-769: who it is, never a command line ----

const SECRET = 'abc123';

test('programOf never returns an argument', () => {
  const cases = [
    { exe: 'npm', args: ['npm', 'exec', 'x', `TOKEN=${SECRET}`] },
    { exe: 'node', args: ['node', 'server', '--token', `${SECRET}.js`] },
    { exe: 'node', args: ['node', `--token=${SECRET}`, '/x/run.mjs'] },
    { exe: 'node', args: [`TOKEN=${SECRET}`, 'server'] },
    { exe: 'python3', args: ['python3', '-c', `print("${SECRET}")`] },
    { exe: 'curl', args: ['curl', '-H', SECRET] },
    { exe: 'node' },
  ];
  for (const c of cases) {
    const got = programOf(c);
    assert.ok(!String(got).includes(SECRET), `${JSON.stringify(c)} gave ${got}`);
    assert.equal(got, c.exe, `${JSON.stringify(c)} names the executable alone`);
  }
  assert.equal(programOf({}), undefined, 'no executable read: no program');
});

test('programOf names the script right after the interpreter', () => {
  assert.equal(programOf({ exe: 'node', args: ['node', '/x/vitest.mjs', 'run'] }), 'node vitest.mjs');
  assert.equal(programOf({ exe: '/usr/bin/python3.12', args: ['python3', 'tools/build.py'] }), 'python3.12 build.py');
  assert.equal(programOf({ exe: 'cc1plus', args: ['cc1plus', 'big.sh'] }), 'cc1plus', 'not an interpreter: no script');
  assert.equal(programOf({ exe: 'x'.repeat(60) }).length, 40);
});

const MAC_PS = ' 4711 Mon Dec  7 09:21:17 2026 tester           node\n';
const SAMPLED_MAC = 'Mon Dec 7 09:21:17 2026';

test('macOS: no script name', () => {
  const calls = [];
  const exec = (cmd, args, options) => {
    calls.push({ cmd, args, options });
    return MAC_PS;
  };
  const got = describeProcesses([{ pid: 4711, token: SAMPLED_MAC }], { platform: 'darwin', exec });
  assert.deepEqual(got.get(4711), { program: 'node', user: 'tester', startedAt: '2026-12-07T09:21:17.000Z' });
  assert.equal(calls.length, 1);
  const format = calls[0].args[calls[0].args.indexOf('-o') + 1];
  assert.doesNotMatch(format, /command|args/);
  assert.equal(calls[0].options.env.TZ, 'UTC0');
});

/** A /proc stand-in: `files` for readFileSync, `links` for readlinkSync; anything else is unreadable. */
function fakeProc({ files = {}, links = {} }) {
  const gone = () => Object.assign(new Error('EACCES'), { code: 'EACCES' });
  return {
    readFileSync: (p) => {
      if (!(p in files)) throw gone();
      return files[p];
    },
    readlinkSync: (p) => {
      if (!(p in links)) throw gone();
      return links[p];
    },
  };
}
const statText = (pid, ticks) => `${pid} (node) S 1 ${pid} ${pid} 0 -1 0 0 0 0 0 10 5 0 0 20 0 1 0 ${ticks} 0 0`;
const linuxProc = (pid, cmdline, ticks = 4711) =>
  fakeProc({ files: { [`/proc/${pid}/cmdline`]: cmdline, [`/proc/${pid}/stat`]: statText(pid, ticks) }, links: { [`/proc/${pid}/exe`]: '/usr/bin/node', [`/proc/${pid}/cwd`]: '/work/tree' } });
const LINUX_PS = (pid) => ` ${pid} Mon Dec  7 09:21:17 2026 tester\n`;

test('Linux: one argument with a space gives no script', () => {
  const fsApi = linuxProc(300, `node\0/work/${SECRET}.js notes\0`);
  const got = describeProcesses([{ pid: 300, token: '4711' }], { platform: 'linux', exec: () => LINUX_PS(300), fsApi });
  assert.deepEqual(got.get(300), { program: 'node', user: 'tester', startedAt: '2026-12-07T09:21:17.000Z', cwd: '/work/tree' });
  assert.ok(!JSON.stringify([...got]).includes(SECRET));
  const script = describeProcesses([{ pid: 300, token: '4711' }], { platform: 'linux', exec: () => LINUX_PS(300), fsApi: linuxProc(300, 'node\0/x/vitest.mjs\0run\0') });
  assert.equal(script.get(300).program, 'node vitest.mjs', 'control: real arguments name the script');
});

test('a process number with a new owner gets no name', () => {
  const fsApi = linuxProc(300, 'node\0/x/vitest.mjs\0');
  const linux = (token) => describeProcesses([{ pid: 300, token }], { platform: 'linux', exec: () => LINUX_PS(300), fsApi });
  assert.equal(linux('4711').get(300)?.program, 'node vitest.mjs');
  assert.equal(linux('4712').has(300), false);
  const mac = (token) => describeProcesses([{ pid: 4711, token }], { platform: 'darwin', exec: () => MAC_PS });
  assert.equal(mac(SAMPLED_MAC).get(4711)?.program, 'node');
  assert.equal(mac('Mon Dec 7 09:21:18 2026').has(4711), false);
});

test('account and start come from ps', () => {
  const prev = process.env.TZ;
  process.env.TZ = 'America/Los_Angeles';
  try {
    const mac = describeProcesses([{ pid: 4711, token: SAMPLED_MAC }], { platform: 'darwin', exec: () => MAC_PS });
    assert.equal(mac.get(4711).startedAt, '2026-12-07T09:21:17.000Z');
    const linux = describeProcesses([{ pid: 300, token: '4711' }], { platform: 'linux', exec: () => LINUX_PS(300), fsApi: linuxProc(300, 'node\0') });
    assert.equal(linux.get(300).startedAt, '2026-12-07T09:21:17.000Z');
    assert.equal(linux.get(300).user, 'tester');
  } finally {
    if (prev === undefined) delete process.env.TZ;
    else process.env.TZ = prev;
  }
});

test('a failed ps keeps the row', () => {
  const fail = () => {
    throw new Error('ps timed out');
  };
  const fsApi = linuxProc(101, 'node\0/x/vitest.mjs\0', 't101');
  const top = topExternalCpu({ procWindow: procWindow(incidentRows()), readCmds, describe: (rows) => describeProcesses(rows, { platform: 'linux', exec: fail, fsApi }) });
  assert.deepEqual(top, [{ pid: 101, cores: 4.1, program: 'node vitest.mjs', cwd: '/work/tree' }]);
  assert.equal(describeProcesses([{ pid: 4711, token: SAMPLED_MAC }], { platform: 'darwin', exec: fail }).size, 0);
  const unreadable = describeProcesses([{ pid: 300, token: '4711' }], { platform: 'linux', exec: () => LINUX_PS(300), fsApi: fakeProc({ files: { '/proc/300/stat': statText(300, 4711) } }) });
  assert.deepEqual(unreadable.get(300), { user: 'tester', startedAt: '2026-12-07T09:21:17.000Z' }, 'another account: program and folder left out, the rest stays');
});

test('only the rows shown are described', () => {
  const rows = [row(1, 0, 0), ...[901, 902, 903, 904, 905, 906, 907].map((pid, i) => row(pid, 1, 1 + i))];
  const calls = [];
  const top = topExternalCpu({
    procWindow: procWindow(rows),
    readCmds,
    describe: (shown) => {
      calls.push(shown);
      return new Map(shown.map((r) => [r.pid, { user: 'tester' }]));
    },
  });
  assert.equal(calls.length, 1);
  assert.equal(calls[0].length, 5);
  assert.deepEqual(calls[0].map((r) => r.pid), top.map((t) => t.pid));
  assert.deepEqual(calls[0].map((r) => r.token), top.map((t) => `t${t.pid}`), 'the sampled rows, with their tokens');
  assert.ok(top.every((t) => t.user === 'tester'));
});

// ---- starvation record and status ----

const GIB = 1024 ** 3;
const cfg = { ...DEFAULT_GLOBAL_CONFIG, schedulerMode: 'active', capacity: 10, maxLaneWeight: 5, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, cpuAdmissionPercent: 100, cpuReserveCores: 1, admissionCooldownMs: 0, resourceIdleOvershootCores: 0 };
const sampler = (hostBusyCores) => () => ({ hostBusyCores, cores: 10, stale: false, sampledAt: Date.now() });
const memory = () => ({ availableBytes: 64 * GIB, totalBytes: 64 * GIB, macPressure: 'normal', source: 'test' });
const ticket = (id, weight = 1) => ({ id, key: `r:${id}`, weight, cwd: process.cwd(), cmd: ['true'], supervisorPid: process.pid, supervisorStart: null, logPath: '/dev/null', resultPath: '/dev/null' });
const poll = (state, t, ext) => tryStart(state, t, cfg, undefined, sampler(ext), undefined, memory);
const starvedFile = (state) => paths(state).externalStarved;

async function withEnv(home, state, fn) {
  writeGlobalConfig(home, { version: 1, capacity: 10, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1 });
  const prev = { h: process.env.LANE_BROKER_HOME, s: process.env.LANE_BROKER_STATE };
  process.env.LANE_BROKER_HOME = home;
  process.env.LANE_BROKER_STATE = state;
  try {
    return await fn();
  } finally {
    process.env.LANE_BROKER_HOME = prev.h;
    process.env.LANE_BROKER_STATE = prev.s;
  }
}

test('starved-since is set by a high-external projected-over-budget denial, persists, and clears on admit', async () => {
  const { home, state } = freshEnv();
  const head = ticket('head', 4);
  await enqueue(state, head);
  assert.equal((await poll(state, head, 7)).reason, 'cpu-admission'); // 7 + 4 > 9, external 7 >= 25% of 9
  const first = JSON.parse(fs.readFileSync(starvedFile(state), 'utf8'));
  await new Promise((r) => setTimeout(r, 20));
  await poll(state, head, 7);
  const second = JSON.parse(fs.readFileSync(starvedFile(state), 'utf8'));
  assert.deepEqual(second, first, 'a denial inside one sample interval does not rewrite the record');
  atomicWriteJson(starvedFile(state), { ...first, lastAt: first.lastAt - cfg.sampleMs - 1 });
  await poll(state, head, 7);
  const third = JSON.parse(fs.readFileSync(starvedFile(state), 'utf8'));
  assert.equal(third.since, first.since, 'the start of the episode survives later denials');
  assert.ok(third.lastAt > first.lastAt - 1, 'an older record is refreshed');

  await withEnv(home, state, async () => {
    const a = await collectStatus();
    assert.ok(a.externalCpu.starvedSinceMs >= 0);
    await new Promise((r) => setTimeout(r, 20));
    const b = await collectStatus();
    assert.ok(b.externalCpu.starvedSinceMs > a.externalCpu.starvedSinceMs, 'persists across status calls');
    assert.match(renderStatusText(b), /admission starved by external CPU for/);
  });

  const admitted = await poll(state, head, 0);
  assert.equal(admitted.started, true);
  await withEnv(home, state, async () => assert.equal((await collectStatus()).externalCpu.starvedSinceMs, null));
  removeLease(state, head.id);
});

test('a denial by our own CPU cap (PKG-697) is judged by the measured outside load', () => {
  const { state } = freshEnv();
  const denial = { externalBusy: 4, budget: 16 };
  recordExternalDenial(state, DEFAULT_GLOBAL_CONFIG, { ...denial, measuredExternal: 0 }, Date.now());
  assert.equal(fs.existsSync(starvedFile(state)), false);
  recordExternalDenial(state, DEFAULT_GLOBAL_CONFIG, { ...denial, measuredExternal: 4 }, Date.now());
  assert.equal(fs.existsSync(starvedFile(state)), true);
});

test('a denial caused by the lanes themselves (low external busy) does not start, and ends, the starved state', async () => {
  const { state } = freshEnv();
  const head = ticket('head', 4);
  await enqueue(state, head);
  await poll(state, head, 7);
  atomicWriteJson(starvedFile(state), { since: 1, lastAt: Date.now(), externalBusy: 7, budget: 9 });
  writeLease(state, { id: 'held', key: 'held:x', bootId: bootId(), supervisorPid: process.pid, supervisorStart: null, childPgid: null, heartbeatAt: Date.now(), weight: 6, resources: { cpuCores: 6 }, state: LEASE_STATE.RUNNING });
  assert.equal((await poll(state, head, 1)).reason, 'cpu-admission'); // 1 + 6 + 4 > 9, external 1 < 25% of 9
  assert.equal(fs.existsSync(starvedFile(state)), false);
});

test('a starved record that stopped being refreshed is not reported', async () => {
  const { home, state } = freshEnv();
  atomicWriteJson(starvedFile(state), { since: Date.now() - 3_600_000, lastAt: Date.now() - 3_000_000, externalBusy: 7, budget: 9 });
  await withEnv(home, state, async () => assert.equal((await collectStatus()).externalCpu.starvedSinceMs, null));
});

const writeTwoTreeSample = (state) =>
  atomicWriteJson(paths(state).cpuSample, {
    at: Date.now(),
    cpus: [],
    lastValid: { hostBusyCores: 12, cores: 10, at: Date.now(), procWindow: { rows: [row(1, 0, 0), row(4242, 1, 6), row(4243, 4242, 6), row(4250, 1, 2)], windowMs: 1000 } },
  });

test('status --json shape: externalCpu {busyCores, top[{pid,cores,program?,user?,startedAt?,cwd?}], starvedSinceMs} and the text block', async () => {
  const { home, state } = freshEnv();
  writeTwoTreeSample(state);
  const startedAt = '2026-12-07T09:21:17.000Z';
  const describeExternal = () => new Map([[4242, { program: 'node vitest.mjs', user: 'tester', startedAt, cwd: '/work/tree' }], [4250, { user: 'tester' }]]);
  await withEnv(home, state, async () => {
    const status = await collectStatus({ describeExternal });
    const json = JSON.stringify(status, null, 2);
    const ex = JSON.parse(json).externalCpu;
    assert.equal(ex.busyCores, 12);
    assert.equal(ex.starvedSinceMs, null);
    assert.deepEqual(ex.top, [
      { pid: 4242, cores: 12, program: 'node vitest.mjs', user: 'tester', startedAt, cwd: '/work/tree' },
      { pid: 4250, cores: 2, user: 'tester' },
    ]);
    assert.ok(!json.includes('"cmd"'), 'no command line field');
    const block = json.slice(json.indexOf('"externalCpu"'));
    assert.ok(block.indexOf('"busyCores"') < block.indexOf('"top"'), 'busyCores is written before top (zirkbot reads it up to the first })');
    const text = renderStatusText(status);
    assert.match(text, /external CPU: 12\.00 busy cores outside any lease, top process trees:/);
    assert.match(text, /\n {2}12\.00 cores {2}pid 4242 {2}node vitest\.mjs {2}\(tester, since (\d{4}-\d\d-\d\d )?\d\d:\d\d, cwd \/work\/tree\)\n/);
    assert.match(text, /\n {2}2\.00 cores {2}pid 4250 {2}\(tester\)\n/, 'an unknown part is left out');
    const externalLines = text.split('\n').filter((l) => /pid 42(42|50)/.test(l));
    assert.equal(externalLines.length, 2);
    for (const l of externalLines) assert.doesNotMatch(l, /unknown|undefined|null|\?/);
    assert.doesNotMatch(text, /starved/);
  });
});

test('external process metadata stays on one terminal line', () => {
  const text = renderStatusText({
    used: 0, capacity: 1, loadGate: {}, queued: [], running: [],
    externalCpu: {
      busyCores: 2,
      top: [{
        pid: 4242, cores: 2,
        program: programOf({ exe: '/usr/bin/worker\n\x1b[2Jfake' }),
        user: 'test\x9ber',
        cwd: '/work\r/tree\u2028name',
      }],
    },
  });
  assert.match(text, /\n {2}2\.00 cores {2}pid 4242 {2}worker {2}\[2Jfake {2}\(test er, cwd \/work \/tree name\)\n/);
});

test('a caller that did not ask gets numbers only', async () => {
  const { home, state } = freshEnv();
  writeTwoTreeSample(state);
  await withEnv(home, state, async () => {
    const { top } = (await collectStatus()).externalCpu;
    assert.deepEqual(top, [
      { pid: 4242, cores: 12 },
      { pid: 4250, cores: 2 },
    ]);
  });
});

test('niceMin=0: the admission sampler never reads the process table', () => {
  const { state } = freshEnv();
  let reads = 0;
  const cpus = (user, idle) => Array.from({ length: 4 }, () => ({ model: 't', speed: 0, times: { user, nice: 0, sys: 0, idle, irq: 0 } }));
  const readProcs = () => {
    reads += 1;
    return [];
  };
  sampleHostCpu(state, cpus(0, 0), { preemptible: { laneNice: 0, niceMin: 0, heldLeases: [] }, readProcs });
  sampleHostCpu(state, cpus(50, 50), { preemptible: { laneNice: 0, niceMin: 0, heldLeases: [] }, readProcs });
  assert.equal(reads, 0);
  sampleHostCpu(state, cpus(90, 90), { preemptible: { laneNice: 0, niceMin: 1, heldLeases: [] }, readProcs });
  assert.equal(reads, 1, 'control: with discounting on the table is read');
});

test('a stale stored window is not shown as current: status measures afresh only when asked', async () => {
  const { home, state } = freshEnv();
  const old = Date.now() - 600_000;
  atomicWriteJson(paths(state).cpuSample, { at: old, cpus: [], lastValid: { hostBusyCores: 12, cores: 10, at: old, procWindow: { rows: [row(1, 0, 0), row(4242, 1, 12)], windowMs: 1000 } } });
  const fresh = { rows: [row(1, 0, 0), row(7777, 1, 3)], windowMs: 1000 };
  await withEnv(home, state, async () => {
    const quiet = await collectStatus();
    assert.deepEqual(quiet.externalCpu.top, [], 'programmatic callers (remote-probe) never scan, and never see the old window');
    assert.equal(quiet.externalCpu.busyCores, null);
    const asked = await collectStatus({ scanExternal: true, scan: async () => fresh });
    assert.deepEqual(asked.externalCpu.top.map((t) => t.pid), [7777]);
    assert.equal(asked.externalCpu.busyCores, 3);
  });
});

test('status external busy matches admission: 8 busy cores, all preemptible, share 0.8 -> 1.6', async () => {
  const { home, state } = freshEnv();
  atomicWriteJson(paths(state).cpuSample, { at: Date.now(), cpus: [], lastValid: { hostBusyCores: 8, preemptibleBusyCores: 8, cores: 10, at: Date.now(), procWindow: { rows: [row(1, 0, 0), row(4242, 1, 8)], windowMs: 1000 } } });
  await withEnv(home, state, async () => {
    const status = await collectStatus();
    assert.ok(Math.abs(status.externalCpu.busyCores - 1.6) < 1e-9, `got ${status.externalCpu.busyCores}`);
  });
});

test('fallback scan applies the preemptible discount: 8 cores at nice 10, share 0.8 -> 1.6', () => {
  const rows = [row(1, 0, 0), { ...row(4242, 1, 8), nice: 10 }];
  const got = windowExternalCores({ rows, windowMs: 1000 }, [], { ...DEFAULT_GLOBAL_CONFIG, laneNice: 0, preemptibleNiceMin: 1, preemptibleShare: 0.8 });
  assert.ok(Math.abs(got - 1.6) < 1e-9, `got ${got}`);
  const peer = windowExternalCores({ rows: [row(1, 0, 0), row(4242, 1, 8)], windowMs: 1000 }, [], { ...DEFAULT_GLOBAL_CONFIG, laneNice: 0, preemptibleNiceMin: 1, preemptibleShare: 0.8 });
  assert.equal(peer, 8, 'a nice-0 peer counts in full');
});
