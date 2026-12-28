import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { BIN } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { reapSpawned, setupRunner, makeHeader, execRemote, readExecResult, whenRunning, SLEEP } from './helpers/remote-exec-fixture.js';

/** The WSL half of the Windows shutdown drain. A fake /proc names the agents, so a test never finds, or drains, this host's own runner. */

const SCRIPT = fileURLToPath(new URL('../ops/windows-shutdown-drain/lane-shutdown-drain.sh', import.meta.url));
const opts = { skip: process.platform !== 'linux' && 'the script runs in WSL only' };

afterEach(reapSpawned);

function fakeProc(processes) {
  const proc = makeTmpDir('fake-proc-');
  for (const [pid, { argv, uids = Array(4).fill(process.getuid()) }] of Object.entries(processes)) {
    const dir = path.join(proc, pid);
    fs.mkdirSync(dir);
    fs.writeFileSync(path.join(dir, 'cmdline'), argv.map((a) => `${a}\0`).join(''));
    fs.writeFileSync(path.join(dir, 'environ'), `PATH=${process.env.PATH}\0SECRET=x\0`);
    fs.writeFileSync(path.join(dir, 'status'), `Name:\tnode\nUid:\t${uids.join('\t')}\nGid:\t0\t0\t0\t0\n`);
    fs.symlinkSync(process.execPath, path.join(dir, 'exe'));
    fs.symlinkSync('/', path.join(dir, 'cwd'));
  }
  return proc;
}

/** An agent whose state and broker home come from its config, as `startAgent` takes them; nothing in its environment names them. */
function agentOf(ctx) {
  const config = makeTmpDir('lane-agent-');
  fs.writeFileSync(path.join(config, 'config.json'), JSON.stringify({ stateDir: ctx.env.LANE_BROKER_STATE, brokerHome: ctx.env.LANE_BROKER_HOME }));
  fs.mkdirSync(path.join(ctx.root, 'agent', 'executions'), { recursive: true });
  return { argv: ['node', BIN, 'agent', '--root', ctx.root, '--config', config] };
}

const record = (ctx, name, subphase) => fs.writeFileSync(path.join(ctx.root, 'agent', 'executions', `${name}.json`), `${JSON.stringify({ subphase }, null, 2)}\n`);
const drainMarker = (ctx) => path.join(ctx.env.LANE_BROKER_STATE, 'remote-drain.json');

function run(proc, input, env = {}, account = os.userInfo().username) {
  const child = spawn('bash', [SCRIPT, account], { env: { PATH: process.env.PATH, LANE_BROKER_TEST_PROC_DIR: proc, LANE_SHUTDOWN_DRAIN_WAIT_MS: '15000', LANE_SHUTDOWN_SETTLE_SECONDS: '1', ...env } });
  let out = '';
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  child.stdin.end(input);
  return new Promise((resolve) => { child.on('close', (code) => resolve({ code, out })); });
}

test('drain stops a running job through the state of the agent it found, not the caller\'s', opts, async () => {
  const ctx = setupRunner();
  const h = makeHeader(SLEEP);
  const { closed } = execRemote(ctx, h);
  await whenRunning(ctx, h.ticketId);
  const { code, out } = await run(fakeProc({ 41: agentOf(ctx) }), 'drain\r\n', { HOME: makeTmpDir('other-home-') });
  assert.equal(code, 0, out);
  assert.match(out, /stopped 1, published 0|stopped 0, published 1/);
  await closed;
  const result = readExecResult(ctx, h.ticketId);
  assert.equal(result.reason, 'runner-shutdown');
  assert.equal(result.shutdownProof, 'stop-proven');
});

test('only a job the queue may still count as running is reported, and it fails the drain', opts, async () => {
  const ctx = setupRunner();
  const proc = fakeProc({ 41: agentOf(ctx) });
  for (const [name, subphase] of [['a', 'FETCHING'], ['b', 'KILLING'], ['c', 'DONE']]) record(ctx, name, subphase);
  const settled = await run(proc, 'drain\n');
  assert.equal(settled.code, 0, settled.out);
  assert.match(settled.out, /drained, 0 still unreported/);
  record(ctx, 'd', 'OUTBOX');
  const { code, out } = await run(proc, 'drain\n');
  assert.equal(code, 1);
  assert.match(out, /drained, 1 still unreported/);
});

test('a missing executions directory fails the drain instead of counting as none left', opts, async () => {
  const ctx = setupRunner();
  const proc = fakeProc({ 41: agentOf(ctx) });
  fs.rmSync(path.join(ctx.root, 'agent'), { recursive: true });
  const { code, out } = await run(proc, 'drain\n');
  assert.equal(code, 1);
  assert.match(out, /cannot read/);
});

test('a record that cannot be parsed, or is not a file, fails the drain instead of counting as settled', opts, async () => {
  const ctx = setupRunner();
  const proc = fakeProc({ 41: agentOf(ctx) });
  const bad = path.join(ctx.root, 'agent', 'executions', 'x.json');
  fs.writeFileSync(bad, '{');
  assert.equal((await run(proc, 'drain\n')).code, 1);
  fs.rmSync(bad);
  assert.equal(spawnSync('mkfifo', [bad]).status, 0);
  const { code, out } = await run(proc, 'drain\n');
  assert.equal(code, 1);
  assert.match(out, /x\.json is not a file/);
});

test('an unknown account is refused', opts, async () => {
  assert.deepEqual(await run(fakeProc({}), 'drain\n', {}, 'no-such-account'), { code: 2, out: "no such account: 'no-such-account'\n" });
});

test('EOF and check drain nothing, and only a running agent of the runner\'s account counts', opts, async () => {
  const ctx = setupRunner();
  const me = process.getuid();
  const agent = agentOf(ctx);
  const proc = fakeProc({
    41: agent, 42: { argv: ['node', BIN, 'agent', '--check'] }, 43: { argv: ['node', BIN, 'run', 'agent'] }, 44: { argv: ['bash'] },
    45: { ...agent, uids: [me + 1000, me, me, me] }, 47: { ...agent, uids: Array(4).fill(me + 1000) }, 46: { ...agent, argv: ['sudo', 'x/bin/lane.js', 'agent'] },
  });
  assert.deepEqual(await run(proc, ''), { code: 0, out: 'ready\n' });
  const { code, out } = await run(proc, 'check\n');
  assert.equal(code, 0);
  assert.equal(out, `ready\nwould drain agent 41 (${os.userInfo().username}, state ${ctx.env.LANE_BROKER_STATE})\n`);
  assert.equal(fs.existsSync(drainMarker(ctx)), false);
});

test('drain with no agent says so and exits 3', opts, async () => {
  assert.deepEqual(await run(fakeProc({ 44: { argv: ['bash'] } }), 'drain\n'), { code: 3, out: 'ready\nno lane agent is running as ' + os.userInfo().username + '\n' });
});
