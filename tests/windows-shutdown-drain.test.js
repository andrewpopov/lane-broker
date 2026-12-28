import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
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
  for (const [pid, { argv, env = {}, exe = process.execPath }] of Object.entries(processes)) {
    const dir = path.join(proc, pid);
    fs.mkdirSync(dir);
    fs.writeFileSync(path.join(dir, 'cmdline'), argv.map((a) => `${a}\0`).join(''));
    fs.writeFileSync(path.join(dir, 'environ'), Object.entries(env).map(([k, v]) => `${k}=${v}\0`).join(''));
    fs.symlinkSync(exe, path.join(dir, 'exe'));
  }
  return proc;
}

function run(proc, input, env = {}) {
  const child = spawn('bash', [SCRIPT], { env: { PATH: process.env.PATH, LANE_BROKER_TEST_PROC_DIR: proc, LANE_SHUTDOWN_DRAIN_WAIT_MS: '15000', LANE_SHUTDOWN_SETTLE_SECONDS: '1', ...env } });
  let out = '';
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  child.stdin.end(input);
  return new Promise((resolve) => { child.on('close', (code) => resolve({ code, out })); });
}

const agentOf = (ctx) => ({ argv: ['node', BIN, 'agent', '--root', ctx.root], env: { HOME: ctx.env.HOME, PATH: process.env.PATH, LANE_BROKER_STATE: ctx.env.LANE_BROKER_STATE, LANE_BROKER_HOME: ctx.env.LANE_BROKER_HOME, SECRET: 'x' } });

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

test('drain reports a job the agent has not yet told the queue about', opts, async () => {
  const ctx = setupRunner();
  fs.mkdirSync(path.join(ctx.root, 'agent', 'executions'), { recursive: true });
  fs.writeFileSync(path.join(ctx.root, 'agent', 'executions', 'x.json'), '{}');
  const { code, out } = await run(fakeProc({ 41: agentOf(ctx) }), 'drain\n');
  assert.equal(code, 1);
  assert.match(out, /drained, 1 still unreported/);
});

test('EOF and check drain nothing, and only a running agent counts', opts, async () => {
  const ctx = setupRunner();
  const proc = fakeProc({
    41: agentOf(ctx), 42: { argv: ['node', BIN, 'agent', '--check'] }, 43: { argv: ['node', BIN, 'run', 'agent'] }, 44: { argv: ['bash'] },
  });
  assert.deepEqual(await run(proc, ''), { code: 0, out: 'ready\n' });
  const { code, out } = await run(proc, 'check\n');
  assert.equal(code, 0);
  assert.equal(out, `ready\nwould drain agent 41 (uid ${process.getuid()})\n`);
  assert.deepEqual(fs.existsSync(ctx.env.LANE_BROKER_STATE) ? fs.readdirSync(ctx.env.LANE_BROKER_STATE).filter((n) => n.includes('drain')) : [], []);
});

test('drain with no agent says so and exits 3', opts, async () => {
  assert.deepEqual(await run(fakeProc({ 44: { argv: ['bash'] } }), 'drain\n'), { code: 3, out: 'ready\nno lane agent is running\n' });
});
