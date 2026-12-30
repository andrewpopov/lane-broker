// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { allowRunner, blockRunner, QUEUE_PSQL } from '../ops/runner/runner-block-admin.js';
import { blockedRunnersLines, runnerBlockCommand } from '../src/runner-block.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, enqueue, claim, start, finish, tid } from './lane-dispatch-fixture.js';
import { findBin } from './helpers/pg-bin.js';
import { harnessClient, secretFiles } from './helpers/queue-fixture.js';
import { freshEnv, writeGlobalConfig, laneRun } from './helpers.js';

/** PKG-628: `lane runner block-tests|allow-tests` and the BLOCKED block of `lane runner status`. */

const DB = 'lane_queue_db';
const QUEUE = 'postgres://lane_submit_s1@pitelite:5432/lane_queue_db?sslmode=verify-full';
const answers = (stdout, code = 0) => async () => ({ code, stdout, stderr: code === 0 ? '' : 'ERROR:  boom\n' });
const blocked = { host: 'a2', drain_until: 'infinity', reason: 'why', by: 'op@desk', since: '2030-01-01T00:00:00+00:00', leases: 0 };
const block = (exec, forMs = null) => blockRunner({ host: 'a2', reason: 'why', by: 'op@desk', forMs }, { exec, queueUrl: QUEUE });

async function captured(fn) {
  const seen = { stdout: '', stderr: '' };
  const real = { stdout: process.stdout.write, stderr: process.stderr.write };
  for (const stream of ['stdout', 'stderr']) process[stream].write = (text) => { seen[stream] += text; return true; };
  try {
    return { ...seen, result: await fn(), ...seen };
  } finally {
    for (const stream of ['stdout', 'stderr']) process[stream].write = real[stream];
  }
}

test('a block succeeds only on the row the queue returned for that host in that state', async () => {
  assert.deepEqual(await block(answers(`${JSON.stringify(blocked)}\n`)), blocked);
  const wrong = [
    ['empty output', ''], ['no row', 'null\n'], ['another host', JSON.stringify({ ...blocked, host: 'x' })], ['not blocked', JSON.stringify({ ...blocked, drain_until: null })],
    ['another reason', JSON.stringify({ ...blocked, reason: 'old' })], ['another author', JSON.stringify({ ...blocked, by: 'else@desk' })], ['an expiring block', JSON.stringify({ ...blocked, drain_until: '2030-01-01T01:00:00+00:00' })],
  ];
  for (const [what, stdout] of wrong) await assert.rejects(block(answers(stdout)), /queue (returned no row|did not confirm)/, what);
  await assert.rejects(block(answers(JSON.stringify(blocked)), 60_000), /did not confirm/, 'until lifted is not what --for asked');
  await assert.rejects(block(answers('', 3)), /exit 3.*boom/);
});

test('allow succeeds only on an empty drain_until for that host', async () => {
  const open = { host: 'a2', drain_until: null, reason: null, by: null, since: null };
  assert.deepEqual(await allowRunner('a2', { exec: answers(JSON.stringify(open)), queueUrl: QUEUE }), open);
  for (const [what, stdout] of [['empty output', ''], ['another host', JSON.stringify({ ...open, host: 'x' })], ['still blocked', JSON.stringify(blocked)]]) {
    await assert.rejects(allowRunner('a2', { exec: answers(stdout), queueUrl: QUEUE }), /queue (returned no row|did not confirm)/, what);
  }
});

test('an unconfirmed change exits 1 and prints no success line', async () => {
  for (const [sub, args] of [['block-tests', ['a2', '--reason', 'why', '--for', '1h']], ['allow-tests', ['a2']]]) {
    const out = await captured(() => runnerBlockCommand(sub, args, { exec: answers(''), config: { laneQueueUrl: QUEUE } }));
    assert.deepEqual([out.result, out.stdout], [{ exitCode: 1 }, ''], sub);
    assert.match(out.stderr, new RegExp(`^lane runner ${sub}: the queue returned no row`));
  }
});

test('a configured queue other than the one the write path reaches is refused before any ssh', async () => {
  let calls = 0;
  const exec = async () => { calls += 1; return { code: 0, stdout: '', stderr: '' }; };
  const run = (laneQueueUrl) => captured(() => runnerBlockCommand('block-tests', ['a2', '--reason', 'why', '--for', '1h'], { exec, config: { laneQueueUrl } }));
  for (const url of [undefined, 'postgres://u:hunter2@otherhost:5432/lane_queue_db', 'postgres://u@pitelite:5432/lane_queue', 'postgres://u@pitelite:6432/lane_queue_db',
    'postgres://u@pitelite.example.com/lane_queue_db', 'postgres://u@%2Fvar%2Frun%2Fpostgresql/lane_queue_db']) {
    const out = await run(url);
    assert.deepEqual([out.result, out.stdout, calls], [{ exitCode: 1 }, '', 0], String(url));
    assert.match(out.stderr, /refusing to write lane_queue_db on pitelite: (no laneQueueUrl is configured|the configured laneQueueUrl is \S+ on \S+)/);
    assert.doesNotMatch(out.stderr, /hunter2/);
  }
  await assert.rejects(allowRunner('a2', { exec, queueUrl: 'postgres://u@otherhost/lane_queue_db' }), /otherhost/);
  assert.equal(calls, 0);
  for (const url of [QUEUE, 'postgres://u@pitelite.tail615381.ts.net/lane_queue_db']) await run(url);
  assert.equal(calls, 2);
});

test('any runner id the queue accepts can be blocked and allowed', async () => {
  for (const host of ['2nd-box', `a${'b'.repeat(54)}`]) {
    let sql = '';
    const exec = async (_cmd, _args, { input }) => { sql = input; return { code: 0, stdout: JSON.stringify({ host, drain_until: null }), stderr: '' }; };
    const out = await captured(() => runnerBlockCommand('allow-tests', [host], { exec, config: { laneQueueUrl: QUEUE } }));
    assert.deepEqual([out.result, sql], [{ exitCode: 0 }, `SELECT lane_dispatch.ld_clear_drain('${host}');\n`], out.stderr);
  }
});

test('usage errors exit 2 and reach no queue', async () => {
  const calls = [];
  const exec = async (...args) => { calls.push(args); throw new Error('a usage error reached the queue'); };
  for (const args of [
    ['block-tests'], ['block-tests', 'a2', '--for', '1h'], ['block-tests', 'a2', '--reason', '  ', '--for', '1h'],
    ['block-tests', 'a2', '--reason', 'x'.repeat(201), '--for', '1h'], ['block-tests', 'a2', '--reason', 'two\nlines', '--for', '1h'],
    ['block-tests', 'A2;', '--reason', 'why'], ['block-tests', 'a2', 'x', '--reason', 'why'], ['block-tests', 'a2', '--reason', 'why', '--for', 'soon'], ['block-tests', 'a2', '--reason', 'why', '--for', '0s'],
    ['block-tests', 'a2', '--reason', 'why', '--force'], ['allow-tests'], ['allow-tests', 'a2', '--reason', 'why'], ['block-tests', 'a2', '--reason', 'why'],
  ]) {
    const [sub, ...rest] = args;
    const out = await captured(() => runnerBlockCommand(sub, rest, { config: {}, exec }));
    assert.ok(typeof out.result.usage === 'string' && out.result.usage.length > 0, `${args.join(' ')}: ${JSON.stringify(out.result)} ${out.stderr}`);
    assert.equal(out.stdout, '', args.join(' '));
  }
  assert.deepEqual(calls, []);
  // the program maps a usage result to exit 2 with nothing on stdout
  const { env } = freshEnv();
  for (const args of [['block-tests'], ['allow-tests']]) {
    const r = await laneRun(['runner', ...args], { env: { ...env, PATH: '/nonexistent' } });
    assert.deepEqual([r.code, r.stdout], [2, ''], `${args.join(' ')}: ${r.stderr}`);
  }
});

describe('block-tests, allow-tests and status against a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  async function queueWorld() {
    const template = await World.create(cluster);
    await cluster.closeClients();
    const admin = await cluster.admin();
    await admin.query(`DROP DATABASE IF EXISTS ${DB}`);
    await admin.query(`ALTER DATABASE ${template.db} RENAME TO ${DB}`);
    return new World(cluster, DB);
  }

  /** `lane` as a person runs it: the fake ssh accepts only the admin call and feeds its stdin to the disposable queue's psql. */
  function laneHost() {
    const { base, home, env } = freshEnv();
    const psql = [path.join(findBin(), 'psql'), '-h', cluster.dir, '-p', String(cluster.port), '-U', 'postgres', '-d', DB, '-X', '-tAq', '-v', 'ON_ERROR_STOP=1'];
    fs.writeFileSync(path.join(base, 'ssh'), `#!${process.execPath}
const { spawnSync } = require('child_process');
if (JSON.stringify(process.argv.slice(2)) !== ${JSON.stringify(JSON.stringify(['pitelite', QUEUE_PSQL]))}) process.exit(64);
const [bin, ...args] = ${JSON.stringify(psql)};
process.exit(spawnSync(bin, args, { stdio: 'inherit' }).status);
`, { mode: 0o755 });
    const disposable = `postgres://${logins.s1}@${encodeURIComponent(cluster.dir)}:${cluster.port}/${DB}`;
    // PKG-747: the hold settings of BRAIN-5865, so the longest length is checked and the output does not depend on this host's own file
    const settings = path.join(base, 'hold-settings.json');
    fs.writeFileSync(settings, JSON.stringify({ kinds: { machine: { default: '4h', longest: '7d' } } }));
    env.HOLD_SETTINGS = settings;
    // status reads the disposable queue over its socket; a write is allowed only for the queue the ssh path reaches, which the fake ssh stands for
    return (...args) => {
      writeGlobalConfig(home, { laneQueueUrl: args[0] === 'status' ? disposable : QUEUE });
      return laneRun(['runner', ...args], { env: { ...env, PATH: `${base}${path.delimiter}${env.PATH}` } });
    };
  }

  test('block, status, allow: the queue changes, the running test is counted, and status says who, why and until when', async () => {
    const w = await queueWorld();
    const lane = laneHost();
    const s1 = await w.as(logins.s1);
    for (const n of [1, 2]) await enqueue(s1, tid(n));
    const lease = await claim(await w.as(logins.a2));
    assert.equal(lease.status, 'claimed');
    const reason = "AWS's sims; keep off \\ $1 :x";

    const done = await lane('block-tests', 'a2', '--reason', reason, '--for', '6h');
    const me = `${os.userInfo().username}@${os.hostname()}`;
    const end = /until \d{4}-\d\d-\d\d \d\d:\d\d by /;
    assert.equal(done.code, 0, done.stderr);
    assert.match(done.stdout, end);
    assert.equal(done.stdout.split('\n')[0].replace(end, 'until <end> by '), `runner a2: new tests blocked until <end> by ${me} (${reason}); running tests that will finish: 1`);
    assert.equal((await claim(await w.as(logins.a2))).draining, true);
    // a block with no end, written straight into the queue, as old rows and standing limits still look
    await (await w.su()).query("SELECT lane_dispatch.ld_set_drain('x', NULL, 'standing limit', 'op@desk')");

    const status = await lane('status');
    assert.equal(status.code, 0, status.stderr);
    assert.match(status.stdout, /BLOCKED \(no new tests\):\n {2}a2 {2}by \S+@\S+ {2}since \d{4}-\d\d-\d\d \d\d:\d\d {2}until \d{4}-\d\d-\d\d \d\d:\d\d {2}why: AWS's sims/);
    assert.match(status.stdout, /\n {2}x {2}by op@desk {2}since \d{4}-\d\d-\d\d \d\d:\d\d {2}until lifted {2}why: standing limit/);
    const json = await lane('status', '--json');
    assert.deepEqual([JSON.parse(json.stdout), json.stderr], [[], '']);

    const timed = await lane('block-tests', 'x', '--reason', 'short', '--for', '2h');
    assert.match(timed.stdout, /^runner x: new tests blocked until \d{4}-\d\d-\d\d \d\d:\d\d by .* running tests that will finish: 0\n$/, timed.stderr);

    const allowed = await lane('allow-tests', 'a2');
    assert.deepEqual([allowed.code, allowed.stdout], [0, 'runner a2: tests allowed; it takes new lanes again\n'], allowed.stderr);
    await start(await w.as(logins.a2), lease);
    await finish(await w.as(logins.a2), lease);
    assert.equal((await claim(await w.as(logins.a2))).id, tid(2));
    assert.doesNotMatch((await lane('status')).stdout, / a2 /);
  });

  test('an unknown host exits 1 with the queue reason and no success line', async () => {
    await queueWorld();
    const lane = laneHost();
    for (const args of [['block-tests', 'nobody', '--reason', 'why', '--for', '1h'], ['allow-tests', 'nobody']]) {
      const r = await lane(...args);
      assert.deepEqual([r.code, r.stdout], [1, ''], args[0]);
      assert.match(r.stderr, /no agent principal for host nobody/);
    }
  });

  test('a queue without the drain functions, or none reachable, costs status one stderr line and no exit code', async (t) => {
    const w = await World.create(cluster);
    const { queue } = harnessClient(t, w);
    const config = { laneQueueUrl: 'postgres://lane_submit_s1@queue.example:5432/lane_queue', lanePull: secretFiles(t) };
    await (await w.su()).query('DROP FUNCTION lane_dispatch.ld_runner_drains(text)');
    const old = await captured(() => blockedRunnersLines(config, { createClient: () => queue }));
    assert.deepEqual(old.result, []);
    assert.match(old.stderr, /^lane runner: blocked runners unknown: ld_runner_drains failed: .*does not exist[^\n]*\n$/);

    const { home, env } = freshEnv();
    writeGlobalConfig(home, { laneQueueUrl: 'postgres://lane_submit_s1@127.0.0.1:1/lane_queue', lanePull: secretFiles(t) });
    const down = await laneRun(['runner', 'status'], { env });
    assert.equal(down.code, 0, down.stderr);
    assert.match(down.stderr, /^lane runner: blocked runners unknown: [^\n]+\n$/);
  });
});
