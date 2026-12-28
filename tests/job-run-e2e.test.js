// @requires pg
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { after as afterAll, afterEach, before, describe, test } from 'node:test';
import { realSrc } from './helpers/mutant-module.js';
import { pullE2E } from './helpers/pull-e2e.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, enqueue } from './lane-dispatch-fixture.js';
import { gitFixture, laneRun, laneSpawn, scaledMs, writeRepoConfig } from './helpers.js';
import { PACKAGE_FILE, jobKey } from '../src/job-packages.js';

/** PKG-718: `lane job run` through the real bin/lane.js, a real child `lane run --detach --dispatch-key` and a disposable queue. */

const ORIGIN = 'https://github.com/acme/widgets.git';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(fn, what, timeoutMs = 60_000) {
  for (const deadline = Date.now() + scaledMs(timeoutMs); ; await sleep(100)) {
    const value = await fn();
    if (value) return value;
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}`);
  }
}

/** The harness checkout becomes a job checkout: an origin, a localRefused job lane and one package whose command marks a local run. */
function jobCheckout(fx) {
  const root = fx.repoDir;
  fs.mkdirSync(path.join(root, 'tests'), { recursive: true });
  fs.writeFileSync(path.join(root, 'tests', 'a test.test.js'), '// a\n');
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': { weight: 1, remote: true, localRefused: true } } });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({
    version: 1,
    inventory: ['tests/**/*.test.js'],
    jobs: { deep: { lane: 'job-deep', limitMinutes: 15, command: [...fx.markLocalRun, '{files}'], packages: { top: { match: ['tests/*.test.js'] } } } },
  }));
  gitFixture(['add', '-A'], root);
  gitFixture(['commit', '-q', '-m', 'job'], root);
  gitFixture(['config', 'remote.origin.url', ORIGIN], root);
  const tree = gitFixture(['rev-parse', 'HEAD^{tree}'], root).trim();
  return { root, key: jobKey({ repo: 'acme/widgets', job: 'deep', tree, pkg: 'top', attempt: 1 }) };
}

const SCENARIOS = {
  'a key held by another login: exit 64 and the queue\'s reason, held by another owner': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const { root, key } = jobCheckout(fx);
    await enqueue(await w.as(logins.s2), crypto.randomUUID(), { dispatchKey: key });
    const res = await laneRun(['job', 'run', '--job', 'deep'], { env: fx.env, cwd: root, bin: load.laneBin });
    assert.equal(res.code, 64, res.stderr);
    assert.match(res.stderr, /held by another owner/);
    assert.equal(fx.ranLocally(), false);
  },

  'this machine has room and the lane is localRefused: the package is a queue ticket, the printed id is the one followed, and Ctrl-C cancels nothing': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load });
    const { root, key } = jobCheckout(fx);
    const child = laneSpawn(['job', 'run', '--job', 'deep'], { env: fx.env, cwd: root, bin: load.laneBin });
    let stderr = '';
    child.stdout.resume();
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    t.after(() => child.kill('SIGKILL'));
    const exited = new Promise((resolve) => child.on('close', (code) => resolve(code)));
    const row = await until(async () => (await (await w.su()).query('SELECT id, state FROM lane_dispatch.tickets WHERE dispatch_key = $1', [key])).rows[0], 'the ticket of package top');
    t.after(() => fx.lane(['cancel', row.id]));
    const printed = (await until(async () => /package top: attempt 1 is ticket (\S+)/.exec(stderr), 'the id the command follows'))[1];
    assert.equal(printed, row.id);
    child.kill('SIGINT');
    assert.equal(await exited, 130, stderr);
    assert.match(stderr, /no ticket was cancelled/);
    assert.equal((await fx.ticket(row.id)).state, 'queued');
    assert.equal(fx.ranLocally(), false);
  },
};

describe('lane job run through a real supervisor', { skip: pgSkipOption, timeout: scaledMs(600_000) }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  afterAll(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());
  for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, { timeout: scaledMs(150_000) }, async (t) => scenario(realSrc, await World.create(cluster), t));
});
