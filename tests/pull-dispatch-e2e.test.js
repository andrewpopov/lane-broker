// @requires pg
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { after as afterAll, afterEach, before, describe, test } from 'node:test';
import { supervisorAlive } from '../src/attempts.js';
import { paths, readJsonSafe } from '../src/state.js';
import { makeTmpDir } from './helpers/tmp.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World } from './lane-dispatch-fixture.js';
import { assertCanaryFails, proofMs, realSrc } from './helpers/mutant-module.js';
import { pullE2E } from './helpers/pull-e2e.js';
import { gitFixture, scaledMs } from './helpers.js';

/**
 * BRAIN-1036 R7: the placement hook and the settle mapping, through the shipped caller path. `lane run` spawns a real supervisor
 * whose queue connections land on a disposable Postgres and whose object store is an in-process stub, so the config, the hook and
 * the exit code are all production code; a stub runner plays the S2 agent.
 */

const PACKAGE_VERSION = JSON.parse(fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(fn, timeoutMs = 60_000, detail = () => '') {
  for (const deadline = Date.now() + scaledMs(timeoutMs); !(await fn()); await sleep(100)) if (Date.now() > deadline) assert.fail(`timed out waiting for the ticket state ${detail()}`);
}
const DISPATCH_ONLY = { localExecution: 'refused' };
const supervisorExit = async (fx) => {
  await until(() => fx.supervisorExits().length === 1);
  return fx.supervisorExits()[0];
};
const resultOf = (fx, id) => readJsonSafe(path.join(paths(fx.state).results, `${id}.json`));
const historyRows = (fx, id) => fs.readFileSync(paths(fx.state).history, 'utf8').split('\n').filter((line) => line.includes(`"id":"${id}"`)).map((line) => JSON.parse(line));

async function reapExpiredLease(w, id) {
  const su = await w.su();
  const reap = () => su.query("SELECT lane_dispatch.ld_reap(interval '2 seconds', interval '120 seconds', interval '2 seconds')");
  await reap();
  await su.query("UPDATE lane_dispatch.tickets SET lease_until = now() - interval '1 hour' WHERE id = $1", [id]);
  await reap();
}

async function recoveredLikeLive(load, w, t, settle) {
  const fx = await pullE2E(t, w, { load, localPaused: true });
  const live = fx.run();
  const liveId = await fx.enqueued();
  await fx.run1({ exit: 3, log: 'live output\n' });
  assert.equal((await live).code, 3);
  const customLog = path.join(makeTmpDir('pull-e2e-log-', t), 'custom.log');
  const id = await fx.detach(['true'], ['--log', customLog]);
  await fx.enqueued([liveId]);
  await fx.claim();
  await fx.killSupervisor(id);
  await fx.runner.start();
  await fx.runner.finish({ exit: 3, ...(await fx.runner.putOutputs({ log: 'recovered output\n' })) });
  const swept = await settle(fx, id);
  await until(() => resultOf(fx, id) !== null, 60_000, () => `${swept?.stdout ?? ''}${swept?.stderr ?? ''}`);
  const [recovered, reference] = [resultOf(fx, id), resultOf(fx, liveId)];
  assert.deepEqual(historyRows(fx, id).map((row) => [row.exit, row.logPath]), [[3, customLog]], 'exactly one history row, naming the custom log');
  assert.deepEqual(Object.keys(recovered).sort(), Object.keys(reference).sort());
  const pick = (r) => [r.exit, r.executor, r.transport, r.runner, r.remoteKind, r.remotePhase];
  assert.deepEqual(pick(recovered), pick(reference));
  assert.match(fs.readFileSync(customLog, 'utf8'), /recovered output/);
}

const within = (promise, ms, what) => Promise.race([promise, sleep(ms).then(() => assert.fail(`${what} did not happen within ${ms}ms`))]);

const LISTED_WHILE_QUEUED = 'PKG-775: on a refused host a lane added to localLanes while its test waits in a healthy pull queue runs here when the queued timeout ends';
const OTHER_LISTED_WHILE_QUEUED = 'PKG-775: on a refused host another lane of the same repository added to localLanes while the test waits leaves it refused, 76, and it never runs here';

/** PKG-775: a refused host's test in a checkout of acme/app waits out `queuedTimeoutMs` in a healthy queue; `listed` goes on localLanes once it is queued. */
async function listedWhileQueued(load, w, t, listed) {
  const fx = await pullE2E(t, w, { load, globalExtra: { ...DISPATCH_ONLY, localLanes: [] }, lanePull: { queuedTimeoutMs: 1500 } });
  gitFixture(['remote', 'add', 'origin', 'https://github.com/acme/app.git'], fx.repoDir);
  const running = fx.run(fx.markLocalRun);
  const id = await fx.enqueued();
  const file = path.join(fx.home, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ ...JSON.parse(fs.readFileSync(file, 'utf8')), localLanes: [listed] }));
  const res = await running;
  assert.equal((await fx.ticket(id)).state, 'withdrawn', 'nobody claimed it, so its wait ended in a withdraw');
  return { res, ran: fx.ranLocally() };
}

const NEVER_CLAIMED = 'PKG-797: a waiting job stopped by SIGTERM on `lane run` at the production poll exits 130, its result is on disk within 5 s and says no machine ever took it and how long it waited';
const RETURNED_NOT_NEVER = 'PKG-797: a job a machine took and gave back, then cancelled while it waited again, never says neverClaimed';

const SCENARIOS = {
  'a queue that stays unreachable ends `lane run` 75 with a ledgered queue-unreachable result at once, and a later sweep sends the cancel the row is owed': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, queueFail: 'ld_get', lanePull: { pollMs: 100, queueUnreachableAfterMs: 1500 } });
    const run = fx.spawnRun();
    const id = await fx.enqueued();
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 75, run.stderr());
    assert.deepEqual([resultOf(fx, id).exit, resultOf(fx, id).reason], [75, 'queue-unreachable']);
    assert.equal((await fx.ticket(id)).state, 'queued', 'the queue never heard from the supervisor again');
    assert.equal((await fx.lane(['reconcile', '--now'])).code, 0);
    assert.equal((await fx.ticket(id)).state, 'cancelled', 'the sweep sent the owed cancel');
  },

  'a cancel while the snapshot is being prepared against a store that is down publishes 130 and queues nothing': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 200 } });
    fx.stub.failMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') ? 503 : 0);
    const run = fx.spawnRun();
    await until(() => fs.existsSync(paths(fx.state).attempts) && fs.readdirSync(paths(fx.state).attempts).some((f) => f.endsWith('.json')));
    const id = fs.readdirSync(paths(fx.state).attempts).find((f) => f.endsWith('.json')).replace('.json', '');
    await until(() => fx.attempt(id)?.pull?.stage === 'PREPARING');
    await sleep(1000);
    run.child.kill('SIGINT');
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 130, run.stderr());
    assert.equal(resultOf(fx, id)?.exit, 130, "the cancel is published, not just inferred by the caller");
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0);
  },

  'a cancel that arrives while the snapshot upload is still succeeding is acted on before anything is enqueued: 130 and no queue row': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 200 } });
    fx.stub.delayMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') ? 4000 : 0);
    const run = fx.spawnRun();
    await until(() => fs.existsSync(paths(fx.state).attempts) && fs.readdirSync(paths(fx.state).attempts).some((f) => f.endsWith('.json')));
    const id = fs.readdirSync(paths(fx.state).attempts).find((f) => f.endsWith('.json')).replace('.json', '');
    await until(() => fx.attempt(id)?.pull?.stage === 'PREPARING');
    await sleep(500);
    run.child.kill('SIGINT');
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 130, run.stderr());
    assert.equal(resultOf(fx, id)?.exit, 130);
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0, 'the cancel was seen before the enqueue, so nothing was ever queued');
  },

  'a retried --id submission ends its supervisor with the duplicate exit (78), never 0 and never anything a caller could read as a cancel': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const id = crypto.randomUUID();
    await fx.detach(['true'], ['--id', id]);
    await fx.enqueued();
    const again = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--id', id, '--', 'true']);
    assert.equal(again.code, 0, 'the detach path does not wait on the supervisor: the caller still gets its id back');
    assert.equal(again.stdout.trim(), id);
    await until(() => fx.supervisorExits().length === 1);
    assert.deepEqual(fx.supervisorExits(), [78]);
  },

  'a pull supervisor killed by a signal leaves `lane run` exit 1, never 130, even after the caller was interrupted': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 200 } });
    const run = fx.spawnRun();
    const id = await fx.enqueued();
    process.kill(fx.attempt(id).supervisor.pid, 'SIGKILL');
    run.child.kill('SIGINT');
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 1, run.stderr());
  },

  'a SIGINT with no proven stop never makes `lane run` exit 130: the unconfirmed cancel is unresolved, exit 1': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 200 } });
    const run = fx.spawnRun();
    const id = await fx.enqueued();
    await fx.claim();
    await fx.runner.start();
    run.child.kill('SIGINT');
    await until(() => fx.attempt(id)?.pull?.cancel?.requestedAt !== undefined);
    await fx.runner.finishCancelled(false);
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 1, run.stderr());
    assert.match(run.stderr(), /not proven/);
  },

  'T32: no eligible principal on a dispatch-only host is a retryable refusal, exit 76, and nothing is enqueued': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, globalExtra: DISPATCH_ONLY });
    await (await w.su()).query("UPDATE lane_dispatch.principals SET max_claims = 0 WHERE kind = 'agent'");
    const res = await fx.run();
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /no push runners; pull runners claim from the lane queue/);
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0);
  },

  'a pull-only host whose placement probe keeps failing refuses 76 saying pull dispatch is unavailable, not that no runners are configured (BRAIN-1275)': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, globalExtra: DISPATCH_ONLY, queueFail: 'ld_placeable' });
    const res = await fx.run();
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /pull dispatch unavailable: ld_placeable failed/);
    assert.doesNotMatch(res.stderr, /no runners configured/);
    assert.doesNotMatch(res.stderr, /using the push flow/);
  },

  'T32: a withdraw the queue committed on a dispatch-only host is a retryable refusal, exit 76': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, globalExtra: DISPATCH_ONLY, lanePull: { queuedTimeoutMs: 1500 } });
    const res = await fx.run();
    assert.equal(res.code, 76, res.stderr);
    assert.equal((await fx.ticket(await fx.enqueued())).state, 'withdrawn');
  },

  [LISTED_WHILE_QUEUED]: async (load, w, t) => {
    const { res, ran } = await listedWhileQueued(load, w, t, 'acme/app/default');
    assert.equal(res.code, 0, res.stderr);
    assert.equal(ran, true, 'the test ran on this host once its wait ended');
  },

  [OTHER_LISTED_WHILE_QUEUED]: async (load, w, t) => {
    const { res, ran } = await listedWhileQueued(load, w, t, 'acme/app/other');
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /localExecution is refused on this host \(dispatch-only\)/);
    assert.equal(ran, false, 'an unlisted lane never runs here');
  },

  'a ticket nobody claims within its queued timeout is withdrawn and, where this host may run it, runs locally': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { queuedTimeoutMs: 1500 } });
    const id = await fx.detach(fx.markLocalRun);
    if (load !== realSrc) await fx.enqueued([], { timeoutMs: 60_000 });
    await until(async () => (await fx.ticket(id))?.state === 'withdrawn', proofMs(load, 60_000));
    assert.equal(fx.ranLocally(), false, 'the local queue is still closed');
    fx.unpauseLocal();
    const waited = await fx.wait(id, '25s');
    assert.equal(waited.code, 0, waited.stderr);
    assert.equal(fx.ranLocally(), true);
  },

  'T2: while the queue has not committed the withdraw the command never runs locally and the supervisor keeps waiting': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, queueFail: 'ld_withdraw', lanePull: { queuedTimeoutMs: 1000 } });
    const id = await fx.detach(fx.markLocalRun);
    if (load !== realSrc) await fx.enqueued([], { timeoutMs: 60_000 });
    await until(() => fx.injectedFailures('ld_withdraw') >= 3 || (fx.injectedFailures('ld_withdraw') >= 1 && !supervisorAlive(fx.attempt(id))), proofMs(load, 60_000), () => `a third failed withdraw (saw ${fx.injectedFailures('ld_withdraw')})`);
    const attempt = fx.attempt(id);
    assert.equal(fx.ranLocally(), false);
    assert.equal(supervisorAlive(attempt), true, 'the supervisor gave up waiting for a withdraw that never committed');
    assert.equal(attempt.pull.withdrawProof, undefined);
    assert.equal((await fx.ticket(id)).state, 'queued');
    assert.equal((await fx.lane(['cancel', id])).code, 0);
    assert.equal((await fx.wait(id)).code, 130);
    assert.equal(fx.ranLocally(), false);
  },

  'T14: with pull switched off a pull runner is never consulted: no queue connection, no object request (the push flow itself is pinned by the pull-push-golden recording)': async (load, w, t) => {
    const off = await pullE2E(t, w, { load, pushRunner: true, ssh: 'down', lanePull: { enabled: false } });
    const res = await off.run(off.markLocalRun);
    assert.deepEqual([res.code, off.ranLocally()], [0, true]);
    assert.deepEqual([off.queueCalls(), off.stub.requests.length], [0, 0]);
  },

  'T14: a ticket a push runner takes reaches no pull code: no queue connection, no object request, even with the queue failing': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, pushRunner: true, ssh: 'normal', queueFail: 'ld_queue_ref,ld_placeable' });
    const res = await fx.run(['node', '-e', 'process.exit(0)']);
    assert.equal(res.code, 0, res.stderr);
    assert.match(res.stderr, /running on skybox/);
    assert.deepEqual([fx.queueCalls(), fx.stub.requests.length], [0, 0]);
  },

  'a finished pull ticket exits with the job\'s own exit code, publishes one result and writes one history row': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const running = fx.run();
    const id = await fx.enqueued();
    await fx.run1({ exit: 3 });
    const res = await running;
    assert.equal(res.code, 3, res.stderr);
    assert.equal(await supervisorExit(fx), 3);
    const result = resultOf(fx, id);
    assert.deepEqual([result.exit, result.executor, result.transport, result.remoteKind], [3, 'remote', 'pull', 'completed']);
    assert.deepEqual(historyRows(fx, id).map((row) => [row.exit, row.executor]), [[3, 'remote']]);
  },

  'a proven cancel of a queued pull ticket exits 130': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const id = await fx.detach();
    await fx.enqueued();
    assert.equal((await fx.lane(['cancel', id])).code, 0);
    assert.equal((await fx.wait(id)).code, 130);
    assert.equal(await supervisorExit(fx), 130);
    assert.deepEqual([resultOf(fx, id).exit, resultOf(fx, id).remoteCancelConfirmed], [130, true]);
  },

  'after a cancel the supervisor keeps polling at its own pace: a held ticket whose runner has not yet answered is not stepped in a busy loop': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 1000 } });
    const id = await fx.detach();
    await fx.enqueued();
    await fx.claim();
    await fx.runner.start();
    const cancelling = fx.lane(['cancel', id]);
    await until(() => fx.attempt(id)?.pull?.cancel?.requestedAt !== undefined);
    const since = Date.now();
    await sleep(3000);
    const ats = fx.queueConnectTimes().filter((at) => at >= since);
    const pauses = ats.slice(1).map((at, i) => at - ats[i]);
    const longest = pauses.length === 0 ? Infinity : Math.max(...pauses);
    assert.ok(longest >= 750, `the longest pause between queue connections in 3 s after the cancel was ${longest} ms at a 1 s poll (${ats.length} connections): the supervisor is stepping without a pause`);
    await fx.runner.finish({ cancelled: true });
    await cancelling;
  },

  'a ticket whose supervisor died after the enqueue settles through the reconcile sweep exactly as the live path publishes it: one history row, the same result fields, the tail in the custom log': async (load, w, t) => recoveredLikeLive(load, w, t, (fx) => fx.lane(['reconcile', '--now'])),

  'a ticket whose supervisor died after the enqueue settles through lane wait exactly as the live path publishes it: one history row, the same result fields, the tail in the custom log': async (load, w, t) => recoveredLikeLive(load, w, t, (fx, id) => fx.wait(id)),

  'a requested priority tier reaches the queue\'s priority column: medium 4 by default, high 7': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const high = fx.run(['true'], ['--priority', 'high']);
    const first = await fx.enqueued();
    assert.equal((await fx.ticket(first)).priority, 7);
    await fx.run1();
    await high;
    const medium = fx.run();
    const second = await fx.enqueued([first]);
    assert.equal((await fx.ticket(second)).priority, 4);
    await fx.run1();
    await medium;
  },

  'a pull ticket carries the canonical repo name of the checkout\'s origin and the submitter\'s broker version in its header': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    gitFixture(['remote', 'add', 'origin', 'git@github-personal:PopovLabs/TowerPower.git'], fx.repoDir);
    gitFixture(['checkout', '-q', '-b', 'feat/pkg-752-x'], fx.repoDir);
    const running = fx.run();
    const id = await fx.enqueued();
    const { header } = await fx.ticket(id);
    assert.deepEqual([header.repoName, header.brokerVersion, header.work], ['popovlabs/towerpower', PACKAGE_VERSION, 'pkg-752']);
    await fx.run1();
    await running;
  },

  'a second supervisor reuses the readiness verdict the first stored: no lifecycle read, no queue login': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, globalExtra: DISPATCH_ONLY });
    await (await w.su()).query("UPDATE lane_dispatch.principals SET max_claims = 0 WHERE kind = 'agent'");
    assert.equal((await fx.run()).code, 76);
    const [stubAfterFirst, queueAfterFirst] = [fx.stub.requests.length, fx.queueCalls()];
    assert.ok(stubAfterFirst >= 2, 'the first supervisor read both buckets\' lifecycle');
    assert.equal((await fx.run()).code, 76);
    assert.deepEqual([fx.stub.requests.length, fx.queueCalls() - queueAfterFirst], [stubAfterFirst, 2], 'the second supervisor asked only ld_placeable and ld_placeable_detail');
  },

  'a snapshot upload that fails permanently before anything is enqueued is the never-started path: nothing is queued, a dispatch-only host exits 76, another runs it locally': async (load, w, t) => {
    const refusing = await pullE2E(t, w, { load, globalExtra: DISPATCH_ONLY });
    refusing.stub.failMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') ? 403 : 0);
    const res = await refusing.run();
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /pull snapshot could not be prepared/);
    const local = await pullE2E(t, w, { load, localPaused: false });
    local.stub.failMatching = refusing.stub.failMatching;
    const ran = await local.run(local.markLocalRun);
    assert.equal(ran.code, 0, ran.stderr);
    assert.equal(local.ranLocally(), true);
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0);
  },

  'a snapshot upload that fails with a server error is retried and the ticket then runs to its own exit': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    let uploads = 0;
    fx.stub.failMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') && ++uploads <= 2 ? 503 : 0);
    const running = fx.run();
    await fx.enqueued();
    await fx.run1({ exit: 2 });
    assert.equal((await running).code, 2);
    assert.equal(uploads, 3);
  },

  'a pull ticket the queue marks lost exits 75': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const running = fx.run();
    const id = await fx.enqueued();
    await fx.claim();
    await fx.runner.start();
    await reapExpiredLease(w, id);
    const res = await running;
    assert.equal(res.code, 75, res.stderr);
    assert.equal(await supervisorExit(fx), 75);
    assert.equal(resultOf(fx, id).reason, 'runner-lost');
  },

  'a cancel the queue records without proof leaves the pull ticket unresolved: exit 1, the attempt kept': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const running = fx.run();
    const id = await fx.enqueued();
    await fx.claim();
    await fx.runner.start();
    await (await w.su()).query(`UPDATE lane_dispatch.tickets SET state = 'cancelled', finished_at = now(), result = '{"kind":"cancelled","cancelConfirmed":false,"source":"operator","author":"queue"}'::jsonb WHERE id = $1`, [id]);
    const res = await running;
    assert.equal(res.code, 1, res.stderr);
    assert.equal(await supervisorExit(fx), 1);
    assert.equal(fx.attempt(id).unresolved, 'cancel-unconfirmed');
    assert.equal(resultOf(fx, id), null);
  },
};

const supervisor = (from, to) => ['supervisor.js', [from, to]];
const dispatchEnvelope = (from, to) => ['pull-dispatch-envelope.js', [from, to]];
const pullTicket = (from, to) => ['pull-ticket.js', [from, to]];
const placement = (from, to) => ['pull-placement.js', [from, to]];

const RECOVERED_SWEEP = 'a ticket whose supervisor died after the enqueue settles through the reconcile sweep exactly as the live path publishes it: one history row, the same result fields, the tail in the custom log';
const RECOVERED_WAIT = 'a ticket whose supervisor died after the enqueue settles through lane wait exactly as the live path publishes it: one history row, the same result fields, the tail in the custom log';
const NOT_PREPARED = 'a snapshot upload that fails permanently before anything is enqueued is the never-started path: nothing is queued, a dispatch-only host exits 76, another runs it locally';

const STAMPED_HEADER = 'a pull ticket carries the canonical repo name of the checkout\'s origin and the submitter\'s broker version in its header';
const CANARIES = [
  [STAMPED_HEADER, 'run.js', ['      repoName: submitRepoName,\n      weight', "      repoName: 'adhoc',\n      weight"]],
  [STAMPED_HEADER, 'repo-name.js', ['brokerVersion: BROKER_VERSION }', '}']],
  ['after a cancel the supervisor keeps polling at its own pace: a held ticket whose runner has not yet answered is not stepped in a busy loop', ...pullTicket('  const timer = setTimeout(done, ms);\n  signal?.addEventListener', '  if (signal?.aborted) return resolve();\n  const timer = setTimeout(done, ms);\n  signal?.addEventListener')],
  [RECOVERED_SWEEP, 'pull-services.js', ['    ...publicationBindingsFor(root, id),\n', '']],
  [RECOVERED_WAIT, 'pull-services.js', ['    ...publicationBindingsFor(root, id),\n', '']],
  ['a queue that stays unreachable ends `lane run` 75 with a ledgered queue-unreachable result at once, and a later sweep sends the cancel the row is owed', ...pullTicket('          if (!held) return abandonUnreachableQueue(ctx);\n', '')],
  ['a cancel while the snapshot is being prepared against a store that is down publishes 130 and queues nothing', ...supervisor('      cancelRequested: () => abortSignal.aborted,', '      cancelRequested: () => false,')],
  ['a cancel that arrives while the snapshot upload is still succeeding is acted on before anything is enqueued: 130 and no queue row', 'pull-enqueue.js', ['    if (intent.attempts.length === 0 && cancelRequested()) return { outcome: CANCELLED_BEFORE_ENQUEUE, settled: await settleCancelled() };\n', '']],
  ['a retried --id submission ends its supervisor with the duplicate exit (78), never 0 and never anything a caller could read as a cancel', ...supervisor('if (created.existing) process.exit(DUPLICATE_SUBMISSION_EXIT);', 'if (created.existing) process.exit(0);')],
  ['a pull supervisor killed by a signal leaves `lane run` exit 1, never 130, even after the caller was interrupted', 'run.js', ['(ended.code === 0 || ended.code === 130)', '(ended.code === null || ended.code === 0 || ended.code === 130)']],
  ['a SIGINT with no proven stop never makes `lane run` exit 130: the unconfirmed cancel is unresolved, exit 1', 'run.js', ['(ended.code === 0 || ended.code === 130)', 'true']],
  ['a requested priority tier reaches the queue\'s priority column: medium 4 by default, high 7', ...dispatchEnvelope('priority: pullQueuePriority(enriched.priorityRequested)', 'priority: 0')],
  ['a second supervisor reuses the readiness verdict the first stored: no lifecycle read, no queue login', 'pull-placement.js', ['if (stored?.key === key && age >= 0 && age < ttl && !failedSince) return stored.verdict;', '']],
  [NOT_PREPARED, ...supervisor('if (!(await proveNeverEnqueued({ ...ctx, ...(cancelled ? { neverEnqueuedCause: \'cancelled\' } : {}) })).proof) {', 'if (true) {')],
  [NOT_PREPARED, ...pullTicket('    await persistPull(run, { neverEnqueued: true, ...(ctx.neverEnqueuedExit === undefined ? {} : { neverEnqueuedExit: ctx.neverEnqueuedExit }), ...(ctx.neverEnqueuedCause === undefined ? {} : { neverEnqueuedCause: ctx.neverEnqueuedCause }) });\n', '')],

  ['T32: no eligible principal on a dispatch-only host is a retryable refusal, exit 76, and nothing is enqueued', ...supervisor('`${skippedSummary()}; ${route.reason}`, { rebindable: true, noRunner: true, retryable: true }', '`${skippedSummary()}; ${route.reason}`, { rebindable: true, noRunner: true, retryable: false }')],
  ['a pull-only host whose placement probe keeps failing refuses 76 saying pull dispatch is unavailable, not that no runners are configured (BRAIN-1275)', ...supervisor("    if (route.reason && route.route === 'legacy' && pushRunners(globalCfg).length === 0) {", "    if (false) {")],
  ['T32: a withdraw the queue committed on a dispatch-only host is a retryable refusal, exit 76', ...supervisor("'withdrawn from the pull queue', { neverStarted: true, noRunner: true, retryable: true }", "'withdrawn from the pull queue', { neverStarted: true, noRunner: true, retryable: false }")],
  // PKG-775: the configuration read before the wait is used, so the lane added since is not seen
  [LISTED_WHILE_QUEUED, ...supervisor('const dispatchOnly = isDispatchOnly((globalCfg = reloadGlobalConfig(globalCfg, { onError: (err) => recordConfigReloadError(root, err) })), enriched.localLane);', 'const dispatchOnly = isDispatchOnly(globalCfg, enriched.localLane);')],
  // PKG-775: the list is matched on the repository alone, so every lane of acme/app counts as listed
  [OTHER_LISTED_WHILE_QUEUED, 'config.js', ['cfg.localLanes.includes(localLane)', "cfg.localLanes.some((key) => key.split('/').slice(0, 2).join('/') === localLane.split('/').slice(0, 2).join('/'))"]],
  ['a ticket nobody claims within its queued timeout is withdrawn and, where this host may run it, runs locally', ...pullTicket('return queuedTooLong(run, attempt) ? expireQueued(run, attempt) :', 'return false ? expireQueued(run, attempt) :')],
  ['T2: while the queue has not committed the withdraw the command never runs locally and the supervisor keeps waiting', ...pullTicket("if (!(await withdrawLocked(run)).proof) return { state: 'queued', next: run.cfg.pollMs };", 'if (false) return { state: \'queued\', next: run.cfg.pollMs };')],
  ['T14: with pull switched off a pull runner is never consulted: no queue connection, no object request (the push flow itself is pinned by the pull-push-golden recording)', ...placement("if (!pullConfigured(cfg)) return { route: 'legacy' };", '')],
  ['T14: a ticket a push runner takes reaches no pull code: no queue connection, no object request, even with the queue failing', ...placement("if (pushChosen) return { route: 'push' };", '')],
  ['a finished pull ticket exits with the job\'s own exit code, publishes one result and writes one history row', ...pullTicket("case 'confirmed':\n      return Number.isInteger(outcome.exitCode) ? outcome.exitCode : 1;", "case 'confirmed':\n      return 0;")],
  ['a proven cancel of a queued pull ticket exits 130', ...pullTicket('return CANCELLED_EXIT;', 'return 0;')],
  ['a pull ticket the queue marks lost exits 75', ...pullTicket('return Number.isInteger(outcome.exitCode) ? outcome.exitCode : LOST_EXIT;', 'return 0;')],
  ['a cancel the queue records without proof leaves the pull ticket unresolved: exit 1, the attempt kept', ...pullTicket("    case 'unresolved':\n      return 1;", "    case 'unresolved':\n      return 0;")],
];

describe('pull placement and settlement through a real supervisor', { skip: pgSkipOption, timeout: scaledMs(900_000) }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  afterAll(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());
  for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, { timeout: scaledMs(120_000) }, async (t) => scenario(realSrc, await World.create(cluster), t));
  for (const [name, file, mutation] of CANARIES) {
    test(`canary: with "${mutation[0].trim().slice(0, 70)}" removed, "${name}" fails`, { timeout: scaledMs(150_000) }, async (t) => {
      const world = await World.create(cluster);
      const failure = await assertCanaryFails(file, mutation, (load) => SCENARIOS[name](load, world, t));
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0].slice(0, 160)}`);
    });
  }
});

// PKG-797: their own block and budget, so the shared block's 900 s are not spent on them
const NEVER_CLAIMED_SCENARIOS = {
  [NEVER_CLAIMED]: async (load, w, t) => {
    // the production poll, and the stop lands while the supervisor's queue read is in flight: it has already looked for a stop in this step.
    // The hold is armed before the start: the supervisor's first queue read is the one right after its enqueue, so no 15 s poll is waited out
    const hold = path.join(makeTmpDir('pkg797-hold-', t), 'hold');
    fs.writeFileSync(hold, '');
    const fx = await pullE2E(t, w, { load, localPaused: true, queueHold: hold, lanePull: { pollMs: 15_000 } });
    const run = fx.spawnRun();
    const id = await fx.enqueued();
    const queuedBy = Date.now();
    await until(() => fs.existsSync(`${hold}.entered`));
    assert.equal(fx.attempt(id)?.pull?.stage, 'QUEUED');
    const signalledAt = Date.now();
    run.child.kill('SIGTERM');
    await sleep(300);
    fs.rmSync(hold);
    await until(() => resultOf(fx, id) !== null, proofMs(load, 60_000));
    const tookMs = Date.now() - signalledAt;
    assert.ok(tookMs <= scaledMs(5_000), `the result was on disk ${tookMs} ms after the signal; a fleet build kills the tree after ${scaledMs(5_000)} ms`);
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 130, run.stderr());
    const result = resultOf(fx, id);
    assert.deepEqual([result.exit, result.neverClaimed], [130, true]);
    assert.ok(Number.isInteger(result.waitedMs) && result.waitedMs >= signalledAt - queuedBy, `waitedMs ${result.waitedMs} is under the ${signalledAt - queuedBy} ms it waited`);
  },

  [RETURNED_NOT_NEVER]: async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const run = fx.spawnRun();
    const id = await fx.enqueued();
    await fx.claim();
    await fx.runner.release();
    await until(async () => { const row = await fx.ticket(id); return row.state === 'queued' && row.epoch === 1; });
    run.child.kill('SIGTERM');
    assert.equal(await within(run.exited, 60_000, 'lane run ending'), 130, run.stderr());
    const row = await fx.ticket(id);
    assert.deepEqual([row.state, row.result.source, row.host], ['cancelled', 'queued', null], 'the cleared host cannot tell this ticket from one never taken');
    const result = resultOf(fx, id);
    assert.equal(result.exit, 130);
    assert.equal('neverClaimed' in result, false, 'a machine took this ticket once');
  },
};

const NEVER_CLAIMED_CANARIES = [
  [NEVER_CLAIMED, 'pull-publication.js', ['neverClaimed: true, ', '']],
  [NEVER_CLAIMED, ...pullTicket('    ...queuedCancelSpan(row, decision),\n', '')],
  // the stop that arrived during the in-flight read waits out the 15 s poll
  [NEVER_CLAIMED, ...pullTicket('if (!stopStepped && ', 'if (false && ')],
  [RETURNED_NOT_NEVER, 'pull-publication.js', ['entry.epoch !== 0', 'entry.host !== null']],
];

describe('a cancelled shared-queue job says when no machine ever took it', { skip: pgSkipOption, timeout: scaledMs(400_000) }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  afterAll(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());
  for (const [name, scenario] of Object.entries(NEVER_CLAIMED_SCENARIOS)) test(name, { timeout: scaledMs(120_000) }, async (t) => scenario(realSrc, await World.create(cluster), t));
  for (const [name, file, mutation] of NEVER_CLAIMED_CANARIES) {
    test(`canary: with "${mutation[0].trim().slice(0, 70)}" removed, "${name}" fails`, { timeout: scaledMs(150_000) }, async (t) => {
      const world = await World.create(cluster);
      const failure = await assertCanaryFails(file, mutation, (load) => NEVER_CLAIMED_SCENARIOS[name](load, world, t));
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0].slice(0, 160)}`);
    });
  }
});
