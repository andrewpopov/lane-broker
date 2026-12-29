// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { after as afterAll, afterEach, before, describe, test } from 'node:test';
import { readAttempt, supervisorAlive, updateAttempt } from '../src/attempts.js';
import { atomicWriteJson, paths, readJsonSafe } from '../src/state.js';
import { sha256Hex } from '../src/s3-presign.js';
import { freshEnv, laneRun, scaledMs } from './helpers.js';
import { waitBudget } from './helpers/canary-budget.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { advancing, ARTIFACT_PATH, artifactsStream, deadQueue, definePullSuite, pullFixture, transportError } from './helpers/pull-fixture.js';
import { pullE2E } from './helpers/pull-e2e.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, tid, World } from './lane-dispatch-fixture.js';

/** PKG-708: `lane run --detach --leave --dispatch-key`: submit a test and leave, with no process waiting on the submitting machine. */

const CRASH = new Error('killed');
const GLOBAL_CFG = { runners: [], runnerLostAfterMs: 0 };
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const ctxFor = (fx) => (ticket) => fx.ctx({ generation: ticket.generation });
// the real path writes `leaveRequested` in the attempt's first write (createAttempt); the in-process fixture's attempt is created without it
const leave = (fx) => updateAttempt(fx.state, fx.id, fx.generation, { leaveRequested: true });
const readIf = (file) => (fs.existsSync(file) ? fs.readFileSync(file, 'utf8').trim() : null);
const ticketCount = async (w) => (await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n;

async function until(fn, timeoutMs = 60_000) {
  for (const deadline = Date.now() + scaledMs(waitBudget(timeoutMs)); !(await fn()); await sleep(100)) if (Date.now() > deadline) assert.fail('timed out waiting');
}

async function withBrokerEnv(state, fn) {
  const { home } = freshEnv();
  const previous = { home: process.env.LANE_BROKER_HOME, state: process.env.LANE_BROKER_STATE };
  Object.assign(process.env, { LANE_BROKER_HOME: home, LANE_BROKER_STATE: state });
  try {
    return await fn();
  } finally {
    for (const [name, value] of [['LANE_BROKER_HOME', previous.home], ['LANE_BROKER_STATE', previous.state]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

async function silenced(fn) {
  const [out, err] = [process.stdout.write, process.stderr.write];
  process.stdout.write = () => true;
  process.stderr.write = () => true;
  try {
    return await fn();
  } finally {
    Object.assign(process.stdout, { write: out });
    Object.assign(process.stderr, { write: err });
  }
}

const committingQueue = (fx) => ({ ...fx.queue, enqueueFenced: async (args) => { await fx.queue.enqueueFenced(args); throw CRASH; } });

const STOP = 'a leaving run returns left once the queue holds the row: it publishes nothing and keeps the attempt';
const CANCEL_WHILE_LEAVING = 'a cancel that arrives while the supervisor would leave keeps it polling, and the cancel reaches the queue';
const ROW_SEEN = 'a sweep held at its last allowed step keeps a left ticket out of its errors only when the queue just answered with a row, never for a stale reference';
const QUEUED_SWEEP = 'with a left ticket queued a sweep advances reconcile.lastSuccess; with the queue unreachable, or its lock taken while the queue is down, it does not';
const AGE_OUT = 'the sweep\'s 24-hour age-out never ends a left ticket: the error stays in the report and nothing is published';
const RETENTION = 'an unanswered enqueue of a left ticket past the row retention is looked up in the queue before it is called lost, and is never sent again';
const KILLED = 'a supervisor killed after the queue answered and before the answer was recorded ends with one row and one result after a sweep, also after a refused force-settle';
const CANCEL = 'lane cancel settles a left queued ticket at once; a running one stays held (exit 1) and settles on a later pass';
const LATE_FILES = 'a late result never replaces a file changed after its ticket was submitted, says so and keeps its exit code; the same bytes install again';
const FINISHED_AT = 'a left result is dated by the queue\'s end of the run, so an old pass reconciled after a newer failure never decides the reuse';
const OUTAGE = 'a left submission whose enqueue reply was lost stays unresolved through a sustained outage: not lost, not moved local, no cancel owed';
const REBUILT = 'a left result rebuilt from the ledger after the attempt is gone still keeps a file changed since the submit';
const LOG_GONE = 'a left ticket whose log object is gone still settles with its exit code and says the log is gone';

const SCENARIOS = {
  [STOP]: async (load, w, t) => {
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.prepare();
    let polls = 0;
    const out = await fx.run({ leaveWhenQueued: true, sleep: async () => { assert.ok(++polls < 5, 'the supervisor kept polling a queued ticket instead of leaving'); } });
    assert.deepEqual(out, { outcome: 'left' });
    assert.ok(fx.pull().enqueue.seenRowAt, 'it left only after the queue answered with a row');
    assert.equal((await fx.row()).state, 'queued', 'the ticket still waits in the queue');
    assert.equal(fx.published(), null, 'nothing was published');
    assert.equal(readAttempt(fx.state, fx.id).leaveRequested, true, 'the attempt is kept for the reconcile');
  },

  [CANCEL_WHILE_LEAVING]: async (load, w, t) => {
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.prepare();
    let cancelled = false;
    fx.hooks.afterEnqueueStage = () => { cancelled = true; };
    let polls = 0;
    const out = await fx.run({ leaveWhenQueued: true, cancelRequested: () => cancelled, sleep: async () => { assert.ok(++polls < 10, 'the cancelled ticket never settled'); } });
    assert.notEqual(out.outcome, 'left', 'a pending cancel is sent before the supervisor may leave');
    assert.equal(out.outcome, 'cancelled');
    assert.equal((await fx.row()).state, 'cancelled', 'the cancel reached the queue');
    assert.equal(fx.published().exit, 130);
  },

  [ROW_SEEN]: async (load, w, t) => {
    const { sweepOrphans } = await load('reconcile-sweep.js');
    // the first `staleCalls` enqueues are answered with a stale queue reference, so the pass reaches its last allowed step still enqueuing
    const sweepWith = (fx, staleCalls) => {
      let calls = 0;
      const queue = { ...fx.queue, enqueueFenced: async (args) => (++calls <= staleCalls ? { state: 'stale-queue-ref' } : fx.queue.enqueueFenced(args)) };
      return sweepOrphans(fx.state, { globalCfg: GLOBAL_CFG, force: true, pullContext: (ticket) => fx.ctx({ generation: ticket.generation, queue }) });
    };
    const answered = await pullFixture(t, w, { load });
    await leave(answered);
    await answered.prepare();
    await answered.killSupervisor();
    const swept = await sweepWith(answered, 2);
    assert.equal(swept.ran, true, swept.reason);
    assert.deepEqual(swept.results.map((r) => [r.id, r.state]), [[answered.id, 'running']]);
    assert.ok(answered.pull().enqueue.seenRowAt, 'the last step recorded the row');
    assert.deepEqual(swept.errors, [], 'the queue answered with a row in this pass: no error');
    assert.ok(readIf(paths(answered.state).reconcileLastSuccess), 'reconcile.lastSuccess advanced');

    const stale = await pullFixture(t, w, { load, id: tid(2), stub: answered.stub });
    await leave(stale);
    await stale.prepare();
    await stale.killSupervisor();
    const staleSwept = await sweepWith(stale, 99);
    assert.deepEqual(staleSwept.results.map((r) => [r.id, r.state]), [[stale.id, 'running']]);
    assert.deepEqual(staleSwept.errors.map((e) => e.id), [stale.id], 'a waiting step from a stale reference read no row: it stays an error');
    assert.equal(readIf(paths(stale.state).reconcileLastSuccess), null);
  },

  [QUEUED_SWEEP]: async (load, w, t) => {
    const { sweepOrphans } = await load('reconcile-sweep.js');
    const { withTicketLock } = await load('pull-envelope.js');
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.enqueue();
    await fx.killSupervisor();
    const lastSuccess = () => readIf(paths(fx.state).reconcileLastSuccess);
    const sweep = (now, over = {}) => sweepOrphans(fx.state, { globalCfg: GLOBAL_CFG, force: true, now, pullContext: (ticket) => fx.ctx({ generation: ticket.generation, ...over }) });

    const ok = await sweep(1_000_000);
    assert.deepEqual(ok.results.map((r) => [r.id, r.state]), [[fx.id, 'running']]);
    assert.deepEqual(ok.errors, [], 'a left ticket the queue holds is no sweep error');
    assert.equal(lastSuccess(), new Date(1_000_000).toISOString());

    const down = await sweep(2_000_000, { queue: deadQueue(fx) });
    assert.deepEqual(down.errors.map((e) => e.id), [fx.id], 'an unreachable queue is an error');
    assert.equal(lastSuccess(), new Date(1_000_000).toISOString());

    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let locked = false;
    const holding = withTicketLock(fx.state, fx.id, async () => { locked = true; await gate; }, { lockTimeoutMs: 2000 });
    await until(async () => locked);
    try {
      const contended = await sweep(3_000_000, { queue: deadQueue(fx), lockTimeoutMs: 200 });
      assert.deepEqual(contended.errors.map((e) => e.id), [fx.id], 'a sweep that could not take the ticket lock never read the queue');
    } finally {
      release();
      await holding;
    }
    assert.equal(lastSuccess(), new Date(1_000_000).toISOString());
    assert.equal(fx.published(), null);
  },

  [AGE_OUT]: async (load, w, t) => {
    const { sweepOrphans } = await load('reconcile-sweep.js');
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.enqueue();
    await fx.killSupervisor();
    const now = Date.now();
    const hours = (n) => new Date(now - n * 3_600_000).toISOString();
    atomicWriteJson(paths(fx.state).sweepLast, { ran: hours(1), ok: false, errors: [{ id: fx.id, state: 'error', reason: 'boom', transient: false, firstSeenAt: hours(25) }] });
    const swept = await sweepOrphans(fx.state, { globalCfg: GLOBAL_CFG, force: true, now, reconcileAttempt: async () => ({ settled: false, state: 'error', reason: 'boom' }) });
    assert.deepEqual(swept.results.map((r) => [r.id, r.state]), [[fx.id, 'error']], 'not settled reconcile-gave-up');
    assert.deepEqual(swept.errors.map((e) => [e.id, e.state]), [[fx.id, 'error']], 'the error stays in the report');
    assert.ok(readAttempt(fx.state, fx.id));
    assert.equal(fx.published(), null);
  },

  [RETENTION]: async (load, w, t) => {
    const cfg = { rowRetentionMs: 1000 };
    const fx = await pullFixture(t, w, { load, cfg });
    await leave(fx);
    await fx.prepare();
    await assert.rejects(fx.step({ queue: committingQueue(fx) }), CRASH);
    assert.equal(fx.pull().enqueue.seenRowAt, null, 'the answer was never recorded');
    fx.clock.now += 5000;
    let sends = 0;
    const counting = { ...fx.queue, enqueueFenced: async (args) => { sends += 1; return fx.queue.enqueueFenced(args); } };
    const step = await fx.step({ queue: counting });
    assert.equal(fx.published(), null, 'not lost: the queue still holds the row');
    assert.equal(step.state, 'waiting');
    assert.ok(fx.pull().enqueue.seenRowAt, 'the row the queue holds is recorded as seen');
    assert.equal((await fx.step({ queue: counting })).state, 'queued');
    assert.equal(sends, 0, 'nothing is sent again after the retention');

    // an ordinary ticket in the same state is lost, as before
    const plain = await pullFixture(t, w, { load, cfg, id: tid(3), stub: fx.stub });
    await plain.prepare();
    await assert.rejects(plain.step({ queue: committingQueue(plain) }), CRASH);
    plain.clock.now += 5000;
    await plain.step();
    assert.equal(plain.published()?.exit, 75);
  },

  [KILLED]: async (load, w, t) => {
    const { sweepOrphans } = await load('reconcile-sweep.js');
    const { cancelCommand } = await load('cancel.js');
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.prepare();
    await assert.rejects(fx.step({ queue: committingQueue(fx) }), CRASH);
    await fx.killSupervisor();
    const forced = await withBrokerEnv(fx.state, () => silenced(() => cancelCommand(fx.id, { forceSettle: true })));
    assert.equal(forced.exitCode, 1, 'force-settle refuses a ticket submitted with --leave while its first enqueue is replayed');
    assert.equal(fx.published(), null);
    const first = await sweepOrphans(fx.state, { globalCfg: GLOBAL_CFG, force: true, pullContext: ctxFor(fx) });
    assert.deepEqual(first.results.map((r) => [r.id, r.state]), [[fx.id, 'running']]);
    await fx.runner.claim();
    await fx.runner.start();
    await fx.runner.finish({ exit: 0, ...(await fx.runner.putOutputs({ log: 'done\n' })) });
    const second = await sweepOrphans(fx.state, { globalCfg: GLOBAL_CFG, force: true, pullContext: ctxFor(fx) });
    assert.deepEqual(second.results.map((r) => [r.id, r.state, r.exit]), [[fx.id, 'adopted', 0]]);
    assert.equal(fx.writes.length, 1, 'one result');
    assert.equal(await ticketCount(w), 1, 'one row');
  },

  [CANCEL]: async (load, w, t) => {
    const { cancelAttempt } = await load('cancel.js');
    const { sweepOrphans } = await load('reconcile-sweep.js');
    const queued = await pullFixture(t, w, { load });
    await leave(queued);
    await queued.enqueue();
    await queued.killSupervisor();
    const cancelled = await silenced(() => cancelAttempt(queued.state, queued.id, readAttempt(queued.state, queued.id), { orphanOnly: true, pullContext: ctxFor(queued) }));
    assert.equal(cancelled.exitCode, 0);
    assert.equal(queued.published().exit, 130);
    assert.equal((await queued.row()).state, 'cancelled');

    const running = await pullFixture(t, w, { load, id: tid(2), stub: queued.stub });
    await leave(running);
    await running.hold();
    await running.killSupervisor();
    const held = await silenced(() => cancelAttempt(running.state, running.id, readAttempt(running.state, running.id), { orphanOnly: true, pullContext: ctxFor(running) }));
    assert.equal(held.exitCode, 1, 'still held');
    assert.equal(running.published(), null);
    await running.runner.finishCancelled(true);
    const swept = await sweepOrphans(running.state, { globalCfg: GLOBAL_CFG, force: true, pullContext: ctxFor(running) });
    assert.deepEqual(swept.results.map((r) => [r.id, r.state]), [[running.id, 'cancelled']], 'settled on a later pass');
    assert.equal(running.published().exit, 130);
  },

  [LATE_FILES]: async (load, w, t) => {
    const later = new Date(Date.now() + 60_000);
    const plant = (fx, text) => {
      const dest = path.join(fx.worktreeRoot, ARTIFACT_PATH);
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      fs.writeFileSync(dest, text);
      fs.utimesSync(dest, later, later);
      return dest;
    };
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.hold();
    const dest = plant(fx, '{"newer":1}');
    await fx.runner.finish({ exit: 2, ...(await fx.runner.putOutputs({ log: 'late\n', artifacts: artifactsStream(fx.id, { [ARTIFACT_PATH]: '{"late":1}' }) })) });
    assert.equal((await fx.step()).state, 'settled');
    assert.equal(fx.published().exit, 2, 'the exit code stays');
    assert.match(fx.published().remoteArtifactsWarning ?? '', /refused reports\/run\/output\.json: changed since this ticket was submitted/);
    assert.equal(fs.readFileSync(dest, 'utf8'), '{"newer":1}', 'the newer file is kept');

    const again = await pullFixture(t, w, { load, id: tid(2), stub: fx.stub });
    await leave(again);
    await again.hold();
    plant(again, '{"same":1}');
    await again.runner.finish({ exit: 0, ...(await again.runner.putOutputs({ log: 'ok\n', artifacts: artifactsStream(again.id, { [ARTIFACT_PATH]: '{"same":1}' }) })) });
    assert.equal((await again.step()).state, 'settled');
    assert.equal(again.published().exit, 0);
    assert.equal(again.published().remoteArtifactsWarning, undefined, 'the same bytes are no conflict');
  },

  [FINISHED_AT]: async (load, w, t) => {
    const { readLedger } = await load('pull-ledger.js');
    const { pullFinishedResult } = await load('pull-publication.js');
    const { decideReuse } = await load('result-cache.js');
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.hold();
    await fx.runner.finish({ exit: 0, runMs: 1000 });
    assert.equal((await fx.step()).state, 'settled');
    const entry = readLedger(fx.state, fx.id);
    const rowEnd = new Date((await fx.row()).finished_at).getTime();
    assert.ok(Number.isFinite(entry.finishedAt), 'the ledger entry carries the end the queue recorded');
    assert.ok(Math.abs(entry.finishedAt - rowEnd) <= 1, `${entry.finishedAt} vs ${rowEnd}`);

    // an old pass fetched late and a newer failure of the same content, reconciled in reverse order
    const createdAt = 1_000_000;
    const publication = { createdAt, attemptStartedAt: createdAt, enriched: { id: fx.id } };
    const finished = (exit, finishedAt, acceptedAt) => pullFinishedResult(publication, { result: { kind: 'completed', protocol: 1, exit, runMs: 1000, infraError: false }, decision: { kind: 'finished', exit }, host: 'a2', finishedAt, acceptedAt }, null, {});
    const oldPass = finished(0, createdAt + 10_000, createdAt + 900_000);
    const newFailure = finished(1, createdAt + 20_000, createdAt + 21_000);
    assert.equal(oldPass.endedAt, createdAt + 10_000, 'dated when the test ended, not when it was fetched');
    assert.equal(oldPass.waitedMs, 9_000, 'the wait does not contain the time until the reconcile');
    const rows = [newFailure, oldPass].map((row) => ({ ...row, contentKey: 'k' }));
    assert.equal(decideReuse(rows, { contentKey: 'k', now: createdAt + 1_000_000, passTtlMs: 3_600_000, redTtlMs: 0 }).action, 'run', 'the newer failure decides: the old pass is not served');
  },

  [OUTAGE]: async (load, w, t) => {
    const { recordQueueCall } = await load('queue-health.js');
    const { owedCancelIds } = await load('pull-envelope.js');
    const fx = await pullFixture(t, w, { load, cfg: { queueUnreachableAfterMs: 60_000, localFallbackAfterMs: 1000 } });
    await leave(fx);
    await fx.prepare();
    await recordQueueCall(fx.state, false, fx.clock.now);
    // a stale answer first (the step that makes a local fallback possible), then a commit whose reply is lost, then nothing answers
    let sends = 0;
    const enqueueFenced = async (args) => {
      if (++sends === 1) return { state: 'stale-queue-ref' };
      if (sends === 2) await fx.queue.enqueueFenced(args);
      throw transportError;
    };
    const queue = { ...deadQueue(fx), queueRef: (...args) => (sends < 2 ? fx.queue.queueRef(...args) : Promise.reject(transportError)), enqueueFenced };
    const out = await fx.run({ queue, leaveWhenQueued: true, localFallback: { enabled: true, couldAdmitNow: async () => true }, ...advancing(fx, 100) });
    assert.deepEqual(out, { outcome: 'unresolved', reason: 'pull-unreachable' });
    assert.equal(fx.published(), null, 'nothing was settled');
    assert.deepEqual(owedCancelIds(fx.state), [], 'no cancel is owed');
    assert.equal(readAttempt(fx.state, fx.id).executor, 'remote');
    assert.equal(readAttempt(fx.state, fx.id).unresolved, 'pull-unreachable');
    assert.equal((await fx.row()).state, 'queued', 'the queue holds the test');
  },

  [REBUILT]: async (load, w, t) => {
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.hold();
    const dest = path.join(fx.worktreeRoot, ARTIFACT_PATH);
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    fs.writeFileSync(dest, '{"newer":1}');
    fs.utimesSync(dest, new Date(Date.now() + 60_000), new Date(Date.now() + 60_000));
    await fx.runner.finish(await fx.runner.putOutputs({ log: 'late\n', artifacts: artifactsStream(fx.id, { [ARTIFACT_PATH]: '{"late":1}' }) }));
    fx.hooks.afterLedger = () => { throw CRASH; };
    await assert.rejects(fx.step(), CRASH);
    delete fx.hooks.afterLedger;
    fs.rmSync(path.join(paths(fx.state).attempts, `${fx.id}.json`));
    const step = await fx.step();
    assert.deepEqual([step.state, step.reconstructed], ['settled', true]);
    assert.equal(fs.readFileSync(dest, 'utf8'), '{"newer":1}', 'the newer file is kept');
    assert.match(fx.published().remoteArtifactsWarning ?? '', /changed since this ticket was submitted/);
  },

  [LOG_GONE]: async (load, w, t) => {
    const { OBJECT_RETRY_PASSES } = await load('pull-ticket.js');
    const fx = await pullFixture(t, w, { load });
    await leave(fx);
    await fx.hold();
    const body = 'never in the store\n';
    await fx.runner.finish({ exit: 4, logSha256: sha256Hex(body), logBytes: Buffer.byteLength(body) });
    let step;
    for (let pass = 0; pass < OBJECT_RETRY_PASSES + 2; pass++) {
      step = await fx.step();
      if (step.state === 'settled') break;
    }
    assert.equal(step.state, 'settled');
    assert.equal(fx.published().exit, 4, 'the exit code arrives');
    assert.match(fx.published().remoteLogWarning ?? '', /not retrieved after \d+ passes/);
  },
};

const CANARIES = [
  [STOP, 'pull-ticket.js', ['    if (ctx.leaveWhenQueued && mayLeave(', '    if (false && mayLeave(']],
  [CANCEL_WHILE_LEAVING, 'left-attempt.js', ['&& !cancelling;', ';']],
  [ROW_SEEN, 'pull-ticket.js', ['...(rowSeen ? { rowSeen: true } : {})', '']],
  [ROW_SEEN, 'pull-recover.js', [', ...leaving }', ' }']],
  [QUEUED_SWEEP, 'reconcile-sweep.js', ['if (attempt.leaveRequested === true && leftAndHeld(outcome)) error = null;', '']],
  [AGE_OUT, 'reconcile-sweep.js', ['error && attempt.leaveRequested !== true && ', 'error && ']],
  [RETENTION, 'pull-enqueue.js', ['attempt?.leaveRequested === true ? await queue.get(id) : null', 'null']],
  [KILLED, 'cancel.js', ['if (attempt?.leaveRequested === true) {', 'if (false) {']],
  [LATE_FILES, 'pull-ticket.js', ['entry.leftSubmittedAt === undefined ? undefined : ', 'true ? undefined : ']],
  [OUTAGE, 'pull-ticket.js', ['          if (!held) return abandonUnreachableQueue(ctx);\n', '          return abandonUnreachableQueue(ctx);\n']],
  [OUTAGE, 'pull-ticket.js', ["if (!held && isNamed(err, 'QueueError') && hostDownSince", "if (isNamed(err, 'QueueError') && hostDownSince"]],
  [REBUILT, 'pull-ticket.js', ['...(left ? { leftSubmittedAt: run.envelope?.publication?.createdAt ?? attempt.startedAt } : {}),', '']],
  [LATE_FILES, 'left-attempt.js', [' && dest.sha256 !== file.sha256', '']],
  [FINISHED_AT, 'pull-ticket.js', ['...(finishedAt === undefined ? {} : { finishedAt }),', '']],
  [FINISHED_AT, 'pull-publication.js', ['const ends = [finishedAt, acceptedAt]', 'const ends = [acceptedAt]']],
];

definePullSuite('PKG-708: a left pull ticket is settled only through the queue', SCENARIOS, CANARIES);

// ---- through real supervisors and the CLI ----

const resultOf = (fx, id) => readJsonSafe(path.join(paths(fx.state).results, `${id}.json`));
const historyOf = (fx, ids) => (fs.existsSync(paths(fx.state).history) ? fs.readFileSync(paths(fx.state).history, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse).filter((row) => ids.includes(row.id)) : []);
const leaveRun = (fx, key, extra = []) => fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--leave', '--dispatch-key', key, ...extra, '--', 'true']);

const USAGE = '--leave without --detach or without --dispatch-key exits 64 and submits nothing';
const LEAVES = 'lane run --leave returns the queued id, its supervisor ends by itself, a resubmit prints the same id, status shows it left, and lane reconcile publishes it once';
const INTENT = 'leaveRequested is on the stored attempt before the queue receives the enqueue';
const FORTY = 'forty left tickets keep no lane-broker process, and after a restart of the submitting machine one forced sweep publishes forty results and forty history rows';

const E2E = {
  [USAGE]: async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    for (const extra of [['--detach', '--leave'], ['--leave', '--dispatch-key', 'leave:usage'], ['--leave']]) {
      const res = await fx.run(fx.markLocalRun, extra);
      assert.equal(res.code, 64, `${extra.join(' ')}: ${res.stderr}`);
      assert.match(res.stderr, /--leave needs --detach and --dispatch-key/);
    }
    assert.equal(await ticketCount(w), 0, 'nothing was submitted');
    assert.deepEqual(fx.supervisorExits(), [], 'no supervisor was started');
    assert.equal(fx.ranLocally(), false);
  },

  [LEAVES]: async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const key = 'leave:r:1';
    const first = await leaveRun(fx, key, ['--log', 'leave-run.log']);
    assert.equal(first.code, 0, first.stderr);
    const id = first.stdout.trim();
    t.after(() => fx.lane(['cancel', id]));
    assert.match(first.stderr, new RegExp(`detached ${id}; log leave-run\\.log; reattach with: lane wait ${id}`), 'the printed log path is the one given');
    const attempt = fx.attempt(id);
    assert.equal(attempt.leaveRequested, true);
    assert.equal(fs.realpathSync(path.dirname(attempt.logPath)), fs.realpathSync(fx.repoDir), 'a relative --log is stored resolved against the submitting directory');
    // gone by its recorded pid and start time, and it ended 0 by itself
    await until(async () => !supervisorAlive(fx.attempt(id)));
    await until(async () => fx.supervisorExits().length === 1);
    assert.deepEqual(fx.supervisorExits(), [0]);
    assert.equal((await fx.ticket(id)).state, 'queued', 'the ticket still waits in the queue');
    assert.equal(resultOf(fx, id), null);

    const again = await leaveRun(fx, key);
    assert.equal(again.code, 0, again.stderr);
    assert.equal(again.stdout.trim(), id, 'the same id');
    assert.equal(await ticketCount(w), 1, 'one row');

    const spawnLog = path.join(path.dirname(fx.state), 'reconcile-spawns');
    const status = await laneRun(['status', '--json'], { env: { ...fx.env, LANE_BROKER_TEST_NO_STATUS_RECONCILE: '', LANE_BROKER_TEST_RECONCILE_SPAWN_LOG: spawnLog }, cwd: fx.repoDir, bin: load.laneBin });
    assert.equal(status.code, 0, status.stderr);
    const row = JSON.parse(status.stdout).remote.find((r) => r.id === id);
    assert.deepEqual([row.left, row.orphaned], [true, false]);
    await until(async () => fs.existsSync(spawnLog));
    // the sweep status started finds the left ticket queued: no error, so reconcile.lastSuccess advances
    await until(async () => readIf(paths(fx.state).reconcileLastSuccess) !== null);

    await fx.run1({ exit: 3, log: 'left and finished\n' });
    const elsewhere = path.dirname(fx.state);
    const reconciled = await laneRun(['reconcile', '--now', '--json'], { env: fx.env, cwd: elsewhere, bin: load.laneBin });
    assert.equal(reconciled.code, 0, reconciled.stderr);
    assert.deepEqual(JSON.parse(reconciled.stdout).results.filter((r) => r.id === id).map((r) => [r.state, r.exit]), [['adopted', 3]]);
    assert.equal(resultOf(fx, id).exit, 3);
    assert.match(fs.readFileSync(path.join(fx.repoDir, 'leave-run.log'), 'utf8'), /left and finished/, 'the log lands in the submitting directory');
    assert.equal(historyOf(fx, [id]).length, 1);
    assert.equal((await fx.wait(id)).code, 3);
    await laneRun(['reconcile', '--now'], { env: fx.env, cwd: elsewhere, bin: load.laneBin });
    assert.equal(historyOf(fx, [id]).length, 1, 'exactly one history row');
  },

  [INTENT]: async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const dir = path.dirname(fx.state);
    const [ready, go] = [path.join(dir, 'enqueue-ready'), path.join(dir, 'enqueue-go')];
    const env = { ...fx.env, LANE_BROKER_TEST_HOLD_AT: 'pull-before-enqueue', LANE_BROKER_TEST_HOLD_READY: ready, LANE_BROKER_TEST_HOLD_GO: go };
    t.after(() => fs.writeFileSync(go, 'x'));
    const running = laneRun(['run', '--repo', 'r', '--lane', 'default', '--detach', '--leave', '--dispatch-key', 'leave:intent', '--', 'true'], { env, cwd: fx.repoDir, bin: load.laneBin });
    await until(async () => fs.existsSync(ready));
    const [file] = fs.readdirSync(paths(fx.state).attempts).filter((name) => name.endsWith('.json'));
    const id = file.replace(/\.json$/, '');
    assert.equal(fx.attempt(id).leaveRequested, true, 'the intent is on the attempt before the queue has the enqueue');
    assert.equal(await ticketCount(w), 0);
    fs.writeFileSync(go, 'x');
    const res = await running;
    assert.equal(res.code, 0, res.stderr);
    assert.equal(res.stdout.trim(), id);
    t.after(() => fx.lane(['cancel', id]));
  },

  [FORTY]: async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const N = 40;
    const ids = [];
    for (let batch = 0; batch < N; batch += 8) {
      const runs = await Promise.all(Array.from({ length: Math.min(8, N - batch) }, (_, i) => leaveRun(fx, `leave:forty:${batch + i}`)));
      for (const res of runs) {
        assert.equal(res.code, 0, res.stderr);
        ids.push(res.stdout.trim());
      }
    }
    assert.equal(new Set(ids).size, N);
    t.after(async () => { for (const id of ids) await fx.lane(['cancel', id]); });
    // no lane-broker process belongs to any of them: each recorded supervisor (pid and start time) is gone
    await until(async () => ids.every((id) => !supervisorAlive(fx.attempt(id))), 120_000);
    assert.equal(await ticketCount(w), N);

    const expected = {};
    for (let i = 0; i < N; i++) {
      await fx.claim();
      const claimed = fx.runner.claimed.id;
      await fx.runner.start();
      await fx.runner.finish({ exit: i % 3, ...(await fx.runner.putOutputs({ log: `run ${i}\n` })) });
      expected[claimed] = i % 3;
    }
    assert.deepEqual(Object.keys(expected).sort(), [...ids].sort());

    // the machine restarted: both boot ids change, the state root is kept
    const rebooted = { ...fx.env, LANE_BROKER_BOOT_ID: 'after-restart', LANE_BROKER_KERNEL_BOOT_ID: 'after-restart-kernel' };
    assert.ok(ids.every((id) => fx.attempt(id).supervisor.bootId !== 'after-restart'));
    const swept = await laneRun(['reconcile', '--now', '--json'], { env: rebooted, cwd: fx.repoDir, bin: load.laneBin });
    assert.equal(swept.code, 0, swept.stderr);
    const results = JSON.parse(swept.stdout).results.filter((r) => ids.includes(r.id));
    assert.deepEqual(results.filter((r) => r.state !== 'adopted'), [], 'every left ticket settled in one sweep');
    assert.equal(results.length, N);
    for (const id of ids) assert.equal(resultOf(fx, id)?.exit, expected[id], id);
    const history = historyOf(fx, ids);
    assert.equal(history.length, N);
    assert.equal(new Set(history.map((row) => row.id)).size, N);
  },
};

const E2E_CANARIES = [
  [USAGE, 'run.js', ['  if (leave && (!detach || dispatchKey === undefined)) return refuseLeaveUsage();\n', '']],
  [INTENT, 'supervisor.js', ['leaveRequested: enriched.leave === true, ', '']],
  [INTENT, 'attempts.js', ['...(leaveRequested ? { leaveRequested: true } : {}),', '']],
  [INTENT, 'run.js', ['...(leave ? { leave: true } : {}),', '']],
];

describe('PKG-708: --leave through real supervisors', { skip: pgSkipOption, timeout: scaledMs(1_800_000) }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  afterAll(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());
  for (const [name, scenario] of Object.entries(E2E)) test(name, { timeout: scaledMs(name === FORTY ? 420_000 : 180_000) }, async (t) => scenario(realSrc, await World.create(cluster), t));
  for (const [name, file, mutation] of E2E_CANARIES) {
    test(`canary: with "${mutation[0].trim().slice(0, 70)}" removed, "${name.slice(0, 60)}" fails`, { timeout: scaledMs(180_000) }, async (t) => {
      const world = await World.create(cluster);
      const failure = await assertCanaryFails(file, mutation, (load) => E2E[name](load, world, t));
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0].slice(0, 160)}`);
    });
  }
});
