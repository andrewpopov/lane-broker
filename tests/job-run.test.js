import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { freshEnv, gitFixture, laneRun, laneSpawn, scaledMs, writeGlobalConfig, writeRepoConfig } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { PACKAGE_FILE, jobKey } from '../src/job-packages.js';
import { openJob } from '../src/job-state.js';
import { jobCommand } from '../src/job.js';
import { POLL_MS, READ_GIVE_UP_MS, RETRY_MS, SUBMIT_TRIES, childSubmitter, cleanCheck, runJob, submitArgs } from '../src/job-run.js';
import { buildResult } from '../src/remote-runner.js';
import { infraEvidence } from '../src/cpu-limit.js';
import { DEADLINE_EXCEEDED_REASON } from '../src/reasons.js';

/**
 * PKG-718: `lane job run`. The queue here is a small one in memory that follows `ld_enqueue`: one ticket per key, and a withdrawn
 * ticket gives its key up. Its lookup can return a row that was withdrawn during the read, as the real one can.
 */

const ORIGIN = 'https://github.com/acme/widgets.git';
const RUN_LANE = { weight: 2, cpuCores: 2, remote: true, localRefused: true };
const GLOBAL = { maxLaneWeight: 4 };
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

const jobDef = (overrides = {}) => ({
  lane: 'job-deep',
  limitMinutes: 15,
  command: ['node', '--test', '{files}'],
  packages: { top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } },
  ...overrides,
});
const partsDef = (parts) => ({ lane: 'job-deep', limitMinutes: 15, command: ['sh', 'scripts/gate.sh'], parts });

function fixture(t, { def = jobDef(), lane = RUN_LANE, laneName = 'job-deep', files = ['tests/a.test.js', 'tests/b.test.js', 'tests/sub/c.test.js', 'src/x.js'] } = {}) {
  const root = path.join(makeTmpDir('job-run-', t), 'repo');
  fs.mkdirSync(root);
  gitFixture(['init', '-q'], root);
  for (const file of files) {
    fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
    fs.writeFileSync(path.join(root, file), `// ${file}\n`);
  }
  writeRepoConfig(root, { version: 1, lanes: { [laneName]: lane } });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory: ['tests/**/*.test.js'], jobs: { deep: def } }));
  gitFixture(['add', '-A'], root);
  gitFixture(['commit', '-q', '-m', 'fixture'], root);
  gitFixture(['remote', 'add', 'origin', ORIGIN], root);
  return root;
}

function opened(root) {
  const result = openJob({ root, job: 'deep', globalCfg: GLOBAL });
  assert.deepEqual(result.problems, []);
  return result;
}

class Sink {
  text = '';
  write(chunk) {
    this.text += chunk;
    return true;
  }
}

const keyOf = (job, pkg, attempt) => jobKey({ repo: job.repo, job: 'deep', tree: job.tree, pkg, attempt });
const partsOfKey = (key) => {
  const parts = key.split(':');
  return { pkg: parts.at(-2), attempt: Number(parts.at(-1)) };
};

/** A queue in memory: one ticket per key; a withdrawn ticket gives its key up; finished tickets carry a runner result built by `buildResult`. */
class MemQueue {
  constructor(t, job, outcome = () => ({ exit: 0 })) {
    this.t = t;
    this.job = job;
    this.outcome = outcome; // (pkg, attempt) => result options, or null to stay queued
    this.tickets = new Map();
    this.holders = new Map();
    this.enqueued = [];
    this.cancels = 0;
    this.failLookup = false;
    this.withdrawOnLookup = new Set();
    this.onGet = null;
  }

  resultFor(id, { exit = 0, signal = null, phase = 'command', manifestHash = this.job.manifestHash, reason = null, settlement } = {}) {
    const dir = makeTmpDir('job-run-ticket-', this.t);
    fs.writeFileSync(path.join(dir, 'phase'), phase);
    const header = { protocol: this.job.protocol, ticketId: id, generation: 0, manifest: { manifestHash } };
    return buildResult(header, dir, { kind: 'completed', exit, signal, reason, settlement: settlement ?? infraEvidence({ startedAt: Date.now(), exit, signal, cpuScoped: false }) });
  }

  enqueue(key) {
    const id = crypto.randomUUID();
    this.tickets.set(id, { id, key, state: 'queued', host: null, created_at: '2026-12-28T10:00:00.000Z', started_at: null, finished_at: null, result: null });
    this.holders.set(key, id);
    this.enqueued.push(key);
    return id;
  }

  /** A ticket already in the queue: `state` queued or running, or a finished one with the given result options. */
  seed(key, { state = 'finished', ...opts } = {}) {
    const id = this.enqueue(key);
    this.enqueued.pop();
    if (state === 'finished') this.finish(id, opts);
    else this.tickets.get(id).state = state;
    return id;
  }

  finish(id, opts) {
    Object.assign(this.tickets.get(id), { state: 'finished', host: 'runner-a', started_at: '2026-12-28T10:00:05.000Z', finished_at: '2026-12-28T10:02:05.000Z', result: this.resultFor(id, opts) });
  }

  withdraw(id) {
    const row = this.tickets.get(id);
    row.state = 'withdrawn';
    if (this.holders.get(row.key) === id) this.holders.delete(row.key);
  }

  liveId(key) {
    return this.holders.get(key) ?? null;
  }

  async ticketByKey(key) {
    if (this.failLookup) throw new Error('connection refused');
    const id = this.holders.get(key);
    if (!id) return null;
    if (this.withdrawOnLookup.delete(key)) {
      // withdrawn between the queue's search for the holder and its read of the row
      this.withdraw(id);
    }
    return { ...this.tickets.get(id) };
  }

  async get(id) {
    this.onGet?.(id);
    const row = this.tickets.get(id);
    if (!row) return null;
    if (row.state === 'queued' || row.state === 'running') {
      const { pkg, attempt } = partsOfKey(row.key);
      const opts = this.outcome(pkg, attempt, id);
      if (opts) this.finish(id, opts);
    }
    return { ...row };
  }

  async cancel() {
    this.cancels += 1;
  }

  keys(pkg) {
    return [...this.tickets.values()].filter((row) => partsOfKey(row.key).pkg === pkg).map((row) => partsOfKey(row.key).attempt);
  }
}

/** A child `lane run --detach --dispatch-key` on this machine: a held key prints its holder, else one ticket is queued. `answers` scripts the first calls. */
function submitter(queue, answers = []) {
  const calls = [];
  const submit = async (args) => {
    calls.push(args);
    const key = args[args.indexOf('--dispatch-key') + 1];
    const scripted = answers.shift();
    if (typeof scripted === 'function') return scripted(key);
    if (scripted) return scripted;
    const held = queue.liveId(key);
    if (held) return { code: 0, stdout: `${held}\n`, stderr: `lane run: dispatch key ${key} is ticket ${held} (queued); not submitting again\n` };
    return { code: 0, stdout: `${queue.enqueue(key)}\n`, stderr: '' };
  };
  return { submit, calls, keys: () => calls.map((args) => args[args.indexOf('--dispatch-key') + 1]) };
}

const tick = () => new Promise((resolve) => setImmediate(resolve));

async function runOnce(job, queue, { sub = submitter(queue), isClean = () => ({ ok: true }), clock = { t: 0 }, limit = HOUR, signal, getById, lookup, setTimer } = {}) {
  const out = new Sink();
  const err = new Sink();
  const result = await runJob({
    opened: job,
    lookup: lookup ?? ((key) => queue.ticketByKey(key)),
    ...(setTimer ? { setTimer: setTimer(clock) } : {}),
    getById: getById ?? ((id) => queue.get(id)),
    submit: sub.submit,
    isClean,
    sleep: async (ms) => {
      clock.t += ms;
      await tick();
    },
    now: () => clock.t,
    out,
    err,
    laneLimitMs: limit,
    signal,
  });
  return { ...result, out: out.text, err: err.text, sub, clock };
}

const verdicts = (run) => run.packages.map((p) => [p.name, p.verdict, p.attempt]);

// ---- the rule: run again, and only what did not pass runs again ----

test('two packages, one red: exit 1; the same command again submits exactly that one as attempt 2, and exits 0 when it passes', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, (pkg, attempt) => (pkg === 'top' && attempt === 1 ? { exit: 1 } : { exit: 0 }));
  const first = await runOnce(job, queue);
  assert.equal(first.exitCode, 1, first.err);
  assert.deepEqual(first.sub.keys(), [keyOf(job, 'top', 1), keyOf(job, 'sub', 1)]);
  assert.deepEqual(verdicts(first), [['top', 'red', 1], ['sub', 'green', 1]]);
  assert.match(first.out, /^top: red, attempt 1, /m);

  const second = await runOnce(job, queue);
  assert.equal(second.exitCode, 0, second.err);
  assert.deepEqual(second.sub.keys(), [keyOf(job, 'top', 2)]);
  assert.deepEqual(verdicts(second), [['top', 'green', 2], ['sub', 'green', 1]]);
  assert.match(second.out, /^top: green, attempt 2, .*earlier: 1 red$/m);
});

test('the child is started with the lane, group, the package limit, a 10 minute timeout, the key and the exact command', (t) => {
  const job = opened(fixture(t));
  const [pkg] = job.job.packages;
  assert.deepEqual(submitArgs({ opened: job, pkg, key: keyOf(job, 'top', 1) }), [
    'run', '--detach', '--lane', 'job-deep', '--group', 'job:acme/widgets:deep', '--deadline', '15m', '--timeout', '10m', '--dispatch-key', keyOf(job, 'top', 1), '--', ...pkg.command,
  ]);
});

test('a real child gets every argument as it is, a file name with a space as one argument, the config override and the checkout as its folder', async (t) => {
  const root = fixture(t, { files: ['tests/a test.test.js', 'tests/sub/c.test.js'] });
  const job = opened(root);
  const dir = makeTmpDir('job-run-child-', t);
  const seen = path.join(dir, 'seen.json');
  const bin = path.join(dir, 'fake-lane.mjs');
  fs.writeFileSync(bin, `import fs from 'node:fs';\nfs.writeFileSync(${JSON.stringify(seen)}, JSON.stringify({ argv: process.argv.slice(2), from: process.env.LANE_BROKER_CONFIG_FROM, cwd: process.cwd() }));\nprocess.stderr.write('submitted\\n');\nprocess.stdout.write('note\\n11111111-1111-4111-8111-111111111111\\n');\n`);
  const pkg = job.job.packages.find((p) => p.name === 'top');
  const args = submitArgs({ opened: job, pkg, key: keyOf(job, 'top', 1) });
  const answer = await childSubmitter({ root, laneBin: bin })(args);
  assert.equal(answer.code, 0, answer.stderr);
  const got = JSON.parse(fs.readFileSync(seen, 'utf8'));
  assert.deepEqual(got.argv, args);
  assert.ok(got.argv.includes('tests/a test.test.js'));
  assert.equal(got.from, 'worktree');
  assert.equal(fs.realpathSync(got.cwd), fs.realpathSync(root));

  const queue = new MemQueue(t, job, () => null);
  const run = await runOnce(job, queue, { sub: { submit: async () => answer, calls: [] }, getById: async (id) => (id === '11111111-1111-4111-8111-111111111111' ? { id, state: 'withdrawn' } : assert.fail(`followed ${id}`)) });
  assert.deepEqual(run.packages.map((p) => p.ticketId), ['11111111-1111-4111-8111-111111111111', '11111111-1111-4111-8111-111111111111']);
});

// ---- limits and refusals before anything is submitted ----

test('a lane without localRefused exits 64 and names the setting; nothing is submitted', async (t) => {
  const job = opened(fixture(t, { lane: { weight: 2, cpuCores: 2, remote: true } }));
  const queue = new MemQueue(t, job);
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 64);
  assert.match(run.err, /"localRefused": true/);
  assert.deepEqual(run.sub.calls, []);
});

async function runCli(root, queue, { sub = submitter(queue), globalCfg = GLOBAL, clock = { t: 0 } } = {}) {
  const out = new Sink();
  const err = new Sink();
  const servicesFor = () => ({ available: true, queue });
  const { exitCode } = await jobCommand('run', ['--job', 'deep'], { cwd: root, out, err, globalCfg, servicesFor, submit: sub.submit, sleep: async (ms) => { clock.t += ms; await tick(); }, now: () => clock.t });
  return { exitCode, out: out.text, err: err.text, sub };
}

test('a package of 50 minutes on a lane with a limit of 15 exits 64 and names both, nothing submitted; one of 15 passes', async (t) => {
  const lane = { ...RUN_LANE, deadlineMs: 15 * MINUTE };
  const long = fixture(t, { lane, def: jobDef({ limitMinutes: 50, slow: 'the long ones' }) });
  const queue = new MemQueue(t, opened(long));
  const refused = await runCli(long, queue);
  assert.equal(refused.exitCode, 64, refused.err);
  assert.match(refused.err, /package top: its limit of 50 min is above the 15m 0s limit of lane "job-deep"/);
  assert.deepEqual(refused.sub.calls, []);
  assert.deepEqual(queue.enqueued, []);

  const fits = fixture(t, { lane });
  const ok = await runCli(fits, new MemQueue(t, opened(fits)));
  assert.equal(ok.exitCode, 0, ok.err);
  assert.equal(ok.sub.calls.length, 2);
});

test('a job of 8 parts submits all 8; 9 packages through the real bin/lane.js exit 64 and submit nothing', async (t) => {
  const eight = fixture(t, { def: partsDef(8) });
  const queue = new MemQueue(t, opened(eight));
  const all = await runCli(eight, queue);
  assert.equal(all.exitCode, 0, all.err);
  assert.equal(new Set(all.sub.keys()).size, 8);

  const packages = Object.fromEntries(Array.from({ length: 9 }, (_, i) => [`p${i}`, { match: ['tests/*.test.js'] }]));
  const nine = fixture(t, { def: jobDef({ packages }) });
  const { env, home } = freshEnv();
  writeGlobalConfig(home, GLOBAL);
  const result = await laneRun(['job', 'run', '--job', 'deep'], { env, cwd: nine });
  assert.equal(result.code, 64, result.stderr);
  assert.match(result.stderr, /has 9 packages/);
});

test('the first read fails: exit 75 and nothing is submitted', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  queue.failLookup = true;
  const run = await runCli(fixture(t), queue);
  assert.equal(run.exitCode, 75);
  assert.match(run.err, /queue cannot answer.*nothing was submitted/);
  assert.deepEqual(run.sub.calls, []);
});

// ---- one live test per package, however the commands meet ----

test('a command killed after a submit and before it read the id: a new one ends with one ticket for that package', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  const killed = submitter(queue, [(key) => {
    queue.enqueue(key);
    throw new Error('killed');
  }]);
  await assert.rejects(runOnce(job, queue, { sub: killed }), /killed/);
  const again = await runOnce(job, queue);
  assert.equal(again.exitCode, 0, again.err);
  assert.deepEqual(queue.keys('top'), [1]);
  assert.deepEqual(again.sub.keys(), [keyOf(job, 'sub', 1)]);
});

test('two commands at once give a red package one new ticket', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  queue.seed(keyOf(job, 'top', 1), { exit: 1 });
  queue.seed(keyOf(job, 'sub', 1), { exit: 0 });
  const [a, b] = await Promise.all([runOnce(job, queue), runOnce(job, queue)]);
  assert.deepEqual([a.exitCode, b.exitCode], [0, 0], `${a.err}\n${b.err}`);
  assert.deepEqual(queue.keys('top').sort(), [1, 2]);
  assert.deepEqual(queue.enqueued, [keyOf(job, 'top', 2)]);
  assert.equal(a.packages[0].ticketId, b.packages[0].ticketId);
});

test('a package whose last attempt is queued or running gets no new one', async (t) => {
  for (const state of ['queued', 'running']) {
    const job = opened(fixture(t));
    let polls = 0;
    const queue = new MemQueue(t, job, () => (polls >= 3 ? { exit: 0 } : null));
    queue.onGet = () => { polls += 1; };
    queue.seed(keyOf(job, 'top', 1), { state });
    queue.seed(keyOf(job, 'sub', 1), { state });
    const run = await runOnce(job, queue);
    assert.equal(run.exitCode, 0, run.err);
    assert.deepEqual(run.sub.calls, [], state);
    assert.match(run.err, /attempt 1 is ticket \S+ \(live\); not submitted again/);
  }
});

test('attempt 1 withdrawn while A looks it up: A gets the withdrawn row, B gets nothing; both submit attempt 1, one ticket, no attempt 2', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  const withdrawn = queue.seed(keyOf(job, 'top', 1), { state: 'queued' });
  queue.seed(keyOf(job, 'sub', 1), { exit: 0 });
  queue.withdrawOnLookup.add(keyOf(job, 'top', 1));
  const [a, b] = await Promise.all([runOnce(job, queue), runOnce(job, queue)]);
  assert.deepEqual([a.exitCode, b.exitCode], [0, 0], `${a.err}\n${b.err}`);
  assert.deepEqual(queue.enqueued, [keyOf(job, 'top', 1)]);
  assert.deepEqual(queue.keys('top'), [1, 1]);
  assert.equal(queue.tickets.get(withdrawn).state, 'withdrawn');
  assert.equal(a.packages[0].ticketId, b.packages[0].ticketId);
  assert.notEqual(a.packages[0].ticketId, withdrawn);
});

test('a package that ended with exit 0 and groupReaped is green, and the next command submits nothing', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  const settlement = { ...infraEvidence({ startedAt: Date.now(), exit: 0, signal: null, cpuScoped: false }), groupReaped: true };
  queue.seed(keyOf(job, 'top', 1), { settlement });
  queue.seed(keyOf(job, 'sub', 1), { settlement });
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 0, run.err);
  assert.deepEqual(run.sub.calls, []);
  assert.deepEqual(verdicts(run), [['top', 'green', 1], ['sub', 'green', 1]]);
});

test('attempt 1 gone and attempt 2 red gives attempt 3; five attempts used gives none, and the line says to change a file and commit', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  queue.seed(keyOf(job, 'top', 2), { exit: 1 });
  queue.seed(keyOf(job, 'sub', 1), { exit: 0 });
  const third = await runOnce(job, queue);
  assert.deepEqual(third.sub.keys(), [keyOf(job, 'top', 3)]);
  assert.equal(third.exitCode, 0, third.err);

  const spent = opened(fixture(t));
  const full = new MemQueue(t, spent);
  for (let attempt = 1; attempt <= 5; attempt += 1) full.seed(keyOf(spent, 'top', attempt), { exit: 1 });
  full.seed(keyOf(spent, 'sub', 1), { exit: 0 });
  const none = await runOnce(spent, full);
  assert.equal(none.exitCode, 1);
  assert.deepEqual(none.sub.calls, []);
  assert.deepEqual(verdicts(none), [['top', 'red', 5], ['sub', 'green', 1]]);
  assert.match(none.err, /package top: all 5 attempts of this tree are used; change a file and commit it/);
  assert.match(none.err, /an empty commit or a new message keeps the tree/);
});

test('B starts while A still follows another package; A\'s attempt 2 ended red before B read: B submits attempt 3, and A still reports attempt 2', async (t) => {
  const job = opened(fixture(t));
  let release = false;
  const queue = new MemQueue(t, job, (pkg, attempt) => {
    if (pkg === 'sub') return release ? { exit: 0 } : null;
    return attempt === 2 ? { exit: 1 } : { exit: 0 };
  });
  queue.seed(keyOf(job, 'top', 1), { exit: 1 });
  let b = null;
  const getById = async (id) => {
    const row = await queue.get(id);
    if (b === null && queue.tickets.get(id).key === keyOf(job, 'top', 2) && row.state === 'finished') {
      b = runOnce(job, queue, { sub: submitter(queue, [(key) => { release = true; return { code: 0, stdout: `${queue.enqueue(key)}\n`, stderr: '' }; }]) });
    }
    return row;
  };
  const a = await runOnce(job, queue, { getById });
  const bDone = await b;
  assert.deepEqual(a.sub.keys(), [keyOf(job, 'top', 2), keyOf(job, 'sub', 1)]);
  assert.deepEqual(verdicts(a), [['top', 'red', 2], ['sub', 'green', 1]]);
  assert.equal(a.exitCode, 1);
  assert.deepEqual(bDone.sub.keys(), [keyOf(job, 'top', 3)]);
  assert.deepEqual(verdicts(bDone), [['top', 'green', 3], ['sub', 'green', 1]]);
  assert.equal(bDone.exitCode, 0, bDone.err);
});

test('B read attempt 1 red before A submitted attempt 2, which has ended red when B submits: B gets that ticket and makes no new one', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  queue.seed(keyOf(job, 'top', 1), { exit: 1 });
  queue.seed(keyOf(job, 'sub', 1), { exit: 0 });
  let aSubmitted = null;
  const isClean = () => {
    // A's submission and its red end both happen between B's read and B's own submission
    if (aSubmitted === null) aSubmitted = queue.seed(keyOf(job, 'top', 2), { exit: 1 });
    return { ok: true };
  };
  const b = await runOnce(job, queue, { isClean });
  assert.deepEqual(b.sub.keys(), [keyOf(job, 'top', 2)]);
  assert.deepEqual(queue.keys('top').sort(), [1, 2]);
  assert.deepEqual(verdicts(b), [['top', 'red', 2], ['sub', 'green', 1]]);
  assert.equal(b.packages[0].ticketId, aSubmitted);
  assert.equal(b.exitCode, 1);
});

// ---- the checkout must stay the one that was read ----

test('a file edited after the first of three submissions: the other two are never submitted, exit 64', async (t) => {
  const job = opened(fixture(t, { def: partsDef(3) }));
  const queue = new MemQueue(t, job);
  let checks = 0;
  const isClean = () => (checks++ === 0 ? { ok: true } : { ok: false, problem: 'the checkout has edited, staged or untracked files; commit or stash first' });
  const run = await runOnce(job, queue, { isClean });
  assert.equal(run.exitCode, 64);
  assert.deepEqual(run.sub.keys(), [keyOf(job, 'part-1', 1)]);
  assert.match(run.err, /edited, staged or untracked/);
  assert.match(run.err, /submitted: package part-1, attempt 1, ticket /);
});

test('the check before each submission sees an edited file and an empty commit', (t) => {
  const root = fixture(t);
  const job = opened(root);
  const check = cleanCheck(root, job);
  assert.deepEqual(check(), { ok: true });
  fs.appendFileSync(path.join(root, 'src/x.js'), '// edited\n');
  assert.equal(check().ok, false);
  gitFixture(['checkout', '-q', '--', 'src/x.js'], root);
  gitFixture(['commit', '-q', '--allow-empty', '-m', 'empty'], root);
  const moved = check();
  assert.equal(moved.ok, false);
  assert.match(moved.problem, /HEAD moved/);
});

test('git commit --allow-empty between two submissions: the second is never submitted, exit 64', async (t) => {
  const root = fixture(t);
  const queue = new MemQueue(t, opened(root));
  const sub = submitter(queue, [(key) => {
    gitFixture(['commit', '-q', '--allow-empty', '-m', 'empty'], root);
    return { code: 0, stdout: `${queue.enqueue(key)}\n`, stderr: '' };
  }]);
  const run = await runCli(root, queue, { sub });
  assert.equal(run.exitCode, 64, run.err);
  assert.equal(sub.calls.length, 1);
  assert.match(run.err, /HEAD moved/);
});

test('a ticket whose result carries another hash ends lost, and the next command submits that package', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, (pkg, attempt) => (pkg === 'top' && attempt === 1 ? { manifestHash: 'f'.repeat(64) } : { exit: 0 }));
  const first = await runOnce(job, queue);
  assert.equal(first.exitCode, 75);
  assert.equal(first.packages[0].verdict, 'lost');
  assert.match(first.packages[0].reason, /manifestHash/);
  const second = await runOnce(job, queue);
  assert.deepEqual(second.sub.keys(), [keyOf(job, 'top', 2)]);
  assert.equal(second.exitCode, 0, second.err);
});

// ---- following by id ----

test('an accepted ticket withdrawn while it waits is lost, and the command ends', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, (pkg, attempt, id) => {
    if (pkg !== 'top') return { exit: 0 };
    queue.withdraw(id);
    return null;
  });
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 75);
  assert.deepEqual(verdicts(run), [['top', 'lost', 1], ['sub', 'green', 1]]);
  assert.equal(run.packages[0].reason, 'withdrawn');
});

test('a ticket that is gone from the queue is lost', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  queue.onGet = (id) => {
    if (partsOfKey(queue.tickets.get(id)?.key ?? 'x:x').pkg === 'top') queue.tickets.delete(id);
  };
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 75);
  assert.equal(run.packages[0].verdict, 'lost');
  assert.match(run.packages[0].reason, /gone from the queue/);
});

test('a result with reason deadline_exceeded and exit 124 is cut, not red', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, (pkg) => (pkg === 'top' ? { exit: 124, reason: DEADLINE_EXCEEDED_REASON } : { exit: 0 }));
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 75);
  assert.equal(run.packages[0].verdict, 'cut');
});

test('reads that fail for 11 minutes exit 75; for 5 minutes and then succeed, the verdict', async (t) => {
  for (const [failMs, want] of [[11 * MINUTE, 75], [5 * MINUTE, 0]]) {
    const job = opened(fixture(t));
    const queue = new MemQueue(t, job);
    const clock = { t: 0 };
    const getById = async (id) => {
      if (clock.t < failMs) throw new Error('connection reset');
      return queue.get(id);
    };
    const run = await runOnce(job, queue, { clock, getById });
    assert.equal(run.exitCode, want, run.err);
    if (want === 75) {
      assert.match(run.err, /has not answered/);
      assert.ok(clock.t >= 10 * MINUTE && clock.t < 11 * MINUTE, `gave up at ${clock.t}`);
    } else {
      assert.deepEqual(verdicts(run), [['top', 'green', 1], ['sub', 'green', 1]]);
    }
  }
});

test('Ctrl-C while following cancels no ticket and says that run picks the job up', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, () => null);
  const controller = new AbortController();
  const getById = async (id) => {
    controller.abort();
    return queue.get(id);
  };
  const run = await runOnce(job, queue, { getById, signal: controller.signal });
  assert.equal(run.exitCode, 130);
  assert.match(run.err, /no ticket was cancelled/);
  assert.match(run.err, /lane job run` picks the job up/);
  assert.equal(queue.cancels, 0);
  assert.ok([...queue.tickets.values()].every((row) => row.state === 'queued'));
});

// ---- the child's answer ----

test('a child that exits 64: its message unchanged, its code returned, no more submitted', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  const message = 'lane run: dispatch key is held by another owner\n';
  const run = await runOnce(job, queue, { sub: submitter(queue, [{ code: 64, stdout: '', stderr: message }]) });
  assert.equal(run.exitCode, 64);
  assert.ok(run.err.includes(message), run.err);
  assert.equal(run.sub.calls.length, 1);
});

test('a child that exits 75 three times: exit 75; 76 three times: exit 76; 76 once and then 0: followed', async (t) => {
  for (const code of [75, 76]) {
    const job = opened(fixture(t));
    const queue = new MemQueue(t, job);
    const failing = { code, stdout: '', stderr: `lane run: try ${code}\n` };
    const run = await runOnce(job, queue, { sub: submitter(queue, [failing, failing, failing]) });
    assert.equal(run.exitCode, code);
    assert.equal(run.sub.calls.length, 3);
    assert.equal(new Set(run.sub.keys()).size, 1, 'the same key every time');
    assert.equal(run.clock.t, 2 * RETRY_MS);
    assert.ok(run.err.includes(`lane run: try ${code}\n`));
  }
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job);
  const run = await runOnce(job, queue, { sub: submitter(queue, [{ code: 76, stdout: '', stderr: 'no runner\n' }]) });
  assert.equal(run.exitCode, 0, run.err);
  assert.deepEqual(run.sub.keys(), [keyOf(job, 'top', 1), keyOf(job, 'top', 1), keyOf(job, 'sub', 1)]);
});

test('73: the holder is followed to its verdict; 73 with no holder left, or with a withdrawn row, is tried again', async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, (pkg) => (pkg === 'top' ? { exit: 1 } : { exit: 0 }));
  const elsewhere = (key) => {
    queue.enqueue(key);
    return { code: 73, stdout: '', stderr: 'held by a ticket this machine did not submit\n' };
  };
  const held = await runOnce(job, queue, { sub: submitter(queue, [elsewhere]) });
  assert.equal(held.exitCode, 1, held.err);
  assert.equal(held.sub.calls.length, 2);
  assert.deepEqual(verdicts(held), [['top', 'red', 1], ['sub', 'green', 1]]);

  for (const withdrawn of [false, true]) {
    const other = opened(fixture(t));
    const q = new MemQueue(t, other);
    const gone = (key) => {
      if (withdrawn) {
        q.enqueue(key);
        q.withdrawOnLookup.add(key);
      }
      return { code: 73, stdout: '', stderr: 'held elsewhere\n' };
    };
    const run = await runOnce(other, q, { sub: submitter(q, [gone]) });
    assert.equal(run.exitCode, 0, run.err);
    assert.deepEqual(run.sub.keys(), [keyOf(other, 'top', 1), keyOf(other, 'top', 1), keyOf(other, 'sub', 1)], `withdrawn ${withdrawn}`);
    assert.equal(run.clock.t >= RETRY_MS, true);
  }
});

test('a package found green is not followed, and the poll waits between reads', async (t) => {
  const job = opened(fixture(t));
  let polls = 0;
  const queue = new MemQueue(t, job, () => (polls >= 2 ? { exit: 0 } : null));
  queue.onGet = () => { polls += 1; };
  queue.seed(keyOf(job, 'sub', 1), { exit: 0 });
  const run = await runOnce(job, queue);
  assert.equal(run.exitCode, 0, run.err);
  assert.equal(run.clock.t, POLL_MS);
});

// ---- an execution that may still be running, Ctrl-C, deadlines ----

const ENDS = {
  'lost by the reaper': { state: 'lost', result: () => ({ kind: 'lost', reason: 'runner-lost', author: 'queue' }), held: true },
  'cancel not confirmed by the runner': { state: 'cancelled', result: (done) => ({ ...done, kind: 'cancelled', cancelConfirmed: false }), held: true },
  'cancelled by an operator': { state: 'cancelled', result: () => ({ kind: 'cancelled', author: 'queue', source: 'operator' }), held: true },
  'publisher gone': { state: 'finished', result: (done) => ({ ...done, kind: 'unfinished', reason: 'publisher-gone' }), held: true },
  'cancel confirmed': { state: 'cancelled', result: (done) => ({ ...done, kind: 'cancelled', cancelConfirmed: true }), held: false },
  'lost at the release cap, never started': { state: 'lost', result: () => ({ kind: 'lost', reason: 'release-cap', author: 'queue' }), held: false },
};

test('an attempt that ended without a confirmed stop is not submitted again; one proven stopped is', async (t) => {
  for (const [name, end] of Object.entries(ENDS)) {
    const job = opened(fixture(t));
    const queue = new MemQueue(t, job);
    const id = queue.seed(keyOf(job, 'top', 1), { state: 'running' });
    Object.assign(queue.tickets.get(id), { state: end.state, result: end.result(queue.resultFor(id)) });
    const run = await runOnce(job, queue);
    assert.deepEqual(queue.keys('top'), end.held ? [1] : [1, 2], name);
    assert.equal(run.exitCode, end.held ? 75 : 0, `${name}: ${run.err}`);
    assert.equal(/may still be running/.test(run.err), end.held, `${name}: ${run.err}`);
  }
});

const never = () => new Promise(() => {});

test('Ctrl-C ends the command while a lookup, a submission or a read has not answered', { timeout: scaledMs(20_000) }, async (t) => {
  for (const stuck of ['lookup', 'submit', 'holder', 'read']) {
    const job = opened(fixture(t));
    const queue = new MemQueue(t, job, () => null);
    const controller = new AbortController();
    let submits = 0;
    const hang = () => {
      setImmediate(() => controller.abort());
      return never();
    };
    const run = await runOnce(job, queue, {
      signal: controller.signal,
      ...(stuck === 'lookup' ? { lookup: hang } : {}),
      ...(stuck === 'submit' ? { sub: { submit: hang } } : {}),
      ...(stuck === 'holder' ? { sub: { submit: async () => ({ code: (submits += 1) && 73, stdout: '', stderr: '' }) }, lookup: async () => (submits === SUBMIT_TRIES ? hang() : null) } : {}),
      ...(stuck === 'read' ? { getById: hang } : {}),
    });
    assert.equal(run.exitCode, 130, stuck);
    assert.match(run.err, /no ticket was cancelled/, stuck);
    assert.equal(/may have been submitted/.test(run.err), stuck === 'submit' || stuck === 'holder', `${stuck}: ${run.err}`);
  }
});

test('a read that does not answer is cut at what is left of the ten minutes', { timeout: scaledMs(20_000) }, async (t) => {
  const job = opened(fixture(t));
  const queue = new MemQueue(t, job, () => null);
  const clock = { t: 0 };
  const setTimer = (c) => (ms, fire) => {
    const at = c.t + ms;
    const handle = setImmediate(() => {
      c.t = Math.max(c.t, at);
      fire();
    });
    return () => clearImmediate(handle);
  };
  let reads = 0;
  // the first ticket is silent from the start, the second one answered once, nine minutes later
  const getById = async (id) => {
    reads += 1;
    if (reads > 2) return never();
    clock.t = 9 * MINUTE;
    if (reads === 2) return queue.get(id);
    throw new Error('connection reset');
  };
  const run = await runOnce(job, queue, { clock, getById, setTimer });
  assert.equal(run.exitCode, 75, run.err);
  assert.match(run.err, /has not answered/);
  assert.equal(clock.t, READ_GIVE_UP_MS);
});

test('an unconfirmed submission is reported as maybe submitted, a usage refusal as not submitted', async (t) => {
  for (const [code, maybe] of [[75, true], [76, true], [1, true], [64, false]]) {
    const job = opened(fixture(t));
    const queue = new MemQueue(t, job);
    const failing = { code, stdout: '', stderr: '' };
    const run = await runOnce(job, queue, { sub: submitter(queue, [failing, failing, failing]) });
    assert.equal(/may have been submitted/.test(run.err), maybe, `${code}: ${run.err}`);
    assert.equal(/package top and the ones after it were not submitted/.test(run.err), !maybe, `${code}: ${run.err}`);
  }
});

test('a lane named -- is refused before anything is submitted: it would end the flags of the child', (t) => {
  const root = fixture(t, { def: jobDef({ lane: '--' }), laneName: '--' });
  const result = openJob({ root, job: 'deep', globalCfg: GLOBAL });
  assert.equal(result.exitCode, 64);
  assert.match(result.problems.join('\n'), /not "--"/);
});

test('through the real bin/lane.js, Ctrl-C ends the process while the queue does not answer', { timeout: scaledMs(60_000) }, async (t) => {
  const root = fixture(t);
  const socketDir = makeTmpDir('q-', t);
  const sockets = [];
  const server = net.createServer((socket) => sockets.push(socket));
  await new Promise((resolve) => server.listen(path.join(socketDir, '.s.PGSQL.5432'), resolve));
  t.after(() => {
    for (const socket of sockets) socket.destroy();
    server.close();
  });
  const fx = freshEnv();
  const credentialsEnvFile = path.join(fx.base, 's3.env');
  fs.writeFileSync(credentialsEnvFile, 'AWS_ACCESS_KEY_ID=a\nAWS_SECRET_ACCESS_KEY=b\n', { mode: 0o600 });
  writeGlobalConfig(fx.home, {
    ...GLOBAL,
    laneQueueUrl: `postgres://lane@${encodeURIComponent(socketDir)}/lane_queue`,
    lanePull: { rustfs: { endpoint: 'http://127.0.0.1:9', credentialsEnvFile } },
  });
  const child = laneSpawn(['job', 'run', '--job', 'deep'], { env: fx.env, cwd: root });
  t.after(() => child.kill('SIGKILL'));
  let stderr = '';
  child.stdout.resume();
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const exited = new Promise((resolve) => child.on('close', resolve));
  await Promise.race([new Promise((resolve) => server.once('connection', resolve)), exited.then((code) => assert.fail(`ended ${code} before it reached the queue: ${stderr}`))]);
  const sentAt = Date.now();
  child.kill('SIGINT');
  assert.equal(await exited, 130, stderr);
  assert.ok(Date.now() - sentAt < scaledMs(10_000), `took ${Date.now() - sentAt} ms`);
});
