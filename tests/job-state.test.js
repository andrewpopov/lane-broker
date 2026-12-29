import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, gitFixture, laneRun, writeGlobalConfig, writeRepoConfig } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { PACKAGE_FILE, jobKey, loadJob } from '../src/job-packages.js';
import { checkoutState, jobExit, openJob, readAttempts, verdictOf } from '../src/job-state.js';
import { jobCommand } from '../src/job.js';
import { buildManifest } from '../src/remote-manifest.js';
import { buildResult } from '../src/remote-runner.js';
import { infraEvidence } from '../src/cpu-limit.js';
import { buildExecHeader } from '../src/remote-client.js';
import { serializeHeader } from '../src/remote-stream.js';
import { DEADLINE_EXCEEDED_REASON } from '../src/reasons.js';

const ORIGIN = 'https://github.com/acme/widgets.git';
const JOB_LANE = { weight: 2, cpuCores: 2, remote: true };
const SETUP_LANE = { ...JOB_LANE, remoteSetup: [['true']] };
const FILES = ['tests/a.test.js', 'tests/b.test.js', 'tests/sub/c.test.js', 'src/x.js'];
const GLOBAL = { maxLaneWeight: 4 };
const LOADER = new URL('./fixtures/job-queue-loader.mjs', import.meta.url).href;

const jobDef = (overrides = {}) => ({
  lane: 'job-deep',
  limitMinutes: 15,
  command: ['node', '--test', '{files}'],
  packages: { top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } },
  ...overrides,
});
const partsDef = (parts) => ({ lane: 'job-deep', limitMinutes: 15, command: ['sh', 'scripts/gate.sh'], parts });

/** A committed checkout with an origin, `.lane-broker.json` and `.test-packages.json`. */
function fixture(t, { def = jobDef(), lane = JOB_LANE, origin = ORIGIN, dirName = 'repo', extra = {} } = {}) {
  const root = path.join(makeTmpDir('job-state-', t), dirName);
  fs.mkdirSync(root);
  gitFixture(['init', '-q'], root);
  for (const file of FILES) {
    fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
    fs.writeFileSync(path.join(root, file), `// ${file}\n`);
  }
  for (const [file, text] of Object.entries(extra)) fs.writeFileSync(path.join(root, file), text);
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': lane } });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory: ['tests/**/*.test.js'], jobs: { deep: def } }));
  commit(root, 'fixture');
  if (origin) gitFixture(['remote', 'add', 'origin', origin], root);
  return root;
}

function commit(root, message) {
  gitFixture(['add', '-A'], root);
  gitFixture(['commit', '-q', '-m', message], root);
}

const open = (root, extra = {}) => openJob({ root, job: 'deep', globalCfg: GLOBAL, ...extra });

function opened(root, extra) {
  const result = open(root, extra);
  assert.deepEqual(result.problems, []);
  return result;
}

/** A runner's result record as `buildResult` writes it, for ticket `ticketId`; `infraError` comes from `infraEvidence`. */
function resultFor(t, job, { ticketId, protocol = job.protocol, phase = 'command', generation = 0, manifestHash = job.manifestHash, kind = 'completed', exit = 0, signal = null, settlement, reason = null }) {
  const dir = makeTmpDir('job-state-ticket-', t);
  if (phase !== null) fs.writeFileSync(path.join(dir, 'phase'), phase);
  const header = { protocol, ticketId, generation, manifest: { manifestHash } };
  return buildResult(header, dir, { kind, exit, signal, reason, settlement: settlement ?? infraEvidence({ startedAt: Date.now(), exit, signal, cpuScoped: false }) });
}

function rowFor(t, job, { id = crypto.randomUUID(), state = 'finished', host = 'runner-a', result: given, ...opts } = {}) {
  const result = given !== undefined ? given : resultFor(t, job, { ...opts, ticketId: id });
  return { id, state, host, created_at: '2026-12-28T10:00:00.000Z', started_at: '2026-12-28T10:00:05.000Z', finished_at: '2026-12-28T10:02:05.000Z', result };
}

const keyOf = (job, pkg, attempt) => jobKey({ repo: job.repo, job: 'deep', tree: job.tree, pkg, attempt });

class Sink {
  text = '';
  write(chunk) {
    this.text += chunk;
    return true;
  }
}

/** A queue whose `ticketByKey` answers from `rows`; every other method throws and is recorded. */
function queueOf(rows, { failKey } = {}) {
  const record = { looked: [], other: [], roots: [] };
  const queue = new Proxy({}, {
    get: (_, name) => {
      if (name === 'then') return undefined;
      if (name === 'ticketByKey') {
        return async (key) => {
          record.looked.push(key);
          if (key === failKey) throw new Error('connection refused');
          return rows[key] ?? null;
        };
      }
      return async () => {
        record.other.push(String(name));
        throw new Error(`${String(name)} must not be called`);
      };
    },
  });
  const servicesFor = (cfg, root) => {
    record.roots.push(root);
    return { available: true, queue };
  };
  return { servicesFor, record };
}

async function status(root, rows, { json = true, failKey } = {}) {
  const { servicesFor, record } = queueOf(rows, { failKey });
  const out = new Sink();
  const err = new Sink();
  const { exitCode } = await jobCommand('status', ['--job', 'deep', ...(json ? ['--json'] : [])], { cwd: root, out, err, globalCfg: GLOBAL, servicesFor });
  return { exitCode, out: out.text, err: err.text, json: json && out.text ? JSON.parse(out.text) : null, record };
}

// ---- verdicts: only the broker's classifier gives green, with everything expected worked out here ----

test('a completed result, exit 0, phase command, with the hash of this checkout is green', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  assert.equal(job.protocol, 2);
  assert.deepEqual(verdictOf(rowFor(t, job), job), { verdict: 'green' });
});

test('the same result with the hash of one changed file is lost and names the hash mismatch', (t) => {
  const root = fixture(t, { lane: SETUP_LANE });
  const job = opened(root);
  fs.appendFileSync(path.join(root, 'src/x.js'), '// edited\n');
  const other = buildManifest(root).manifestHash;
  gitFixture(['checkout', '-q', '--', 'src/x.js'], root);
  assert.notEqual(other, job.manifestHash);
  const result = verdictOf(rowFor(t, job, { manifestHash: other }), job);
  assert.equal(result.verdict, 'lost');
  assert.match(result.reason, /manifestHash mismatch/);
});

test('exit 0 with phase setup, with no phase, and with a signal are each lost', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  for (const opts of [{ phase: 'setup' }, { phase: null }, { signal: 'SIGTERM' }]) {
    assert.equal(verdictOf(rowFor(t, job, opts), job).verdict, 'lost', JSON.stringify(opts));
  }
});

test('the protocol comes from the lane: a protocol 1 result is lost for a lane with setup; without setup it is green only with infraError false', (t) => {
  const withSetup = opened(fixture(t, { lane: SETUP_LANE }));
  assert.equal(verdictOf(rowFor(t, withSetup, { protocol: 1 }), withSetup).verdict, 'lost');
  const plain = opened(fixture(t));
  assert.equal(plain.protocol, 1);
  const green = rowFor(t, plain);
  assert.equal(green.result.infraError, false);
  assert.deepEqual(verdictOf(green, plain), { verdict: 'green' });
  const unsure = rowFor(t, plain, { settlement: {} });
  assert.equal('infraError' in unsure.result, false);
  assert.equal(verdictOf(unsure, plain).verdict, 'lost');
  // a protocol 2 result for a lane without setup does not bind either
  assert.equal(verdictOf(rowFor(t, plain, { protocol: 2 }), plain).verdict, 'lost');
});

test('a run refused before its start (completed, exit 64, infraError true) is lost, for both protocols', (t) => {
  for (const lane of [JOB_LANE, SETUP_LANE]) {
    const job = opened(fixture(t, { lane }));
    const row = rowFor(t, job, { exit: 64, settlement: infraEvidence({ error: 'the runner refused the snapshot', startedAt: null, exit: 64 }) });
    assert.equal(row.result.infraError, true);
    assert.equal(verdictOf(row, job).verdict, 'lost', `protocol ${job.protocol}`);
  }
});

test('exit 0 with a signal is lost for protocol 1', (t) => {
  const job = opened(fixture(t));
  assert.equal(verdictOf(rowFor(t, job, { signal: 'SIGKILL' }), job).verdict, 'lost');
});

test('a result of generation 1 is lost', (t) => {
  const job = opened(fixture(t));
  assert.equal(verdictOf(rowFor(t, job, { generation: 1 }), job).verdict, 'lost');
});

test('an unproven cancel is lost and its line has a reason', async (t) => {
  const root = fixture(t);
  const job = opened(root);
  const unproven = rowFor(t, job, { state: 'cancelled', kind: 'cancelled', exit: null, settlement: {} });
  assert.deepEqual(verdictOf(unproven, job), { verdict: 'lost', reason: 'cancel not confirmed (runner)' });
  const rows = { [keyOf(job, 'top', 1)]: unproven, [keyOf(job, 'sub', 1)]: rowFor(t, job) };
  const result = await status(root, rows, { json: false });
  assert.equal(result.exitCode, 75);
  assert.match(result.out, /^top: lost, attempt 1, .*cancel not confirmed \(runner\)$/m);
});

test('kind refused with exit 64 is lost, not red', (t) => {
  const job = opened(fixture(t));
  const result = verdictOf(rowFor(t, job, { kind: 'refused', exit: 64, settlement: {}, reason: 'lane not served here' }), job);
  assert.equal(result.verdict, 'lost');
  assert.match(result.reason, /never ran/);
});

test('exits 124 and 137 and a cancelled ticket are cut; exit 1 is red; state lost and withdrawn are lost; queued is live', (t) => {
  const job = opened(fixture(t));
  assert.equal(verdictOf(rowFor(t, job, { exit: 124 }), job).verdict, 'cut');
  assert.equal(verdictOf(rowFor(t, job, { exit: 137 }), job).verdict, 'cut');
  assert.equal(verdictOf(rowFor(t, job, { state: 'cancelled', result: null }), job).verdict, 'cut');
  assert.deepEqual(verdictOf(rowFor(t, job, { exit: 1 }), job), { verdict: 'red', reason: 'exit 1' });
  assert.equal(verdictOf(rowFor(t, job, { state: 'lost', result: null }), job).verdict, 'lost');
  assert.equal(verdictOf(rowFor(t, job, { state: 'withdrawn', result: null }), job).verdict, 'lost');
  assert.equal(verdictOf(rowFor(t, job, { state: 'queued', result: null }), job).verdict, 'live');
});

test('a non-zero exit in deps or setup is lost and says the command never ran', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  for (const phase of ['deps', 'setup']) {
    assert.deepEqual(verdictOf(rowFor(t, job, { phase, exit: 1 }), job), { verdict: 'lost', reason: `exit 1 in ${phase}; the command never ran` });
  }
});

test('a completed exit 130 is cut', (t) => {
  const job = opened(fixture(t));
  assert.deepEqual(verdictOf(rowFor(t, job, { exit: 130 }), job), { verdict: 'cut', reason: 'exit 130' });
});

test('a completed exit 143 is cut', (t) => {
  const job = opened(fixture(t));
  assert.deepEqual(verdictOf(rowFor(t, job, { exit: 143 }), job), { verdict: 'cut', reason: 'exit 143' });
});

test('SIGKILL with exit null is cut and names the signal', (t) => {
  for (const lane of [JOB_LANE, SETUP_LANE]) {
    const job = opened(fixture(t, { lane }));
    assert.deepEqual(verdictOf(rowFor(t, job, { exit: null, signal: 'SIGKILL' }), job), { verdict: 'cut', reason: 'signal SIGKILL' });
  }
});

test('exit 75 is lost, not red', (t) => {
  const job = opened(fixture(t));
  assert.deepEqual(verdictOf(rowFor(t, job, { exit: 75 }), job), { verdict: 'lost', reason: 'exit 75' });
});

test('exit 1 is red for protocol 1, which has no phase, and in phase command for protocol 2', (t) => {
  for (const lane of [JOB_LANE, SETUP_LANE]) {
    const job = opened(fixture(t, { lane }));
    assert.deepEqual(verdictOf(rowFor(t, job, { exit: 1 }), job), { verdict: 'red', reason: 'exit 1' }, `protocol ${job.protocol}`);
  }
});

// ---- PKG-718: the real header, phases before exits, the deadline, a withdrawn key ----

test('a result made from the real exec header gives green and red, for a lane with and one without remoteSetup', (t) => {
  for (const lane of [JOB_LANE, SETUP_LANE]) {
    const root = fixture(t, { lane });
    const job = opened(root);
    const manifest = buildManifest(root);
    for (const [exit, want] of [[0, 'green'], [1, 'red']]) {
      const id = crypto.randomUUID();
      const header = buildExecHeader({
        runner: { name: 'runner-a' }, ticketId: id, generation: 0, repoKey: 'acme/widgets', lane: job.lane.lane, weight: job.lane.weight, cpuCores: 2, memoryBytes: 2 * 1024 ** 3,
        argv: ['node', '--test', 'tests/a.test.js'], relCwd: '.', remoteDeps: job.lane.remoteDeps ?? undefined, remoteSetup: job.lane.remoteSetup ?? undefined, group: job.job.group,
      });
      const parsed = JSON.parse(serializeHeader(header, manifest.entries, manifest.manifestHash));
      assert.equal(parsed.protocol, job.protocol, `protocol of ${JSON.stringify(lane)}`);
      const dir = makeTmpDir('job-state-header-', t);
      fs.writeFileSync(path.join(dir, 'phase'), 'command');
      const result = buildResult(parsed, dir, { kind: 'completed', exit, settlement: infraEvidence({ startedAt: Date.now(), exit, signal: null, cpuScoped: false }) });
      const row = { id, state: 'finished', host: 'runner-a', result };
      assert.equal(verdictOf(row, job).verdict, want, `protocol ${job.protocol}, exit ${exit}`);
    }
  }
});

test('a key whose row is withdrawn gives no attempt; the same row given to verdictOf is lost', async (t) => {
  const job = opened(fixture(t));
  const withdrawn = rowFor(t, job, { state: 'withdrawn', result: null });
  const read = await readAttempts({ lookup: async (key) => (key === keyOf(job, 'top', 1) ? withdrawn : null), opened: job });
  assert.deepEqual(read.map((p) => [p.name, p.attempts.length]), [['top', 0], ['sub', 0]]);
  assert.equal(verdictOf(withdrawn, job).verdict, 'lost');
});

test('in phase setup and deps, exit 143, exit 124 without a reason and a signal are lost; in phase command they stay cut', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  const ends = [{ exit: 143 }, { exit: 124 }, { exit: null, signal: 'SIGKILL' }];
  for (const end of ends) {
    for (const phase of ['setup', 'deps']) {
      const result = verdictOf(rowFor(t, job, { phase, ...end }), job);
      assert.equal(result.verdict, 'lost', `${phase} ${JSON.stringify(end)}`);
      assert.match(result.reason, /the command never ran/);
    }
    assert.equal(verdictOf(rowFor(t, job, { phase: 'command', ...end }), job).verdict, 'cut', `command ${JSON.stringify(end)}`);
  }
});

test('reason deadline_exceeded with exit 124 is cut in phase setup and in phase command', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  for (const phase of ['setup', 'command']) {
    const result = verdictOf(rowFor(t, job, { phase, exit: 124, reason: DEADLINE_EXCEEDED_REASON }), job);
    assert.equal(result.verdict, 'cut', phase);
    assert.match(result.reason, /deadline exceeded/);
  }
});

test('exit -1 in phase command is lost, not red', (t) => {
  const job = opened(fixture(t, { lane: SETUP_LANE }));
  assert.deepEqual(verdictOf(rowFor(t, job, { exit: -1 }), job), { verdict: 'lost', reason: 'exit -1' });
});

test('a completed exit 0 that left processes behind (groupReaped) is green', (t) => {
  const job = opened(fixture(t));
  const row = rowFor(t, job, { settlement: { ...infraEvidence({ startedAt: Date.now(), exit: 0, signal: null, cpuScoped: false }), groupReaped: true } });
  assert.equal(row.result.groupReaped, true);
  assert.deepEqual(verdictOf(row, job), { verdict: 'green' });
});

test('openJob gives the commit it read', (t) => {
  const root = fixture(t);
  assert.equal(opened(root).commit, gitFixture(['rev-parse', 'HEAD'], root).trim());
});

// ---- openJob: everything belongs to one clean commit ----

test('the hash of openJob is the one buildManifest gives with the lane remoteExclude, and with remoteOmitEscapingSymlinks', (t) => {
  const excluded = fixture(t, { lane: { ...JOB_LANE, remoteExclude: ['src/x.js'] } });
  assert.equal(opened(excluded).manifestHash, buildManifest(excluded, { exclude: ['src/x.js'] }).manifestHash);
  assert.notEqual(opened(excluded).manifestHash, buildManifest(excluded).manifestHash);

  const linked = fixture(t, { lane: { ...JOB_LANE, remoteOmitEscapingSymlinks: true } });
  fs.symlinkSync('/etc/hostname', path.join(linked, 'outside'));
  commit(linked, 'link');
  assert.equal(opened(linked).manifestHash, buildManifest(linked, { omitEscapingSymlinks: true }).manifestHash);
  assert.throws(() => buildManifest(linked));
});

test('the default branch has another remoteExclude: the checkout\'s own lane is used', (t) => {
  const root = fixture(t);
  gitFixture(['checkout', '-q', '-b', 'feature'], root);
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': { ...JOB_LANE, remoteExclude: ['src/x.js'] } } });
  commit(root, 'exclude on the branch');
  const job = opened(root);
  assert.deepEqual(job.lane.remoteExclude, ['src/x.js']);
  assert.equal(job.manifestHash, buildManifest(root, { exclude: ['src/x.js'] }).manifestHash);
});

test('a changed file, a staged file and an untracked file each exit 64', (t) => {
  const root = fixture(t);
  fs.appendFileSync(path.join(root, 'src/x.js'), '// edited\n');
  assert.equal(open(root).exitCode, 64);
  assert.match(open(root).problems[0], /commit or stash first/);
  gitFixture(['checkout', '-q', '--', 'src/x.js'], root);
  fs.writeFileSync(path.join(root, 'src/y.js'), '\n');
  assert.equal(open(root).exitCode, 64, 'untracked');
  gitFixture(['add', 'src/y.js'], root);
  assert.equal(open(root).exitCode, 64, 'staged');
});

test('a file changed by buildManifest while it runs exits 64', (t) => {
  const root = fixture(t);
  const editing = (r, o) => {
    const manifest = buildManifest(r, o);
    fs.appendFileSync(path.join(root, 'src/x.js'), '// late\n');
    return manifest;
  };
  assert.equal(open(root, { buildManifest: editing }).exitCode, 64);
});

test('a commit that changes the packages just after loadJob read the file exits 64', (t) => {
  const root = fixture(t, { def: partsDef(4) });
  const committing = (args) => {
    const loaded = loadJob(args);
    fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, jobs: { deep: partsDef(2) } }));
    commit(root, 'two parts');
    return loaded;
  };
  const result = open(root, { loadJob: committing });
  assert.equal(result.exitCode, 64);
  assert.match(result.problems[0], /HEAD moved/);
});

test('a job file or .lane-broker.json that is a tracked symlink to an ignored file exits 64, also after the target changed', (t) => {
  const root = fixture(t, { def: partsDef(4) });
  fs.writeFileSync(path.join(root, '.gitignore'), 'jobs.json\nlanes.json\n');
  fs.renameSync(path.join(root, PACKAGE_FILE), path.join(root, 'jobs.json'));
  fs.symlinkSync('jobs.json', path.join(root, PACKAGE_FILE));
  commit(root, 'job file is a link');
  assert.equal(open(root).exitCode, 64);
  assert.match(open(root).problems[0], /regular file/);
  fs.writeFileSync(path.join(root, 'jobs.json'), JSON.stringify({ version: 1, jobs: { deep: partsDef(2) } }));
  assert.equal(checkoutState(root).exitCode, 64);
  assert.equal(open(root).exitCode, 64);

  const lanes = fixture(t, { def: partsDef(4) });
  fs.writeFileSync(path.join(lanes, '.gitignore'), 'lanes.json\n');
  fs.renameSync(path.join(lanes, '.lane-broker.json'), path.join(lanes, 'lanes.json'));
  fs.symlinkSync('lanes.json', path.join(lanes, '.lane-broker.json'));
  commit(lanes, 'lane file is a link');
  assert.equal(open(lanes).exitCode, 64);
  assert.match(open(lanes).problems[0], /\.lane-broker\.json: must be tracked by git as a regular file/);
});

test('an edited file marked assume-unchanged, and one marked skip-worktree, each exit 64', (t) => {
  for (const flag of ['--assume-unchanged', '--skip-worktree']) {
    const root = fixture(t);
    gitFixture(['update-index', flag, 'src/x.js'], root);
    fs.appendFileSync(path.join(root, 'src/x.js'), '// hidden edit\n');
    assert.equal(gitFixture(['status', '--porcelain'], root), '', `${flag} hides the edit from status`);
    const result = open(root);
    assert.equal(result.exitCode, 64, flag);
    assert.match(result.problems[0], /hides edits/);
  }
});

// ---- attempts and the exit ----

test('attempt 1 gone and attempt 2 green reads green, attempt 2', async (t) => {
  const root = fixture(t);
  const job = opened(root);
  const rows = { [keyOf(job, 'top', 2)]: rowFor(t, job), [keyOf(job, 'sub', 2)]: rowFor(t, job) };
  const result = await status(root, rows);
  assert.equal(result.exitCode, 0, result.err);
  assert.deepEqual(result.json.packages.map((p) => [p.name, p.verdict, p.attempt]), [['top', 'green', 2], ['sub', 'green', 2]]);
});

test('attempt 1 red and attempt 2 green exits 0, and the line shows the red one', async (t) => {
  const root = fixture(t);
  const job = opened(root);
  const rows = { [keyOf(job, 'top', 1)]: rowFor(t, job, { exit: 1 }), [keyOf(job, 'top', 2)]: rowFor(t, job), [keyOf(job, 'sub', 1)]: rowFor(t, job) };
  const json = await status(root, rows);
  assert.equal(json.exitCode, 0);
  assert.deepEqual(json.json.packages[0].earlier, [{ attempt: 1, verdict: 'red', reason: 'exit 1' }]);
  const text = await status(root, rows, { json: false });
  assert.equal(text.exitCode, 0);
  assert.match(text.out, /^top: green, attempt 2, ticket \S+, host runner-a, waited 5s, ran 2m 0s, earlier: 1 red$/m);
});

test('one lookup that throws exits 75 and no package is called not started', async (t) => {
  const root = fixture(t);
  const job = opened(root);
  for (const json of [true, false]) {
    const result = await status(root, { [keyOf(job, 'top', 1)]: rowFor(t, job) }, { json, failKey: keyOf(job, 'sub', 3) });
    assert.equal(result.exitCode, 75);
    assert.doesNotMatch(result.out + result.err, /not started/);
    assert.match(result.out + result.err, /queue cannot answer/);
  }
  await assert.rejects(readAttempts({ lookup: async () => { throw new Error('down'); }, opened: job }), /down/);
});

test('two clones in different folders look up the same keys; a checkout with no origin exits 64', async (t) => {
  const first = await status(fixture(t, { dirName: 'one' }), {});
  const second = await status(fixture(t, { dirName: 'elsewhere', origin: 'git@github.com:Acme/widgets.git' }), {});
  assert.equal(first.record.looked.length, 10);
  assert.deepEqual(first.record.looked, second.record.looked);
  assert.ok(first.record.looked.every((key) => key.startsWith('job:acme/widgets:deep:')));
  assert.deepEqual(first.json.packages.map((p) => p.verdict), ['not started', 'not started']);
  const noOrigin = await status(fixture(t, { origin: null }), {});
  assert.equal(noOrigin.exitCode, 64);
  assert.match(noOrigin.out, /no origin/);
});

test('one green and one live is 75; one red and one live is 1; all green is 0', () => {
  assert.equal(jobExit(['green', 'live']), 75);
  assert.equal(jobExit(['red', 'live']), 1);
  assert.equal(jobExit(['green', 'not started']), 75);
  assert.equal(jobExit(['green', 'cut']), 75);
  assert.equal(jobExit(['green', 'green']), 0);
});

test('status only reads: every package printed, exit 0, no other queue method, nothing written to the state folder', async (t) => {
  const root = fixture(t, { def: partsDef(3) });
  const job = opened(root);
  const rows = Object.fromEntries(['part-1', 'part-2', 'part-3'].map((pkg) => [keyOf(job, pkg, 1), rowFor(t, job)]));
  const state = makeTmpDir('job-state-root-', t);
  const saved = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  t.after(() => (saved === undefined ? delete process.env.LANE_BROKER_STATE : (process.env.LANE_BROKER_STATE = saved)));
  const result = await status(root, rows, { json: false });
  assert.equal(result.exitCode, 0, result.err);
  for (const pkg of ['part-1', 'part-2', 'part-3']) assert.match(result.out, new RegExp(`^${pkg}: green, attempt 1`, 'm'));
  assert.deepEqual(result.record.other, []);
  assert.ok(result.record.roots.every((r) => r === undefined));
  assert.deepEqual(fs.readdirSync(state), []);
});

// ---- through the real bin/lane.js ----

function cli(root, args, { rowsFile } = {}) {
  const { env, home } = freshEnv(rowsFile ? { NODE_OPTIONS: `--import=${LOADER}`, JOB_QUEUE_ROWS_FILE: rowsFile } : {});
  writeGlobalConfig(home, GLOBAL);
  return laneRun(['job', ...args], { env, cwd: root });
}

test('with a config that names no queue: status says the queue cannot answer and exits 75; an unknown job and a missing --job exit 64', async (t) => {
  const root = fixture(t);
  const text = await cli(root, ['status', '--job', 'deep']);
  assert.equal(text.code, 75, text.stderr);
  assert.match(text.stderr, /queue cannot answer/);
  const json = await cli(root, ['status', '--job', 'deep', '--json']);
  assert.equal(json.code, 75);
  assert.equal(JSON.parse(json.stdout).ok, false);
  assert.equal((await cli(root, ['status', '--job', 'sweep'])).code, 64);
  assert.equal((await cli(root, ['status'])).code, 64);
});

test('a job file with 9 packages, and one git does not track, exit 64 from status', async (t) => {
  const packages = Object.fromEntries(Array.from({ length: 9 }, (_, i) => [`p${i}`, { match: ['tests/*.test.js'] }]));
  const nine = await cli(fixture(t, { def: jobDef({ packages }) }), ['status', '--job', 'deep']);
  assert.equal(nine.code, 64);
  assert.match(nine.stderr, /has 9 packages/);

  const root = fixture(t);
  fs.writeFileSync(path.join(root, '.gitignore'), `${PACKAGE_FILE}\n`);
  gitFixture(['rm', '-q', '--cached', PACKAGE_FILE], root);
  commit(root, 'untrack the job file');
  assert.ok(fs.existsSync(path.join(root, PACKAGE_FILE)));
  const untracked = await cli(root, ['status', '--job', 'deep']);
  assert.equal(untracked.code, 64);
  assert.match(untracked.stderr, /must be tracked by git/);
});

test('through a queue that answers: one red package exits 1 and names both; all green exits 0', async (t) => {
  const root = fixture(t);
  const tree = gitFixture(['rev-parse', 'HEAD^{tree}'], root).trim();
  const job = { repo: 'acme/widgets', tree, protocol: 1, manifestHash: buildManifest(root).manifestHash };
  const rowsFile = path.join(makeTmpDir('job-state-rows-', t), 'rows.json');
  const write = (rows) => fs.writeFileSync(rowsFile, JSON.stringify(rows));

  write({ [keyOf(job, 'top', 1)]: rowFor(t, job, { exit: 1 }), [keyOf(job, 'sub', 1)]: rowFor(t, job) });
  const red = await cli(root, ['status', '--job', 'deep'], { rowsFile });
  assert.equal(red.code, 1, red.stderr);
  assert.match(red.stdout, /^top: red, attempt 1/m);
  assert.match(red.stdout, /^sub: green, attempt 1/m);

  write({ [keyOf(job, 'top', 1)]: rowFor(t, job), [keyOf(job, 'sub', 1)]: rowFor(t, job) });
  const green = await cli(root, ['status', '--job', 'deep'], { rowsFile });
  assert.equal(green.code, 0, green.stderr);
});
