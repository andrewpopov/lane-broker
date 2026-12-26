import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { writeGlobalConfig, writeRepoConfig, gitFixture, freshEnv, laneRun, waitFor } from './helpers.js';
import { setup as remoteSetup, tmpDir } from './remote-harness.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { paths, ensureStateDirs } from '../src/state.js';

/** PKG-562 S3a: what a history row records as evidence for a lane receipt. Each scenario also runs against a tree with its guard removed. */

function guarded(name, scenario, file, mutation, message) {
  test(name, () => scenario(realSrc));
  test(`canary: ${name}`, () => assertCanaryFails(file, mutation, scenario, null, message));
}

const COMMAND = ['echo', 'a', 'b'];
const SLUG = 'owner/repo';
const SHA_ID = /^[0-9a-f]{40}$/;

/** The global config fields that give a host a pull queue: fabricated 0600 files and an address nothing answers. */
function queueConfig() {
  const secret = path.join(tmpDir('secret'), 'secret');
  fs.writeFileSync(secret, 'x\n', { mode: 0o600 });
  return { laneQueueUrl: 'postgres://lane_submit_test@127.0.0.1:1/lane_queue', lanePull: { enabled: true, passwordFile: secret, caFile: secret, rustfs: { endpoint: 'https://127.0.0.1:1', credentialsEnvFile: secret } } };
}

const historyRows = (state) => {
  const file = paths(state).history;
  return fs.existsSync(file) ? fs.readFileSync(file, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)) : [];
};

/** Commits everything in `dir` under an origin whose slug is SLUG. */
function commitWithOrigin(dir) {
  gitFixture(['add', '-A'], dir);
  gitFixture(['commit', '-q', '-m', 'init'], dir);
  gitFixture(['remote', 'add', 'origin', 'https://github.com/Owner/Repo.git'], dir);
}

function runner(load, { state, env, repoDir }) {
  return async (cmd, { cwd = repoDir, extraEnv = {} } = {}) => {
    const before = historyRows(state).length;
    const done = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', ...cmd], { env: { ...env, ...extraEnv }, cwd, bin: load.laneBin });
    assert.equal(done.code, 0, done.stderr);
    await waitFor(() => historyRows(state).length > before);
    return historyRows(state).at(-1);
  };
}

/** A committed repo with a local lane. `train` is the content of `.train.json` (null: none); `prepare` runs before the commit. */
function localSetup(load, { queue = true, train = { receiptCommand: COMMAND }, prepare = () => {} } = {}) {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, ...(queue ? { ...queueConfig(), runners: [{ name: 'box', transport: 'pull' }] } : {}) });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  fs.mkdirSync(path.join(repoDir, 'sub'));
  fs.writeFileSync(path.join(repoDir, 'sub', 'keep.txt'), 'k\n');
  fs.writeFileSync(path.join(repoDir, 'tracked.txt'), 'one\n');
  if (train !== null) fs.writeFileSync(path.join(repoDir, '.train.json'), JSON.stringify(train));
  gitFixture(['init', '-q'], repoDir);
  prepare(repoDir);
  commitWithOrigin(repoDir);
  return { base, state, env, repoDir, run: runner(load, { state, env, repoDir }) };
}

const assertNoArgv = (row, what) => assert.equal('argv' in row || 'receiptRepo' in row || 'snapshotTree' in row, false, `no evidence: ${what}`);

guarded('the committed receiptCommand on a clean tree records argv and receiptRepo', async (load) => {
  const row = await localSetup(load).run(COMMAND);
  assert.equal(row.treeClean, true);
  assert.deepEqual(row.argv, COMMAND, 'argv is recorded');
  assert.equal(row.receiptRepo, SLUG);
  assert.equal('snapshotTree' in row, false, 'a local run dispatched no snapshot');
}, 'supervisor.js', ['{ argv: ticket.argv, ', '{ '], /argv is recorded/);

guarded('a different, extended or reordered command, no key, or no .train.json records no argv', async (load) => {
  const t = localSetup(load);
  for (const cmd of [['echo', 'c', 'b'], ['echo', 'a', 'b', 'c'], ['echo', 'b', 'a']]) assertNoArgv(await t.run(cmd), cmd.join(' '));
  assertNoArgv(await localSetup(load, { train: { other: COMMAND } }).run(COMMAND), 'no key');
  assertNoArgv(await localSetup(load, { train: null }).run(COMMAND), 'no file');
}, 'receipt.js', ['listed.length === cmd.length && ', ''], /no evidence: echo a b c/);

guarded('an ignored or uncommitted .train.json records no argv', async (load) => {
  const t = localSetup(load, { train: null, prepare: (dir) => fs.writeFileSync(path.join(dir, '.gitignore'), '.train.json\n') });
  fs.writeFileSync(path.join(t.repoDir, '.train.json'), JSON.stringify({ receiptCommand: COMMAND }));
  const row = await t.run(COMMAND);
  assert.equal(row.treeClean, true, 'an ignored file leaves the tree clean');
  assertNoArgv(row, 'ignored .train.json');
}, 'receipt.js', [', cmd)) return undefined;\n    const git', ', cmd)) return undefined;\n    return cmd;\n    const git'], /ignored \.train\.json/);

guarded('a .train.json committed as a symlink gives no argv, whatever the working file is', async (load) => {
  const { receiptArgvFor } = await load('receipt.js');
  const dir = tmpDir('symlink');
  const config = JSON.stringify({ receiptCommand: COMMAND });
  gitFixture(['init', '-q'], dir);
  fs.symlinkSync(config, path.join(dir, '.train.json'));
  gitFixture(['add', '-A'], dir);
  gitFixture(['commit', '-q', '-m', 'init'], dir);
  fs.unlinkSync(path.join(dir, '.train.json'));
  fs.writeFileSync(path.join(dir, '.train.json'), config);
  assert.equal(receiptArgvFor(dir, gitFixture(['rev-parse', 'HEAD^{tree}'], dir).trim(), COMMAND), undefined, 'committed symlink');
}, 'receipt.js', ['if (!REGULAR_MODES.has(mode)) return undefined;', ''], /committed symlink/);

guarded('dirty at submit, or dirtied by the run, records no argv', async (load) => {
  const atSubmit = localSetup(load);
  fs.writeFileSync(path.join(atSubmit.repoDir, 'tracked.txt'), 'two\n');
  assertNoArgv(await atSubmit.run(COMMAND), 'dirty at submit');
  const dirtying = ['sh', '-c', 'echo x >> tracked.txt'];
  const row = await localSetup(load, { train: { receiptCommand: dirtying } }).run(dirtying);
  assert.equal(row.treeClean, false);
  assertNoArgv(row, 'dirtied by the run');
}, 'supervisor.js', ['ticket.treeClean === true && ranToEnd(result) ?', 'ranToEnd(result) ?'], /dirtied by the run/);

guarded('a run from a subdirectory records no argv', async (load) => {
  const t = localSetup(load);
  const row = await t.run(COMMAND, { cwd: path.join(t.repoDir, 'sub') });
  assert.equal(row.treeClean, true);
  assertNoArgv(row, 'subdirectory');
}, 'run.js', [' && realpathOr(cwd) === checkoutRoot ?', ' ?'], /subdirectory/);

guarded('a host with no queue records no argv', async (load) => {
  const row = await localSetup(load, { queue: false }).run(COMMAND);
  assert.equal(row.treeClean, true);
  assertNoArgv(row, 'no queue');
}, 'run.js', ['pullConfigured(globalCfg) && cleanAtSubmit === true', 'cleanAtSubmit === true'], /no queue/);

const cacheHit = async (load, edit) => {
  const t = localSetup(load);
  await t.run(COMMAND);
  if (edit) {
    const [original] = historyRows(t.state);
    edit(original);
    fs.writeFileSync(paths(t.state).history, `${JSON.stringify(original)}\n`);
  }
  const hit = await t.run(COMMAND);
  assert.ok(hit.cachedFrom, 'served from the cache');
  return hit;
};

guarded('a cache hit on a clean original records argv and receiptRepo', async (load) => {
  const hit = await cacheHit(load);
  assert.deepEqual(hit.argv, COMMAND, 'the cache row has argv');
  assert.equal(hit.receiptRepo, SLUG);
}, 'run.js', ['{ argv, receiptRepo } : {}), ', '{} : {}), '], /the cache row has argv/);

guarded('a cache hit on an unclean original records no argv', async (load) => {
  assertNoArgv(await cacheHit(load, (row) => { row.treeClean = false; }), 'unclean original');
}, 'run.js', ['treeClean && argv ?', 'argv ?'], /unclean original/);

guarded('a cache hit whose original recorded another argv or repo records no evidence', async (load) => {
  assertNoArgv(await cacheHit(load, (row) => { row.argv = ['echo', 'a', 'c']; }), 'another argv');
  assertNoArgv(await cacheHit(load, (row) => { row.receiptRepo = 'other/repo'; }), 'another repo');
  assertNoArgv(await cacheHit(load, (row) => { delete row.argv; delete row.receiptRepo; }), 'an original without evidence');
}, 'run.js', ['sameReceipt && treeClean', 'treeClean'], /another argv/);

/** A clean pull submission carrying evidence, settled from the persisted publication by the writer every pull publisher uses. */
async function publish(load, result) {
  const { publicationOf, publicationBindings } = await load('pull-publication.js');
  const { contentState } = await load('result-cache.js');
  const t = localSetup(load);
  ensureStateDirs(t.state);
  const git = (...args) => gitFixture(args, t.repoDir).trim();
  const { key: contentKey } = contentState({ cwd: t.repoDir, key: 'r:default', cmdFingerprint: 'fp' });
  const id = '00000000-0000-4000-8000-000000000580';
  const headTree = git('rev-parse', 'HEAD^{tree}');
  const enriched = { id, contentKey, cmdFingerprint: 'fp', key: 'r:default', repoId: 'r', lane: 'default', weight: 1, resources: {}, command: 'x', argv: COMMAND, receiptRepo: SLUG, snapshotTree: headTree, headSha: git('rev-parse', 'HEAD'), headTree, cleanAtSubmit: true, cwd: t.repoDir, createdAt: 1_000, logPath: path.join(t.base, 'x.log'), resultPath: path.join(paths(t.state).results, `${id}.json`) };
  const publication = JSON.parse(JSON.stringify(publicationOf(enriched, { placement: null, attemptStartedAt: 900, refusalExit: 76 })));
  publicationBindings(t.state, publication).writeResult({ id, exit: 0, signal: null, executor: 'remote', startedAt: 2_000, endedAt: 3_000, ...result });
  return { row: historyRows(t.state).find((r) => r.id === id), headTree };
}

guarded('a result published from the persisted publication keeps argv, receiptRepo and snapshotTree', async (load) => {
  const { row, headTree } = await publish(load, {});
  assert.deepEqual([row.argv, row.receiptRepo, row.snapshotTree], [COMMAND, SLUG, headTree], 'published evidence');
}, 'pull-publication.js', ["'argv', 'receiptRepo', 'snapshotTree', ", ''], /published evidence/);

guarded('a published run that never ran to its end records no argv', async (load) => {
  assertNoArgv((await publish(load, { startedAt: null, exit: 64 })).row, 'never started');
}, 'supervisor.js', ['ticket.treeClean === true && ranToEnd(result) ?', 'ticket.treeClean === true ?'], /never started/);

guarded('a remote run that stopped in deps or setup records no argv', async (load) => {
  for (const remotePhase of ['deps', 'setup']) assertNoArgv((await publish(load, { exit: 1, remoteKind: 'completed', infraError: false, remotePhase })).row, remotePhase);
}, 'supervisor.js', ['commandRan && ticket.treeClean', 'ticket.treeClean'], /no evidence: deps/);

/** A run that falls back from an unreachable runner and prepares its tree with `setup` here. */
async function fellBack(load, setupExit) {
  const ctx = remoteSetup({ ssh: 'down' });
  const configFile = path.join(ctx.home, 'config.json');
  const config = JSON.parse(fs.readFileSync(configFile, 'utf8'));
  writeGlobalConfig(ctx.home, { ...config, ...queueConfig(), runners: [...config.runners, { name: 'box', transport: 'pull' }] });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, remotePolicy: 'remote-first', remoteSetup: [['sh', '-c', `exit ${setupExit}`]] } } });
  fs.writeFileSync(path.join(ctx.repoDir, '.train.json'), JSON.stringify({ receiptCommand: COMMAND }));
  commitWithOrigin(ctx.repoDir);
  const done = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', ...COMMAND], { env: ctx.env, cwd: ctx.repoDir, bin: load.laneBin });
  assert.equal(done.code, setupExit === 0 ? 0 : 77, done.stderr);
  await waitFor(() => historyRows(ctx.state).length > 0);
  const row = historyRows(ctx.state).at(-1);
  assert.equal(row.executor, 'local');
  assert.equal(row.treeClean, true);
  return row;
}

guarded('a local fallback records argv only when its setup let the command start', async (load) => {
  assert.deepEqual((await fellBack(load, 0)).argv, COMMAND, 'the command ran');
  assertNoArgv(await fellBack(load, 3), 'failed setup');
}, 'supervisor.js', ["readPhase(localPreparation.ticketDir) !== 'command'", 'false'], /failed setup/);

guarded('the supervisor env ticket carries a marker, not a second copy of the command', async (load) => {
  const seen = path.join(tmpDir('ticket'), 'seen');
  const command = ['sh', '-c', `printf %s "$LANE_BROKER_TICKET" > '${seen}'`];
  const row = await localSetup(load, { train: { receiptCommand: command } }).run(command);
  const ticket = JSON.parse(Buffer.from(fs.readFileSync(seen, 'utf8'), 'base64').toString('utf8'));
  assert.equal('argv' in ticket, false, 'argv is not in the env ticket');
  assert.deepEqual(row.argv, command);
}, 'run.js', ['{ receiptArgv: true, ', '{ argv, receiptArgv: true, '], /not in the env ticket/);

guarded('a symlinked or oversized working .train.json is refused before it is read', async (load) => {
  const { receiptArgvFor } = await load('receipt.js');
  const committed = (extra) => {
    const dir = tmpDir('prefilter');
    gitFixture(['init', '-q'], dir);
    fs.writeFileSync(path.join(dir, '.train.json'), JSON.stringify({ receiptCommand: COMMAND, ...extra }));
    gitFixture(['add', '-A'], dir);
    gitFixture(['commit', '-q', '-m', 'init'], dir);
    return { dir, headTree: gitFixture(['rev-parse', 'HEAD^{tree}'], dir).trim() };
  };
  const big = committed({ pad: 'x'.repeat(64 * 1024) });
  assert.equal(receiptArgvFor(big.dir, big.headTree, COMMAND), undefined, 'oversized file');
  const linked = committed();
  fs.renameSync(path.join(linked.dir, '.train.json'), path.join(linked.dir, 'real.json'));
  fs.symlinkSync('real.json', path.join(linked.dir, '.train.json'));
  assert.equal(receiptArgvFor(linked.dir, linked.headTree, COMMAND), undefined, 'symlinked file');
}, 'receipt.js', ['found.size > CONFIG_BYTES_MAX || ', ''], /oversized file/);

guarded('a row that ran locally records no snapshotTree', async (load) => {
  const { row } = await publish(load, { executor: 'local' });
  assert.equal('snapshotTree' in row, false, 'no snapshot was dispatched');
}, 'supervisor.js', ["executor === 'remote' ? ticket.snapshotTree : undefined", 'ticket.snapshotTree'], /no snapshot was dispatched/);

guarded('a SHA-256 repository gets no argv', async (load) => {
  const { receiptArgvFor } = await load('receipt.js');
  const dir = tmpDir('sha256');
  gitFixture(['init', '-q', '--object-format=sha256'], dir);
  fs.writeFileSync(path.join(dir, '.train.json'), JSON.stringify({ receiptCommand: COMMAND }));
  gitFixture(['add', '-A'], dir);
  gitFixture(['commit', '-q', '-m', 'init'], dir);
  assert.equal(receiptArgvFor(dir, gitFixture(['rev-parse', 'HEAD^{tree}'], dir).trim(), COMMAND), undefined, 'sha256 repository');
}, 'receipt.js', ['if (headTree?.length !== 40) return undefined;', ''], /sha256 repository/);

/** A committed repo covering what orders and types a git tree: nested dirs, `a.b` and `a-b` beside `a/`, exec bit, inside symlink, non-ASCII name. */
function treeRepo(extra = () => {}) {
  const dir = tmpDir('tree');
  gitFixture(['init', '-q'], dir);
  for (const rel of ['a/x', 'a.b', 'a-b', 'deep/er/est.txt', 'é.txt', 'dist/out.txt', 'run.sh']) {
    fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
    fs.writeFileSync(path.join(dir, rel), `${rel}\n`);
  }
  fs.chmodSync(path.join(dir, 'run.sh'), 0o755);
  fs.symlinkSync('a/x', path.join(dir, 'link'));
  extra(dir);
  gitFixture(['add', '-A'], dir);
  gitFixture(['commit', '-q', '-m', 'init'], dir);
  return { dir, headTree: gitFixture(['rev-parse', 'HEAD^{tree}'], dir).trim() };
}

guarded('treeIdOf equals `git rev-parse HEAD^{tree}`', async (load) => {
  const { buildManifest } = await load('remote-manifest.js');
  const { dir, headTree } = treeRepo();
  assert.equal(buildManifest(dir, { withTreeId: true }).treeId, headTree, 'tree id');
}, 'receipt.js', ['sortKey: `${name}/`', 'sortKey: name'], /tree id/);

guarded('treeIdOf gives no id, and no error, for a path under a file', async (load) => {
  const { treeIdOf } = await load('receipt.js');
  const oid = '0'.repeat(40);
  const entries = ['a', 'a/b'].map((file) => ({ path: file, mode: '100644', oid }));
  assert.doesNotThrow(() => assert.equal(treeIdOf(entries), undefined), 'no id and no error');
}, 'receipt.js', ['if (!(node instanceof Map)) return undefined;', ''], /no id and no error/);

guarded('manifestHash is the same with and without the tree id', async (load) => {
  const { buildManifest } = await load('remote-manifest.js');
  const { dir } = treeRepo();
  const plain = buildManifest(dir);
  const { treeId, ...rest } = buildManifest(dir, { withTreeId: true });
  assert.match(treeId, SHA_ID);
  assert.deepEqual(rest, plain, 'same manifest');
}, 'remote-manifest.js', ['size: e.size, sha256: e.sha256 }', 'size: e.size, sha256: e.sha256, ...(e.oid ? { oid: e.oid } : {}) }'], /same manifest/);

guarded('a remoteExclude or omitted escaping symlink over a tracked path has snapshotTree != headTree', async (load) => {
  const { buildManifest } = await load('remote-manifest.js');
  const excluding = treeRepo();
  assert.notEqual(buildManifest(excluding.dir, { withTreeId: true, exclude: ['dist/**'] }).treeId, excluding.headTree, 'excluded path');
  const omitting = treeRepo((dir) => fs.symlinkSync('../elsewhere', path.join(dir, 'outside')));
  assert.notEqual(buildManifest(omitting.dir, { withTreeId: true, omitEscapingSymlinks: true }).treeId, omitting.headTree, 'omitted symlink');
}, 'remote-manifest.js', ['treeIdOf(kept.map(', 'treeIdOf(listed.map((p) => computeEntry(path.join(root, p), p, fs.lstatSync(path.join(root, p)), true)).map('], /excluded path/);

/**
 * A push runner on a host that also has a pull queue. The receiptCommand is a committed script that records what the runner was sent and
 * puts `tracked.txt` back in the submitter's checkout. With `editDuringDispatch`, a `git` shim edits that file as the snapshot is taken.
 */
async function dispatched(load, { editDuringDispatch = false } = {}) {
  const ctx = remoteSetup({ ssh: 'normal' });
  const configFile = path.join(ctx.home, 'config.json');
  const config = JSON.parse(fs.readFileSync(configFile, 'utf8'));
  writeGlobalConfig(ctx.home, { ...config, ...queueConfig(), runners: [...config.runners, { name: 'box', transport: 'pull' }] });
  const tracked = path.join(ctx.repoDir, 'tracked.txt');
  const scratch = tmpDir('scratch');
  const seen = path.join(scratch, 'seen');
  const command = ['sh', 'restore.sh'];
  fs.writeFileSync(tracked, 'one\n');
  fs.writeFileSync(path.join(ctx.repoDir, 'restore.sh'), `cp tracked.txt '${seen}'\nprintf 'one\\n' > '${tracked}'\n`);
  fs.writeFileSync(path.join(ctx.repoDir, '.train.json'), JSON.stringify({ receiptCommand: command }));
  commitWithOrigin(ctx.repoDir);
  let { env } = ctx;
  if (editDuringDispatch) {
    const realGit = execFileSync('sh', ['-c', 'command -v git'], { encoding: 'utf8' }).trim();
    fs.writeFileSync(path.join(scratch, 'git'), `#!/bin/sh
"${realGit}" "$@"
rc=$?
if [ "$*" = 'ls-files -z -s -c --exclude-standard' ] && [ ! -e '${scratch}/edited' ]; then
  : > '${scratch}/edited'
  printf 'two\\n' > '${tracked}'
fi
exit $rc
`, { mode: 0o755 });
    env = { ...env, PATH: `${scratch}${path.delimiter}${env.PATH}` };
  }
  const row = await runner(load, { state: ctx.state, env, repoDir: ctx.repoDir })(command);
  assert.equal(row.executor, 'remote');
  assert.equal(row.treeClean, true);
  assert.deepEqual(row.argv, command);
  return { row, sent: fs.readFileSync(seen, 'utf8') };
}

guarded('a clean remote run records the dispatched tree as snapshotTree', async (load) => {
  const { row, sent } = await dispatched(load);
  assert.equal(sent, 'one\n');
  assert.equal(row.snapshotTree, row.headTree, 'snapshot of HEAD');
}, 'supervisor.js', ['withTreeId: Boolean(enriched.argv)', 'withTreeId: false'], /snapshot of HEAD/);

guarded('a snapshot edited after submit and restored after dispatch has snapshotTree != headTree', async (load) => {
  const { row, sent } = await dispatched(load, { editDuringDispatch: true });
  assert.equal(sent, 'two\n', 'the runner was sent the edit');
  assert.match(row.snapshotTree, SHA_ID);
  assert.notEqual(row.snapshotTree, row.headTree, 'edited snapshot');
}, 'remote-manifest.js', ["{ oid: objectId('blob', buf) }", "{ oid: execFileSync('git', ['rev-parse', `HEAD:./${path.basename(absPath)}`], { cwd: path.dirname(absPath), encoding: 'utf8' }).trim() }"], /edited snapshot/);
