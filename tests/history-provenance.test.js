import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { writeGlobalConfig, writeRepoConfig, gitFixture, freshEnv, laneRun, waitFor } from './helpers.js';
import { setup as remoteSetup, tmpDir, markerCmd, detachAndWait } from './remote-harness.js';
import { paths, ensureStateDirs } from '../src/state.js';
import { publicationOf, publicationBindings, pullFinishedResult } from '../src/pull-publication.js';
import { lostResult } from '../src/remote-reconcile.js';
import { contentState } from '../src/result-cache.js';

/**
 * BRAIN-347: every history row says which executor ran it, and a local run of
 * a remote-capable lane says why it was local.
 */

function historyOf(state, id) {
  const rows = fs
    .readFileSync(paths(state).history, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((l) => JSON.parse(l));
  const row = rows.find((r) => r.id === id);
  assert.ok(row, `no history row for ${id}`);
  return row;
}

async function runAndRead(ctx, extraArgs = [], env = ctx.env, stdoutText = null) {
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(
    ['run', '--repo', 'r', '--lane', 'default', '--detach', ...extraArgs, '--', ...markerCmd(marker, 0, stdoutText)],
    env,
    ctx.repoDir,
  );
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  return { row: historyOf(ctx.state, id), marker };
}

test('remote run: executor remote with the runner, no localReason', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  const { row, marker } = await runAndRead(ctx);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'remote');
  assert.equal(row.executor, 'remote');
  assert.equal(row.runner, 'skybox');
  assert.equal(row.localReason, undefined);
});

test('--local on a remote-capable lane: localReason forced-flag', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  const { row } = await runAndRead(ctx, ['--local', '--local-reason', 'needs ssh']);
  assert.equal(row.executor, 'local');
  assert.equal(row.localReason, 'forced-flag');
});

test('LANE_BROKER_LOCAL=1 on a remote-capable lane: localReason forced-env', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  const { row } = await runAndRead(ctx, [], { ...ctx.env, LANE_BROKER_LOCAL: '1', LANE_BROKER_LOCAL_REASON: 'needs ssh' });
  assert.equal(row.executor, 'local');
  assert.equal(row.localReason, 'forced-env');
});

test('--local with a reason: history row carries localReasonText; without one the run goes remote (BRAIN-547)', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  const { row } = await runAndRead(ctx, ['--local', '--local-reason', 'needs ssh']);
  assert.equal(row.localReason, 'forced-flag');
  assert.equal(row.localReasonText, 'needs ssh');
  const ignored = await runAndRead(ctx, ['--local']);
  assert.equal(ignored.row.executor, 'remote');
  assert.equal(ignored.row.localReasonText, undefined);
});

test('remote-capable lane with no runners configured: localReason not-eligible', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  writeGlobalConfig(ctx.home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const { row } = await runAndRead(ctx);
  assert.equal(row.executor, 'local');
  assert.equal(row.localReason, 'not-eligible');
});

test('runner unreachable: local fallback carries fallback:<the supervisor reason>', async () => {
  const ctx = remoteSetup({ ssh: 'down' });
  const { row, marker } = await runAndRead(ctx);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
  assert.equal(row.executor, 'local');
  assert.match(row.localReason, /^fallback:skybox: /);
});

test('a lane that never opted into remote carries no localReason', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  const { row } = await runAndRead(ctx);
  assert.equal(row.executor, 'local');
  assert.equal(row.localReason, undefined);
});

test('command is recorded truncated; headTree is the HEAD tree sha, omitted when HEAD has none', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  const first = await runAndRead(ctx, ['--local', '--local-reason', 'needs ssh'], ctx.env, 'y'.repeat(400));
  assert.equal(first.row.headTree, undefined, 'a repo with no commits has no HEAD tree');
  assert.equal(first.row.command.length, 300, 'command must be truncated to 300 chars');

  fs.writeFileSync(path.join(ctx.repoDir, 'f.txt'), 'x');
  gitFixture(['add', '-A'], ctx.repoDir);
  gitFixture(['commit', '-q', '-m', 'c'], ctx.repoDir);
  const tree = gitFixture(['rev-parse', 'HEAD^{tree}'], ctx.repoDir).trim();
  const second = await runAndRead(ctx, ['--local', '--local-reason', 'needs ssh']);
  assert.equal(second.row.headTree, tree);
});

const QUEUE_GLOBAL = { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 };

/** A committed repo and a local lane; `queue` configures pull dispatch with fabricated files and a queue address nothing answers. */
function repoSetup({ queue = false, lane = {} } = {}) {
  const { base, home, state, env } = freshEnv();
  const secret = path.join(base, 'secret');
  fs.writeFileSync(secret, 'x\n', { mode: 0o600 });
  writeGlobalConfig(home, {
    ...QUEUE_GLOBAL,
    ...(queue
      ? {
          laneQueueUrl: 'postgres://lane_submit_test@127.0.0.1:1/lane',
          lanePull: { enabled: true, passwordFile: secret, caFile: secret, rustfs: { endpoint: 'https://127.0.0.1:1', credentialsEnvFile: secret } },
          runners: [{ name: 'box', transport: 'pull' }],
        }
      : {}),
  });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, ...lane } } });
  fs.writeFileSync(path.join(repoDir, 'tracked.txt'), 'one\n');
  gitFixture(['init', '-q'], repoDir);
  gitFixture(['add', '-A'], repoDir);
  gitFixture(['commit', '-q', '-m', 'init'], repoDir);
  const history = path.join(state, 'history.jsonl');
  const rows = () => (fs.existsSync(history) ? fs.readFileSync(history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)) : []);
  const git = (...args) => gitFixture(args, repoDir).trim();
  const run = async (script = 'true', extraEnv = {}) => {
    const before = rows().length;
    const done = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', 'sh', '-c', script], { env: { ...env, ...extraEnv }, cwd: repoDir });
    assert.equal(done.code, 0, done.stderr);
    await waitFor(() => rows().length > before);
    return { ...rows().at(-1), stderr: done.stderr };
  };
  return { base, state, env, repoDir, history, rows, git, run };
}

test('a clean run records headSha = HEAD and treeClean true', async () => {
  const t = repoSetup();
  const row = await t.run();
  assert.equal(row.headSha, t.git('rev-parse', 'HEAD'));
  assert.equal(row.headTree, t.git('rev-parse', 'HEAD^{tree}'));
  assert.equal(row.treeClean, true);
});

test('a tracked edit at submit, or an untracked file, records treeClean false', async () => {
  const t = repoSetup();
  fs.writeFileSync(path.join(t.repoDir, 'tracked.txt'), 'two\n');
  assert.equal((await t.run('true')).treeClean, false, 'tracked edit');
  t.git('checkout', '-q', '--', 'tracked.txt');
  fs.writeFileSync(path.join(t.repoDir, 'new.txt'), 'a\n');
  assert.equal((await t.run(': untracked')).treeClean, false, 'untracked file');
});

test('a command that dirties the tree records treeClean false', async () => {
  const t = repoSetup();
  assert.equal((await t.run('echo x >> tracked.txt')).treeClean, false);
});

test('a command that commits during the run records treeClean false', async () => {
  const t = repoSetup();
  const before = t.git('rev-parse', 'HEAD');
  const row = await t.run('echo x >> tracked.txt && git -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit -qam c');
  assert.notEqual(t.git('rev-parse', 'HEAD'), before, 'the command committed');
  assert.equal(row.headSha, before);
  assert.equal(row.treeClean, false);
});

/** A `git` on PATH that, once, right after the call `args` and while `when` holds, runs `edit` and commits the tracked changes. */
function gitShim(t, args, when, edit) {
  const realGit = execFileSync('sh', ['-c', 'command -v git'], { encoding: 'utf8' }).trim();
  const dir = path.join(t.base, 'shim');
  const moved = path.join(t.base, 'moved');
  fs.mkdirSync(dir);
  fs.writeFileSync(path.join(dir, 'git'), `#!/bin/sh
"${realGit}" "$@"
rc=$?
if [ "$*" = '${args}' ] && [ ! -e "${moved}" ] && ${when.replace('git', `"${realGit}"`)}; then
  : > "${moved}"
  ${edit}
  "${realGit}" -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit -qam b >/dev/null
fi
exit $rc
`, { mode: 0o755 });
  return { moved, PATH: `${dir}${path.delimiter}${t.env.PATH}` };
}

test('HEAD moving between the two submit reads records treeClean false', async () => {
  const t = repoSetup();
  const before = t.git('rev-parse', 'HEAD');
  // commits right after the first read; the command moves HEAD back, so only the submit comparison can see it
  const { moved, PATH } = gitShim(t, 'rev-parse HEAD HEAD^{tree} --show-toplevel', 'true', 'echo b >> tracked.txt');
  const row = await t.run('git reset -q --hard HEAD~1', { PATH });
  assert.ok(fs.existsSync(moved), 'HEAD moved');
  assert.equal(t.git('rev-parse', 'HEAD'), before, 'and is back');
  assert.equal(row.headSha, before);
  assert.equal(row.treeClean, false);
});

test('a cache hit on a row without treeClean is not clean', async () => {
  const t = repoSetup();
  await t.run();
  const hit = await t.run();
  assert.match(hit.stderr, /cached pass/);
  assert.equal(hit.treeClean, true, 'the original was clean');
  const original = t.rows()[0];
  delete original.treeClean;
  fs.writeFileSync(t.history, `${JSON.stringify(original)}\n`);
  const old = await t.run();
  assert.match(old.stderr, /cached pass/);
  assert.equal(old.treeClean, false);
});

test('a lane with cache: false records no treeClean', async () => {
  const t = repoSetup({ queue: true, lane: { cache: false } });
  const row = await t.run();
  assert.equal(row.contentKey, undefined, 'the lane is not keyed');
  assert.equal(row.headSha, t.git('rev-parse', 'HEAD'));
  assert.equal('treeClean' in row, false);
});

test('a result published from the persisted publication keeps headSha and treeClean', () => {
  const t = repoSetup();
  ensureStateDirs(t.state);
  const id = '00000000-0000-4000-8000-000000000562';
  const headSha = t.git('rev-parse', 'HEAD');
  const headTree = t.git('rev-parse', 'HEAD^{tree}');
  const { key: contentKey } = contentState({ cwd: t.repoDir, key: 'r:default', cmdFingerprint: 'fp' });
  const enriched = { id, contentKey, cmdFingerprint: 'fp', key: 'r:default', repoId: 'r', lane: 'default', weight: 1, resources: {}, command: 'true', headSha, headTree, cleanAtSubmit: true, cwd: t.repoDir, createdAt: 1_000, logPath: path.join(t.base, 'x.log'), resultPath: path.join(paths(t.state).results, `${id}.json`) };
  const publication = JSON.parse(JSON.stringify(publicationOf(enriched, { placement: null, attemptStartedAt: 900, refusalExit: 76 })));
  publicationBindings(t.state, publication).writeResult({ id, exit: 0, signal: null, executor: 'remote', startedAt: 2_000, endedAt: 3_000 });
  const row = historyOf(t.state, id);
  assert.equal(row.headSha, headSha);
  assert.equal(row.treeClean, true);
});

test('HEAD moving between the settle read and its diff records treeClean false', async () => {
  const t = repoSetup();
  // the shim fires only once the command has dirtied the tree, so on the settle read: it commits that edit before the diff
  const { moved, PATH } = gitShim(t, 'rev-parse HEAD^{tree} --show-toplevel', '! git diff --quiet HEAD', ':');
  const row = await t.run('echo x >> tracked.txt', { PATH });
  assert.ok(fs.existsSync(moved), 'HEAD moved');
  assert.equal(row.treeClean, false);
});

test('a tracked gitlink without .gitmodules records treeClean false', async () => {
  const t = repoSetup();
  const sub = path.join(t.repoDir, 'sub');
  fs.mkdirSync(sub);
  gitFixture(['init', '-q'], sub);
  gitFixture(['commit', '-q', '--allow-empty', '-m', 'inner'], sub);
  t.git('add', 'sub');
  t.git('commit', '-q', '-m', 'gitlink');
  assert.match(t.git('ls-files', '-s', 'sub'), /^160000 /);
  assert.equal(t.git('status', '--porcelain'), '');
  const row = await t.run();
  assert.ok(row.contentKey, 'the run is still keyed');
  assert.equal(row.treeClean, false);
});

test('a run refused before it started records no treeClean', async () => {
  const ctx = remoteSetup({ ssh: 'down' });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, localRefused: true } } });
  gitFixture(['add', '-A'], ctx.repoDir);
  gitFixture(['commit', '-q', '-m', 'c'], ctx.repoDir);
  const done = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', 'true'], { env: ctx.env, cwd: ctx.repoDir });
  assert.notEqual(done.code, 0);
  const history = paths(ctx.state).history;
  await waitFor(() => fs.existsSync(history));
  const row = JSON.parse(fs.readFileSync(history, 'utf8').split('\n')[0]);
  assert.equal(row.startedAt, null, done.stderr);
  assert.ok(row.headSha);
  assert.equal('treeClean' in row, false);
});

/** A clean keyed pull submission, settled by the writer every pull publisher uses. */
function publishPulled(result, options) {
  const t = repoSetup();
  ensureStateDirs(t.state);
  const { id } = result;
  const { key: contentKey } = contentState({ cwd: t.repoDir, key: 'r:default', cmdFingerprint: 'fp' });
  const enriched = { id, contentKey, cmdFingerprint: 'fp', key: 'r:default', repoId: 'r', lane: 'default', weight: 1, resources: {}, command: 'true', headSha: t.git('rev-parse', 'HEAD'), headTree: t.git('rev-parse', 'HEAD^{tree}'), cleanAtSubmit: true, cwd: t.repoDir, createdAt: 1_000, logPath: path.join(t.base, 'x.log'), resultPath: path.join(paths(t.state).results, `${id}.json`) };
  const publication = JSON.parse(JSON.stringify(publicationOf(enriched, { placement: null, attemptStartedAt: 900, refusalExit: 76 })));
  publicationBindings(t.state, publication).writeResult(result, options);
  return { row: historyOf(t.state, id), headSha: enriched.headSha };
}

test('a pull refusal or a lost pull run records no treeClean', () => {
  const id = '00000000-0000-4000-8000-000000000563';
  const publication = publicationOf({ id, createdAt: 1_000 }, { placement: null, attemptStartedAt: 900, refusalExit: 76 });
  const refused = pullFinishedResult(publication, { decision: { kind: 'finished', exit: 64 }, host: 'box', acceptedAt: 5_000, result: { kind: 'refused', exit: 64, neverStarted: true } }, null, {});
  assert.equal('treeClean' in publishPulled(refused).row, false, 'runner refusal');
  const lost = lostResult(id, { startedAt: 900 }, 'never-enqueued', 'never-enqueued');
  assert.equal('treeClean' in publishPulled(lost).row, false, 'never enqueued');
});

test('a row rebuilt from the ledger records no treeClean', () => {
  const { row, headSha } = publishPulled({ id: '00000000-0000-4000-8000-000000000564', exit: 0, signal: null, executor: 'remote', startedAt: 2_000, endedAt: 3_000 }, { rebuilt: true });
  assert.equal(row.headSha, headSha);
  assert.equal('treeClean' in row, false);
});
