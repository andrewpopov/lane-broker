import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { writeGlobalConfig, gitFixture, freshEnv, waitFor } from './helpers.js';
import { setup as remoteSetup, tmpDir, markerCmd, detachAndWait } from './remote-harness.js';
import { reapSpawned, setupRunner, makeHeader, execRemote, readExecResult, ticketPath } from './helpers/remote-exec-fixture.js';
import { paths, ensureStateDirs } from '../src/state.js';
import { detectResourceCapacity } from '../src/resources.js';
import { infraEvidence } from '../src/cpu-limit.js';
import { classifyRemoteResult } from '../src/remote-client.js';
import { publicationOf, publicationBindings, pullFinishedResult } from '../src/pull-publication.js';
import { contentState, decideReuse, isQualifyingRed } from '../src/result-cache.js';

/** PKG-562 S3r: what a runner vouches for about its run, and what the submitter's history row makes of it. */

afterEach(reapSpawned);

const historyOf = (state, id) => fs.readFileSync(paths(state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)).find((r) => r.id === id);

async function runOnRunner(argv, { ctx = setupRunner(), header = {} } = {}) {
  const sent = { ...makeHeader(''), argv, ...header };
  await execRemote(ctx, sent).closed;
  return readExecResult(ctx, sent.ticketId);
}

const NODE = (script) => [process.execPath, '-e', script];

/** The submitter's half of a pull run: classify the runner's record, build the result, publish it over a clean keyed tree. */
function settlePulled(record) {
  const t = freshEnv();
  const cwd = path.join(t.base, 'repo');
  fs.mkdirSync(cwd);
  const git = (...args) => gitFixture(args, cwd).toString().trim();
  git('init', '-q');
  git('commit', '-q', '--allow-empty', '-m', 'c');
  ensureStateDirs(t.state);
  const id = '00000000-0000-4000-8000-000000000570';
  const { key: contentKey } = contentState({ cwd, key: 'r:default', cmdFingerprint: 'fp' });
  const enriched = { id, contentKey, cmdFingerprint: 'fp', key: 'r:default', repoId: 'r', lane: 'default', weight: 1, resources: {}, command: 'x', headSha: git('rev-parse', 'HEAD'), headTree: git('rev-parse', 'HEAD^{tree}'), cleanAtSubmit: true, cwd, createdAt: 1_000, logPath: path.join(t.base, 'x.log'), resultPath: path.join(paths(t.state).results, `${id}.json`) };
  const publication = JSON.parse(JSON.stringify(publicationOf(enriched, { placement: null, attemptStartedAt: 900, refusalExit: 76 })));
  const verdict = classifyRemoteResult(record, { protocol: record.protocol, ticketId: record.ticketId, generation: record.generation, manifestHash: record.manifestHash });
  assert.equal(verdict.outcome, 'confirmed', verdict.reason);
  const result = pullFinishedResult(publication, { result: record, decision: { kind: 'finished', exit: verdict.exitCode, phase: verdict.phase }, host: 'box', acceptedAt: Date.now() }, null, {});
  publicationBindings(t.state, publication).writeResult(result);
  return historyOf(t.state, id);
}

const assertNeverRan = (row) => {
  assert.equal(row.infraError, true);
  assert.equal('treeClean' in row, false);
  assert.equal(row.remotePhase, null);
  assert.equal(isQualifyingRed(row), false);
};

test('a runner record says groupReaped true when the leader leaves a child, false otherwise, and the submitter relays it', async () => {
  const left = await runOnRunner(['sh', '-c', 'sleep 30 >/dev/null 2>&1 & exit 0']);
  assert.equal(left.groupReaped, true);
  assert.equal(settlePulled(left).groupReaped, true);
  const clean = await runOnRunner(NODE('process.exit(0)'));
  assert.equal(clean.groupReaped, false);
  assert.equal(settlePulled(clean).groupReaped, false);
});

const reuseOf = (row) => decideReuse([row], { contentKey: row.contentKey, now: Date.now() + 1_000, passTtlMs: 60_000, redTtlMs: 60_000 }).action;

for (const [exit, reused] of [[0, 'serve'], [1, 'refuse']]) {
  test(`a protocol-1 run that left a child and exited ${exit} is never reused`, async () => {
    const row = settlePulled(await runOnRunner(['sh', '-c', `sleep 30 >/dev/null 2>&1 & exit ${exit}`]));
    assert.equal(row.groupReaped, true);
    assert.equal(reuseOf(row), 'run');
    assert.equal(reuseOf({ ...row, groupReaped: false }), reused, 'the reap is the only thing that rules this row out');
  });
}

test('a confirmed protocol-1 completed result records remotePhase command; protocol 2 keeps its own phase', async () => {
  const red = await runOnRunner(NODE('process.exit(1)'));
  assert.equal(red.infraError, false);
  const row = settlePulled(red);
  assert.equal(row.remotePhase, 'command');
  assert.equal(row.treeClean, true);
  assert.equal(isQualifyingRed(row), true);
  assert.equal(isQualifyingRed({ ...row, infraError: true }), false, 'a marked row is never a known red');
  const setup = settlePulled({ ...red, protocol: 2, phase: 'setup' });
  assert.equal(setup.remotePhase, 'setup');
  assert.equal(isQualifyingRed(settlePulled({ ...red, protocol: 2, phase: 'command', infraError: undefined })), true, 'the pipeline writes `command` from inside a scope, so it proves the command was reached');
});

// stand-in systemd-run: answers the probe, then execs the command as --scope does
const FAKE_SYSTEMD_RUN = `#!/bin/sh\nfor a in "$@"; do [ "$a" = "--" ] && break; [ "$a" = "sh" ] && { echo "100000 100000"; exit 0; }; done\nwhile [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n`;

test('a red under a CPU scope carries no infraError and is not refused as known-red; a green still does', { skip: process.platform === 'linux' ? false : `needs Linux, this is ${process.platform}` }, async () => {
  const bin = tmpDir('fake-scope');
  fs.writeFileSync(path.join(bin, 'systemd-run'), FAKE_SYSTEMD_RUN, { mode: 0o755 });
  const scoped = () => setupRunner({ PATH: `${bin}:${process.env.PATH}` }, { cpuLimit: 'prefer' });
  const red = await runOnRunner(NODE('process.exit(1)'), { ctx: scoped() });
  assert.equal('infraError' in red, false);
  const row = settlePulled(red);
  assert.equal(row.remotePhase, null);
  assert.equal(isQualifyingRed(row), false);
  assert.equal((await runOnRunner(NODE('process.exit(0)'), { ctx: scoped() })).infraError, false);
});

test('a red from a supervisor that does not say whether it used a scope is unknown', () => {
  assert.deepEqual(infraEvidence({ startedAt: 1, exit: 1 }), {});
  assert.deepEqual(infraEvidence({ startedAt: 1, exit: 1, cpuScoped: false }), { infraError: false });
});

test('a spawn error on the runner is flagged: no treeClean, no command phase, no known red', async () => {
  // under `nice` a missing command is the wrapper's exit 127, so only laneNice 0 reaches the spawn error
  const record = await runOnRunner(['/nonexistent/pkg-562-binary'], { ctx: setupRunner({}, { laneNice: 0 }) });
  assert.equal(record.kind, 'completed');
  assert.equal(record.exit, 1);
  assertNeverRan(settlePulled(record));
});

test('a missing command under the default nice proves nothing: no infraError, no command phase, no treeClean', async () => {
  const record = await runOnRunner(['/nonexistent/pkg-562-binary'], { ctx: setupRunner({}) });
  assert.equal(record.exit, 127);
  assert.equal('infraError' in record, false);
  const row = settlePulled(record);
  assert.equal(row.remotePhase, null);
  assert.notEqual(row.treeClean, true);
});

test('a queued run the budget shrank below is flagged as refused before its command started', async () => {
  const cores = detectResourceCapacity().cpuCores;
  const config = (budget) => ({ schedulerMode: 'active', sampleMs: 50, cpuAdmissionPercent: 100, cpuReserveCores: cores - budget });
  const ctx = setupRunner({}, config(2));
  fs.writeFileSync(path.join(ctx.state, 'PAUSE'), 'kept queued for the test');
  const marker = path.join(ctx.base, 'ran');
  const header = { ...makeHeader(''), argv: NODE(`require('fs').writeFileSync(${JSON.stringify(marker)}, '')`), cpuCores: 2, memoryBytes: 1048576 };
  const { closed } = execRemote(ctx, header);
  await waitFor(() => fs.existsSync(ticketPath(ctx, header.ticketId, 'remote-id')) && fs.existsSync(paths(ctx.state).queue) && fs.readdirSync(paths(ctx.state).queue).length > 0, { timeoutMs: 60_000 });
  writeGlobalConfig(ctx.home, { ...config(1), schedulerMode: 'active' });
  await closed;
  const record = readExecResult(ctx, header.ticketId);
  assert.equal(record.kind, 'completed');
  assert.equal(record.exit, 64);
  assert.equal(fs.existsSync(marker), false);
  assertNeverRan(settlePulled(record));
});

test('a run refused without an error message (scheduler migration) is flagged too', async () => {
  const gate = path.join(tmpDir('migration'), 'go');
  const ctx = setupRunner({ LANE_BROKER_TEST_PAUSE_AFTER_TICKET_ID: gate });
  const header = makeHeader('process.exit(0)');
  const { closed } = execRemote(ctx, header);
  await waitFor(() => fs.existsSync(ticketPath(ctx, header.ticketId, 'remote-id')), { timeoutMs: 60_000 });
  fs.writeFileSync(paths(ctx.state).migrating, 'test');
  fs.writeFileSync(gate, '');
  await closed;
  const record = readExecResult(ctx, header.ticketId);
  assert.equal(record.kind, 'completed');
  assert.equal(record.exit, 75);
  assertNeverRan(settlePulled(record));
});

test('a record from an older runner, without the flag, earns neither treeClean nor the command phase', async () => {
  const { infraError: _flag, groupReaped: _reaped, ...older } = await runOnRunner(NODE('process.exit(1)'));
  const row = settlePulled(older);
  assert.equal('infraError' in row, false);
  assert.equal('groupReaped' in row, false);
  assert.equal('treeClean' in row, false);
  assert.equal(row.remotePhase, null);
  assert.equal(isQualifyingRed(row), false);
});

test('a push run relays the runner evidence to the submitter row', async () => {
  const ctx = remoteSetup({ ssh: 'normal' });
  gitFixture(['add', '-A'], ctx.repoDir);
  gitFixture(['commit', '-q', '--allow-empty', '-m', 'c'], ctx.repoDir);
  const { id, waited } = await detachAndWait(['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(path.join(tmpDir('marker'), 'where'), 0, null)], ctx.env, ctx.repoDir);
  assert.equal(waited.code, 0, waited.stderr);
  const row = historyOf(ctx.state, id);
  assert.equal(row.executor, 'remote');
  assert.deepEqual([row.infraError, row.groupReaped, row.treeClean], [false, false, true]);
});
