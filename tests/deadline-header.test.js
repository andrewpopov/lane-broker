import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { sleep, writeRepoConfig, writeGlobalConfig } from './helpers.js';
import {
  setup, tmpDir, markerCmd, detachAndWait, resultOf,
  makeFakeSshBin, makeRunner, clientEnv, makeGitWorktree, makeDispatchArgs, readCapturedHeader,
} from './remote-harness.js';
import { reapSpawned, setupRunner, makeHeader, execRemote, readExecResult } from './helpers/remote-exec-fixture.js';
import { paths } from '../src/state.js';
import { dispatchRemote, buildExecHeader } from '../src/remote-client.js';

/** BRAIN-940 R1: the submitter's resolved run deadline rides in `header.deadlineMs`; the runner validates it and falls back to its own value when it is absent. */

afterEach(reapSpawned);

async function teeDispatch(extra) {
  const fake = makeFakeSshBin();
  writeGlobalConfig(fake.runnerHome, { sampleMs: 50, capacity: 4, cpuLimit: 'off' });
  const { env } = clientEnv(fake.binDir);
  const result = await dispatchRemote({
    ...makeDispatchArgs(),
    runner: makeRunner({ ssh: 'tee', name: 'skybox', root: tmpDir('deadline-runner-root') }),
    worktreeRoot: makeGitWorktree({ 'a.txt': 'one' }),
    sshBin: fake.sshBin,
    env,
    sleep: (ms) => sleep(Math.min(ms, 50)),
    deadlines: { resultMs: 5000, resultAttempts: 3 },
    ...extra,
  });
  return { result, header: readCapturedHeader(fake.teePath) };
}

test('the real sender puts the resolved deadline in header.deadlineMs, and omits an absent or out-of-range one', async () => {
  const sent = await teeDispatch({ deadlineMs: 123_000 });
  assert.equal(sent.result.outcome, 'confirmed', JSON.stringify(sent.result));
  assert.equal(sent.header.deadlineMs, 123_000);
  for (const bad of [undefined, null, 0, 59_999, 86_400_001, 1.5, NaN]) {
    const { header } = await teeDispatch({ deadlineMs: bad });
    assert.equal('deadlineMs' in header, false, String(bad));
  }
});

test('buildExecHeader is the one place the field is formed, and forwards exactly a valid deadline', () => {
  const args = { runner: { name: 'skybox' }, ticketId: 't', generation: 0, repoKey: 'k', lane: 'default', argv: ['true'], relCwd: '' };
  assert.equal(buildExecHeader({ ...args, deadlineMs: 60_000 }).deadlineMs, 60_000);
  assert.equal('deadlineMs' in buildExecHeader(args), false);
});

test('end to end through `lane run`: --deadline beats the lane value, the lane value beats the global, and the runner records the header value as its own', async () => {
  for (const { args, lane, expected, source } of [
    { args: ['--deadline', '5m'], lane: { deadlineMs: 900_000 }, expected: 300_000, source: 'cli' },
    { args: [], lane: { deadlineMs: 900_000 }, expected: 900_000, source: 'lane' },
    { args: [], lane: {}, expected: 21_600_000, source: 'global' },
  ]) {
    const s = setup({ ssh: 'tee' });
    writeRepoConfig(s.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, remotePolicy: 'remote-first', ...lane } } });
    const marker = `${tmpDir('marker')}/where`;
    const { id, waited } = await detachAndWait(['run', '--repo', 'r', '--lane', 'default', ...args, '--detach', '--', ...markerCmd(marker, 0)], s.env, s.repoDir);
    assert.equal(waited.code, 0, waited.stderr);
    assert.equal(resultOf(s.state, id).executor, 'remote');
    assert.equal(readCapturedHeader(s.teePath).deadlineMs, expected, source);
    const submitted = resultOf(s.state, id);
    assert.ok(Number.isFinite(submitted.spawnedAt), 'the runner\'s spawn anchor reaches the submitter\'s result');
    assert.deepEqual(submitted.deadline, { ms: expected, source: 'header', mode: 'audit' });
    const [row] = fs.readFileSync(paths(s.runnerState).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));
    assert.deepEqual(row.deadline, { ms: expected, source: 'header', mode: 'audit' }, 'the runner applies the submitter value, not its own 6 h default');
  }
});

test('runner: a header without deadlineMs (an old submitter) runs under the runner\'s own global value, never NaN', async () => {
  const ctx = setupRunner({}, { deadlineMs: 7_200_000 });
  const h = makeHeader('process.exit(0)');
  assert.equal((await execRemote(ctx, h).closed).code, 0);
  const [row] = fs.readFileSync(paths(ctx.state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));
  assert.deepEqual(row.deadline, { ms: 7_200_000, source: 'global', mode: 'audit' });
  assert.ok(Number.isFinite(row.spawnedAt) && Number.isFinite(row.runMs));
});

test('runner: a deadlineMs outside 60 s..24 h or not an integer is refused before any ticket exists', async () => {
  const ctx = setupRunner();
  for (const bad of [0, 59_999, 86_400_001, 1.5, '300000', null, -1]) {
    const h = makeHeader('process.exit(0)', { deadlineMs: bad });
    await execRemote(ctx, h).closed;
    assert.equal(readExecResult(ctx, h.ticketId).reason, 'invalid deadlineMs', JSON.stringify(bad));
  }
  const ok = makeHeader('process.exit(0)', { deadlineMs: 60_000 });
  assert.equal((await execRemote(ctx, ok).closed).code, 0);
});
