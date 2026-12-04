import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { canonicalTicketId } from '../src/state.js';

// BRAIN-1951: `uuidgen` prints uppercase on macOS. A ticket uuid has one stored form (lowercase), whatever case the caller typed.

const UPPERCASE_ID = '08B62A0E-AF65-4B69-A9AE-3B7012F8A6ED';
const LOWERCASE_ID = UPPERCASE_ID.toLowerCase();

test('canonicalTicketId lowercases a uuid and leaves any other ticket id alone', () => {
  assert.equal(canonicalTicketId(UPPERCASE_ID), LOWERCASE_ID);
  assert.equal(canonicalTicketId('Train-Shard.7'), 'Train-Shard.7');
  assert.equal(canonicalTicketId(undefined), undefined);
});

test('lane run --detach --id <UPPERCASE uuid> prints the lowercase id, and result, wait and lease-check resolve either case to it', async () => {
  const { base, home, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 1, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });

  const detached = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--detach', '--id', UPPERCASE_ID, '--', 'true'], { env, cwd: repoDir });
  assert.equal(detached.code, 0, detached.stderr);
  assert.equal(detached.stdout.trim(), LOWERCASE_ID);

  const waited = await laneRun(['wait', UPPERCASE_ID, '--timeout', '30s'], { env, cwd: repoDir });
  assert.equal(waited.code, 0, waited.stderr);
  for (const spelling of [UPPERCASE_ID, LOWERCASE_ID]) {
    const result = await laneRun(['result', spelling, '--json'], { env, cwd: repoDir });
    assert.equal(result.code, 0, `lane result ${spelling}: ${result.stderr}`);
    assert.equal(JSON.parse(result.stdout).exit, 0);
  }
  const lease = await laneRun(['lease-check', UPPERCASE_ID], { env, cwd: repoDir });
  assert.match(lease.stderr, new RegExp(`${LOWERCASE_ID} is not a live lease`), 'lease-check names the canonical id');
});
