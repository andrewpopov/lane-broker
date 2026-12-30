import assert from 'node:assert/strict';
import test from 'node:test';
import path from 'node:path';
import { workKey, workKeyAt } from '../src/work-key.js';
import { gitFixture } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';

/** PKG-752: the work key a test carries in its header, from the branch it was submitted on. */

test('a fleet task branch gives its task id; another branch its first ticket key, in lower case; none gives undefined', () => {
  assert.equal(workKey('fleet/task/t-0123456789ab-2'), 't-0123456789ab');
  assert.equal(workKey('fleet/task/t-0123456789AB-12'), 't-0123456789ab');
  assert.equal(workKey('fleet/task/t-895f5bfeafd9-0a1b2c3d4e5f'), 't-895f5bfeafd9', 'the hex attempt id agent_fleet makes');
  assert.equal(workKey('fleet/task/t-0123456789ab'), 't-0123456789ab', 'the bare pushed branch');
  assert.equal(workKey('feat/PKG-752-x'), 'pkg-752');
  assert.equal(workKey('pkg-752'), 'pkg-752');
  assert.equal(workKey('fix/brain-5885-and-pkg-1'), 'brain-5885');
  assert.equal(workKey('fix/node-22'), 'node-22', 'a false key is harmless: nobody lists it');
  for (const none of ['main', 'feat/x', 'v1-2x', '', undefined, null]) assert.equal(workKey(none), undefined, String(none));
});

test('a fleet task branch that is not quite one falls back to the ticket key rule', () => {
  assert.equal(workKey('fleet/task/t-0123456789abc-2'), undefined);
  assert.equal(workKey('fleet/task/t-0123456789ab-xyz'), undefined);
  assert.equal(workKey('fleet/task/t-0123456789ab-bad'), undefined, 'a short hex attempt is not one agent_fleet makes');
  assert.equal(workKey('fleet/task/t-0123456789ab-0a1b2c3d4e5f0'), undefined, '13 hex is not an attempt id');
});

test('workKeyAt reads the checked-out branch; a detached HEAD and a directory git cannot read give undefined', (t) => {
  const repo = makeTmpDir('work-key-', t);
  gitFixture(['init', '-q'], repo);
  gitFixture(['symbolic-ref', 'HEAD', 'refs/heads/feat/PKG-752-x'], repo);
  assert.equal(workKeyAt(repo), 'pkg-752');
  gitFixture(['symbolic-ref', 'HEAD', 'refs/heads/fleet/task/t-895f5bfeafd9-0a1b2c3d4e5f'], repo);
  assert.equal(workKeyAt(repo), 't-895f5bfeafd9');
  gitFixture(['commit', '-q', '--allow-empty', '-m', 'one'], repo);
  gitFixture(['checkout', '-q', '--detach'], repo);
  assert.equal(workKeyAt(repo), undefined);
  assert.equal(workKeyAt(path.join(makeTmpDir('work-key-none-', t), 'missing')), undefined);
});

test('PKG-752: a GIT_DIR of another repo in the environment does not change the work key', (t) => {
  const on = (branch) => {
    const dir = makeTmpDir('work-key-env-', t);
    gitFixture(['init', '-q'], dir);
    gitFixture(['symbolic-ref', 'HEAD', `refs/heads/${branch}`], dir);
    return dir;
  };
  const other = on('feat/brain-9-other');
  const own = on('feat/pkg-752-x');
  const saved = process.env.GIT_DIR;
  process.env.GIT_DIR = path.join(other, '.git');
  try {
    assert.equal(workKeyAt(own), 'pkg-752');
  } finally {
    if (saved === undefined) delete process.env.GIT_DIR;
    else process.env.GIT_DIR = saved;
  }
});
