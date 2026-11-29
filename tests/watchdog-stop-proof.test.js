import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun, waitFor } from './helpers.js';
import { paths } from '../src/state.js';

/** BRAIN-1421: a watchdog kill that found the leader running and reaped everything carries `stopProven`, like a confirmed cancel. */

const WINDOW_MS = 2000;
const alive = (pid) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
};

function setup(laneCfg) {
  const { base, home, state, env } = freshEnv({ LANE_BROKER_TEST_CANCEL_GRACE_MS: '4000' });
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, ...laneCfg } } });
  return { base, env, state, repoDir };
}

// the leader prints once, parks a setsid'd silent descendant outside its group, then sleeps itself
const leaderWithDetachedChild = (pidFile) => ['node', '-e', `
  const { spawn } = require('node:child_process');
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { detached: true, stdio: 'ignore' });
  require('node:fs').writeFileSync(${JSON.stringify(pidFile)}, String(child.pid));
  process.stdout.write('started\\n');
  setInterval(() => {}, 1000);
`];

const resultOf = (state) => {
  const [file] = fs.readdirSync(paths(state).results).filter((name) => name.endsWith('.json'));
  return JSON.parse(fs.readFileSync(path.join(paths(state).results, file), 'utf8'));
};

for (const [reason, laneCfg] of [['silence', { silenceTimeoutMs: WINDOW_MS }], ['no-progress', { noProgressTimeoutMs: WINDOW_MS }]]) {
  test(`a ${reason} kill of a live leader with a setsid'd descendant reaps both and publishes stopProven`, async (t) => {
    const s = setup(laneCfg);
    const pidFile = path.join(s.base, 'descendant.pid');
    const run = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', ...leaderWithDetachedChild(pidFile)], { env: s.env, cwd: s.repoDir });
    const descendant = Number(fs.readFileSync(pidFile, 'utf8'));
    t.after(() => { try { process.kill(descendant, 'SIGKILL'); } catch { /* gone */ } });
    assert.equal(run.code, 124, `stderr: ${run.stderr}`);
    const result = resultOf(s.state);
    assert.deepEqual([result.exit, result.reason, result.stopProven], [124, reason, true]);
    await waitFor(() => !alive(descendant), { timeoutMs: 5000, intervalMs: 50 }).catch(() => assert.fail('the setsid descendant is still running'));
  });
}
