import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { activeLocalLanes, localIneligibilityOf, queueTimeoutFor } from '../src/local-eligibility.js';
import { localIneligibilityOf as reexported } from '../src/supervisor.js';
import { isLocalLanesList } from '../src/run-deadline.js';
import { freshEnv } from './helpers.js';

/** PKG-505: the local-eligibility answers moved out of supervisor.js, asked per lane against `localLanes`. */

const KEEP = 'acme/app/keep';
const REFUSED = { ...DEFAULT_GLOBAL_CONFIG, localExecution: 'refused', localLanes: [KEEP], remoteQueueTimeoutMs: 5000 };
const ticket = (localLane) => ({ lane: 'keep', ...(localLane ? { localLane } : {}), resources: { cpuCores: 1, memoryBytes: 1_000_000 }, weight: 1 });

function withHome(t) {
  const { home } = freshEnv();
  const saved = { home: process.env.LANE_BROKER_HOME, env: process.env.LANE_BROKER_LOCAL_EXECUTION };
  process.env.LANE_BROKER_HOME = home;
  delete process.env.LANE_BROKER_LOCAL_EXECUTION;
  t.after(() => {
    for (const [key, value] of [['LANE_BROKER_HOME', saved.home], ['LANE_BROKER_LOCAL_EXECUTION', saved.env]]) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });
  return home;
}

test('a listed lane is locally eligible on a refused host and keeps its queue timeout; an unlisted one, or one without a key, is refused', (t) => {
  withHome(t);
  assert.equal(localIneligibilityOf(ticket(KEEP), REFUSED, null), null);
  assert.equal(queueTimeoutFor(ticket(KEEP), REFUSED, null), 5000);
  assert.match(localIneligibilityOf(ticket('acme/app/other'), REFUSED, null).message, /localExecution is refused/);
  assert.match(localIneligibilityOf(ticket(undefined), REFUSED, null).message, /localExecution is refused/);
  assert.equal(queueTimeoutFor(ticket(undefined), REFUSED, null), undefined);
  assert.equal(reexported, localIneligibilityOf, 'supervisor.js still exports the same function');
});

test('isLocalLanesList accepts only a list of <owner>/<repo>/<lane>, the lane part free to hold slashes and spaces', () => {
  for (const good of [[], [KEEP], ['popovlabs/rouge/sim', 'pla_wow/donkr/field-console'], ['acme/app/e2e/smoke'], ['acme/app/Unit Tests']]) assert.equal(isLocalLanesList(good), true, JSON.stringify(good));
  for (const bad of ['x', null, {}, ['default'], ['adhoc/default'], ['acme//keep'], ['acme/app/'], ['ac me/app/keep'], [7], [KEEP, '*/app/keep'], [KEEP, '../app/keep'], [KEEP, 'Acme/app/keep'], [KEEP, 'acme/App/keep']]) assert.equal(isLocalLanesList(bad), false, JSON.stringify(bad));
});

test('activeLocalLanes: the list on a refused host, empty when the host allows local runs, and empty under the marker or the env variable', (t) => {
  const home = withHome(t);
  assert.deepEqual(activeLocalLanes(REFUSED), [KEEP]);
  assert.deepEqual(activeLocalLanes({ ...REFUSED, localExecution: 'allowed' }), []);
  assert.deepEqual(activeLocalLanes({ ...REFUSED, localLanes: [] }), []);
  process.env.LANE_BROKER_LOCAL_EXECUTION = 'refused';
  assert.deepEqual(activeLocalLanes(REFUSED), []);
  delete process.env.LANE_BROKER_LOCAL_EXECUTION;
  fs.writeFileSync(path.join(home, 'local-execution-refused'), '');
  assert.deepEqual(activeLocalLanes(REFUSED), []);
  assert.ok(localIneligibilityOf(ticket(KEEP), REFUSED, null), 'the marker refuses the listed lane too');
});
