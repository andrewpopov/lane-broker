import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { makeTmpDir } from './helpers/tmp.js';
import { sleep } from './helpers.js';

const tooManyConnections = () => Object.assign(new Error('remaining connection slots are reserved'), { code: '53300' });

const fakeClient = () => {
  const handlers = {};
  return {
    handlers,
    connection: { stream: { destroy: () => {} } },
    on: (event, fn) => { handlers[event] = fn; },
    escapeIdentifier: (name) => name,
    end: async () => {},
    query: async () => ({ rows: [{ v: { host: 'h' } }] }),
  };
};

const BACKOFF = { minMs: 2, maxMs: 5 };

/** The queue refuses every connection (53300). A claim that never reached it must still end once claiming is blocked. */
const claimBlockedByDrainWhileRefused = async (load) => {
  const { LdClient } = await load('agent/ld-client.js');
  const ld = new LdClient({ pg: {}, version: 't', backoff: BACKOFF, connect: async () => { throw tooManyConnections(); } });
  let live = true;
  const claim = ld.claim('req', 1, 1, [], null, { live: () => live });
  await sleep(50);
  live = false;
  const outcome = await Promise.race([claim.then((answer) => answer, () => 'rejected'), sleep(2000).then(() => 'wedged')]);
  await ld.close();
  assert.deepEqual(outcome, { skipped: 'not-live' }, 'a drain ends a claim that never reached a refusing queue');
};

test('a drain ends a claim that is retrying a refused connection', () => claimBlockedByDrainWhileRefused(realSrc));

/** After a tick acknowledged the drain, a failed listen rewrites the status file: the acknowledgement must survive it. */
const drainAckSurvivesListenFailure = async (load) => {
  const { openAgentCore } = await load('agent/agent.js');
  const { readAgentStatus } = await load('agent/store.js');
  const root = makeTmpDir('drain-ack-');
  const clients = [];
  let refusing = false;
  const connect = async () => {
    if (refusing) throw tooManyConnections();
    clients.push(fakeClient());
    return clients.at(-1);
  };
  const core = await openAgentCore({ remoteRoot: root, config: { pg: {}, schedule: null }, version: 't', connect, backoff: BACKOFF, log: () => {} });
  const drains = [{ owner: 'bosun', id: 'drain-1', applied: 'nonce-1' }];
  core.tick({ claims: 'paused:draining (bosun)', drains });
  refusing = true;
  clients.at(-1).handlers.end();
  await sleep(100);
  const status = readAgentStatus(root);
  await core.close();
  assert.equal(status.listenError?.error, '53300', 'the listen failure was written');
  assert.deepEqual(status.drains, drains, 'the failure write kept the last tick\'s drain acknowledgement');
  assert.ok(fs.existsSync(path.join(root, 'agent', 'status.json')));
};

test('a failed listen keeps the last tick\'s drain acknowledgement in the agent status', () => drainAckSurvivesListenFailure(realSrc));

for (const [file, mutation, scenario, label] of [
  ['agent/ld-client.js', ['      if (job.skip?.()) return NOT_LIVE;\n', ''], claimBlockedByDrainWhileRefused, 'the pre-connect liveness check removed'],
  ['agent/agent.js', ['const status = (extra = lastTick) =>', 'const status = (extra = {}) =>'], drainAckSurvivesListenFailure, 'the status write dropping the last tick'],
]) {
  test(`canary (${file}): with ${label}, the scenario fails on its own assertion`, async (t) => {
    const failure = await assertCanaryFails(file, mutation, scenario);
    t.diagnostic(`failed as expected: ${failure.message.split('\n')[0]}`);
  });
}
