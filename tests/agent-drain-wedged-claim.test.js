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

/** A claim that was sent and then lost its connection may have been granted: it keeps retrying even after claiming is blocked. */
const sentClaimIsNeverDropped = async (load) => {
  const { LdClient } = await load('agent/ld-client.js');
  let connects = 0;
  const connect = async () => {
    connects += 1;
    if (connects > 1) throw tooManyConnections();
    const client = fakeClient();
    client.query = async (sql) => {
      if (sql.includes('ld_claim')) throw Object.assign(new Error('connection terminated'), { code: '08006' });
      return { rows: [{ v: { host: 'h' } }] };
    };
    return client;
  };
  const ld = new LdClient({ pg: {}, version: 't', backoff: BACKOFF, connect });
  let live = true;
  const claim = ld.claim('req', 1, 1, [], null, { live: () => live });
  await sleep(50);
  live = false;
  const outcome = await Promise.race([claim.then((answer) => answer, () => 'rejected'), sleep(300).then(() => 'still-retrying')]);
  await ld.close();
  assert.equal(outcome, 'still-retrying', 'a claim that reached the queue is not reported as never sent');
};

test('a claim that was already sent keeps retrying after claiming is blocked', () => sentClaimIsNeverDropped(realSrc));

/** `onSend` fires when a call goes to the queue, never for a call that only retried a refused connection. */
const onSendMeansSent = async (load) => {
  const { LdClient } = await load('agent/ld-client.js');
  const refused = new LdClient({ pg: {}, version: 't', backoff: BACKOFF, connect: async () => { throw tooManyConnections(); } });
  let refusedSends = 0;
  const pending = refused.start('id', 1, 'tok', { live: () => true, onSend: () => { refusedSends += 1; } });
  await sleep(50);
  await refused.close();
  await pending.catch(() => {});
  const open = new LdClient({ pg: {}, version: 't', backoff: BACKOFF, connect: async () => fakeClient() });
  let sends = 0;
  await open.start('id', 1, 'tok', { live: () => true, onSend: () => { sends += 1; } });
  await open.close();
  assert.equal(refusedSends, 0, 'a refused connect is not a send');
  assert.equal(sends, 1, 'a delivered call is a send');
};

test('onSend fires for a delivered call and not for a refused connect', () => onSendMeansSent(realSrc));

for (const [file, mutation, scenario, label] of [
  ['agent/ld-client.js', ['      if (job.skip?.()) return NOT_LIVE;\n', ''], claimBlockedByDrainWhileRefused, 'the pre-connect liveness check removed'],
  ['agent/ld-client.js', ['(!sent || dropWhenNotLive)', 'true'], sentClaimIsNeverDropped, 'a sent claim dropped once not live'],
  ['agent/ld-client.js', ['      onSend?.();\n', ''], onSendMeansSent, 'onSend never called'],
  ['agent/agent.js', ['const status = (extra = lastTick) =>', 'const status = (extra = {}) =>'], drainAckSurvivesListenFailure, 'the status write dropping the last tick'],
]) {
  test(`canary (${file}): with ${label}, the scenario fails on its own assertion`, async (t) => {
    const failure = await assertCanaryFails(file, mutation, scenario);
    t.diagnostic(`failed as expected: ${failure.message.split('\n')[0]}`);
  });
}
