import test, { beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { makeStubPg, sqlError } from './helpers/stub-pg.js';
import { LdClient, LdClosedError, NOT_LIVE, isRetryable } from '../src/agent/ld-client.js';
import { openAgentCore } from '../src/agent/agent.js';
import { agentPaths, ensureAgentDirs } from '../src/agent/store.js';
import { readJsonSafe } from '../src/state.js';
import { importMutant } from './helpers/mutant-module.js';

const ID = '11111111-1111-4111-8111-111111111111';
const TOKEN = '22222222-2222-4222-8222-222222222222';
const BACKOFF = { minMs: 5, maxMs: 20 };

const untilTrue = async (what, check) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(check(), what);
};

let remoteRoot;
let savedState;
const closers = [];

beforeEach(() => {
  const base = makeTmpDir('agent-stub-');
  remoteRoot = path.join(base, 'remote');
  savedState = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = path.join(base, 'state');
});

afterEach(async () => {
  await Promise.all(closers.splice(0).map((close) => close()));
  if (savedState === undefined) delete process.env.LANE_BROKER_STATE;
  else process.env.LANE_BROKER_STATE = savedState;
});

function newClient(stub, extra = {}, Client = LdClient) {
  const events = [];
  const client = new Client({ pg: {}, version: 't', connect: stub.connect, backoff: BACKOFF, onWake: (e) => events.push(e), ...extra });
  closers.push(() => client.close());
  return { client, events };
}

test('a retryable ld_register failure is retried on a fresh connection before any other call is sent', async () => {
  let registers = 0;
  const stub = makeStubPg({ answers: { ld_register: () => { if (registers++ === 0) throw sqlError('57P01'); return { host: 'a1', max_claims: 2, protocol_min: 1 }; } } });
  const { client } = newClient(stub);
  await client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9);
  assert.deepEqual(stub.names(), ['ld_register', 'ld_register', 'ld_claim']);
  assert.deepEqual(stub.sqlLog[0].args, ['t', 1, null], 'the protocol number travels with the version');
});

test('close() while a connect is pending ends that connection when it arrives and sends no SQL', async () => {
  const stub = makeStubPg();
  let arrive;
  const late = new Promise((resolve) => { arrive = resolve; });
  let connecting = 0;
  const connect = async (config) => { connecting += 1; await late; return stub.connect(config); };
  const { client } = newClient(stub, { connect });
  const pending = client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9);
  const settled = assert.rejects(pending, LdClosedError);
  await untilTrue('the connect started', () => connecting === 1);
  await client.close();
  arrive();
  await settled;
  assert.equal(stub.sqlLog.length, 0, 'nothing was sent after close');
  assert.equal(stub.clients.length, 1);
  assert.equal(stub.clients[0].ended, true, 'the late connection was ended, not leaked');
});

test('the LISTEN loop keeps backing off through 57P03 and non-retryable errors, reports each, and recovers', async () => {
  const stub = makeStubPg();
  const { client, events } = newClient(stub);
  await client.open();
  stub.failConnects.push(sqlError('57P03'), sqlError('42501'), sqlError('57P02'));
  stub.listenClient().emit('end');
  await untilTrue('listen came back', () => events.some((e) => e.reason === 'listen-reconnected'));
  assert.deepEqual(events.filter((e) => e.reason === 'listen-failed').map((e) => e.error.code), ['57P03', '42501', '57P02']);
  assert.equal(stub.listenClient().listens.length, 2);
  for (const code of ['57P02', '57P03']) assert.equal(isRetryable(sqlError(code)), true, code);
  assert.equal(isRetryable(sqlError('42501')), false);
});

test('a call whose live() turns false is resolved without being sent, and persist is skipped', async () => {
  const stub = makeStubPg();
  const { client } = newClient(stub);
  await client.open();
  let persisted = 0;
  const answer = await client.heartbeat(ID, 1, TOKEN, { live: () => false, persist: () => { persisted += 1; } });
  assert.equal(answer, NOT_LIVE);
  assert.deepEqual(answer, { skipped: 'not-live' });
  assert.equal(persisted, 0);
  assert.ok(!stub.names().includes('ld_heartbeat'));
  await client.heartbeat(ID, 1, TOKEN, { live: () => true });
  assert.equal(stub.names().at(-1), 'ld_heartbeat');
});

const KEEP_CLAIM = 'a claim that has been sent keeps retrying to its answer, and persists it, when live() turns false meanwhile';

async function claimKeptToAnswer(Client) {
  let claims = 0;
  let alive = true;
  let persisted = 0;
  const stub = makeStubPg({ answers: { ld_claim: () => { if (claims++ === 0) { alive = false; throw sqlError('57P01'); } return { status: 'none' }; } } });
  const { client } = newClient(stub, {}, Client);
  await client.open();
  const answer = await client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9, [], null, { live: () => alive, persist: () => { persisted += 1; } });
  assert.deepEqual(answer, { status: 'none' }, 'the sent claim was retried to its real answer');
  assert.equal(persisted, 1, 'and its answer was persisted');
  assert.equal(stub.names().filter((n) => n === 'ld_claim').length, 2);
}

test(KEEP_CLAIM, () => claimKeptToAnswer(LdClient));

test(`canary: with every call dropped on retry, "${KEEP_CLAIM}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [LIVE_CHECK, 'const notLive = () => live && !live();']);
  const failure = await claimKeptToAnswer(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
});

const RETRY_DROP = 'a call that declares itself dispensable is dropped on its next retry once live() turns false, and nothing further is sent';

async function droppedOnRetry(Client) {
  let heartbeats = 0;
  let wanted = true;
  const stub = makeStubPg({ answers: { ld_heartbeat: () => { heartbeats += 1; wanted = false; if (heartbeats > 4) return { fenced: false, cancel: false }; throw sqlError('57P01'); } } });
  const { client } = newClient(stub, {}, Client);
  await client.open();
  const answer = await client.heartbeat(ID, 1, TOKEN, { live: () => wanted, dropWhenNotLive: true });
  assert.deepEqual(answer, NOT_LIVE, 'the retry was dropped');
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(heartbeats, 1, 'no heartbeat was sent after live() turned false');
}

test(RETRY_DROP, () => droppedOnRetry(LdClient));

test(`canary: with live() asked only before the first send, "${RETRY_DROP}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [LIVE_CHECK, 'const notLive = () => live && !live() && !sent;']);
  const failure = await droppedOnRetry(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
});

test('a LISTEN failure after startup is logged and recorded in status.json even with no onWake from the caller', async () => {
  ensureAgentDirs(remoteRoot);
  const stub = makeStubPg();
  const log = [];
  const core = await openAgentCore({ remoteRoot, config: { pg: {}, schedule: null }, version: 't', connect: stub.connect, backoff: BACKOFF, log: (line) => log.push(line) });
  closers.push(() => core.close());
  const tickAt = Date.now() - 120_000;
  core.tick({ tickAt });
  const prior = readJsonSafe(agentPaths(remoteRoot).status);
  await untilTrue('the wall clock advanced', () => Date.now() > prior.at);
  const old = stub.listenClient();
  stub.failConnects.push(sqlError('57P03'));
  const before = Date.now();
  old.emit('end');
  await untilTrue('listen came back', () => stub.listenClient() !== old && stub.listenClient()?.listens.length === 2);
  assert.deepEqual(log, ['listen-failed: 57P03']);
  const rewritten = readJsonSafe(agentPaths(remoteRoot).status);
  assert.equal(rewritten.tickAt, tickAt, 'LISTEN recovery preserves the old tick time');
  assert.ok(rewritten.at > prior.at, 'LISTEN recovery republishes status');
  const { listenError } = rewritten;
  assert.equal(listenError.error, '57P03');
  assert.ok(listenError.at >= before && listenError.at <= Date.now());
  core.tick();
  assert.equal(readJsonSafe(agentPaths(remoteRoot).status).listenError.error, '57P03', 'a later tick keeps the last LISTEN error');
});

test('a client-side timeout is retryable, like a dead connection', () => {
  for (const message of ['Query read timeout', 'timeout expired', 'Connection terminated due to connection timeout']) assert.equal(isRetryable(new Error(message)), true, message);
  assert.equal(isRetryable(new Error('syntax error')), false);
});

const LD_CLIENT = path.join(import.meta.dirname, '..', 'src', 'agent', 'ld-client.js');
const RESULT = { kind: 'ok', exitCode: 0 };
const FINISHED = { fenced: false, state: 'finished' };

const TURN_SCENARIOS = {
  'a heartbeat completes while another call keeps failing 57014: the failing call yields its turn after two attempts': async (Client) => {
    const stub = makeStubPg({ answers: { ld_claim: () => { throw sqlError('57014'); } } });
    const { client } = newClient(stub, {}, Client);
    await client.open();
    stub.sqlLog.length = 0;
    client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9).catch(() => {});
    const heartbeat = client.heartbeat(ID, 1, TOKEN);
    const outcome = await Promise.race([heartbeat.then(() => 'sent'), new Promise((resolve) => setTimeout(resolve, 1500, 'starved'))]);
    assert.equal(outcome, 'sent', `the heartbeat starved behind the failing claim: ${stub.names().join(',')}`);
    assert.deepEqual(stub.names().filter((n) => n !== 'ld_register').slice(0, 3), ['ld_claim', 'ld_claim', 'ld_heartbeat']);
  },

  'a call re-queued at the tail keeps its promise and request, and persist runs once, on the real answer': async (Client) => {
    let finishes = 0;
    const stub = makeStubPg({ answers: { ld_finish: () => { if (finishes++ < 2) throw sqlError('57014'); return FINISHED; } } });
    const { client } = newClient(stub, {}, Client);
    await client.open();
    stub.sqlLog.length = 0;
    const persisted = [];
    const finish = client.finish(ID, 1, TOKEN, RESULT, { persist: (answer) => { persisted.push(answer); } });
    const heartbeat = client.heartbeat(ID, 1, TOKEN);
    assert.deepEqual(await finish, FINISHED);
    await heartbeat;
    assert.deepEqual(persisted, [FINISHED], 'persist ran once, with the real answer');
    assert.deepEqual(stub.names().filter((n) => n !== 'ld_register'), ['ld_finish', 'ld_finish', 'ld_heartbeat', 'ld_finish']);
    const sent = stub.sqlLog.filter((c) => c.name === 'ld_finish').map((c) => c.args);
    assert.deepEqual(sent, [[ID, 1, TOKEN, RESULT], [ID, 1, TOKEN, RESULT], [ID, 1, TOKEN, RESULT]], 'the same request each time');
  },
};

const SLEEP_AFTER_YIELD = 'if (answer === YIELD) return void this.#sleep(backoffMs(job.failures, this.backoff, this.random)).then(() => this.#enqueue(turn));';

const TURN_CANARIES = {
  'a heartbeat completes while another call keeps failing 57014: the failing call yields its turn after two attempts': ['const TURN_ATTEMPTS = 2;', 'const TURN_ATTEMPTS = Infinity;'],
  'a call re-queued at the tail keeps its promise and request, and persist runs once, on the real answer': [
    SLEEP_AFTER_YIELD, `await persist?.(answer);\n          ${SLEEP_AFTER_YIELD}`,
  ],
};

for (const [name, scenario] of Object.entries(TURN_SCENARIOS)) {
  test(name, () => scenario(LdClient));
  test(`canary: with the guard removed, "${name}" fails on its own assertion`, async () => {
    const mutant = await importMutant(LD_CLIENT, TURN_CANARIES[name]);
    const failure = await scenario(mutant.LdClient).then(() => null, (err) => err);
    assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
    assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
  });
}

const CADENCE = 'a lone failing call never retries twice without a backoff between the attempts, across the yield too';
const MIN_BACKOFF_MS = 100;

async function lonelyCallBacksOff(Client) {
  const stub = makeStubPg({ answers: { ld_claim: () => { throw sqlError('57014'); } } });
  const at = [];
  const { client } = newClient(stub, { backoff: { minMs: MIN_BACKOFF_MS, maxMs: 15_000 }, random: () => 1, onCall: (name) => { if (name === 'ld_claim') at.push(Date.now()); } }, Client);
  await client.open();
  client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9).catch(() => {});
  for (let i = 0; i < 500 && at.length < 3; i++) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(at.length >= 3, `expected several attempts, saw ${at.length}`);
  const gaps = at.slice(1).map((t, i) => t - at[i]);
  assert.ok(gaps.every((gap) => gap >= MIN_BACKOFF_MS - 10), `two attempts ran back to back: gaps ${gaps.join(',')} ms`);
}

test(CADENCE, () => lonelyCallBacksOff(LdClient));

test(`canary: with the sleep after a yield removed, "${CADENCE}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [SLEEP_AFTER_YIELD, 'if (answer === YIELD) return this.#enqueue(turn);']);
  const failure = await lonelyCallBacksOff(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
  assert.match(failure.message, /back to back/);
});

const CLOSE_WAKE = 'close() while a call sleeps before its re-queue rejects it with LdClosedError quickly and sends nothing more';
const WAKE_ON_CLOSE = 'for (const wake of [...this.#sleepers]) wake();\n';

async function closeWakesTheRequeueSleep(Client) {
  const stub = makeStubPg({ answers: { ld_claim: () => { throw sqlError('57014'); } } });
  const { client } = newClient(stub, { backoff: { minMs: 500, maxMs: 5_000 }, random: () => 1 }, Client);
  await client.open();
  const settled = client.claim('44444444-4444-4444-8444-444444444444', 8, 1e9).then(() => assert.fail('the claim answered'), (err) => err);
  await untilTrue('two claim attempts, so the post-yield sleep is in effect', () => stub.names().filter((n) => n === 'ld_claim').length >= 2);
  await new Promise((resolve) => setTimeout(resolve, 20));
  await client.close();
  const outcome = await Promise.race([settled, new Promise((resolve) => setTimeout(resolve, 250, 'hanging'))]);
  assert.ok(outcome instanceof LdClosedError, `close() left the call ${outcome === 'hanging' ? 'hanging until its backoff ended' : `rejecting with ${outcome}`}`);
  const sent = stub.names().length;
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.equal(stub.names().length, sent, 'nothing was sent after close');
}

test(CLOSE_WAKE, () => closeWakesTheRequeueSleep(LdClient));

test(`canary: with the wake-on-close removed, "${CLOSE_WAKE}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [WAKE_ON_CLOSE, '']);
  const failure = await closeWakesTheRequeueSleep(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
  assert.match(failure.message, /hanging until its backoff ended/);
});

const RACE = 'a connection that dies in the same tick register answers is retried, not a TypeError';
const CLIENT_NULL_GUARD = "if (!this.#client) throw new Error('Connection ended before the call was sent');";

async function connectionDiesRightAfterRegister(Client) {
  let registers = 0;
  let stub;
  stub = makeStubPg({ answers: { ld_register: () => new Promise((resolve) => setTimeout(() => {
    resolve({ host: 'a1', max_claims: 2, protocol_min: 1 });
    if (registers++ === 1) stub.clients.at(-1).emit('error', sqlError('57P01'));
  }, 1)) } });
  const { client } = newClient(stub, {}, Client);
  await client.open();
  stub.clients[0].emit('error', new Error('connection lost'));
  assert.deepEqual(await client.heartbeat(ID, 1, TOKEN), null);
  assert.deepEqual(stub.names().slice(-3), ['ld_register', 'ld_register', 'ld_heartbeat']);
}

test(RACE, () => connectionDiesRightAfterRegister(LdClient));

test(`canary: with the null-client guard removed, "${RACE}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [`\n        ${CLIENT_NULL_GUARD}`, '']);
  const failure = await connectionDiesRightAfterRegister(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.ok(failure instanceof TypeError, `it must fail on the TypeError the guard prevents: ${failure.stack}`);
});

const LIVE_RACE = 'a live()-guarded call whose connection dies right after register is not sent once live() turns false';
const LIVE_CHECK = 'const notLive = () => live && !live() && (!sent || dropWhenNotLive);';

async function liveRechecked(Client) {
  let registers = 0;
  let alive = true;
  let stub;
  stub = makeStubPg({ answers: { ld_register: () => new Promise((resolve) => setTimeout(() => {
    resolve({ host: 'a1', max_claims: 2, protocol_min: 1 });
    if (registers++ === 1) {
      alive = false;
      stub.clients.at(-1).emit('error', sqlError('57P01'));
    }
  }, 1)) } });
  const { client } = newClient(stub, {}, Client);
  await client.open();
  stub.clients[0].emit('error', new Error('connection lost'));
  assert.deepEqual(await client.heartbeat(ID, 1, TOKEN, { live: () => alive }), NOT_LIVE);
  assert.ok(!stub.names().includes('ld_heartbeat'), 'a call whose live() turned false was sent');
}

test(LIVE_RACE, () => liveRechecked(LdClient));

test(`canary: with live() ignored, "${LIVE_RACE}" fails on its own assertion`, async () => {
  const mutant = await importMutant(LD_CLIENT, [LIVE_CHECK, 'const notLive = () => false;']);
  const failure = await liveRechecked(mutant.LdClient).then(() => null, (err) => err);
  assert.ok(failure, 'the scenario still passed without its guard, so it proves nothing');
  assert.equal(failure.code, 'ERR_ASSERTION', failure.stack);
});
