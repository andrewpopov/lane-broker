// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createQueueClient, QueueError } from '../src/queue-client.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, claim, start, openRepoMode, tid, downgradeToV6, downgradeToV8, downgradeToV12 } from './lane-dispatch-fixture.js';
import { CA_TEXT, QUEUE_URL, harnessClient, secretFiles } from './helpers/queue-fixture.js';

/** BRAIN-1036 R4: the submitter queue client against a disposable Postgres. */

const binding = { protocol: 1 };
const snapshot = { key: 'streams/x.gz', sha256: 'x', bytes: 1, blobs: [] };
const enqueueArgs = (id, expectRef) => ({
  expectRef, id, repoKey: 'repoA', lane: 'test', laneKey: `lk-${id}`, binding, header: { cmd: ['true'] }, snapshot,
  requiresTags: [], cpuCores: 1, memoryBytes: 1000,
});

const terminateBackend = async (world, client) => {
  await (await world.su()).query('SELECT pg_terminate_backend($1)', [client.processID]);
  await new Promise((resolve) => setTimeout(resolve, 100));
};

const holdConnections = (world, n) => Promise.all(Array.from({ length: n }, () => world.cluster.client(world.db, logins.s1)));

const captureQueries = (sent) => (client) => {
  const query = client.query.bind(client);
  client.query = (sql, values) => { sent.push([sql, values]); return query(sql, values); };
};

const SCENARIOS = {
  'a svc: or pg-primary host, a second host and another database are refused at construction': async (_w, t) => {
    const files = secretFiles(t);
    for (const [bad, pattern] of [
      ['postgres://lane_submit_s1@svc:pg-primary:5432/lane_queue', /svc:/],
      ['postgres://lane_submit_s1@pg-primary.tailnet.ts.net:5432/lane_queue', /pg-primary/],
      ['postgres://lane_submit_s1@a:5432,b:5432/lane_queue', /single|one host|valid/],
      ['postgres://lane_submit_s1@queue.example:5432/other_db', /lane_queue/],
    ]) {
      assert.throws(() => createQueueClient({ url: bad, ...files }), (err) => err instanceof QueueError && pattern.test(err.message), bad);
    }
  },

  'every connection uses the password file, TLS with the configured CA, and the URL endpoint': async (w, t) => {
    const { queue, seen } = harnessClient(t, w);
    await queue.queueRef();
    const [config] = seen.configs;
    assert.equal(config.password, 'queue-pass');
    assert.deepEqual(config.ssl, { ca: CA_TEXT, rejectUnauthorized: true });
    assert.deepEqual([config.host, config.port, config.user, config.database], ['queue.example', '5432', 'lane_submit_s1', 'lane_queue']);
    assert.ok(config.connectionTimeoutMillis > 0 && config.query_timeout > 0, 'every connection and query has a deadline');
  },

  'a missing or empty password file is a QueueError, never a connection attempt': async (w, t) => {
    const files = secretFiles(t, '\n');
    const queue = createQueueClient({ url: QUEUE_URL, ...files, connectClient: async () => assert.fail('connected without a password') });
    await assert.rejects(queue.queueRef(), (err) => err instanceof QueueError && /password file .* is empty/.test(err.message));
    fs.rmSync(files.passwordFile);
    await assert.rejects(queue.queueRef(), (err) => err instanceof QueueError && /unreadable/.test(err.message));
  },

  'the wrappers return what the SQL returns': async (w, t) => {
    const { queue } = harnessClient(t, w);
    const a1 = await w.as(logins.a1);
    const ref = await queue.queueRef();
    assert.match(ref, /^\d+\.\d+$/);

    assert.deepEqual(await queue.enqueueFenced(enqueueArgs(tid(9), 'stale')), { state: 'stale-queue-ref', queue_ref: ref });
    const queued = await queue.enqueueFenced(enqueueArgs(tid(1), ref));
    assert.deepEqual(Object.keys(queued).sort(), [
      'attempt_ref', 'avoid_hosts', 'cancel_requested', 'capability_class', 'created_at', 'epoch', 'execution_id', 'finished_at', 'host', 'id', 'incarnation', 'lease_until', 'result', 'started_at', 'state', 'unplaceable', 'urls',
    ]);
    assert.equal(queued.state, 'queued');
    assert.deepEqual(await queue.get(tid(1)), queued);
    assert.equal(await queue.get(tid(404)), null);
    await call(await w.as(logins.s2), 'ld_enqueue', tid(2), 'repoB', 'test', 'lk-2', binding, {}, snapshot, [], 1, 1000, 0);
    assert.equal(await queue.get(tid(2)), null, 'another submitter\'s ticket is not visible');
    assert.deepEqual((await queue.listMine()).map((row) => row.id), [tid(1)]);
    assert.deepEqual(await queue.listMine({ states: ['running'] }), []);

    await openRepoMode(w, logins.a1);
    const claimed = await claim(a1);
    assert.equal(claimed.id, tid(1));
    await start(a1, claimed);

    assert.deepEqual(await queue.cancel(tid(1)), { state: 'running', cancel_requested: true, confirmed: false });
    assert.deepEqual(await queue.cancel(tid(404)), { state: 'missing', cancel_requested: false, confirmed: false });
    await queue.enqueueFenced(enqueueArgs(tid(3), ref));
    assert.equal(await queue.withdraw(tid(3)), 'withdrawn');
    assert.equal(await queue.withdraw(tid(3)), 'withdrawn');
    assert.equal(await queue.withdraw(tid(404)), 'missing');
    assert.equal(await queue.placeable('repoA', []), 3, 'the client sends no repo name yet, so the probe scores adhoc, which the open a1, a2 and x all take');
    assert.equal(await queue.placeable('repoA', ['fast']), 1);
    assert.equal(await queue.placeable('repoA', ['gpu']), 0);
  },

  'placeable sends the repo name to the 3-argument function: an enforce host counts only for a repo it lists, and a caller with no name is scored as adhoc': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    assert.equal(await queue.placeable('repoA', [], 'repoA'), 3, 'a1 lists repoA, a2 and x are open');
    assert.equal(await queue.placeable('repoA', [], 'other/repo'), 2, 'a1 is enforce and does not list it');
    assert.equal(await queue.placeable('repoA', []), 2, 'no name scores as adhoc, which a1 does not list');
    assert.equal(await queue.placeable('repoA', ['fast'], 'repoA'), 1);
  },

  'a queue from before the 3-argument ld_placeable answers the 2-argument call, which still sends the repo key': async (w, t, createClient) => {
    await downgradeToV12(w);
    const sent = [];
    const { queue } = harnessClient(t, w, {
      createClient,
      onConnect: (client) => {
        const query = client.query.bind(client);
        client.query = (sql, values) => { sent.push([sql, values]); return query(sql, values); };
      },
    });
    const placeable = await queue.placeable('repoA', ['fast'], 'popovlabs/towerpower').catch((err) => assert.fail(`the 2-argument fallback was not taken: ${err.message}`));
    assert.equal(placeable, 1);
    assert.deepEqual(sent.map(([sql]) => sql.match(/ld_placeable\((.*)\)/)[1]), ['$1::text, $2::text[], $3::text', '$1::text, $2::text[]']);
    assert.deepEqual(sent.map(([, values]) => values), [['repoA', ['fast'], 'popovlabs/towerpower'], ['repoA', ['fast']]]);
    assert.equal(await queue.placeable('repoA', []), 3);
  },

  'placeableDetail sends the repo name to the 3-argument function, and an unnamed caller is scored as adhoc': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    assert.equal((await queue.placeableDetail('repoA', [], 'repoA')).eligible, 3, 'a1 lists repoA, a2 and x are open');
    assert.equal((await queue.placeableDetail('repoA', [], 'other/repo')).eligible, 2, 'a1 is enforce and does not list it');
    assert.equal((await queue.placeableDetail('repoA', [])).eligible, 2, 'no name scores as adhoc');
  },

  'placeableDetail with a CPU sends the 6-argument call and returns runner budgets': async (w, t, createClient) => {
    await claim(await w.as(logins.a1), { cpu: 1, capacity: 1 });
    const sent = [];
    const { queue } = harnessClient(t, w, { createClient, onConnect: captureQueries(sent) });
    const detail = await queue.placeableDetail('repoA', ['fast'], 'repoA', undefined, undefined, 2);
    assert.deepEqual(sent.map(([sql]) => sql.match(/ld_placeable_detail\((.*)\)/)[1]), [
      '$1::text, $2::text[], $3::text, $4::text, $5::text[], $6::real',
    ]);
    assert.deepEqual(sent.map(([, values]) => values), [['repoA', ['fast'], 'repoA', null, [], 2]]);
    assert.equal(detail.eligible, 0);
    assert.deepEqual(detail.runners.map(({ host, budgetCpu }) => [host, budgetCpu]), [['a1', 1]]);
  },

  'a queue without the 6-argument ld_placeable_detail answers the 5-argument call': async (w, t, createClient) => {
    await (await w.su()).query('DROP FUNCTION lane_dispatch.ld_placeable_detail(text, text[], text, text, text[], real)');
    const sent = [];
    const { queue } = harnessClient(t, w, { createClient, onConnect: captureQueries(sent) });
    const placement = { constrained: true, classPlatform: null, avoidHosts: ['a2'] };
    const detail = await queue.placeableDetail('repoA', ['fast'], 'repoA', undefined, placement, 2);
    assert.equal(detail.eligible, 1);
    assert.deepEqual(sent.map(([sql]) => sql.match(/ld_placeable_detail\((.*)\)/)[1]), [
      '$1::text, $2::text[], $3::text, $4::text, $5::text[], $6::real',
      '$1::text, $2::text[], $3::text, $4::text, $5::text[]',
    ]);
    assert.deepEqual(sent.map(([, values]) => values), [
      ['repoA', ['fast'], 'repoA', null, ['a2'], 2],
      ['repoA', ['fast'], 'repoA', null, ['a2']],
    ]);
  },

  'a queue from before the 3-argument ld_placeable_detail answers the 2-argument call, which still sends the repo key': async (w, t, createClient) => {
    await downgradeToV12(w);
    const sent = [];
    const { queue } = harnessClient(t, w, {
      createClient,
      onConnect: (client) => {
        const query = client.query.bind(client);
        client.query = (sql, values) => { sent.push([sql, values]); return query(sql, values); };
      },
    });
    const detail = await queue.placeableDetail('repoA', ['fast'], 'popovlabs/towerpower').catch((err) => assert.fail(`the 2-argument fallback was not taken: ${err.message}`));
    assert.equal(detail.eligible, 1);
    assert.deepEqual(sent.map(([sql]) => sql.match(/ld_placeable_detail\((.*)\)/)[1]), ['$1::text, $2::text[], $3::text', '$1::text, $2::text[]']);
    assert.deepEqual(sent.map(([, values]) => values), [['repoA', ['fast'], 'popovlabs/towerpower'], ['repoA', ['fast']]]);
  },

  'enqueueFenced carries min_protocol to the row, and a caller that names none gets protocol 1': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await queue.enqueueFenced({ ...enqueueArgs(tid(6), ref), minProtocol: 2 });
    await queue.enqueueFenced(enqueueArgs(tid(7), ref));
    const rows = (await (await w.su()).query('SELECT id, min_protocol FROM lane_dispatch.tickets WHERE id = ANY($1::uuid[]) ORDER BY id', [[tid(6), tid(7)]])).rows;
    assert.deepEqual(rows.map((r) => r.min_protocol), [2, 1]);
  },

  'enqueueFenced carries the lane avoid_tags to the row, and a caller that names none avoids nothing': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await queue.enqueueFenced({ ...enqueueArgs(tid(6), ref), avoidTags: ['slow'] });
    await queue.enqueueFenced(enqueueArgs(tid(7), ref));
    const rows = (await (await w.su()).query('SELECT id, avoid_tags FROM lane_dispatch.tickets WHERE id = ANY($1::uuid[]) ORDER BY id', [[tid(6), tid(7)]])).rows;
    assert.deepEqual(rows.map((r) => r.avoid_tags), [['slow'], []]);
  },

  'enqueueFenced carries the lane requires to the row, and a caller that names none requires nothing (BRAIN-1135)': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await queue.enqueueFenced({ ...enqueueArgs(tid(6), ref), requires: ['ffmpeg'] });
    await queue.enqueueFenced({ ...enqueueArgs(tid(7), ref), avoidTags: ['slow'] });
    const rows = (await (await w.su()).query('SELECT id, requires, avoid_tags FROM lane_dispatch.tickets WHERE id = ANY($1::uuid[]) ORDER BY id', [[tid(6), tid(7)]])).rows;
    assert.deepEqual(rows.map((r) => [r.requires, r.avoid_tags]), [[['ffmpeg'], []], [[], ['slow']]]);
  },

  'the v0.104 13-parameter typed call of ld_enqueue_fenced still resolves, and stores no avoided tags': async (w) => {
    const s1 = await w.as(logins.s1);
    const ref = await call(s1, 'ld_queue_ref');
    const v0104 = ['text', 'uuid', 'text', 'text', 'text', 'jsonb', 'jsonb', 'jsonb', 'text[]', 'real', 'bigint', 'int', 'int'];
    const { id, ...rest } = enqueueArgs(tid(8), ref);
    const values = [ref, id, rest.repoKey, rest.lane, rest.laneKey, JSON.stringify(rest.binding), JSON.stringify(rest.header), JSON.stringify(rest.snapshot), [], 1, 1000, 0, 1];
    await s1.query(`SELECT lane_dispatch.ld_enqueue_fenced(${v0104.map((type, i) => `$${i + 1}::${type}`).join(', ')})`, values);
    assert.deepEqual((await w.ticket(tid(8))).avoid_tags, []);
  },

  'a queue still at schema version 6 accepts an enqueue from this client that sets no avoidTags, and refuses one that does with the missing function': async (w, t, createClient) => {
    await downgradeToV6(w);
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await assert.doesNotReject(queue.enqueueFenced(enqueueArgs(tid(6), ref)));
    assert.equal((await w.ticket(tid(6))).state, 'queued');
    await assert.rejects(queue.enqueueFenced({ ...enqueueArgs(tid(7), ref), avoidTags: ['slow'] }), (err) => err instanceof QueueError && err.code === '42883' && /ld_enqueue_fenced/.test(err.message));
    assert.equal(await w.ticket(tid(7)), undefined);
  },

  'enqueueFenced carries an elastic floor to min_cpu_cores, and a caller with no floor, or a floor at its claim, stores none': async (w, t, createClient) => {
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await queue.enqueueFenced({ ...enqueueArgs(tid(6), ref), cpuCores: 8, minCpuCores: 4 });
    await queue.enqueueFenced({ ...enqueueArgs(tid(7), ref), cpuCores: 8, minCpuCores: 4, avoidTags: ['slow'] });
    await queue.enqueueFenced({ ...enqueueArgs(tid(8), ref), cpuCores: 8, minCpuCores: 8 });
    await queue.enqueueFenced(enqueueArgs(tid(9), ref));
    const rows = (await (await w.su()).query('SELECT min_cpu_cores, avoid_tags FROM lane_dispatch.tickets WHERE id = ANY($1::uuid[]) ORDER BY id', [[tid(6), tid(7), tid(8), tid(9)]])).rows;
    assert.deepEqual(rows.map((r) => r.min_cpu_cores), [4, 4, null, null]);
    assert.deepEqual(rows.map((r) => r.avoid_tags), [[], ['slow'], [], []]);
  },

  'the v0.105 17-parameter typed call of ld_enqueue_fenced still resolves, and stores no floor': async (w) => {
    const s1 = await w.as(logins.s1);
    const ref = await call(s1, 'ld_queue_ref');
    const v0105 = ['text', 'uuid', 'text', 'text', 'text', 'jsonb', 'jsonb', 'jsonb', 'text[]', 'real', 'bigint', 'int', 'int', 'boolean', 'text', 'real', 'text[]'];
    const { id, ...rest } = enqueueArgs(tid(8), ref);
    const values = [ref, id, rest.repoKey, rest.lane, rest.laneKey, JSON.stringify(rest.binding), JSON.stringify(rest.header), JSON.stringify(rest.snapshot), [], 8, 1000, 0, 1, true, null, null, ['slow']];
    await s1.query(`SELECT lane_dispatch.ld_enqueue_fenced(${v0105.map((type, i) => `$${i + 1}::${type}`).join(', ')})`, values);
    assert.equal((await w.ticket(tid(8))).min_cpu_cores, null);
    assert.deepEqual((await w.ticket(tid(8))).avoid_tags, ['slow']);
  },

  'a queue still at schema version 8 accepts an enqueue from this client with no floor, and refuses an elastic one with the missing function': async (w, t, createClient) => {
    await downgradeToV8(w);
    const { queue } = harnessClient(t, w, { createClient });
    const ref = await queue.queueRef();
    await assert.doesNotReject(queue.enqueueFenced({ ...enqueueArgs(tid(6), ref), avoidTags: ['slow'] }));
    await assert.doesNotReject(queue.enqueueFenced({ ...enqueueArgs(tid(7), ref), cpuCores: 8, minCpuCores: 8 }));
    await assert.rejects(queue.enqueueFenced({ ...enqueueArgs(tid(8), ref), cpuCores: 8, minCpuCores: 4 }), (err) => err instanceof QueueError && err.code === '42883' && /ld_enqueue_fenced/.test(err.message));
    assert.equal(await w.ticket(tid(8)), undefined);
  },

  'too many connections (53300) is retried with jitter for every call, then surfaces when it never clears': async (w, t) => {
    const held = await holdConnections(w, 3);
    const release = async () => { while (held.length) await held.pop().end(); };
    const { queue, seen } = harnessClient(t, w, { sleep: release, random: () => 0.5 });
    assert.equal(typeof (await queue.cancel(tid(404))).state, 'string', 'a non-idempotent call retries 53300: nothing was sent');
    assert.equal(seen.sleeps.length, 1);
    assert.ok(seen.sleeps[0] > 0 && seen.sleeps[0] < 2000, `jittered delay, got ${seen.sleeps[0]}`);

    await holdConnections(w, 3);
    const never = harnessClient(t, w, { random: () => 0.5 });
    await assert.rejects(never.queue.queueRef(), (err) => err instanceof QueueError && err.code === '53300');
    assert.equal(never.seen.sleeps.length, 5, 'six attempts, five waits');
  },

  'a guard kill is retried for an idempotent call and thrown for a non-idempotent one': async (w, t) => {
    const killFirst = (world) => (client, n) => (n === 1 ? terminateBackend(world, client) : undefined);
    const idempotent = harnessClient(t, w, { onConnect: killFirst(w) });
    assert.match(await idempotent.queue.queueRef(), /^\d+\.\d+$/);
    assert.equal(idempotent.seen.configs.length, 2);

    const writing = harnessClient(t, w, { onConnect: killFirst(w) });
    await assert.rejects(writing.queue.cancel(tid(404)), (err) => err instanceof QueueError);
    assert.equal(writing.seen.configs.length, 1, 'an enqueue, withdraw or cancel is never sent twice by the client');
    const enqueuing = harnessClient(t, w, { onConnect: killFirst(w) });
    await assert.rejects(enqueuing.queue.enqueueFenced(enqueueArgs(tid(5), 'ref')), (err) => err instanceof QueueError);
    assert.equal(enqueuing.seen.configs.length, 1);
  },

  'a server error is thrown with its SQLSTATE and is not retried': async (w, t) => {
    const { queue, seen } = harnessClient(t, w, { login: logins.x });
    await assert.rejects(queue.get(tid(1)), (err) => err instanceof QueueError && err.code === '42501');
    assert.equal(seen.configs.length, 1);
  },
};

const CANARIES = [
  ['a queue from before the 3-argument ld_placeable_detail answers the 2-argument call, which still sends the repo key', [": withTwoArgFallback(name, repoKey, requiresTags, repoName, options));", ": invoke(name, [repoKey, requiresTags, repoName ?? null], options));"]],
  ['placeableDetail sends the repo name to the 3-argument function, and an unnamed caller is scored as adhoc', [": withTwoArgFallback(name, repoKey, requiresTags, repoName, options));", ": withTwoArgFallback(name, repoKey, requiresTags, undefined, options));"]],
  ['a queue from before the 3-argument ld_placeable answers the 2-argument call, which still sends the repo key', ['if (err.code !== UNDEFINED_FUNCTION) throw err;', 'throw err;']],
  ['a queue from before the 3-argument ld_placeable answers the 2-argument call, which still sends the repo key', ["return invoke(name, [repoKey, requiresTags], options);", "return invoke(name, [repoName, requiresTags], options);"]],
  ['placeable sends the repo name to the 3-argument function: an enforce host counts only for a repo it lists, and a caller with no name is scored as adhoc', ["await invoke(name, [repoKey, requiresTags, repoName ?? null], options)", "await invoke(name, [repoKey, requiresTags, null], options)"]],
  ['enqueueFenced carries min_protocol to the row, and a caller that names none gets protocol 1', ['priority, minProtocol,', 'priority, 1,']],
  ['a queue still at schema version 6 accepts an enqueue from this client that sets no avoidTags, and refuses one that does with the missing function', ['avoidTags.length > 0 ? [true, null, null, avoidTags] : [];', '[true, null, null, avoidTags];']],
  ['enqueueFenced carries the lane requires to the row, and a caller that names none requires nothing (BRAIN-1135)', [': requires.length > 0 ? [true, null, null, avoidTags, requires]', ': requires.length > 0 ? [true, null, null, avoidTags]']],
  ['a queue still at schema version 8 accepts an enqueue from this client with no floor, and refuses an elastic one with the missing function',
    ['const elastic = Number.isFinite(minCpuCores) && minCpuCores < cpuCores;', 'const elastic = Number.isFinite(minCpuCores);']],
  ['enqueueFenced carries an elastic floor to min_cpu_cores, and a caller with no floor, or a floor at its claim, stores none', ['[true, null, null, avoidTags, requires, minCpuCores]', '[true, null, null, avoidTags, requires, null]']],
  ['enqueueFenced carries the lane avoid_tags to the row, and a caller that names none avoids nothing', ['[true, null, null, avoidTags] : []', '[true, null, null, []] : []']],
];

const SOCKET_URL = 'postgres://lane_submit_train@%2Fvar%2Frun%2Fpostgresql/lane_queue';

async function socketPeerAuthAndTcpTls(t, load) {
  const { connectionConfig, createQueueClient, QueueError } = await load('queue-client.js');
  const socket = connectionConfig({ url: SOCKET_URL }, { connectTimeoutMs: 111, queryTimeoutMs: 222 });
  assert.equal(socket.ssl, false);
  assert.ok(!socket.password, 'no password');
  assert.deepEqual([socket.host, socket.user, socket.database, socket.connectionTimeoutMillis, socket.query_timeout], ['/var/run/postgresql', 'lane_submit_train', 'lane_queue', 111, 222]);
  assert.doesNotThrow(() => createQueueClient({ url: SOCKET_URL }));
  const tcp = connectionConfig({ url: QUEUE_URL, ...secretFiles(t) }, { connectTimeoutMs: 111, queryTimeoutMs: 222 });
  assert.deepEqual(tcp.ssl, { ca: CA_TEXT, rejectUnauthorized: true });
  const disabled = connectionConfig({ url: `${QUEUE_URL.split('?')[0]}?sslmode=disable`, ...secretFiles(t) });
  assert.deepEqual(disabled.ssl, { ca: CA_TEXT, rejectUnauthorized: true }, 'sslmode=disable in a TCP URL never turns TLS off');
  assert.equal(tcp.password, 'queue-pass');
  assert.deepEqual([tcp.connectionTimeoutMillis, tcp.query_timeout], [111, 222]);
  assert.throws(() => connectionConfig({ url: QUEUE_URL, ...secretFiles(t, '\n') }), (err) => err instanceof QueueError && /password file .* is empty/.test(err.message));
  assert.throws(() => connectionConfig({ url: QUEUE_URL }), (err) => err instanceof QueueError && /unreadable/.test(err.message));
}

const SOCKET_TEST = 'a socket URL connects by peer auth: no TLS, no password, no file read, the deadlines kept; a TCP URL keeps TLS with the CA and the password';
test(SOCKET_TEST, async (t) => {
  await socketPeerAuthAndTcpTls(t, realSrc);
  await assertCanaryFails('queue-client.js', ['if (isSocketQueueUrl(url)) return', 'if (false) return'], (load) => socketPeerAuthAndTcpTls(t, load), /unreadable|password/);
  await assertCanaryFails('queue-client.js', ['ssl: false, ...deadlines', 'ssl: { rejectUnauthorized: true }, ...deadlines'], (load) => socketPeerAuthAndTcpTls(t, load));
  await assertCanaryFails('queue-client.js', ["ssl: { ca: readSecretFile(caFile, 'CA'), rejectUnauthorized: true },", "ssl: url.includes('sslmode=disable') ? false : { ca: readSecretFile(caFile, 'CA'), rejectUnauthorized: true },"], (load) => socketPeerAuthAndTcpTls(t, load));
  await assertCanaryFails('queue-client.js', ["ssl: { ca: readSecretFile(caFile, 'CA'), rejectUnauthorized: true }", "ssl: { ca: readSecretFile(caFile, 'CA') }"], (load) => socketPeerAuthAndTcpTls(t, load));
});

describe('queue client against a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(SCENARIOS)) {
    test(name, async (t) => scenario(await World.create(cluster), t, createQueueClient));
  }

  for (const [name, mutation] of CANARIES) {
    test(`canary: with "${mutation[0]}" removed, "${name}" fails`, async (t) => {
      const world = await World.create(cluster);
      await assertCanaryFails('queue-client.js', mutation, async (load) => SCENARIOS[name](world, t, (await load('queue-client.js')).createQueueClient));
    });
  }
});
