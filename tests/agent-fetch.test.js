// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { call, logins } from './lane-dispatch-fixture.js';
import { agentPaths } from '../src/agent/store.js';
import { REPO_IDENTITY, recordingFetch, cutShort, happens, scenarioSuite, sleep } from './agent-run-harness.js';
import { PRECONDITION_MS, skewClock } from './helpers/agent-guard-fixture.js';
import { proofMs } from './helpers/mutant-module.js';
import { blobNamespace, hasBlob } from '../src/remote-blobs.js';

const BIG = Buffer.alloc(20_000, 'b');
const READS_BIG = `process.exit(require('fs').readFileSync('big.bin').length === ${BIG.length} ? 0 : 3)`;
const oneOffer = () => { let given = false; return () => (given++ ? null : { freeCpu: 8, freeMem: 4e9 }); };
// A hung store is cut at the fetch budget; the only other answer is the 5-minute GET deadline, so this margin only has to be far under that and far over a slow host's release round-trip.
const HANG_MARGIN_MS = 15_000;
const snap = (t) => `lane-snap/${t.streamKey}`;
const wrongShaName = 'a stream that arrives whole with the wrong sha256 finishes rejected and nothing is spawned';
const corruptBlobName = 'a blob whose bytes do not hash to the manifest finishes rejected cache-corrupt at once, with no release';

async function runToEnd(w, rw, load, { fetchImpl, tamper, ticketOptions, config, now } = {}) {
  const ticket = await rw.submit(ticketOptions);
  await tamper?.(ticket);
  const agent = await rw.agent({ load, fetchImpl, config, figures: oneOffer(), ...(now ? { now } : {}) });
  const row = await rw.claimed(ticket);
  const execId = rw.execId(row);
  return { ticket, agent, row, execId, finish: async () => { await rw.untilGone(agent, execId); return w.ticket(ticket.id); } };
}

const neverSpawned = (rw, run) => assert.deepEqual([fs.existsSync(rw.ticketDir(run.execId)), run.agent.names().includes('ld_start')], [false, false], 'nothing was started or spawned');

const rejectedWith = async (run, reason, what = 'the ticket finished') => {
  const final = await run.finish();
  assert.equal(final.state, 'finished', what);
  assert.equal(final.result.kind, 'rejected');
  assert.match(final.result.reason, reason);
  assert.equal(final.result.neverStarted, true);
  assert.equal(run.agent.names().includes('ld_release'), false, 'a store verdict is a finish, never a release');
};

const releasedNeverStarted = async (w, rw, run) => {
  await happens('the claim was released', () => run.agent.names().includes('ld_release'), 8000);
  assert.deepEqual(run.agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
  await happens('the row is queued again', async () => (await w.ticket(run.ticket.id)).state === 'queued', 8000);
  assert.equal(run.agent.names().includes('ld_finish'), false);
  neverSpawned(rw, run);
};

const FETCH_BUDGET_MS = 20_000; // rw.agent's fetchBudgetMs
const CORRUPT_REFUSED = 'the corrupt object was refused at once, so the ticket finished rejected';
// a setup slower than a named stop's 5 s: it must not end a corruption canary before the corrupt object is read
const SLOW_SETUP_MS = 7_000; // unscaled, like the fetch budget it is spent from

/**
 * PKG-777: a corrupt stream or blob (`target`, a path fragment) is refused at once. The fetch budget runs from the claim and covers the
 * stream, header and lease before the blob, so it keeps its full 20 s until the corrupt object is shown processed: refused (the ticket
 * finished), or taken and fetched again. Only then does a copy's clock skip all of the budget but the named stop's limit, so a copy that
 * retries it gives up at once, and a slow setup (`slowSetupMs`, held at the first stream GET) is never taken for the retry's failure.
 */
async function refusedAtOnce(w, rw, load, { target, reason, slowSetupMs = 0, ticketOptions, tamper }) {
  const clock = skewClock();
  let held = false;
  const fetchImpl = recordingFetch(async (url) => {
    if (slowSetupMs > 0 && !held && url.includes('/lane-snap/streams/')) { held = true; await sleep(slowSetupMs); }
    return undefined;
  });
  const run = await runToEnd(w, rw, load, { fetchImpl, ticketOptions, tamper, now: clock.now });
  await happens('the corrupt object was read', async () => fetchImpl.count('GET', target) >= 2 || (await w.ticket(run.ticket.id)).state === 'finished', PRECONDITION_MS);
  clock.advance(FETCH_BUDGET_MS - proofMs(load, FETCH_BUDGET_MS, CORRUPT_REFUSED));
  await rejectedWith(run, reason, CORRUPT_REFUSED);
  assert.equal(held, slowSetupMs > 0, 'the setup was held exactly when asked');
  return { run, fetchImpl };
}

// a byte of gzip's own checksum: a byte of the compressed data made 1 stream in 9 fail its header first, so the canary stopped at another reason
const corruptStream = (rw) => (t) => { const body = Buffer.from(rw.s3.objects.get(snap(t)).body); body[body.length - 6] ^= 0xff; rw.s3.objects.set(snap(t), { body, lastModified: Date.now() }); };
const corruptBlob = (rw) => (t) => rw.s3.objects.set(`lane-snap/blobs/${t.blobs[0].ns}/${t.blobs[0].sha256}`, { body: Buffer.alloc(BIG.length, 'X'), lastModified: Date.now() });

async function wrongStreamSha(w, rw, load, slowSetupMs = 0) {
  const { run } = await refusedAtOnce(w, rw, load, { target: '/lane-snap/streams/', reason: /^stream-corrupt/, slowSetupMs, tamper: corruptStream(rw) });
  neverSpawned(rw, run);
}

async function corruptBlobBytes(w, rw, load, slowSetupMs = 0) {
  const { run, fetchImpl } = await refusedAtOnce(w, rw, load, { target: '/lane-snap/blobs/', reason: /^cache-corrupt: 1$/, slowSetupMs, ticketOptions: { files: [{ path: 'big.bin', bytes: BIG }] }, tamper: corruptBlob(rw) });
  assert.equal(fetchImpl.count('GET', '/lane-snap/blobs/'), 1, 'a mismatch is not retried');
  neverSpawned(rw, run);
}

const withSeams = async (load, seams) => {
  const { ExecutionDriver } = await load('agent/execution.js');
  return class extends ExecutionDriver { constructor(options) { super({ ...options, ...seams }); } };
};

const scenarios = {
  'a blob that downloads and matches but cannot be kept (publish skipped) is a local problem: retried for the budget, then released never-started, never rejected': async (w, rw, load) => {
    const Driver = await withSeams(load, { publish: () => 'skipped' });
    const ticket = await rw.submit({ files: [{ path: 'big.bin', bytes: BIG }] });
    const agent = await rw.agent({ load, Driver, config: { fetchBudgetMs: 800 }, figures: oneOffer() });
    const row = await rw.claimed(ticket);
    await releasedNeverStarted(w, rw, { agent, ticket, execId: rw.execId(row) });
  },

  'a lease or filesystem error that keeps failing counts against the fetch budget, then releases never-started': async (w, rw, load) => {
    const Driver = await withSeams(load, { makeLease: () => ({ renew: async () => { throw new Error('EIO: lease directory'); }, release: async () => {} }) });
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, Driver, config: { fetchBudgetMs: 800 }, figures: oneOffer() });
    const row = await rw.claimed(ticket);
    await releasedNeverStarted(w, rw, { agent, ticket, execId: rw.execId(row) });
  },

  'a spool directory that cannot be cleared counts against the fetch budget, then releases never-started': async (w, rw, load) => {
    const spool = agentPaths(rw.root).spool;
    let armed = false;
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { fetchBudgetMs: 800 }, figures: () => (armed ? { freeCpu: 8, freeMem: 4e9 } : null) });
    fs.chmodSync(spool, 0o000);
    try {
      armed = true;
      const row = await rw.claimed(ticket);
      await happens('the claim was released', () => agent.names().includes('ld_release'), 8000);
      assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
      await happens('the row is queued again', async () => (await w.ticket(ticket.id)).state === 'queued', 4000);
      assert.equal(agent.names().includes('ld_start'), false);
      assert.ok(row);
    } finally {
      fs.chmodSync(spool, 0o700);
    }
  },

  'a store that hangs is cut off at the fetch budget, not at a fresh GET deadline': async (w, rw, load) => {
    const ticket = await rw.submit();
    rw.s3.hang = true;
    const agent = await rw.agent({ load, config: { fetchBudgetMs: 1500 }, figures: oneOffer() });
    const row = await rw.claimed(ticket);
    const claimedAt = Date.now();
    await happens('the claim was released within the budget plus a margin', () => agent.names().includes('ld_release'), proofMs(load, 1500 + HANG_MARGIN_MS));
    assert.ok(Date.now() - claimedAt < 1500 + HANG_MARGIN_MS);
  },

  'a cancel answered to a heartbeat during FETCHING aborts the fetch and releases cancel-confirmed': async (w, rw, load) => {
    rw.s3.hangMatching = (p) => p.includes('/lane-snap/streams/');
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, figures: oneOffer() });
    const row = await rw.claimed(ticket);
    await call(await w.as(logins.s1), 'ld_cancel', ticket.id);
    await rw.untilGone(agent, rw.execId(row), 8000);
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['cancel-confirmed']);
    assert.equal((await w.ticket(ticket.id)).state, 'cancelled');
    assert.deepEqual([agent.names().includes('ld_start'), agent.names().includes('ld_finish')], [false, false]);
  },

  'a fenced answer to a heartbeat during FETCHING aborts the fetch and ends the record with nothing sent': async (w, rw, load) => {
    rw.s3.hangMatching = (p) => p.includes('/lane-snap/streams/');
    const ticket = await rw.submit();
    let cancels = 0;
    const Driver = await withSeams(load, { cancelExecution: async () => { cancels += 1; return {}; } });
    const agent = await rw.agent({ load, Driver, figures: oneOffer() });
    const row = await rw.claimed(ticket);
    await (await w.su()).query('UPDATE lane_dispatch.tickets SET claim_token = gen_random_uuid() WHERE id = $1', [ticket.id]);
    await rw.untilGone(agent, rw.execId(row), 8000);
    assert.deepEqual(['ld_start', 'ld_finish', 'ld_release'].filter((n) => agent.names().includes(n)), []);
    assert.equal(fs.existsSync(rw.ticketDir(rw.execId(row))), false);
    assert.equal(cancels, 0, 'a record that never started has nothing to kill, so it does not pass through KILLING');
  },

  'a stream the store does not have (404) finishes rejected and releases nothing': async (w, rw, load) => {
    const run = await runToEnd(w, rw, load, { tamper: (t) => rw.s3.objects.delete(snap(t)) });
    await rejectedWith(run, /^stream-missing/);
    neverSpawned(rw, run);
  },

  'a 403 for a missing key is a 404 while the readable probe object still reads': async (w, rw, load) => {
    rw.s3.missingAs403 = true;
    const run = await runToEnd(w, rw, load, { tamper: (t) => rw.s3.objects.delete(snap(t)) });
    await rejectedWith(run, /^stream-missing/);
  },

  'a 403 with the probe unreadable is a store problem: retried for the budget, then released never-started': async (w, rw, load) => {
    rw.s3.missingAs403 = true;
    const run = await runToEnd(w, rw, load, { config: { fetchBudgetMs: 800 }, tamper: (t) => { rw.s3.objects.delete(snap(t)); rw.s3.objects.delete('lane-snap/.probe'); } });
    await releasedNeverStarted(w, rw, run);
  },

  [wrongShaName]: (w, rw, load) => wrongStreamSha(w, rw, load),

  [`${wrongShaName}, also after a slow setup`]: (w, rw, load) => wrongStreamSha(w, rw, load, SLOW_SETUP_MS),

  'a stream that is not the ticket the queue bound finishes rejected with the mismatched field': async (w, rw, load) => {
    const run = await runToEnd(w, rw, load, { tamper: async (t) => (await w.su()).query("UPDATE lane_dispatch.tickets SET binding = jsonb_set(binding, '{manifestHash}', '\"deadbeef\"') WHERE id = $1", [t.id]) });
    await rejectedWith(run, /^binding-mismatch: manifestHash/);
    neverSpawned(rw, run);
  },

  'a blob the store does not have finishes rejected cache-miss, with no release': async (w, rw, load) => {
    const run = await runToEnd(w, rw, load, { ticketOptions: { files: [{ path: 'big.bin', bytes: BIG }] }, tamper: (t) => rw.s3.objects.delete(`lane-snap/blobs/${t.blobs[0].ns}/${t.blobs[0].sha256}`) });
    await rejectedWith(run, /^cache-miss: 1$/);
    neverSpawned(rw, run);
  },

  [corruptBlobName]: (w, rw, load) => corruptBlobBytes(w, rw, load),

  [`${corruptBlobName}, also after a slow setup`]: (w, rw, load) => corruptBlobBytes(w, rw, load, SLOW_SETUP_MS),

  'a store that is down is retried with heartbeats for the fetch budget, then the claim is released never-started': async (w, rw, load) => {
    const run = await runToEnd(w, rw, load, { config: { fetchBudgetMs: 1500 }, tamper: () => rw.s3.close() });
    await releasedNeverStarted(w, rw, run);
    const beats = run.agent.names().filter((n) => n === 'ld_heartbeat').length;
    assert.ok(beats >= 2, `heartbeats continued while the fetch retried (saw ${beats})`);
  },

  'a stream cut short in transit is retried and the lane then runs to completion': async (w, rw, load) => {
    const fetchImpl = recordingFetch((url, _init, count) => (url.includes('/lane-snap/streams/') && count === 1 ? cutShort() : undefined));
    const run = await runToEnd(w, rw, load, { fetchImpl });
    const final = await run.finish();
    assert.equal(fetchImpl.count('GET', '/lane-snap/streams/'), 2, 'one cut-short GET and one retry');
    assert.deepEqual([final.result.kind, final.result.exit], ['completed', 0]);
  },

  'a missing blob is fetched, verified and published to the runner cache, and the lane reads it through the cached frame': async (w, rw, load) => {
    const run = await runToEnd(w, rw, load, { ticketOptions: { code: READS_BIG, files: [{ path: 'big.bin', bytes: BIG }] } });
    const final = await run.finish();
    assert.deepEqual([final.result.kind, final.result.exit], ['completed', 0]);
    assert.equal(hasBlob(rw.root, blobNamespace(REPO_IDENTITY), run.ticket.blobs[0].sha256, BIG.length), 'hit');
  },
};

const FETCH = 'agent/fetch.js';
const EXEC = 'agent/execution.js';
const WRONG_SHA = ['if (got.size !== bytes || got.sha256 !== sha256) {', 'if (false) {'];
const CORRUPT_BLOB = ["if (got.size !== blob.size || got.sha256 !== blob.sha256) throw new VerdictError('cache-corrupt: 1');", ''];
const REJECT = ["if (err instanceof VerdictError) this.#rejected(record, ['FETCHING'], err.message);", 'if (err instanceof VerdictError) this.#releasing(record);'];
const canaries = [
  ['a blob that downloads and matches but cannot be kept (publish skipped) is a local problem: retried for the budget, then released never-started, never rejected', FETCH, ['throw new LocalCacheError(`blob', 'throw new VerdictError(`blob']],
  ['a lease or filesystem error that keeps failing counts against the fetch budget, then releases never-started', EXEC, ['if (remainingMs() <= 0) throw new FetchBudgetError(err.message);', '']],
  ['a spool directory that cannot be cleared counts against the fetch budget, then releases never-started', EXEC, ['if (remainingMs() <= 0) throw new FetchBudgetError(err.message);', '']],
  ['a store that hangs is cut off at the fetch budget, not at a fresh GET deadline', FETCH, ['Math.max(1, Math.min(GET_DEADLINE_MS, remainingMs()))', 'GET_DEADLINE_MS']],
  ['a cancel answered to a heartbeat during FETCHING aborts the fetch and releases cancel-confirmed', EXEC, ["if (record.subphase === 'FETCHING') {", 'if (false) {']],
  ['a fenced answer to a heartbeat during FETCHING aborts the fetch and ends the record with nothing sent', EXEC, ["PRE_START.has(record.subphase) ? 'DONE' : 'KILLING'", "'KILLING'"]],
  ['a stream the store does not have (404) finishes rejected and releases nothing', FETCH, ['if (!got.exists) throw new VerdictError(`stream-missing: ${key}`);', '']],
  ['a stream the store does not have (404) finishes rejected and releases nothing', EXEC, REJECT],
  ['a 403 with the probe unreadable is a store problem: retried for the budget, then released never-started', FETCH, ['if (err.status === 403 && await probeReads(s3, bucket, dest, { signal, remainingMs })) return', 'if (err.status === 403) return']],
  [wrongShaName, FETCH, WRONG_SHA, { stopsAt: CORRUPT_REFUSED }],
  [`${wrongShaName}, also after a slow setup`, FETCH, WRONG_SHA, { stopsAt: CORRUPT_REFUSED }],
  ['a stream that is not the ticket the queue bound finishes rejected with the mismatched field', FETCH, ['return bad ?', 'return null && bad ?']],
  ['a blob the store does not have finishes rejected cache-miss, with no release', FETCH, ["if (!got.exists) throw new VerdictError('cache-miss: 1');", '']],
  ['a blob the store does not have finishes rejected cache-miss, with no release', EXEC, REJECT],
  [corruptBlobName, FETCH, CORRUPT_BLOB, { stopsAt: CORRUPT_REFUSED }],
  [`${corruptBlobName}, also after a slow setup`, FETCH, CORRUPT_BLOB, { stopsAt: CORRUPT_REFUSED }],
  ['a store that is down is retried with heartbeats for the fetch budget, then the claim is released never-started', EXEC, ['if (remainingMs() <= 0) throw new FetchBudgetError(err.message);', '']],
];

scenarioSuite('agent snapshot fetch and verification on a disposable Postgres', { scenarios, canaries });
