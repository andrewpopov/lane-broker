// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { moveTicket } from '../ops/runner/runner-block-admin.js';
import { moveTicketCommand } from '../src/move-ticket.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, enqueue, claim, start, finish, tid } from './lane-dispatch-fixture.js';
import { freshEnv, laneRun, writeGlobalConfig } from './helpers.js';

/** PKG-702: `lane priority <id> <tier> --reason`, which moves one waiting test in the pull queue. */

const QUEUE = 'postgres://lane_submit_s1@pitelite:5432/lane_queue_db?sslmode=verify-full';
const ID = tid(1);
const moved = { id: ID, from: 0, to: 9, moved: true, reason: 'why', by: 'op@desk', repo: 'o/r', lane: 'test' };
const answers = (stdout) => async () => ({ code: 0, stdout, stderr: '' });

async function captured(fn) {
  const seen = { stdout: '', stderr: '' };
  const real = { stdout: process.stdout.write, stderr: process.stderr.write };
  for (const stream of ['stdout', 'stderr']) process[stream].write = (text) => { seen[stream] += text; return true; };
  try {
    const result = await fn();
    return { ...seen, result };
  } finally {
    for (const stream of ['stdout', 'stderr']) process[stream].write = real[stream];
  }
}

test('a move succeeds only on the row that matches the request', async () => {
  const move = (row) => moveTicket({ id: ID, priority: 9, reason: 'why', by: 'op@desk' }, { exec: answers(row), queueUrl: QUEUE });
  assert.deepEqual(await move(JSON.stringify(moved)), moved);
  for (const [what, patch] of [['another ticket', { id: tid(2) }], ['another priority', { to: 7 }], ['another reason', { reason: 'old' }], ['another author', { by: 'else' }],
    ['no moved flag', { moved: undefined }], ['unmoved from another priority', { moved: false }],
    ['no from', { from: undefined }], ['a null from', { from: null }], ['a text from', { from: '0' }]]) {
    await assert.rejects(move(JSON.stringify({ ...moved, ...patch })), /did not confirm/, what);
  }
  await assert.rejects(move(''), /returned no row/);
});

test('a refusal from the queue exits 1 with its reason and prints no success', async () => {
  const refusal = JSON.stringify({ id: ID, refused: `ticket ${ID} is running, so it cannot move` });
  const out = await captured(() => moveTicketCommand([ID, 'urgent', '--reason', 'why'], { exec: answers(refusal), config: { laneQueueUrl: QUEUE } }));
  assert.deepEqual([out.result, out.stdout, out.stderr], [{ exitCode: 1 }, '', `lane priority: ticket ${ID} is running, so it cannot move\n`]);
});

test('an unconfirmed answer exits 1 and prints no success', async () => {
  for (const stdout of ['', 'null', JSON.stringify({ ...moved, to: 7 })]) {
    const out = await captured(() => moveTicketCommand([ID, 'urgent', '--reason', 'why'], { exec: answers(stdout), config: { laneQueueUrl: QUEUE } }));
    assert.deepEqual([out.result, out.stdout], [{ exitCode: 1 }, ''], stdout);
    assert.match(out.stderr, /^lane priority: the queue (returned no row|did not confirm)/);
  }
});

test('the tier becomes the queue priority, the id is lowercased, and another queue is refused before any ssh', async () => {
  const id = 'abcdef01-2345-4678-9abc-def012345678';
  const sent = [];
  const exec = async (_cmd, _args, { input }) => { sent.push(input); return { code: 0, stdout: '', stderr: '' }; };
  const run = (tier, laneQueueUrl) => captured(() => moveTicketCommand([id.toUpperCase(), tier, '--reason=why'], { exec, config: { laneQueueUrl } }));
  for (const tier of ['urgent', 'high', 'medium', 'low']) await run(tier, QUEUE);
  assert.deepEqual(sent.map((sql) => sql.match(/ld_move_ticket\('([^']+)', (\d),/).slice(1)), [[id, '9'], [id, '7'], [id, '4'], [id, '0']]);
  assert.match((await run('low', 'postgres://u@otherhost/lane_queue_db')).stderr, /refusing to write/);
  assert.equal(sent.length, 4);
});

test('with --reason usage errors exit 2; without it the local command answers', async () => {
  const { env } = freshEnv();
  const lane = (...args) => laneRun(['priority', ...args], { env: { ...env, PATH: '/nonexistent' } });
  for (const args of [[ID, '--reason', 'why'], [ID, 'higher', '--reason', 'why'], ['t1', 'high', '--reason', 'why'], [ID, 'high', '--reason', ' '],
    [ID, 'high', '--reason', 'x'.repeat(201)], [ID, 'high', '--reason', 'two\nlines'], [ID, 'high', '--reason'], [ID, 'high', 'x', '--reason', 'why']]) {
    const r = await lane(...args);
    assert.deepEqual([r.code, r.stdout], [2, ''], `${args.join(' ')}: ${r.stderr}`);
  }
  const local = await lane(ID, 'high');
  assert.equal(local.code, 89, local.stderr);
  assert.match(local.stderr, /^lane priority: refused /);
});

test('lane priority --reason sends the move over ssh and reports what the queue confirmed', async () => {
  const { base, home, env } = freshEnv();
  writeGlobalConfig(home, { laneQueueUrl: QUEUE });
  const bin = path.join(base, 'bin');
  fs.mkdirSync(bin);
  fs.writeFileSync(path.join(base, 'row.json'), JSON.stringify({ ...moved, by: 'BY' }));
  // answers with the operator name it was sent, since that is this machine's own
  fs.writeFileSync(path.join(bin, 'ssh'), `#!${process.execPath}
const fs = require('node:fs');
const by = fs.readFileSync(0, 'utf8').match(/'([^']+)'\\);/)[1];
process.stdout.write(fs.readFileSync(${JSON.stringify(path.join(base, 'row.json'))}, 'utf8').replace('BY', by));
`, { mode: 0o755 });
  const out = await laneRun(['priority', ID, 'urgent', '--reason', 'why'], { env: { ...env, PATH: bin } });
  assert.equal(out.code, 0, out.stderr);
  assert.match(out.stdout, new RegExp(`^lane priority: ${ID} \\(o/r test\\) queue priority 0 -> 9 by \\S+ \\(why\\)\\n$`));
});

describe('ld_move_ticket against a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  const move = async (w, id, priority = 9, reason = 'release is blocked', login = logins.admin) => call(await w.as(login), 'ld_move_ticket', id, priority, reason, 'op@desk');
  const log = async (w) => (await (await w.su()).query('SELECT ticket, from_priority, to_priority, reason, by FROM lane_dispatch.ticket_moves')).rows;

  test('a waiting low test moved to urgent is claimed before a focus repo older high test, and keeps its age', async () => {
    const w = await World.create(cluster);
    await call(await w.as(logins.admin), 'ld_set_focus', ['o/focus']);
    const s1 = await w.as(logins.s1);
    await enqueue(s1, tid(1), { repoName: 'o/focus', priority: 7 });
    await enqueue(s1, tid(2), { repoName: 'o/other' });
    const before = await w.ticket(tid(2));
    assert.deepEqual(await move(w, tid(2)), { id: tid(2), from: 0, to: 9, moved: true, reason: 'release is blocked', by: 'op@desk', repo: 'o/other', lane: 'test' });
    assert.deepEqual(await w.ticket(tid(2)), { ...before, priority: 9 });
    assert.equal((await claim(await w.as(logins.a2))).id, tid(2));
  });

  test('each change is logged once, and the same priority again changes nothing', async () => {
    const w = await World.create(cluster);
    await enqueue(await w.as(logins.s1), ID);
    assert.equal((await move(w, ID, 7)).moved, true);
    assert.equal((await move(w, ID, 7, 'again')).moved, false);
    assert.deepEqual(await log(w), [{ ticket: ID, from_priority: 0, to_priority: 7, reason: 'release is blocked', by: 'op@desk' }]);
  });

  test('a claimed, running, finished, cancelled or unknown ticket is refused', async () => {
    const w = await World.create(cluster);
    const s1 = await w.as(logins.s1);
    await enqueue(s1, ID);
    const a2 = await w.as(logins.a2);
    const lease = await claim(a2);
    assert.match((await move(w, ID)).refused, /is claimed,/);
    await start(a2, lease);
    assert.match((await move(w, ID)).refused, /is running,/);
    await finish(a2, lease);
    assert.match((await move(w, ID)).refused, /is finished,/);
    await enqueue(s1, tid(2));
    await call(s1, 'ld_cancel', tid(2));
    assert.match((await move(w, tid(2))).refused, /is cancelled with a cancel requested,/);
    await enqueue(s1, tid(3));
    await (await w.su()).query('UPDATE lane_dispatch.tickets SET cancel_requested = true WHERE id = $1', [tid(3)]);
    assert.match((await move(w, tid(3))).refused, /is queued with a cancel requested,/);
    await assert.rejects(move(w, tid(9)), /no ticket/);
    assert.deepEqual(await log(w), []);
  });

  test('a move that meets a claim in progress waits for it and is then refused', async () => {
    const w = await World.create(cluster);
    await enqueue(await w.as(logins.s1), ID);
    const a2 = await w.as(logins.a2);
    await a2.query('BEGIN');
    assert.equal((await claim(a2)).id, ID);
    const answer = move(w, ID);
    const su = await w.su();
    const waiting = async () => (await su.query("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%ld_move_ticket%'")).rowCount > 0;
    for (let i = 0; i < 100 && !(await waiting()); i += 1) await new Promise((resolve) => { setTimeout(resolve, 50); });
    assert.ok(await waiting(), 'the move waits for the claim');
    await a2.query('COMMIT');
    assert.match((await answer).refused, /is claimed,/);
    assert.deepEqual([(await w.ticket(ID)).priority, await log(w)], [0, []]);
  });

  test('a priority off the four bands or an empty or long reason is refused', async () => {
    const w = await World.create(cluster);
    await enqueue(await w.as(logins.s1), ID);
    for (const priority of [null, -1, 1, 8, 10]) await assert.rejects(move(w, ID, priority), /moves to priority 0, 4, 7 or 9/, String(priority));
    for (const reason of [null, '  ', 'x'.repeat(201)]) await assert.rejects(move(w, ID, 9, reason), /reason of 1 to 200/, String(reason));
    assert.equal((await w.ticket(ID)).priority, 0);
  });

  test('only the admin can move a ticket', async () => {
    const w = await World.create(cluster);
    await enqueue(await w.as(logins.s1), ID);
    for (const login of [logins.s1, logins.a2, logins.reader]) await assert.rejects(move(w, ID, 9, 'why', login), /permission denied/, login);
    assert.equal((await w.ticket(ID)).priority, 0);
  });
});
