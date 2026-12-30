import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { laneRun, waitFor, writeRepoConfig } from './helpers.js';
import { setup, tmpDir, markerCmd } from './remote-harness.js';
import { readJsonSafe, paths } from '../src/state.js';

/**
 * PKG-791: `lane wait` of a detached run refused before the queue prints the stored reason on stderr, cleaned to one line of at most
 * 500 characters with no URL, connection value or password. The refused result is written by the real refusal path: a dispatch-only
 * host whose runner is down (as in dispatch-only.test.js case (a)), started with --detach.
 */

const refuse = (ctx) => {
  const file = path.join(ctx.home, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ ...JSON.parse(fs.readFileSync(file, 'utf8')), localExecution: 'refused' }));
};
const detach = async (ctx, cmd) => {
  const started = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...cmd], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(started.code, 0, started.stderr);
  return started.stdout.trim();
};
const wait = (ctx, id) => laneRun(['wait', id, '--timeout', '120s'], { env: ctx.env, cwd: ctx.repoDir });
const resultFile = (ctx, id) => path.join(paths(ctx.state).results, `${id}.json`);
const waitLines = (stderr) => stderr.split('\n').filter((l) => l.startsWith('lane wait:'));

let refusedCtx;
let refusedId;
async function refusedRun() {
  if (refusedCtx) return { ctx: refusedCtx, id: refusedId };
  const ctx = setup({ ssh: 'down' });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  refuse(ctx);
  const id = await detach(ctx, markerCmd(path.join(tmpDir('marker'), 'where'), 0));
  await waitFor(() => readJsonSafe(resultFile(ctx, id)));
  refusedCtx = ctx;
  refusedId = id;
  return { ctx, id };
}

/** a copy of the real refused result under a new id, with `fields` replacing its own */
function storedLike(ctx, fields) {
  const base = readJsonSafe(resultFile(ctx, refusedId));
  assert.ok(base, 'the real refused result exists');
  const id = crypto.randomUUID();
  fs.writeFileSync(resultFile(ctx, id), JSON.stringify({ ...base, id, ...fields }));
  return id;
}

test('a detached run refused before the queue: lane wait exits 76 and prints the stored reason on stderr', async () => {
  const { ctx, id } = await refusedRun();
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  const stored = readJsonSafe(resultFile(ctx, id));
  assert.equal(stored.exit, 76);
  assert.equal(typeof stored.error, 'string');
  assert.ok(stored.error.trim().length > 0, 'the refusal path stores a reason');
  const lines = waitLines(res.stderr);
  assert.equal(lines.length, 1, res.stderr);
  assert.ok(lines[0].startsWith(`lane wait: ${id}: `), res.stderr);
  const firstWords = stored.error.trim().split(/\s+/).slice(0, 4).join(' ');
  assert.ok(lines[0].includes(firstWords), `stderr holds the stored reason: ${res.stderr}`);
});

test('a detached run that finished red prints no extra line', async () => {
  const ctx = setup({ ssh: 'normal' });
  const id = await detach(ctx, markerCmd(path.join(tmpDir('marker'), 'where'), 3));
  const res = await wait(ctx, id);
  assert.equal(res.code, 3, res.stderr);
  assert.equal(readJsonSafe(resultFile(ctx, id)).error, undefined);
  assert.deepEqual(waitLines(res.stderr), [], res.stderr);
});

test('stored reasons lose every URL, host, connection value and password, and keep the words around them', async () => {
  const { ctx } = await refusedRun();
  const cases = [
    ['queue down: postgres://user:secret@db.example/lane_queue_db timed out', ['secret', 'db.example', 'lane_queue_db', 'postgres', 'user:']],
    ['queue down: postgres://db.example/lane_queue_db timed out', ['db.example', 'lane_queue_db', 'postgres']],
    ['store said: https://bucket.store.example/obj?X-Amz-Signature=abc123&X-Amz-Credential=key1 timed out', ['bucket.store.example', 'abc123', 'key1', 'https']],
    ['queue down: password=secret timed out', ['secret']],
    ["queue down: password='two words' timed out", ['two', 'words']],
    ["queue down: password = 'two words' timed out", ['two', 'words']],
    ['queue down: PGPASSWORD=secret timed out', ['secret']],
    ['queue down: {"password":"secret","code":1} timed out', ['secret']],
    ['queue down: host=db.example user=worker dbname=lane_queue_db port=5433 timed out', ['db.example', 'worker', 'lane_queue_db', '5433']],
  ];
  for (const [reason, banned] of cases) {
    const id = storedLike(ctx, { error: reason });
    const res = await wait(ctx, id);
    assert.equal(res.code, 76, res.stderr);
    const lines = waitLines(res.stderr);
    assert.equal(lines.length, 1, res.stderr);
    const prefix = `lane wait: ${id}: `;
    assert.ok(lines[0].startsWith(prefix), lines[0]);
    const printed = lines[0].slice(prefix.length);
    for (const word of banned) assert.ok(!printed.includes(word), `"${word}" must not survive: ${printed}`);
    assert.ok(printed.startsWith('queue down: ') || printed.startsWith('store said: '), printed);
    assert.ok(printed.endsWith(' timed out'), printed);
  }
});

test('a URL that crosses character 500 leaves no part of itself', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, { error: `${'a'.repeat(490)} postgres://user:secret@db.example/lane_queue_db` });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  const [line] = waitLines(res.stderr).map((l) => l.slice(`lane wait: ${id}: `.length));
  for (const word of ['postgres', 'secret', 'db.example', 'lane_queue_db', 'user:']) assert.ok(!line.includes(word), line);
  assert.ok(line.includes('a'.repeat(490)), line);
});

test('password assignments redact punctuation and quoted segments through the end of the token', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, {
    error: `pull dispatch unavailable: password=abc,commaSecret PGPASSWORD=,leadingSecret password = 'two words';&suffixSecret "host":"private host",jsonSecret password=bare\\ escapedSecret timed out`,
  });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  assert.deepEqual(waitLines(res.stderr), [
    `lane wait: ${id}: pull dispatch unavailable: password=[removed] PGPASSWORD=[removed] password=[removed] "host":"[removed]" password=[removed] timed out`,
  ]);
});

test('queue diagnostics preserve the failure while redacting addresses and quoted names', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, {
    error: `pull dispatch unavailable: connect ECONNREFUSED 10.0.0.5:5432, 10.0.0.6, fd00::1, [fd00::2]:5432, queue.internal; password authentication failed for user "worker" role 'reader' database "queue data" host "private host"`,
  });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  assert.deepEqual(waitLines(res.stderr), [
    `lane wait: ${id}: pull dispatch unavailable: connect ECONNREFUSED [removed], [removed], [removed], [removed], [removed]; password authentication failed for user [removed] role [removed] database [removed] host [removed]`,
  ]);
});

test('terminal escapes and controls are stripped while the refusal reason survives', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, {
    error: 'pull dispatch unavailable: file changed size on disk\x1b[2J\x1b]8;;https://private.example\x1b\\\x9b31m\x1b(B\x00\x7f while reading',
  });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  assert.deepEqual(waitLines(res.stderr), [
    `lane wait: ${id}: pull dispatch unavailable: file changed size on disk  while reading`,
  ]);
});

test('a reason with line breaks and over 500 characters is one line of at most 500 characters, exit unchanged', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, { error: `first line\r\nsecond line\nthird line\r${'x'.repeat(800)}` });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  const lines = waitLines(res.stderr);
  assert.equal(lines.length, 1, res.stderr);
  assert.equal(res.stderr.split('\n').filter(Boolean).length, 1, res.stderr);
  const prefix = `lane wait: ${id}: `;
  assert.ok(lines[0].startsWith(prefix), lines[0]);
  const reason = lines[0].slice(prefix.length);
  assert.equal(reason.length, 500);
  assert.ok(reason.startsWith('first line second line third line x'), reason);
});

test('a refusedResult-shaped result (reconciled, with error) prints exactly its existing line, once', async () => {
  const { ctx } = await refusedRun();
  const id = storedLike(ctx, { error: 'queue down: no runner', reason: 'refused-cap', reconciled: true });
  const res = await wait(ctx, id);
  assert.equal(res.code, 76, res.stderr);
  const lines = waitLines(res.stderr);
  assert.deepEqual(lines, [`lane wait: ${id} was settled as lost (refused-cap); the job's outcome is unknown`], res.stderr);
});
