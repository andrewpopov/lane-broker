import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { sleep, waitFor, writeRepoConfig } from './helpers.js';
import { resultOf, IDLE, rebalanceSetup, execArrived, T } from './remote-harness.js';
import { readAttempt } from '../src/attempts.js';

// BRAIN-1072. a's real broker is paused to keep the ticket queued; the submitter sees only a's synthetic probe, set per test.

const PREFERRED = { ...IDLE, tags: { gpu: false } };

function avoidSetup({ rebalance = {}, lane = {} } = {}) {
  const ctx = rebalanceSetup({ rebalance });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, remotePolicy: 'remote-first', avoidTags: ['gpu'], ...lane } } });
  ctx.fake.setProbe('a', PREFERRED);
  ctx.fake.setProbe('b', { ...IDLE, tags: { gpu: true } });
  return ctx;
}

/** a holds the ticket in its queue and is otherwise up: the submitter's view of a busy preferred runner. */
const holdWithQueue = (ctx) => ctx.fake.setProbe('a', { ...PREFERRED, queued: 1 });

/** Samples of a's queued ticket the client has taken since now, once a's own clock has also passed `minQueuedMs`: what a "kept on a" check must wait for, however slowly this host schedules the client. */
async function afterSamples(ctx, { minQueuedMs, samples = 2 }) {
  const taken = ctx.fake.count('result a');
  await sleep(minQueuedMs + 200);
  await waitFor(() => ctx.fake.count('result a') >= taken + samples, { timeoutMs: 30_000 });
}

test('avoidTags: a ticket queued on an up runner without the tag is never moved to an idle avoided runner', T, async () => {
  const ctx = avoidSetup();
  const id = await ctx.start();
  await execArrived(ctx, 'a');
  holdWithQueue(ctx);
  await afterSamples(ctx, { minQueuedMs: 400 });
  assert.equal(ctx.fake.count('withdraw a'), 0, `queued past remoteRebalanceMinQueuedMs (400ms) yet kept on a: ${ctx.fake.calls().join(',')}`);
  assert.equal(ctx.fake.count('exec b'), 0);
  ctx.unpause('a');
  const waited = await ctx.finish(id);
  assert.equal(waited.code, 0, waited.stderr);
  assert.deepEqual(ctx.runs(), ['a']);
});

test('avoidTags: a paused source runner is not up, so the ticket moves to the avoided runner after remoteRebalanceMinQueuedMs', T, async () => {
  const ctx = avoidSetup();
  const id = await ctx.start();
  await execArrived(ctx, 'a');
  ctx.fake.setProbe('a', { ...PREFERRED, queued: 1, paused: true });
  await waitFor(() => ctx.fake.count('exec b') === 1, { timeoutMs: 20_000 });
  const waited = await ctx.finish(id);
  assert.equal(waited.code, 0, waited.stderr);
  assert.deepEqual(ctx.runs(), ['b']);
  assert.match(resultOf(ctx.state, id).rebalanceReason, /queued \d+s on a/);
});

test('avoidTags: at the refusal deadline an idle avoided runner takes the ticket instead of a 76', T, async () => {
  const REFUSED_MAX_QUEUED_MS = 8000;
  const POLL_LAG_MS = 250;
  const ctx = avoidSetup({ rebalance: { remoteRebalanceMinQueuedMs: 300, remoteRefusedMaxQueuedMs: REFUSED_MAX_QUEUED_MS }, lane: { localRefused: true } });
  const id = await ctx.start();
  // the cap counts from the first sample that finds the ticket queued, which no slow host can make earlier than the first sample's own call
  await waitFor(() => ctx.fake.count('result a') >= 1, { timeoutMs: 60_000, intervalMs: 10 });
  const firstSampleAt = Date.now();
  await execArrived(ctx, 'a');
  holdWithQueue(ctx);
  await waitFor(() => ctx.fake.count('exec b') === 1, { timeoutMs: 60_000, intervalMs: 10 });
  const avoidedForMs = Date.now() - firstSampleAt;
  assert.ok(avoidedForMs >= REFUSED_MAX_QUEUED_MS - POLL_LAG_MS, `b took the ticket ${avoidedForMs}ms after a's first sample, before the ${REFUSED_MAX_QUEUED_MS}ms refusal deadline: a was up, so b is avoided`);
  const waited = await ctx.finish(id);
  assert.equal(waited.code, 0, waited.stderr);
  assert.deepEqual(ctx.runs(), ['b']);
  assert.equal(readAttempt(ctx.state, id), null);
});

test('avoidTags: once the source runner is leaving, the avoided runner is the fallback destination', T, async () => {
  const ctx = avoidSetup({ rebalance: { remoteRebalanceMinQueuedMs: 600_000 } });
  const id = await ctx.start();
  await execArrived(ctx, 'a');
  holdWithQueue(ctx);
  const file = path.join(ctx.home, 'config.json');
  const cfg = JSON.parse(fs.readFileSync(file, 'utf8'));
  cfg.runners = cfg.runners.map((r) => (r.name === 'a' ? { ...r, offline: true } : r));
  fs.writeFileSync(file, JSON.stringify(cfg, null, 2));
  await waitFor(() => ctx.fake.count('exec b') === 1, { timeoutMs: 20_000 });
  const waited = await ctx.finish(id);
  assert.equal(waited.code, 0, waited.stderr);
  assert.deepEqual(ctx.runs(), ['b']);
  assert.equal(resultOf(ctx.state, id).rebalanceReason, 'a unavailable (marked offline)');
});
