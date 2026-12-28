import test from 'node:test';
import assert from 'node:assert/strict';
import { settleMemoryKill, withObservedMemory } from '../src/memory-kill.js';
import { infraEvidence } from '../src/cpu-limit.js';
import { isQualifyingRed } from '../src/result-cache.js';
import { relayedSettlement, WINDOW_FIELD, MEMORY_KILLED_REASON } from '../src/reasons.js';

/** PKG-715: a run that failed after the kernel killed one of its processes for memory settles as `memory-killed` with its peak. */

const MiB = 2 ** 20;
const tracker = ({ peak = 300 * MiB, kills = 1 } = {}) => ({ sample: () => peak, oomKills: () => kills });

function settle(result, { lease = {}, memoryPeak = tracker(), reservedBytes = 128 * MiB } = {}) {
  const lines = [];
  const settled = settleMemoryKill(result, { lease, memoryPeak, reservedBytes, write: (line) => lines.push(line) });
  return { settled, lines };
}

test('oom_kill 1 and exit 1 gives the reason, the peak and one line naming the peak and the reservation', () => {
  const { settled, lines } = settle({ id: 't', exit: 1, signal: null });
  assert.equal(settled.reason, MEMORY_KILLED_REASON);
  assert.equal(settled.memoryPeakBytes, 300 * MiB);
  assert.equal(settled.exit, 1, 'the exit code is kept');
  assert.equal(lines.length, 1);
  assert.match(lines[0], /peak 300 MiB/);
  assert.match(lines[0], /reserved 128 MiB/);
});

test('oom_kill 1 and a SIGKILL with no exit code gives the reason too', () => {
  const { settled, lines } = settle({ id: 't', exit: null, signal: 'SIGKILL' });
  assert.equal(settled.reason, MEMORY_KILLED_REASON);
  assert.equal(settled.exit, null);
  assert.equal(settled.signal, 'SIGKILL');
  assert.equal(lines.length, 1);
});

test('oom_kill 1 with exit 0 gives no reason and no line; exit 1 with oom_kill 0 or null gives none', () => {
  const pass = { id: 't', exit: 0, signal: null };
  const passed = settle(pass);
  assert.equal(passed.settled, pass);
  assert.equal(passed.lines.length, 0);
  for (const kills of [0, null]) {
    const failed = { id: 't', exit: 1, signal: null };
    const out = settle(failed, { memoryPeak: tracker({ kills }) });
    assert.equal(out.settled, failed, `oom_kill ${kills}`);
    assert.equal(out.lines.length, 0);
  }
  const noCount = settle({ id: 't', exit: 1, signal: null }, { memoryPeak: { sample: () => 100 } });
  assert.equal(noCount.settled.reason, undefined, 'a tracker without oomKills proves nothing');
});

test('a result that already has a reason, an error or a cancel is returned unchanged', () => {
  for (const result of [
    { id: 't', exit: 124, signal: null, reason: 'no-progress', noProgressTimeoutMs: 1000 },
    { id: 't', exit: 1, signal: null, reason: 'leader-exited-group-reaped' },
    { id: 't', exit: 1, signal: null, error: 'spawn ENOENT' },
    { id: 't', exit: 130, signal: null, cancelled: true },
  ]) {
    const { settled, lines } = settle(result);
    assert.equal(settled, result);
    assert.equal(lines.length, 0);
  }
});

test('with no cgroup peak the RSS peak is used; with neither there is no reason', () => {
  const rss = settle({ id: 't', exit: 1, signal: null }, { lease: { observedRssPeakBytes: 50 * MiB }, memoryPeak: tracker({ peak: null }) });
  assert.equal(rss.settled.reason, MEMORY_KILLED_REASON);
  assert.equal(rss.settled.memoryPeakBytes, 50 * MiB);
  const none = settle({ id: 't', exit: 1, signal: null }, { memoryPeak: tracker({ peak: null }) });
  assert.equal(none.settled.reason, undefined);
  assert.equal('memoryPeakBytes' in none.settled, false);
  assert.equal(none.lines.length, 0);
});

test('the cgroup peak is the higher of the lease and a last sample, and the reason agrees with it', () => {
  const lease = { observedRssPeakBytes: 10 * MiB, observedCgroupMemoryPeakBytes: 400 * MiB };
  const observed = withObservedMemory({ id: 't' }, { lease, memoryPeak: tracker({ peak: 300 * MiB }) });
  assert.equal(observed.observedRssPeakBytes, 10 * MiB);
  assert.equal(observed.observedCgroupMemoryPeakBytes, 400 * MiB);
  assert.equal(settle({ id: 't', exit: 1, signal: null }, { lease }).settled.memoryPeakBytes, 400 * MiB);
  assert.deepEqual(withObservedMemory({ id: 't' }, { lease: null, memoryPeak: tracker({ peak: null }) }), { id: 't' });
});

test('relayedSettlement forwards the reason and peak of a completed record, and nothing for a cancelled record or a peak that is not finite', () => {
  assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 1, reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 }), { reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 });
  assert.deepEqual(relayedSettlement({ kind: 'cancelled', exit: 130, reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 }), {});
  for (const memoryPeakBytes of [undefined, null, 'lots', Infinity, NaN]) {
    assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 1, reason: MEMORY_KILLED_REASON, memoryPeakBytes }), {}, String(memoryPeakBytes));
  }
  assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 124, reason: 'run-limit', runLimitMs: 5 }), { reason: 'run-limit', runLimitMs: 5 }, 'other reasons keep their window');
});

test('memoryPeakBytes is not in WINDOW_FIELD, and memory-killed is not a window reason', () => {
  assert.equal(Object.values(WINDOW_FIELD).includes('memoryPeakBytes'), false);
  assert.equal(MEMORY_KILLED_REASON in WINDOW_FIELD, false);
});

test('a runner marks a memory kill infraError, so a submitter that drops the reason still does not refuse it as known red', () => {
  const evidence = infraEvidence({ startedAt: 1, exit: 1, signal: null, cpuScoped: true, reason: MEMORY_KILLED_REASON });
  assert.deepEqual(evidence, { infraError: true });
  const oldSubmitterRow = { contentKeyVerified: true, exit: 1, executor: 'remote', remoteKind: 'completed', remotePhase: 'command' };
  assert.equal(isQualifyingRed(oldSubmitterRow), true, 'the row would be a known red without the evidence');
  assert.equal(isQualifyingRed({ ...oldSubmitterRow, ...evidence }), false);
});
