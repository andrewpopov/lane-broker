import test from 'node:test';
import assert from 'node:assert/strict';
import { isQueuedSupervisorGone } from '../src/scheduler.js';
import { processStartTime } from '../src/lease.js';

// PKG-513: a queued supervisor is reaped on a boot change only with proof; btime drift (an NTP step) alone is not proof.

const live = (extra) => ({ supervisorPid: process.pid, supervisorStart: processStartTime(process.pid), ...extra });

test('(a) same btime, null start, live pid is not reaped', () => {
  assert.equal(isQueuedSupervisorGone(live({ supervisorStart: null, bootId: 'b1', kernelBootId: 'k1' }), 'b1', 'k1'), false);
});

test('(b) host with no kernel id, same btime, null start, live pid is not reaped', () => {
  assert.equal(isQueuedSupervisorGone(live({ supervisorStart: null, bootId: 'b1' }), 'b1', null), false);
});

test('(c) btime drift only, kernel id equal, live pid with a matching start is not reaped', () => {
  assert.equal(isQueuedSupervisorGone(live({ bootId: 'old', kernelBootId: 'k1' }), 'new', 'k1'), false);
});

test('(d) a differing kernel id is reaped even with a live matching pid', () => {
  assert.equal(isQueuedSupervisorGone(live({ bootId: 'b1', kernelBootId: 'k-old' }), 'b1', 'k-new'), true);
});

test('no kernel id anywhere: btime drift with a null start is reaped, with a start it defers to liveness', () => {
  assert.equal(isQueuedSupervisorGone(live({ supervisorStart: null, bootId: 'old' }), 'new', null), true);
  assert.equal(isQueuedSupervisorGone(live({ bootId: 'old' }), 'new', null), false);
});

test('a legacy record with no kernel id on a host that has one defers to liveness', () => {
  assert.equal(isQueuedSupervisorGone(live({ bootId: 'old' }), 'new', 'k1'), false);
});
