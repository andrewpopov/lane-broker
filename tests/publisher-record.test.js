import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { publisherEndedByRestart, publisherFile, readPublisherRecord, writePublisherRecord } from '../src/publisher-record.js';

/** PKG-759: `publisher.json` names the publisher's process and kernel boot; only a differing recorded boot proves a restart. */

async function withBoot(bootId, fn) {
  const saved = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  process.env.LANE_BROKER_KERNEL_BOOT_ID = bootId;
  try {
    return await fn();
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = saved;
  }
}

test('writePublisherRecord records pid, start and the current kernel boot id; readPublisherRecord reads it back', async () => {
  const dir = makeTmpDir('publisher-record-');
  await withBoot('boot-a', () => writePublisherRecord(dir));
  const record = readPublisherRecord(dir);
  assert.equal(record.pid, process.pid);
  assert.equal(typeof record.start, 'string');
  assert.equal(record.kernelBootId, 'boot-a');
});

test('readPublisherRecord is null for a missing or unreadable record', () => {
  const dir = makeTmpDir('publisher-record-');
  assert.equal(readPublisherRecord(dir), null);
  fs.writeFileSync(publisherFile(dir), '{not json');
  assert.equal(readPublisherRecord(dir), null);
});

test('publisherEndedByRestart is true only for a recorded boot id that differs from the current one', async () => {
  const dir = makeTmpDir('publisher-record-');
  await withBoot('boot-a', () => writePublisherRecord(dir));
  assert.equal(await withBoot('boot-a', () => publisherEndedByRestart(dir)), false, 'same boot');
  assert.equal(await withBoot('boot-b', () => publisherEndedByRestart(dir)), true, 'an earlier boot');
  fs.writeFileSync(path.join(dir, 'publisher.json'), JSON.stringify({ pid: 1, start: null }));
  assert.equal(await withBoot('boot-b', () => publisherEndedByRestart(dir)), false, 'no recorded boot id');
  fs.rmSync(publisherFile(dir));
  assert.equal(await withBoot('boot-b', () => publisherEndedByRestart(dir)), false, 'no record');
});
