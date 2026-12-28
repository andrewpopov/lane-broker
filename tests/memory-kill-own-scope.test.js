import test from 'node:test';
import assert from 'node:assert/strict';
import { limitOwnScope } from './helpers/own-scope.js';

/** PKG-715: the memory-kill test may limit only a scope it created. Fake file system: nothing here touches a real cgroup. */

function fakeFs(cgroup, leases = []) {
  const writes = [];
  return {
    writes,
    readFileSync: () => `0::${cgroup}\n`,
    existsSync: (p) => p.endsWith('/memory.swap.max') || leases.some((id) => p === `/state/leases/${id}.json`),
    writeFileSync: (p, v) => writes.push([p, v]),
  };
}
const limit = (fs, leaseId) => limitOwnScope({ fs, leaseId, leasesDir: '/state/leases', bytes: 1024 });

test('own scope guard: an inner run left in the outer scope writes nothing', () => {
  const fs = fakeFs('/app.slice/lane-outer.scope', ['inner']);
  assert.throws(() => limit(fs, 'inner'), /not in a scope this test created/);
  assert.deepEqual(fs.writes, []);
});

test('own scope guard: an inherited outer lease id matching the outer scope writes nothing', () => {
  const fs = fakeFs('/app.slice/lane-outer.scope', ['inner']);
  assert.throws(() => limit(fs, 'outer'), /not in a scope this test created/);
  assert.throws(() => limit(fs, undefined), /not in a scope this test created/);
  assert.deepEqual(fs.writes, []);
});

test('own scope guard: the scope of the test\'s own lease is limited', () => {
  const fs = fakeFs('/app.slice/lane-inner.scope', ['inner']);
  limit(fs, 'inner');
  assert.deepEqual(fs.writes, [
    ['/sys/fs/cgroup/app.slice/lane-inner.scope/memory.max', '1024'],
    ['/sys/fs/cgroup/app.slice/lane-inner.scope/memory.swap.max', '0'],
  ]);
});
