/**
 * PKG-715: limit the memory of the caller's own lane scope, for a test that wants the kernel to kill its child. It refuses, and writes
 * nothing, unless the caller's cgroup is the scope of a lease held in the test's own state dir: a lane that fell back to running without a
 * scope is still inside the outer run's scope, which must never be limited. `fs` is passed in so the guard is tested without a real cgroup.
 */
export function limitOwnScope({ fs, leaseId, leasesDir, bytes }) {
  const rel = fs.readFileSync('/proc/self/cgroup', 'utf8').trim().split('\n').pop().split(':').pop();
  const own = Boolean(leaseId) && rel.split('/').pop() === `lane-${leaseId}.scope` && fs.existsSync(`${leasesDir}/${leaseId}.json`);
  if (!own) throw new Error(`not in a scope this test created (lease ${leaseId || 'none'}, cgroup ${rel})`);
  const dir = `/sys/fs/cgroup${rel}`;
  fs.writeFileSync(`${dir}/memory.max`, String(bytes));
  if (fs.existsSync(`${dir}/memory.swap.max`)) fs.writeFileSync(`${dir}/memory.swap.max`, '0');
  return dir;
}
