import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { freshEnv, writeGlobalConfig, BIN, laneRun, waitFor } from './helpers.js';
import { encodeSnapshot } from '../src/remote-stream.js';
import { paths, readJsonSafe, readRemoteDrain, writeRemoteDrain, clearRemoteDrain, RUNNER_SHUTDOWN_REASON, kernelBootId } from '../src/state.js';
import { makeTmpDir } from './helpers/tmp.js';
import { shutdownStopReason, servedRecord } from '../src/remote-runner.js';

/**
 * BRAIN-350 S1 (runner side): `lane drain --shutdown` stops new remote work and stops every in-flight remote ticket with an
 * `unfinished` / `runner-shutdown` record. Real `lane remote-exec` processes against a real runner state root.
 */

const spawned = [];
afterEach(() => {
  for (const { child, env } of spawned.splice(0)) {
    if (child.exitCode !== null || child.signalCode !== null) continue;
    const leasesDir = paths(env.LANE_BROKER_STATE).leases;
    let names = [];
    try {
      names = fs.readdirSync(leasesDir);
    } catch {
      // none
    }
    for (const n of names) {
      const lease = readJsonSafe(path.join(leasesDir, n));
      for (const [pid, sig] of [[lease?.supervisorPid, 'SIGCONT'], [lease?.childPgid && -lease.childPgid, 'SIGKILL'], [lease?.supervisorPid, 'SIGKILL']]) {
        if (!pid) continue;
        try {
          process.kill(pid, sig);
        } catch {
          // gone
        }
      }
    }
    child.kill('SIGKILL');
  }
});

function setup() {
  const f = freshEnv({ LANE_BROKER_TEST_CANCEL_GRACE_MS: '1000' });
  writeGlobalConfig(f.home, {});
  return { ...f, root: makeTmpDir('shutdown-root-') };
}

function header(argv) {
  return { ticketId: crypto.randomUUID(), generation: 0, repoKey: 'shutdown-test-repo', lane: 'default', argv: [process.execPath, '-e', argv], relCwd: '' };
}

function exec(ctx, h) {
  const dir = makeTmpDir('shutdown-src-');
  const buf = Buffer.from('x');
  fs.writeFileSync(path.join(dir, 'a.txt'), buf);
  const entries = [{ path: 'a.txt', type: 'file', exec: false, size: 1, sha256: crypto.createHash('sha256').update(buf).digest('hex') }];
  const child = spawn(process.execPath, [BIN, 'remote-exec', '--root', ctx.root], { env: ctx.env });
  child.stdout.on('data', () => {});
  child.stderr.on('data', () => {});
  encodeSnapshot(dir, h, entries).pipe(child.stdin);
  spawned.push({ child, env: ctx.env });
  const closed = new Promise((resolve) => child.on('close', resolve));
  return { child, closed };
}

const resultFile = (ctx, h) => path.join(ctx.root, 'tickets', h.ticketId, 'result.json');
const ticketFile = (ctx, h, name) => path.join(ctx.root, 'tickets', h.ticketId, name);
const running = (ctx, h) => waitFor(() => fs.existsSync(ticketFile(ctx, h, 'remote-id')) && fs.readdirSync(paths(ctx.state).leases).some((n) => n.endsWith('.json')), { timeoutMs: 30_000 });
const shutdown = (ctx, extra = []) => laneRun(['drain', '--shutdown', 'test shutdown', '--root', ctx.root, '--wait-ms', '30000', ...extra], { env: ctx.env });
const SLEEP = 'setInterval(() => {}, 1000)';

test('a shutdown drain is reported as draining and refuses dispatch in the probe like a drain', async () => {
  const ctx = setup();
  const { code } = await shutdown(ctx);
  assert.equal(code, 0);
  const probe = JSON.parse((await laneRun(['remote-probe', '--root', ctx.root], { env: ctx.env })).stdout.trim());
  assert.equal(probe.draining, true);
  assert.equal(probe.remoteDrain.reason, 'test shutdown');
  assert.equal(readRemoteDrain(ctx.state).shutdown, true);
});

test('a RUNNING remote ticket ends unfinished/runner-shutdown bound to its header, not cancelled', async () => {
  const ctx = setup();
  const h = header(SLEEP);
  const { closed } = exec(ctx, h);
  await running(ctx, h);
  const out = await shutdown(ctx);
  assert.equal(out.code, 0, out.stderr);
  assert.match(out.stdout, /stopped 1, published 0, still pending 0|published 1, still pending 0/);
  await closed;
  const result = readJsonSafe(resultFile(ctx, h));
  assert.equal(result.kind, 'unfinished');
  assert.equal(result.reason, RUNNER_SHUTDOWN_REASON);
  assert.equal(result.ticketId, h.ticketId);
  assert.equal(fs.existsSync(ticketFile(ctx, h, 'cancelled')), false, 'no user-cancel marker');
  assert.equal(fs.existsSync(ticketFile(ctx, h, 'shutdown')), true);
});

test('an exec that arrives after the shutdown drain never starts its command and gets the same record', async () => {
  const ctx = setup();
  assert.equal((await shutdown(ctx)).code, 0);
  const marker = path.join(makeTmpDir('shutdown-mark-'), 'ran');
  const h = header(`require('fs').writeFileSync(${JSON.stringify(marker)}, '1')`);
  const { closed } = exec(ctx, h);
  await closed;
  const result = readJsonSafe(resultFile(ctx, h));
  assert.equal(result.kind, 'unfinished');
  assert.equal(result.reason, RUNNER_SHUTDOWN_REASON);
  assert.equal(fs.existsSync(marker), false);
});

test('a ticket that completed before the shutdown keeps completed; one that finishes on its own despite the marker does too', async () => {
  const ctx = setup();
  const done = header('process.exit(0)');
  await exec(ctx, done).closed;
  assert.equal((await shutdown(ctx)).code, 0);
  assert.equal(readJsonSafe(resultFile(ctx, done)).kind, 'completed');
  assert.equal(fs.existsSync(ticketFile(ctx, done, 'shutdown')), false, 'a published ticket is not marked');

  const ctx2 = setup();
  const own = header('setTimeout(() => {}, 1500)');
  const { closed } = exec(ctx2, own);
  await running(ctx2, own);
  fs.writeFileSync(ticketFile(ctx2, own, 'shutdown'), '1');
  await closed;
  assert.equal(readJsonSafe(resultFile(ctx2, own)).kind, 'completed');
});

test('a user cancel still wins over a shutdown marker', async () => {
  const ctx = setup();
  const h = header(SLEEP);
  const { closed } = exec(ctx, h);
  await running(ctx, h);
  fs.writeFileSync(ticketFile(ctx, h, 'shutdown'), '1');
  await laneRun(['remote-cancel', h.ticketId, '--root', ctx.root], { env: ctx.env });
  await closed;
  assert.equal(readJsonSafe(resultFile(ctx, h)).kind, 'cancelled');
});

test('a shutdown marker from a previous boot reads as not draining; the current boot reads as draining', async () => {
  const ctx = setup();
  const prev = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  try {
    process.env.LANE_BROKER_KERNEL_BOOT_ID = 'boot-1';
    const marker = await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    assert.equal(marker.shutdown, true);
    assert.equal(readRemoteDrain(ctx.state).shutdown, true);
    process.env.LANE_BROKER_KERNEL_BOOT_ID = 'boot-2';
    assert.equal(readRemoteDrain(ctx.state), null);
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = prev;
  }
});

test('plain drain is not a shutdown drain, survives a boot change, and undrain clears either kind', async () => {
  const ctx = setup();
  const prev = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  try {
    process.env.LANE_BROKER_KERNEL_BOOT_ID = 'boot-1';
    await writeRemoteDrain(ctx.state, 'maint');
    assert.equal(readRemoteDrain(ctx.state).shutdown, undefined);
    process.env.LANE_BROKER_KERNEL_BOOT_ID = 'boot-2';
    assert.equal(readRemoteDrain(ctx.state).reason, 'maint');
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    assert.equal(await clearRemoteDrain(ctx.state), true);
    assert.equal(readRemoteDrain(ctx.state), null);
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = prev;
  }
});

test('a drain set before a shutdown drain is in force again after the reboot, through repeated shutdowns, until undrain', async () => {
  const ctx = setup();
  const prev = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  const boot = (id) => { process.env.LANE_BROKER_KERNEL_BOOT_ID = id; };
  const { remoteDrain } = paths(ctx.state);
  try {
    boot('boot-1');
    await writeRemoteDrain(ctx.state, 'maint');
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    await writeRemoteDrain(ctx.state, 'going down again', { shutdown: true });
    assert.deepEqual([readRemoteDrain(ctx.state).reason, readRemoteDrain(ctx.state).shutdown], ['going down again', true]);
    boot('boot-2');
    assert.deepEqual([readRemoteDrain(ctx.state).reason, readRemoteDrain(ctx.state).shutdown], ['maint', undefined]);
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    boot('boot-3');
    assert.equal(readRemoteDrain(ctx.state).reason, 'maint');
    assert.equal(await clearRemoteDrain(ctx.state), true);
    assert.equal(readRemoteDrain(ctx.state), null);

    for (const [text, next] of [['{', 'boot-4'], ['{"version":99,"shutdown":true}', 'boot-4b']]) {
      fs.writeFileSync(remoteDrain, text);
      await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
      boot(next);
      assert.equal(readRemoteDrain(ctx.state).unreadable, true, `an unreadable drain still fails closed after the reboot: ${text}`);
      await clearRemoteDrain(ctx.state);
    }

    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    boot('boot-4c');
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    boot('boot-4d');
    assert.equal(readRemoteDrain(ctx.state), null, 'shutdown drains alone never outlive their boots');
    await clearRemoteDrain(ctx.state);

    await writeRemoteDrain(ctx.state, 'short', { expiresAt: Date.now() + 100 });
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    boot('boot-5');
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(readRemoteDrain(ctx.state), null, 'a kept drain still expires');
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = prev;
  }
});

test('shutdownStopReason: only a proven stop yields runner-shutdown, and names its proof (Codex P1s on BRAIN-350, rev 5 R5-2)', () => {
  const base = { cancelled: false, shutdownMarked: true, refusedAtStart: false };
  const proven = (proof) => ({ reason: 'runner-shutdown', proof });
  const unproven = { reason: 'runner-shutdown-unproven', proof: null };
  assert.deepEqual(shutdownStopReason({ ...base, refusedAtStart: true, structured: null }), proven('refused-at-start'), 'refused before anything ran');
  assert.deepEqual(shutdownStopReason({ ...base, unstarted: true, structured: null }), proven('dequeued'), 'dequeued by the sweep');
  assert.deepEqual(shutdownStopReason({ ...base, neverStarted: true, structured: { cancelled: true, neverStarted: true } }), proven('never-started'), 'an explicit pre-spawn flag');
  assert.deepEqual(shutdownStopReason({ ...base, structured: null }), unproven, 'no lease and no result (the ambiguous missing-lease case): unproven now');
  assert.deepEqual(shutdownStopReason({ ...base, structured: { id: 'x', exit: null, signal: 'SIGKILL', startedAt: null, cancelled: true } }), unproven, 'an orphan-lease kill result is not proof, and a null startedAt is not either');
  assert.deepEqual(shutdownStopReason({ ...base, structured: { cancelled: true, startedAt: 1, exit: 130, stopProven: true } }), proven('stop-proven'), 'cancel ended it, reap complete');
  assert.deepEqual(shutdownStopReason({ ...base, structured: { cancelled: true, startedAt: 1, exit: 130 } }), unproven, 'incomplete reap, or the command had already exited');
  assert.equal(shutdownStopReason({ ...base, structured: { cancelled: false, startedAt: 1, exit: 0 } }), null, 'completed on its own keeps its record');
  assert.equal(shutdownStopReason({ ...base, structured: { startedAt: 1, exit: 124, reason: 'deadline_exceeded', stopProven: true } }), null, 'a run its deadline ended is not run again');
  assert.equal(shutdownStopReason({ ...base, cancelled: true, refusedAtStart: true, structured: null }), null, 'a user cancel wins');
  assert.equal(shutdownStopReason({ ...base, shutdownMarked: false, unstarted: true, structured: null }), null, 'no shutdown, no say');
});

test('a shutdown marker with no kernel boot id (old marker, or a host without one) keeps binding to bootId', async () => {
  const ctx = setup();
  const prev = { boot: process.env.LANE_BROKER_BOOT_ID, kernel: process.env.LANE_BROKER_KERNEL_BOOT_ID };
  try {
    delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    process.env.LANE_BROKER_BOOT_ID = 'boot-1';
    await writeRemoteDrain(ctx.state, 'going down', { shutdown: true });
    const { kernelBootId: _stored, ...oldMarker } = JSON.parse(fs.readFileSync(paths(ctx.state).remoteDrain, 'utf8'));
    fs.writeFileSync(paths(ctx.state).remoteDrain, JSON.stringify(oldMarker));
    assert.equal(readRemoteDrain(ctx.state).shutdown, true);
    process.env.LANE_BROKER_BOOT_ID = 'boot-2';
    assert.equal(readRemoteDrain(ctx.state), null);
  } finally {
    for (const [k, v] of [['LANE_BROKER_BOOT_ID', prev.boot], ['LANE_BROKER_KERNEL_BOOT_ID', prev.kernel]]) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
});

test('kernelBootId: the override wins, and a null current id never upgrades an unproven record', () => {
  const prev = process.env.LANE_BROKER_KERNEL_BOOT_ID;
  try {
    process.env.LANE_BROKER_KERNEL_BOOT_ID = 'k-1';
    assert.equal(kernelBootId(), 'k-1');
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_KERNEL_BOOT_ID;
    else process.env.LANE_BROKER_KERNEL_BOOT_ID = prev;
  }
  const unproven = { protocol: 1, ticketId: 't', generation: 0, manifestHash: 'h', kind: 'unfinished', reason: 'runner-shutdown-unproven', shutdownBootId: 'k-1' };
  assert.equal(servedRecord(unproven, null), unproven, 'no current id: nothing is proven');
  assert.equal(servedRecord({ ...unproven, shutdownBootId: null }, 'k-2').reason, 'runner-shutdown-unproven');
  assert.equal(servedRecord(unproven, 'k-2').provenBy, 'reboot', 'a different kernel id upgrades');
});

test('servedRecord: an unproven stop from an earlier boot is served as proven; the same boot stays unproven', () => {
  const unproven = { protocol: 1, ticketId: 't', generation: 0, manifestHash: 'h', kind: 'unfinished', reason: 'runner-shutdown-unproven', shutdownBootId: 'boot-1' };
  assert.deepEqual(servedRecord(unproven, 'boot-2'), { ...unproven, reason: RUNNER_SHUTDOWN_REASON, provenBy: 'reboot', shutdownProof: 'reboot' });
  assert.equal(servedRecord({ ...unproven, shutdownBootId: '' }, 'boot-2').reason, 'runner-shutdown-unproven', 'an empty recorded id proves nothing');
  assert.equal(servedRecord(unproven, 'boot-1'), unproven, 'same boot: the job may still be alive');
  const { shutdownBootId: _, ...noBoot } = unproven;
  assert.equal(servedRecord(noBoot, 'boot-2'), noBoot, 'no recorded boot: cannot prove anything');
  const completed = { ...unproven, kind: 'completed', reason: null };
  assert.equal(servedRecord(completed, 'boot-2'), completed, 'only an unproven shutdown record is ever upgraded');
});
