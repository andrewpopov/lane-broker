// @requires pg
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { after as afterAll, afterEach, before, describe, test } from 'node:test';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { pullE2E } from './helpers/pull-e2e.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, downgradeToV14, claim } from './lane-dispatch-fixture.js';
import { paths } from '../src/state.js';
import { gitFixture, scaledMs, writeRepoConfig } from './helpers.js';

/** PKG-439: `lane run --class / --avoid-host`, and a host pin (`--runner`, its alias `--target-host`), through a real supervisor against a disposable queue. */

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const ticketCount = async (w) => (await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n;
const ticketRow = async (w, id) => (await (await w.su()).query('SELECT * FROM lane_dispatch.tickets WHERE id = $1', [id])).rows[0];
const avoiding = (...hosts) => hosts.flatMap((host) => ['--avoid-host', host]);
const onlyA2 = avoiding('a1', 'x');
const nothingRan = async (fx, w) => {
  assert.equal(fx.ranLocally(), false, 'the command was run on this machine');
  assert.equal(await ticketCount(w), 0, 'a ticket was queued');
};

const SCENARIOS = {
  'a placed run is queued for pull whatever else could take it: a healthy push runner and free local capacity are never used, and an eligible runner runs it': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, pushRunner: true, ssh: 'normal' });
    const running = fx.run(fx.markLocalRun, avoiding('A1', 'x'));
    const id = await Promise.race([fx.enqueued(), running.then((res) => assert.fail(`the run ended ${res.code} without queueing: ${res.stderr}`))]);
    const row = await ticketRow(w, id);
    assert.deepEqual([row.avoid_hosts, row.capability_class], [['a1', 'x'], null], 'stored canonical');
    await fx.run1({ exit: 0 });
    const res = await running;
    assert.equal(res.code, 0, res.stderr);
    assert.doesNotMatch(res.stderr, /running on skybox/);
    assert.equal(fx.ranLocally(), false);
  },

  '--target-host is --runner by another name, a host pin: both enqueue the same host: requires tag (alias-mapped), are never run here, run on the named runner, and keep the result cache that a placement skips': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, pushRunner: true, ssh: 'normal', globalExtra: { hostAliases: { 'a2-fleet': 'a2' } } });
    gitFixture(['add', '-A'], fx.repoDir);
    gitFixture(['commit', '-q', '-m', 'init'], fx.repoDir);
    const ids = [];
    for (const args of [['--runner', 'a2'], ['--no-cache', '--target-host', 'a2'], ['--no-cache', '--target-host', 'a2-fleet']]) {
      const running = fx.run(fx.markLocalRun, args);
      ids.push(await Promise.race([fx.enqueued(ids), running.then((res) => assert.fail(`${args.join(' ')} ended ${res.code} without queueing: ${res.stderr}`))]));
      await fx.run1({ exit: 0 });
      assert.equal((await running).code, 0, args.join(' '));
    }
    assert.deepEqual((await Promise.all(ids.map((id) => ticketRow(w, id)))).map((row) => [row.requires_tags, row.avoid_hosts, row.capability_class]), Array(3).fill([['host:a2'], [], null]));
    assert.equal(fx.ranLocally(), false);
    await sleep(1500);
    const cached = await Promise.race([fx.run(fx.markLocalRun, ['--target-host', 'a2']), sleep(40_000).then(() => assert.fail('the identical pinned run was not a cache hit'))]);
    assert.match(cached.stderr, /cached pass from/, 'a pin alone is keyed by its tags, not skipped like a placement');
  },

  'a placement nothing in the fleet satisfies is refused 76 with nothing run locally and nothing queued: a class, every host avoided, an unknown avoided host, a runner nobody has': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, pushRunner: true, ssh: 'normal' });
    for (const [args, pattern] of [
      [['--class', 'win32'], /no queue principal satisfies the requested placement/],
      [['--avoid-host', 'A1', '--avoid-host', 'a2', '--avoid-host', 'x'], /no queue principal satisfies/],
      [['--avoid-host', 'nobody'], /unknown host nobody/],
      [['--runner', 'nobody'], /no runner has \[host:nobody\]/],
      [['--target-host', 'nobody'], /no runner has \[host:nobody\]/],
      [['--class', 'linux+nothing-has-this'], /no queue principal satisfies/],
    ]) {
      const res = await fx.run(fx.markLocalRun, args);
      assert.equal(res.code, 76, `${args.join(' ')}: ${res.stderr}`);
      assert.match(res.stderr, pattern);
      await nothingRan(fx, w);
    }
  },

  'a pin whose rounded elastic CPU floor exceeds the runner budget is refused 76 before enqueue': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load });
    writeRepoConfig(fx.repoDir, { version: 1, lanes: { default: { weight: 1, cpuCores: 4, minCpuCores: 1.5, remote: true, remotePolicy: 'remote-first' } } });
    await claim(await fx.runner.client(), { cpu: 1.5, capacity: 1.5 });
    const res = await fx.run(fx.markLocalRun, ['--runner', 'a2', '--timeout', '15s']);
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /needs 2 cores; largest eligible budget is 1\.5 \(a2\)/);
    await nothingRan(fx, w);
  },

  'a malformed placement is a usage error, exit 64, before any supervisor starts': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load });
    for (const args of [['--class', 'plan9'], ['--class', ''], ['--class', 'linux+Bad Tag'], ['--avoid-host', ''], ['--runner', 'a1', '--avoid-host', 'A1'], ['--target-host', 'a1', '--avoid-host', 'A1'], ['--avoid-host', 'not a host']]) {
      const res = await fx.run(fx.markLocalRun, args);
      assert.equal(res.code, 64, `${args.join(' ')}: ${res.stderr}`);
    }
    assert.deepEqual(fx.supervisorExits(), []);
    await nothingRan(fx, w);
  },

  'with pull dispatch off a placed run is refused 76 before a supervisor starts, never run locally': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, lanePull: { enabled: false } });
    const res = await fx.run(fx.markLocalRun, onlyA2);
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /placement constraints need the pull queue.*pull dispatch is not configured here/);
    assert.deepEqual(fx.supervisorExits(), []);
    await nothingRan(fx, w);
  },

  'a queue that cannot be reached before anything is sent is an infra failure, exit 75, with nothing queued or run': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, queueFail: 'ld_queue_ref' });
    const res = await fx.run(fx.markLocalRun, onlyA2);
    assert.equal(res.code, 75, res.stderr);
    assert.match(res.stderr, /nothing was enqueued/);
    await nothingRan(fx, w);
  },

  'a queue that predates migration 015 refuses a placed run 76 and never enqueues it without its placement': async (load, w, t) => {
    await downgradeToV14(w);
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const res = await fx.run(fx.markLocalRun, onlyA2);
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /queue too old for placement constraints/);
    await nothingRan(fx, w);
  },

  'a detached placed run answers with the supervisor outcome, not an id: an unknown host exits 76 and prints no id': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const res = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...avoiding('nobody'), '--', 'true']);
    assert.equal(res.code, 76, res.stderr);
    assert.equal(res.stdout, '', 'no id was printed for a refused submission');
    assert.equal(await ticketCount(w), 0);
  },

  'hostAliases map a spelling to the runner id before the queue sees it, and an alias that is itself a runner id is refused 64': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, globalExtra: { hostAliases: { 'a1-fleet': 'a1' } } });
    const id = await fx.detach(['true'], avoiding('A1-Fleet', 'x'));
    await fx.enqueued();
    assert.deepEqual((await ticketRow(w, id)).avoid_hosts, ['a1', 'x']);
    const shadowing = await pullE2E(t, w, { load, localPaused: true, globalExtra: { hostAliases: { a1: 'a2' } } });
    const res = await shadowing.run(['true'], avoiding('a1'));
    assert.equal(res.code, 64, res.stderr);
    assert.match(res.stderr, /alias must never map one real runner to another/);
    assert.equal(await ticketCount(w), 1, 'only the first ticket exists');
  },

  'a placed run bypasses the result cache: a cached pass of the same content does not answer a canary on a named host': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    gitFixture(['add', '-A'], fx.repoDir);
    gitFixture(['commit', '-q', '-m', 'init'], fx.repoDir);
    const first = fx.run(['true']);
    const firstId = await fx.enqueued();
    await fx.run1({ exit: 0 });
    assert.equal((await first).code, 0);
    await sleep(1500);
    const cached = await Promise.race([fx.run(['true']), sleep(40_000).then(() => assert.fail('the identical run was not a cache hit'))]);
    assert.match(cached.stderr, /cached pass from/, 'the same run is a cache hit, so the bypass below means something');
    const placed = fx.run(['true'], onlyA2);
    const id = await Promise.race([fx.enqueued([firstId]), placed.then((res) => assert.fail(`the placed run ended ${res.code} without queueing: ${res.stderr}`))]);
    assert.deepEqual((await ticketRow(w, id)).avoid_hosts, ['a1', 'x']);
    await fx.run1({ exit: 0 });
    const res = await placed;
    assert.equal(res.code, 0, res.stderr);
    assert.doesNotMatch(res.stderr, /cached pass/);
  },

  'a dispatch key adopts only a ticket placed as asked: another placement is refused 76 and queues nothing, the same placement is the same ticket': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const key = ['--dispatch-key', 'train:r:9:1'];
    const detached = (extra) => fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...key, ...extra, '--', 'true']);
    const plain = await detached([]);
    assert.equal(plain.code, 0, plain.stderr);
    const id = plain.stdout.trim();
    t.after(() => fx.lane(['cancel', id]));
    const other = await detached(avoiding('a2'));
    assert.equal(other.code, 76, other.stderr);
    assert.match(other.stderr, /different placement/);
    assert.equal(other.stdout, '');
    assert.equal(await ticketCount(w), 1);
    await sleep(1500);
    assert.deepEqual(fx.supervisorExits(), [], 'refused by the client before a supervisor was started');
    const same = await detached([]);
    assert.equal(same.stdout.trim(), id);
    const placedKey = ['--dispatch-key', 'train:r:9:2'];
    const placed = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...placedKey, '--avoid-host', 'x', '--', 'true']);
    assert.equal(placed.code, 0, placed.stderr);
    const again = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...placedKey, '--avoid-host', 'X', '--', 'true']);
    assert.equal(again.stdout.trim(), placed.stdout.trim(), 'the same canonical placement adopts');
    const bare = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...placedKey, '--', 'true']);
    assert.equal(bare.stdout.trim(), placed.stdout.trim(), 'an unconstrained request adopts the placed holder');
    const elsewhere = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...placedKey, '--avoid-host', 'a1', '--', 'true']);
    assert.equal(elsewhere.code, 76, elsewhere.stderr);
    assert.equal(await ticketCount(w), 2);
    t.after(() => fx.lane(['cancel', placed.stdout.trim()]));
  },

  'a placed ticket nobody claims in time is withdrawn and refused 76: the committed withdrawal never runs it locally, though this machine is free': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, lanePull: { queuedTimeoutMs: 1500 } });
    const res = await fx.run(fx.markLocalRun, avoiding('a1', 'a2'));
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /queued-timeout/);
    assert.equal(fx.ranLocally(), false, 'the command ran on this machine after the withdrawal');
    assert.equal((await (await w.su()).query('SELECT state FROM lane_dispatch.tickets')).rows[0].state, 'withdrawn');
  },

  'placement constraints cannot be combined with --id, in either order, before any network call or file write; a dispatch key is still allowed': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const id = crypto.randomUUID();
    const before = fs.existsSync(paths(fx.state).attempts) ? fs.readdirSync(paths(fx.state).attempts) : [];
    for (const flags of [['--avoid-host', 'a2'], ['--avoid-host', 'a1'], ['--class', 'linux']]) {
      for (const argv of [['--id', id, ...flags], [...flags, '--id', id]]) {
        const res = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', ...argv, '--', 'true']);
        assert.equal(res.code, 64, `${argv.join(' ')}: ${res.stderr}`);
        assert.match(res.stderr, /placement constraints cannot be combined with --id; use --dispatch-key for idempotent resubmission/);
        assert.equal(res.stdout, '');
      }
    }
    for (const flags of [['--avoid-host', 'a2'], ['--class', 'linux']]) {
      for (const argv of [['--id', id, ...flags], [...flags, '--id', id]]) {
        const foreground = await fx.lane(['run', '--repo', 'r', '--lane', 'default', ...argv, '--', 'true']);
        assert.equal(foreground.code, 64, `${argv.join(' ')} without --detach: ${foreground.stderr}`);
        assert.match(foreground.stderr, /cannot be combined with --id; use --dispatch-key/);
      }
    }
    assert.equal(fx.queueCalls(), 0, 'no queue connection was made');
    assert.deepEqual(fx.supervisorExits(), []);
    assert.deepEqual(fs.existsSync(paths(fx.state).attempts) ? fs.readdirSync(paths(fx.state).attempts) : [], before, 'nothing was written');
    await nothingRan(fx, w);
    const keyed = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--dispatch-key', 'train:r:11:1', ...onlyA2, '--', 'true']);
    assert.equal(keyed.code, 0, keyed.stderr);
    t.after(() => fx.lane(['cancel', keyed.stdout.trim()]));
    const plain = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--id', id, '--', 'true']);
    assert.equal(plain.code, 0, `an unconstrained --id is unchanged: ${plain.stderr}`);
    t.after(() => fx.lane(['cancel', id]));
  },

  'an alias probe that stalls is held to the --timeout budget, the key lookup after it gets only what is left, and a probe that answers 42883 adopts nothing': async (load, w, t) => {
    const aliased = { hostAliases: { 'a1-fleet': 'a1' } };
    const seed = await pullE2E(t, w, { load, localPaused: true });
    const held = await seed.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--dispatch-key', 'train:r:12:1', ...onlyA2, '--', 'true']);
    assert.equal(held.code, 0, held.stderr);
    t.after(() => seed.lane(['cancel', held.stdout.trim()]));
    const stalled = await pullE2E(t, w, { load, localPaused: true, globalExtra: aliased, queueStall: 'ld_known_hosts' });
    const startedAt = Date.now();
    const res = await stalled.lane(['run', '--repo', 'r', '--lane', 'default', '--timeout', '3s', ...avoiding('a1-fleet', 'x'), '--', 'true']);
    const elapsedMs = Date.now() - startedAt;
    assert.equal(res.code, 75, res.stderr);
    assert.ok(elapsedMs < scaledMs(3000) + 6000, `the probe held the run for ${elapsedMs}ms against a 3 s budget`);
    assert.equal(await ticketCount(w), 1, 'nothing was submitted');
    const old = await pullE2E(t, w, { load, localPaused: true, globalExtra: aliased, queueFail: 'ld_known_hosts', queueFailCode: '42883' });
    const adopted = await old.lane(['run', '--repo', 'r', '--lane', 'default', '--dispatch-key', 'train:r:12:1', ...avoiding('a1-fleet', 'x'), '--', 'true']);
    assert.equal(adopted.code, 76, `the held ticket was adopted without a successful alias check: ${adopted.stderr}`);
    assert.doesNotMatch(adopted.stdout, new RegExp(held.stdout.trim()));
    assert.equal(await ticketCount(w), 1);
  },

  'an alias probe that cannot reach the queue is 75 and submits nothing; against a queue too old for it the supervisor publishes the 76': async (load, w, t) => {
    const aliased = { hostAliases: { 'a1-fleet': 'a1' } };
    const down = await pullE2E(t, w, { load, localPaused: true, globalExtra: aliased, queueFail: 'ld_known_hosts' });
    const refused = await down.run(down.markLocalRun, avoiding('a1-fleet', 'x'));
    assert.equal(refused.code, 75, refused.stderr);
    assert.match(refused.stderr, /nothing was submitted/);
    assert.deepEqual(down.supervisorExits(), []);
    await nothingRan(down, w);
    await downgradeToV14(w);
    const old = await pullE2E(t, w, { load, localPaused: true, globalExtra: aliased });
    const res = await old.run(old.markLocalRun, ['--dispatch-key', 'train:r:8:1', ...avoiding('a1-fleet', 'x')]);
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /queue too old for placement constraints/);
    await sleep(1000);
    assert.deepEqual(old.supervisorExits(), [76], 'a supervisor published the refusal');
  },

  'a host alias that is itself a runner is refused before any adoption': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, globalExtra: { hostAliases: { x: 'a1' } } });
    const keyed = (host) => fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--dispatch-key', 'train:r:5:1', ...avoiding(host), '--', 'true']);
    const first = await keyed('a1');
    assert.equal(first.code, 0, first.stderr);
    t.after(() => fx.lane(['cancel', first.stdout.trim()]));
    const viaAlias = await keyed('x');
    assert.equal(viaAlias.code, 64, viaAlias.stderr);
    assert.match(viaAlias.stderr, /alias must never map one real runner to another/);
    assert.equal(viaAlias.stdout, '', 'the ticket on another runner was not adopted');
    assert.equal(await ticketCount(w), 1);
  },

  'a pin spelled by an alias on a queue that cannot check aliases is refused 76 with nothing queued or run, while a pin with no alias still queues there': async (load, w, t) => {
    await downgradeToV14(w);
    const fx = await pullE2E(t, w, { load, localPaused: true, globalExtra: { hostAliases: { x: 'a2' } } });
    const res = await fx.run(fx.markLocalRun, ['--timeout', '3s', '--runner', 'x']);
    assert.equal(res.code, 76, res.stderr);
    await sleep(1000);
    await nothingRan(fx, w);
    const direct = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--runner', 'a2', '--', 'true']);
    assert.equal(direct.code, 0, direct.stderr);
    await fx.enqueued();
    assert.equal(await ticketCount(w), 1, 'a direct pin queues on that queue');
    t.after(() => fx.lane(['cancel', direct.stdout.trim()]));
  },

  'a snapshot that cannot be uploaded before anything is sent is an infra failure, exit 75, and queues nothing': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true, lanePull: { pollMs: 200, prepareBudgetMs: 3000 } });
    fx.stub.failMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') ? 503 : 0);
    const res = await fx.run(fx.markLocalRun, onlyA2);
    assert.equal(res.code, 75, res.stderr);
    await nothingRan(fx, w);
  },

  'a keyed placed run against a queue below migration 015 is refused 76 by a published supervisor refusal, not by an unrecorded early exit': async (load, w, t) => {
    await downgradeToV14(w);
    const fx = await pullE2E(t, w, { load, localPaused: true });
    const res = await fx.run(fx.markLocalRun, ['--dispatch-key', 'train:r:6:1', ...onlyA2]);
    assert.equal(res.code, 76, res.stderr);
    assert.match(res.stderr, /queue too old for placement constraints/);
    await sleep(1000);
    assert.deepEqual(fx.supervisorExits(), [76], 'a supervisor published the refusal');
    await nothingRan(fx, w);
  },

  'a detached placed run that the queue has not answered in time prints its id and says wait, exits 75, and the ticket still ends with its real outcome': async (load, w, t) => {
    const fx = await pullE2E(t, w, { load, localPaused: true });
    fx.stub.delayMatching = (method, pathname) => (method === 'PUT' && pathname.includes('/streams/') ? 4000 : 0);
    const res = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--timeout', '1s', ...onlyA2, '--', 'true']);
    assert.equal(res.code, 75, res.stderr);
    const id = res.stdout.trim();
    assert.match(id, /^[0-9a-f-]{36}$/);
    assert.match(res.stderr, new RegExp(`lane wait ${id}`));
    assert.doesNotMatch(res.stderr, /retry/);
    await fx.enqueued();
    await fx.run1({ exit: 0 });
    assert.equal((await fx.wait(id)).code, 0, 'the late enqueue was acknowledged and the run finished');
    const json = await fx.lane(['run', '--repo', 'r', '--lane', 'default', '--detach', '--json', '--timeout', '1s', ...onlyA2, '--', 'true']);
    assert.equal(json.code, 75);
    assert.deepEqual(Object.keys(JSON.parse(json.stdout)).sort(), ['id', 'pending']);
    await sleep(100);
  },
};

const run = (from, to) => ['run.js', [from, to]];
const supervisor = (from, to) => ['supervisor.js', [from, to]];
const MIXED = 'a placed run is queued for pull whatever else could take it: a healthy push runner and free local capacity are never used, and an eligible runner runs it';
const UNREACHABLE = 'a queue that cannot be reached before anything is sent is an infra failure, exit 75, with nothing queued or run';
const OFF = 'with pull dispatch off a placed run is refused 76 before a supervisor starts, never run locally';
const DETACHED = 'a detached placed run answers with the supervisor outcome, not an id: an unknown host exits 76 and prints no id';
const CACHE = 'a placed run bypasses the result cache: a cached pass of the same content does not answer a canary on a named host';
const ADOPT = 'a dispatch key adopts only a ticket placed as asked: another placement is refused 76 and queues nothing, the same placement is the same ticket';
const WITHDRAWN = 'a placed ticket nobody claims in time is withdrawn and refused 76: the committed withdrawal never runs it locally, though this machine is free';

const SHADOW = 'a host alias that is itself a runner is refused before any adoption';
const PROBE = 'an alias probe that cannot reach the queue is 75 and submits nothing; against a queue too old for it the supervisor publishes the 76';
const INFRA = 'a snapshot that cannot be uploaded before anything is sent is an infra failure, exit 75, and queues nothing';
const OLDKEYED = 'a keyed placed run against a queue below migration 015 is refused 76 by a published supervisor refusal, not by an unrecorded early exit';
const NOID = 'placement constraints cannot be combined with --id, in either order, before any network call or file write; a dispatch key is still allowed';
const BUDGET = 'an alias probe that stalls is held to the --timeout budget, the key lookup after it gets only what is left, and a probe that answers 42883 adopts nothing';
const HOSTPIN = '--target-host is --runner by another name, a host pin: both enqueue the same host: requires tag (alias-mapped), are never run here, run on the named runner, and keep the result cache that a placement skips';
const PINALIAS = 'a pin spelled by an alias on a queue that cannot check aliases is refused 76 with nothing queued or run, while a pin with no alias still queues there';
const CANARIES = [
  ['a pin whose rounded elastic CPU floor exceeds the runner budget is refused 76 before enqueue', ...run('cpuCores: resources.cpuCores, minCpuCores: resources.minCpuCores, options:', 'cpuCores: resources.minCpuCores ?? resources.cpuCores, options:')],
  [PINALIAS, ...supervisor('aliasesApplied: enriched.aliasesApplied,', 'aliasesApplied: enriched.placementRequest?.aliasesApplied,')],
  [HOSTPIN, 'run-tags.js', ["if (flag === '--runner' || flag === '--target-host') {", "if (flag === '--runner') {"]],
  [NOID, ...run('if (ticketId !== undefined && (capabilityClass !== undefined', 'if (false && (capabilityClass !== undefined')],
  [BUDGET, ...run('adoptionBlocked = shadowed !== null;', 'adoptionBlocked = false;')],
  [PROBE, ...run("if (shadowed?.route === 'legacy') {", 'if (false) {')],
  [SHADOW, ...run('if (aliasesApplied.length > 0 && pullConfigured(globalCfg)) {', 'if (false) {')],
  [INFRA, ...supervisor('    if (isPlaced(enriched)) return refusePullOnly(`${reason}; nothing was enqueued, retry`, { exitCode: PLACEMENT_UNREACHABLE_EXIT });', '')],
  [OLDKEYED, ...run('!asksPlacement || err.code !== PLACEMENT_MISMATCH_SQLSTATE ? null : placementRefusal(err)', '!asksPlacement ? null : placementRefusal(err)')],
  [WITHDRAWN, ...supervisor('    if (isPullOnly(enriched)) return refusePullOnly(reason);', '    if (false) return refusePullOnly(reason);')],
  [MIXED, ...supervisor('const pullOnlyPlacement = isPlaced(enriched);', 'const pullOnlyPlacement = false;')],
  [UNREACHABLE, ...supervisor("if (pullOnlyPlacement && route.route !== 'pull') {", 'if (false) {')],
  [OFF, ...run('if (placement !== null && (!remoteEligible || !pullConfigured(globalCfg))) {', 'if (false) {')],
  [DETACHED, ...run('if (dispatchKey !== undefined || placement !== null) {', 'if (dispatchKey !== undefined) {')],
  [CACHE, ...run('dispatchKey === undefined && placement === null && !adoptionBlocked) {', 'dispatchKey === undefined && !adoptionBlocked) {')],
  [ADOPT, 'run.js', [
    ['      const refusal = !asksPlacement || err.code !== PLACEMENT_MISMATCH_SQLSTATE ? null : placementRefusal(err);', '      const refusal = null;'],
    ['    if (held !== null && !adoptsPlacement(placementKeyOfView(held), placement)) {', '    if (false) {'],
  ]],
];

describe('placement constraints through a real supervisor', { skip: pgSkipOption, timeout: scaledMs(1_800_000) }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  afterAll(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());
  for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, { timeout: scaledMs(150_000) }, async (t) => scenario(realSrc, await World.create(cluster), t));
  for (const [name, file, mutation] of CANARIES) {
    test(`canary: with "${(Array.isArray(mutation[0]) ? mutation[0][0] : mutation[0]).trim().slice(0, 70)}" removed, "${name.slice(0, 60)}" fails`, { timeout: scaledMs(180_000) }, async (t) => {
      const world = await World.create(cluster);
      const failure = await assertCanaryFails(file, mutation, (load) => SCENARIOS[name](load, world, t));
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0].slice(0, 160)}`);
    });
  }
});
