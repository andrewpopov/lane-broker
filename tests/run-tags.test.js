import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { runTagFromFlag, noOnlineRunnerMessage, checkRunnable, RUNNER_ONLINE_WITHIN_S } from '../src/run-tags.js';
import { canonicalRunTags } from '../src/placement.js';
import { effectiveRequiresTags, hostTag, isValidRunTag } from '../src/runner-readiness.js';
import { computeContentKey, settledContentKey } from '../src/result-cache.js';
import { localIneligibilityOf } from '../src/supervisor.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { loadGlobalConfig, ConfigError } from '../src/config.js';
import { freshEnv, gitFixture, laneRun, writeGlobalConfig, writeRepoConfig } from './helpers.js';

/** PKG-468: `lane run --tag` / `--runner`, the named no-runner refusal, and the per-run tags in a run's identity. */

const PULL_CFG = {
  lanePull: { enabled: true, passwordFile: '/p', caFile: '/c', rustfs: { endpoint: 'e', credentialsEnvFile: '/e' } },
  laneQueueUrl: 'postgres://u@h/db',
  runners: [{ name: 'pullbox', ssh: 'x', transport: 'pull' }],
};
const probeOptions = [];
const servicesAnswering = (answer, { count, probed, cpuClaims } = {}) => () => ({
  available: true,
  queue: {
    placeableDetail: async (repoKey, _tags, repoName, options, _placement, cpuCores) => {
      probed?.push(['detail', repoKey, repoName]);
      cpuClaims?.push(cpuCores);
      probeOptions.push(options);
      return answer instanceof Error ? Promise.reject(answer) : answer;
    },
    placeable: async (repoKey, _tags, repoName, options) => { probed?.push(['placeable', repoKey, repoName]); probeOptions.push(options); return count instanceof Error ? Promise.reject(count) : count; },
  },
});
const checkWith = (answer, tags = [hostTag('evo-x2')], cfg = PULL_CFG, opts, options) => checkRunnable({ cfg, root: '/r', repoKey: 'rouge', repoName: 'popovlabs/rouge', tags, cpuCores: opts?.cpuCores, ...(options === undefined ? {} : { options }), servicesFor: servicesAnswering(answer, opts) });

test('--runner is shorthand for --tag host:<name>; --tag takes plain and host: tags and refuses a malformed one', () => {
  assert.equal(runTagFromFlag('--runner', 'evo-x2'), 'host:evo-x2');
  assert.equal(runTagFromFlag('--tag', 'host:evo-x2'), runTagFromFlag('--runner', 'evo-x2'));
  assert.equal(runTagFromFlag('--tag', 'browser'), 'browser');
  for (const bad of ['', undefined, 'a b', 'host:', 'a/b', '--lane']) assert.throws(() => runTagFromFlag('--tag', bad), /--tag needs a tag name/);
  for (const bad of ['', undefined, 'Evo X2', 'host:evo']) assert.throws(() => runTagFromFlag('--runner', bad), /--runner needs a runner name/);
  assert.equal(isValidRunTag('host:evo-x2'), true);
});

test('--target-host is --runner by another name: both compile to the same host: requires tag, with or without a host alias, and a flag that names no runner is refused', () => {
  const requiresTags = (flag, name, aliases = {}) => effectiveRequiresTags(['browser'], canonicalRunTags([runTagFromFlag(flag, name)], [], aliases).tags);
  assert.deepEqual(requiresTags('--target-host', 'evo-x2'), ['browser', 'host:evo-x2']);
  assert.deepEqual(requiresTags('--target-host', 'evo-x2'), requiresTags('--runner', 'evo-x2'));
  const aliases = { winbox: 'wintop' };
  assert.deepEqual(requiresTags('--target-host', 'winbox', aliases), ['browser', 'host:wintop']);
  assert.deepEqual(requiresTags('--target-host', 'winbox', aliases), requiresTags('--runner', 'winbox', aliases));
  for (const flag of ['--runner', '--target-host']) {
    for (const bad of [undefined, '', 'Evo X2', 'host:evo']) assert.throws(() => runTagFromFlag(flag, bad), new RegExp(`${flag} needs a runner name`), `${flag} ${bad}`);
  }
});

test('the runnable probe uses the options it is given for the detail query and the fallback count, so --timeout bounds both', async () => {
  const deadline = { attempts: 1, connectTimeoutMs: 10, queryTimeoutMs: 10, deadlineAt: 123 };
  probeOptions.length = 0;
  await checkWith(new Error('function ld_placeable_detail does not exist'), undefined, undefined, { count: 1 }, deadline);
  assert.deepEqual(probeOptions, [deadline, deadline]);
});

test('every spelling of the runner flags resolves a configured hostAliases key before the runner id is validated; an unconfigured one is a usage error', () => {
  const aliases = { 'build.local': 'build-1' };
  for (const flag of ['--runner', '--target-host']) {
    assert.deepEqual(canonicalRunTags([runTagFromFlag(flag, 'build.local')], [], aliases).tags, ['host:build-1'], flag);
    assert.throws(() => canonicalRunTags([runTagFromFlag(flag, 'build.local')], [], {}), /not a runner id/, `${flag} unconfigured`);
  }
  assert.deepEqual(canonicalRunTags(['host:build.local'], [], aliases).tags, ['host:build-1'], '--tag host:<alias>');
});

test('per-run tags add to the lane tags, deduplicated and sorted', () => {
  assert.deepEqual(effectiveRequiresTags(['browser'], ['host:evo-x2', 'browser']), ['browser', 'host:evo-x2']);
  assert.deepEqual(effectiveRequiresTags(undefined, []), []);
});

test('no online runner has the tags: no runner at all, or every candidate offline, is a named refusal; one online runner is none', () => {
  const tags = ['host:evo-x2'];
  assert.match(noOnlineRunnerMessage({ eligible: 0, runners: [] }, tags), /^waiting: no runner has \[host:evo-x2\]/);
  assert.equal(noOnlineRunnerMessage({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: RUNNER_ONLINE_WITHIN_S }] }, tags), null);
  assert.match(noOnlineRunnerMessage({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: 10800 }] }, tags), /^waiting: no online runner has \[host:evo-x2\]; offline: evo-x2 \(last seen 3h ago\)$/);
  assert.match(noOnlineRunnerMessage({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: RUNNER_ONLINE_WITHIN_S + 1 }] }, tags), /no online runner/);
  assert.match(noOnlineRunnerMessage({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: null }] }, tags), /never registered/);
});

test('checkRunnable refuses from the queue answer, and never blocks a run when the queue cannot be asked', async () => {
  const offline = { eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: 9999 }] };
  const refused = await checkWith(offline);
  assert.equal(refused.ok, false);
  assert.match(refused.message, /no online runner has \[host:evo-x2\]/);
  assert.deepEqual(await checkWith({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: 3 }] }), { ok: true });
  const unmigrated = new Error('function ld_placeable_detail does not exist');
  assert.deepEqual(await checkWith(unmigrated, undefined, undefined, { count: 1 }), { ok: true }, 'a queue without the function but with a claimer');
  assert.match((await checkWith(unmigrated, undefined, undefined, { count: 0 })).message, /^waiting: no runner has \[host:evo-x2\]/, 'a queue without the function and no claimer');
  assert.deepEqual(await checkWith(unmigrated, undefined, undefined, { count: new Error('down') }), { ok: true }, 'an unreachable queue');
  const noPull = { ...PULL_CFG, lanePull: { enabled: false } };
  assert.match((await checkWith(offline, [hostTag('x')], noPull)).message, /does not use pull dispatch/, 'a pin without pull dispatch has nowhere to go');
  assert.deepEqual(await checkWith(offline, ['browser'], noPull), { ok: true }, 'a plain tag is not blocked');
});

const cpuRefusalName = 'a run that needs more cores than the largest eligible budget is refused at submit with the budget and its host';
const cpuRefusalScenario = async (load) => {
  const { checkRunnable: check } = await load('run-tags.js');
  const answer = { eligible: 0, runners: [{ host: 'aws', seenAgoS: 1, budgetCpu: 1 }] };
  const result = await check({ cfg: PULL_CFG, root: '/r', repoKey: 'rouge', tags: [hostTag('aws')], cpuCores: 2, servicesFor: servicesAnswering(answer) });
  assert.deepEqual(result, { ok: false, message: 'needs 2 cores; largest eligible budget is 1 (aws)' }, cpuRefusalName);
};

test(cpuRefusalName, () => cpuRefusalScenario(realSrc));

test('canary: removing the CPU comparison loses the submit refusal', async () => {
  await assertCanaryFails('run-tags.js', ['> largest', '> Infinity'], cpuRefusalScenario, null, new RegExp(cpuRefusalName));
});

test('the largest budget is named when runners differ, with ties resolved by host', async () => {
  const runners = [
    { host: 'small', seenAgoS: 1, budgetCpu: 1 },
    { host: 'z', seenAgoS: 1, budgetCpu: 3 },
  ];
  const check = () => checkWith({ eligible: 0, runners }, ['browser'], undefined, { cpuCores: 4 });
  assert.equal((await check()).message, 'needs 4 cores; largest eligible budget is 3 (z)');
  runners.push({ host: 'a', seenAgoS: 1, budgetCpu: 3 });
  assert.equal((await check()).message, 'needs 4 cores; largest eligible budget is 3 (a)');
});

test('a runner with an unknown budget is never refused for CPU', async () => {
  for (const budget of [{ budgetCpu: null }, {}]) {
    const unknown = { host: 'unknown', seenAgoS: 1, ...budget };
    const small = { host: 'small', seenAgoS: 1, budgetCpu: 1 };
    for (const runners of [[unknown], [small, unknown]]) {
      assert.deepEqual(await checkWith({ eligible: 1, runners }, ['browser'], undefined, { cpuCores: 2 }), { ok: true });
    }
  }
});

test('a fractional claim without a floor is used as declared', async () => {
  const runner = { host: 'aws', seenAgoS: 1, budgetCpu: 1 };
  const check = () => checkWith({ eligible: 1, runners: [runner] }, undefined, undefined, { cpuCores: 1.5 });
  assert.deepEqual(await check(), { ok: false, message: 'needs 1.5 cores; largest eligible budget is 1 (aws)' });
  runner.budgetCpu = 1.5;
  assert.deepEqual(await check(), { ok: true });
});

test('the CPU claim reaches the detail probe', async () => {
  const cpuClaims = [];
  await checkWith({ eligible: 1, runners: [{ host: 'aws', seenAgoS: 1 }] }, undefined, undefined, { cpuClaims, cpuCores: 1.5 });
  assert.deepEqual(cpuClaims, [1.5]);
});

const fractionalFloorName = 'a fractional floor is rounded up the way the ticket view rounds it';
const fractionalFloorScenario = async (load) => {
  const { checkRunnable: check } = await load('run-tags.js');
  const runner = { host: 'aws', seenAgoS: 1, budgetCpu: 1.5 };
  const cpuClaims = [];
  const result = await check({
    cfg: PULL_CFG, root: '/r', repoKey: 'rouge', tags: [hostTag('aws')],
    cpuCores: 4, minCpuCores: 1.5,
    servicesFor: servicesAnswering({ eligible: 0, runners: [runner] }, { cpuClaims }),
  });
  assert.deepEqual(cpuClaims, [2], fractionalFloorName);
  assert.deepEqual(result, { ok: false, message: 'needs 2 cores; largest eligible budget is 1.5 (aws)' });
};

test(fractionalFloorName, () => fractionalFloorScenario(realSrc));

test('canary: a raw fractional floor is sent to the probe', async () => {
  await assertCanaryFails('run-tags.js', [
    'placement, need).catch',
    'placement, minCpuCores ?? cpuCores).catch',
  ], fractionalFloorScenario, null, new RegExp(fractionalFloorName));
});

const NAME_SCENARIO = async (load) => {
  const { checkRunnable: check } = await load('run-tags.js');
  const probed = [];
  const run = (answer, count) => check({ cfg: PULL_CFG, root: '/r', repoKey: 'rouge', repoName: 'popovlabs/rouge', tags: ['host:evo-x2'], servicesFor: servicesAnswering(answer, { count, probed }) });
  await run({ eligible: 1, runners: [{ host: 'evo-x2', seenAgoS: 3 }] });
  await run(new Error('function ld_placeable_detail does not exist'), 1);
  assert.deepEqual(probed, [['detail', 'rouge', 'popovlabs/rouge'], ['detail', 'rouge', 'popovlabs/rouge'], ['placeable', 'rouge', 'popovlabs/rouge']]);
};

test('the ticket\'s repo name reaches the detail probe and the placeable fallback, so an enforce runner is judged on the repo', async () => {
  await NAME_SCENARIO(realSrc);
  await assertCanaryFails('run-tags.js', ['placeableDetail(repoKey, queryTags, repoName, options, placement, need)', 'placeableDetail(repoKey, queryTags, undefined, options, placement, need)'], NAME_SCENARIO);
  await assertCanaryFails('run-tags.js', ['placeable(repoKey, queryTags, repoName, options, placement)', 'placeable(repoKey, queryTags, undefined, options, placement)'], NAME_SCENARIO);
});

test('the same content aimed at another machine is not the same run: required tags are part of the content key, none leaves it unchanged', () => {
  const { base } = freshEnv();
  const repo = path.join(base, 'repo');
  fs.mkdirSync(repo);
  fs.writeFileSync(path.join(repo, 'a.txt'), 'one\n');
  gitFixture(['init', '-q'], repo);
  gitFixture(['add', '-A'], repo);
  gitFixture(['commit', '-q', '-m', 'init'], repo);
  const args = { cwd: repo, key: 'r:default', cmdFingerprint: 'fp' };
  const plain = computeContentKey(args);
  assert.equal(computeContentKey({ ...args, requiredTags: [] }), plain, 'no per-run tags: the key an older broker computed');
  const evo = computeContentKey({ ...args, requiredTags: ['host:evo-x2'] });
  const mac = computeContentKey({ ...args, requiredTags: ['host:mac'] });
  assert.equal(new Set([plain, evo, mac]).size, 3);
  assert.equal(computeContentKey({ ...args, requiredTags: ['host:evo-x2'] }), evo, 'deterministic');
  const ticket = { cwd: repo, key: args.key, cmdFingerprint: 'fp', contentKey: evo, contentKeyTags: ['host:evo-x2'] };
  assert.equal(settledContentKey(ticket), evo, 'the history row of a finished pinned run keeps its tagged key');
  assert.equal(settledContentKey({ ...ticket, contentKeyTags: undefined }), null, 'without the tags the recomputed key differs and the row gets none');
});

test('runnerTags may not claim the reserved host: prefix', () => {
  const { home } = freshEnv();
  writeGlobalConfig(home, { version: 1, runnerTags: ['host:evo-x2'] });
  assert.throws(() => loadGlobalConfig({ home }), (err) => err instanceof ConfigError && /runnerTags/.test(err.message));
});

test('lane run --runner on a lane that runs here is refused (exit 64), and a bad --runner is a usage error', async () => {
  const { base, home, env } = freshEnv();
  writeGlobalConfig(home, { version: 1 });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  gitFixture(['init', '-q'], repoDir);
  gitFixture(['add', '-A'], repoDir);
  gitFixture(['commit', '-q', '-m', 'init'], repoDir);
  const pinned = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--runner', 'evo-x2', '--', 'true'], { env, cwd: repoDir });
  assert.equal(pinned.code, 64, pinned.stderr);
  assert.match(pinned.stderr, /pins a run to a runner, but this run is not remote-eligible/);
  const aliased = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--target-host', 'evo-x2', '--', 'true'], { env, cwd: repoDir });
  assert.equal(aliased.code, 64, aliased.stderr);
  assert.match(aliased.stderr, /pins a run to a runner, but this run is not remote-eligible/);
  const unnamed = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--target-host', '', '--', 'true'], { env, cwd: repoDir });
  assert.equal(unnamed.code, 2, unnamed.stderr);
  assert.match(unnamed.stderr, /--target-host needs a runner name/);
  const bad = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--runner', 'Evo', '--', 'true'], { env, cwd: repoDir });
  assert.equal(bad.code, 2, bad.stderr);
  assert.match(bad.stderr, /--runner needs a runner name/);
});

test('a ticket pinned to a runner is never locally eligible, whatever the lane policy; an unpinned one is not refused for pinning', () => {
  const ticket = (requiresTags) => ({ lane: 'e2e', resources: { cpuCores: 1, memoryBytes: 1024 * 1024 }, remote: { requiresTags } });
  const pinned = localIneligibilityOf(ticket(['host:evo-x2']), DEFAULT_GLOBAL_CONFIG, null);
  assert.notEqual(pinned, null, 'a pinned ticket must be refused local execution');
  assert.match(pinned.message, /pinned to a runner \(host:evo-x2\) and never runs here/);
  const unpinned = localIneligibilityOf(ticket(['browser']), DEFAULT_GLOBAL_CONFIG, null);
  assert.doesNotMatch(unpinned?.message ?? '', /pinned to a runner/, 'an unpinned tag is never refused for pinning');
});
