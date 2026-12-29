import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { QueueError } from '../src/queue-client.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { makeTmpDir } from './helpers/tmp.js';

const REPO = 'andrewpopov/lane-broker';

/** The queue as a submitter sees it: placeableDetail lists only the registered runners whose host tag and allowed repos match, as placeable_hosts does. */
function queueOf({ runners = [{ host: 'grandy', seenAgoS: 12, repos: [REPO] }], knownHosts } = {}) {
  const asked = [];
  return {
    asked,
    services: {
      available: true,
      queue: {
        knownHosts: knownHosts ?? (async () => runners.map((r) => r.host)),
        async placeableDetail(repoKey, tags, repo) {
          asked.push({ tags, repo });
          const matching = runners.filter((r) => tags.every((tag) => tag === `host:${r.host}`) && r.repos.includes(repo));
          return { eligible: matching.length, runners: matching.map(({ host, seenAgoS }) => ({ host, seenAgoS })) };
        },
      },
    },
  };
}

function homeOf(t, { refused = true } = {}) {
  const dir = makeTmpDir('doctor-', t);
  const brokerHome = path.join(dir, 'broker');
  fs.mkdirSync(brokerHome);
  const saved = { home: process.env.LANE_BROKER_HOME, env: process.env.LANE_BROKER_LOCAL_EXECUTION };
  process.env.LANE_BROKER_HOME = brokerHome;
  delete process.env.LANE_BROKER_LOCAL_EXECUTION;
  t.after(() => {
    for (const [key, value] of [['LANE_BROKER_HOME', saved.home], ['LANE_BROKER_LOCAL_EXECUTION', saved.env]]) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });
  return {
    brokerHome,
    agentConfigDir: path.join(dir, '.config', 'lane-agent'),
    remoteRoot: path.join(dir, '.cache', 'lane-broker', 'remote'),
    cfg: {
      localExecution: refused ? 'refused' : 'allowed',
      hostAliases: {},
      laneQueueUrl: 'postgres://lane_submit_grandy@pitelite.tail615381.ts.net:5432/lane_queue_db',
      lanePull: { enabled: true, passwordFile: '/h/password', caFile: '/h/ca.pem', rustfs: { endpoint: 'http://pitelite:9000', credentialsEnvFile: '/h/rustfs.env' } },
      runners: [{ name: 'grandy', transport: 'pull' }],
    },
  };
}

async function run(load, home, { queue = queueOf(), node = 'grandy', repo = REPO, ...rest } = {}) {
  const { dispatchOnlyChecks } = await load('doctor.js');
  const checks = await dispatchOnlyChecks({ node, repo, cfg: home.cfg, agentConfigDir: home.agentConfigDir, remoteRoot: home.remoteRoot, servicesFor: () => queue.services, ...rest });
  return Object.fromEntries(checks.map((check) => [check.name, check]));
}

test('every check passes for a refused home whose own runner is online and that holds no agent state', async (t) => {
  const home = homeOf(t);
  const queue = queueOf();
  const checks = await run(realSrc, home, { queue });
  assert.deepEqual(Object.keys(checks), ['local-execution-refused', 'submit-principal-reaches-queue', 'own-runner-placeable', 'no-pull-agent-state']);
  for (const check of Object.values(checks)) assert.equal(check.ok, true, `${check.name}: ${check.detail}`);
  assert.match(checks['submit-principal-reaches-queue'].detail, /^lane_submit_grandy answered ld_known_hosts/);
  assert.deepEqual(queue.asked, [{ tags: ['host:grandy'], repo: REPO }], 'only this node\'s runner is asked about');
});

test('local-execution-refused passes on each fail-closed source alone: config, env or marker', async (t) => {
  const home = homeOf(t, { refused: false });
  process.env.LANE_BROKER_LOCAL_EXECUTION = 'refused';
  assert.match((await run(realSrc, home))['local-execution-refused'].detail, /^LANE_BROKER_LOCAL_EXECUTION=refused$/);
  delete process.env.LANE_BROKER_LOCAL_EXECUTION;
  fs.writeFileSync(path.join(home.brokerHome, 'local-execution-refused'), '');
  const marked = (await run(realSrc, home))['local-execution-refused'];
  assert.equal(marked.ok, true);
  assert.match(marked.detail, /^marker .*local-execution-refused$/);
});

async function allowedScenario(load, t) {
  const check = (await run(load, homeOf(t, { refused: false })))['local-execution-refused'];
  assert.equal(check.ok, false, 'a home with no refusal source is not dispatch-only');
  assert.match(check.detail, /would execute lanes itself/);
}

test('local-execution-refused fails when no config, env or marker refuses local execution', (t) => allowedScenario(realSrc, t));

test('PKG-505: local-execution-refused fails while a lane is listed in localLanes, and passes with the marker beside the list', async (t) => {
  const home = homeOf(t);
  home.cfg.localLanes = ['acme/app/keep'];
  const listed = (await run(realSrc, home))['local-execution-refused'];
  assert.equal(listed.ok, false);
  assert.equal(listed.detail, 'this host still runs acme/app/keep itself (localLanes)');
  fs.writeFileSync(path.join(home.brokerHome, 'local-execution-refused'), '');
  assert.equal((await run(realSrc, home))['local-execution-refused'].ok, true, 'the marker refuses every lane, listed or not');
  fs.rmSync(path.join(home.brokerHome, 'local-execution-refused'));
  home.cfg.localLanes = [];
  assert.equal((await run(realSrc, home))['local-execution-refused'].ok, true, 'an empty list changes nothing');
});

test('canary: with the refusal check removed, the allowed home passes local-execution-refused', (t) =>
  assertCanaryFails('doctor.js', ['return isDispatchOnly(cfg)', 'return true'], (load) => allowedScenario(load, t), null, /not dispatch-only/));

async function notSubmitterScenario(load, t) {
  const home = homeOf(t);
  const queue = queueOf({ knownHosts: async () => { throw new QueueError('no submit principal for lane_agent_grandy', { code: '42501' }); } });
  const check = (await run(load, home, { queue }))['submit-principal-reaches-queue'];
  assert.equal(check.ok, false, 'a login the queue does not know as a submitter cannot dispatch');
  assert.match(check.detail, /no submit principal for lane_agent_grandy/);
}

test('submit-principal-reaches-queue fails when the login is not a submit principal, and names the queue\'s answer', (t) => notSubmitterScenario(realSrc, t));

test('canary: with the ld_known_hosts call removed, the non-submitter passes', (t) =>
  assertCanaryFails('doctor.js', ['const known = await services.queue.knownHosts(options);', 'const known = [];'], (load) => notSubmitterScenario(load, t), null, /cannot dispatch/));

test('submit-principal-reaches-queue fails on an invalid config or a missing client, before any queue call', async (t) => {
  const home = homeOf(t);
  const invalid = await run(realSrc, home, { configError: 'config.json: "lanePull" must be an object' });
  assert.equal(invalid['submit-principal-reaches-queue'].ok, false);
  assert.match(invalid['submit-principal-reaches-queue'].detail, /"lanePull" must be an object/);
  const missing = await run(realSrc, home, { queue: { services: { available: false, reason: 'config lacks laneQueueUrl' } } });
  assert.equal(missing['submit-principal-reaches-queue'].ok, false);
  assert.match(missing['submit-principal-reaches-queue'].detail, /config lacks laneQueueUrl/);
  assert.equal(missing['own-runner-placeable'].ok, false);
});

async function unconfiguredScenario(load, t) {
  const home = homeOf(t);
  const disabled = (await run(load, { ...home, cfg: { ...home.cfg, lanePull: { ...home.cfg.lanePull, enabled: false } } }))['submit-principal-reaches-queue'];
  assert.equal(disabled.ok, false, 'a submitter with pull switched off never enqueues');
  assert.match(disabled.detail, /pull dispatch is not configured: "lanePull\.enabled" is not true$/);
  const noRunner = (await run(load, { ...home, cfg: { ...home.cfg, runners: [{ name: 'grandy', transport: 'push', ssh: 'grandy' }] } }))['submit-principal-reaches-queue'];
  assert.equal(noRunner.ok, false, 'with no pull runner entry pullConfigured is false and lane run never dispatches by pull');
  assert.match(noRunner.detail, /pull dispatch is not configured: "runners" has no pull entry$/);
}

test('submit-principal-reaches-queue fails when lanePull.enabled is off or no runner entry is a pull one, though the queue would answer', (t) => unconfiguredScenario(realSrc, t));

test('canary: with the pullConfigured requirement removed, the unconfigured scenario passes', (t) =>
  assertCanaryFails('doctor.js', ['if (!pullConfigured(cfg)) {', 'if (false) {'], (load) => unconfiguredScenario(load, t), null, /never enqueues/));

async function otherNodesLoginScenario(load, t) {
  const home = homeOf(t);
  const cfg = { ...home.cfg, laneQueueUrl: 'postgres://lane_submit_workbook_pro@pitelite.tail615381.ts.net:5432/lane_queue_db' };
  const check = (await run(load, { ...home, cfg }))['submit-principal-reaches-queue'];
  assert.equal(check.ok, false, 'another node\'s login must not pass for this node\'s');
  assert.match(check.detail, /^lane_submit_workbook_pro is not this node's submit login lane_submit_grandy$/);
}

test('submit-principal-reaches-queue fails when the configured login is another node\'s, and maps the node through hostAliases', async (t) => {
  await otherNodesLoginScenario(realSrc, t);
  const home = homeOf(t);
  const cfg = { ...home.cfg, hostAliases: { grandy: 'mac-grandy' }, laneQueueUrl: 'postgres://lane_submit_mac_grandy@pitelite.tail615381.ts.net:5432/lane_queue_db' };
  const aliased = (await run(realSrc, { ...home, cfg }, { queue: queueOf({ runners: [{ host: 'mac-grandy', seenAgoS: 3, repos: [REPO] }] }) }))['submit-principal-reaches-queue'];
  assert.equal(aliased.ok, true, aliased.detail);
});

test('canary: with the login-is-this-node\'s comparison removed, the other node\'s login passes', (t) =>
  assertCanaryFails('doctor.js', ['if (login !== nodeSubmitLogin(node.id)) return', 'if (false) return'], (load) => otherNodesLoginScenario(load, t), null, /must not pass/));

test('doctor and lane-runner-admin derive the same submit login from a node', async () => {
  const { nodeSubmitLogin } = await import('../src/doctor.js');
  const { submitRole } = await import('../ops/runner/runner-admin-lib.js');
  for (const node of ['grandy', 'mac-grandy', 'evo-x2']) assert.equal(nodeSubmitLogin(node), submitRole(node));
});

async function offlineRunnerScenario(load, t) {
  const home = homeOf(t);
  const offline = (await run(load, home, { queue: queueOf({ runners: [{ host: 'grandy', seenAgoS: 7200, repos: [REPO] }] }) }))['own-runner-placeable'];
  assert.equal(offline.ok, false, 'a runner that stopped polling admits nothing');
  assert.match(offline.detail, /offline: grandy \(last seen 2h ago\)/);
  const elsewhere = (await run(load, home, { queue: queueOf({ runners: [{ host: 'wintop', seenAgoS: 5, repos: [REPO] }] }) }))['own-runner-placeable'];
  assert.equal(elsewhere.ok, false, 'another node\'s runner is not this node\'s admission controller');
  assert.match(elsewhere.detail, /no runner has \[host:grandy\]/);
  const refusedRepo = (await run(load, home, { repo: 'someone/else' }))['own-runner-placeable'];
  assert.equal(refusedRepo.ok, false, 'a runner whose repo list refuses the repo cannot admit it');
  assert.match(refusedRepo.detail, /repo someone\/else; --repo names another/);
}

test('own-runner-placeable fails for an offline runner, another node\'s runner only, and a repo the runner refuses', (t) => offlineRunnerScenario(realSrc, t));

test('canary: with the online check removed, the offline-runner scenario passes', (t) =>
  assertCanaryFails('doctor.js', ['return refusal === null ?', 'return true ?'], (load) => offlineRunnerScenario(load, t), null, /admits nothing/));

test('own-runner-placeable needs a node identity, and resolves it through hostAliases to the runner id', async (t) => {
  const home = homeOf(t);
  const none = (await run(realSrc, home, { node: null }))['own-runner-placeable'];
  assert.equal(none.ok, false);
  assert.match(none.detail, /no node identity: pass --node <runner> or run under bosun, which sets BOSUN_NODE/);
  const queue = queueOf({ runners: [{ host: 'mac-grandy', seenAgoS: 3, repos: [REPO] }] });
  const aliased = (await run(realSrc, { ...home, cfg: { ...home.cfg, hostAliases: { grandy: 'mac-grandy' } } }, { queue }))['own-runner-placeable'];
  assert.equal(aliased.ok, true, aliased.detail);
  assert.deepEqual(queue.asked.map((a) => a.tags), [['host:mac-grandy']]);
});

async function agentStateScenario(load, t) {
  for (const make of [(home) => home.agentConfigDir, (home) => path.join(home.remoteRoot, 'agent')]) {
    const home = homeOf(t);
    fs.mkdirSync(make(home), { recursive: true });
    const check = (await run(load, home))['no-pull-agent-state'];
    assert.equal(check.ok, false, `a submitter home holding ${make(home)} could claim`);
    assert.match(check.detail, new RegExp(`pull-agent state under this home: ${make(home).replaceAll('/', '\\/')}`));
  }
}

test('no-pull-agent-state fails on a lane-agent config dir or an agent store under the home', (t) => agentStateScenario(realSrc, t));

test('canary: with the existence test removed, the agent-state scenario passes', (t) =>
  assertCanaryFails('doctor.js', ['.filter((dir) => fs.existsSync(dir))', '.filter(() => false)'], (load) => agentStateScenario(load, t), null, /could claim/));

test('lane doctor: --dispatch-only is required, each check prints a named line, a failure exits 1, and BOSUN_NODE names the node', (t) => {
  const dir = makeTmpDir('doctor-cli-', t);
  const brokerHome = path.join(dir, 'broker');
  fs.mkdirSync(brokerHome);
  fs.writeFileSync(path.join(brokerHome, 'config.json'), JSON.stringify({ version: 1, localExecution: 'refused' }));
  const env = { ...process.env, HOME: dir, LANE_BROKER_HOME: brokerHome, LANE_BROKER_STATE: path.join(dir, 'state'), BOSUN_NODE: 'grandy' };
  delete env.LANE_BROKER_LOCAL_EXECUTION;
  const lane = (args) => spawnSync(process.execPath, [realSrc.laneBin, ...args], { env, cwd: dir, encoding: 'utf8' });
  const bare = lane(['doctor']);
  assert.equal(bare.status, 2);
  assert.match(bare.stderr, /usage: lane doctor --dispatch-only/);
  const res = lane(['doctor', '--dispatch-only']);
  assert.equal(res.status, 1, res.stderr);
  const lines = res.stdout.trim().split('\n');
  assert.deepEqual(lines.slice(0, 4).map((line) => line.split(':')[0]), ['PASS local-execution-refused', 'FAIL submit-principal-reaches-queue', 'FAIL own-runner-placeable', 'PASS no-pull-agent-state']);
  assert.match(lines[2], /cannot ask the queue about grandy/);
  assert.equal(lines[4], 'lane doctor: 2 of 4 checks failed');
});

test('the capability list carries doctor-dispatch-only/1', async () => {
  const { CAPABILITIES } = await import('../src/capabilities.js');
  assert.ok(CAPABILITIES.includes('doctor-dispatch-only/1'));
});
