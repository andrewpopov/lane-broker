import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { CORE_SCHEMA, load } from 'js-yaml';
import { makeTmpDir } from './helpers/tmp.js';
import { loadAgentConfig as loadAgentConfigFile } from '../src/agent/config.js';
import { loadEffectiveGlobalConfig, loadGlobalConfig } from '../src/config.js';
import { KEEP, UNSET, parseNodeSetupArgs, runNodeSetup } from '../src/node-setup.js';
import { GITHUB_KNOWN_HOST } from '../src/ssh-hosts.js';

const QUEUE_URL = 'postgres://lane_agent_wintop@pitelite.example.ts.net:5432/lane_queue_db';
const PARAMS = { laneQueueUrl: QUEUE_URL, runnerName: 'wintop', rustfsEndpoint: 'http://pitelite:9000' };
const OTHER_KEY = 'github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOtherKeyOtherKeyOtherKeyOtherKeyOtherKeyOtherK';

const newHome = () => {
  const home = makeTmpDir('node-setup-home-');
  fs.mkdirSync(path.join(home, '.config', 'lane-agent'), { recursive: true, mode: 0o700 });
  fs.mkdirSync(path.join(home, '.ssh'), { recursive: true, mode: 0o700 });
  const slots = { password: 'hunter2\n', 'ca.pem': 'CA PEM\n', 'rustfs.env': 'AWS_ACCESS_KEY_ID=AKIAX\nAWS_SECRET_ACCESS_KEY=s3cret\n' };
  for (const [name, text] of Object.entries(slots)) fs.writeFileSync(path.join(home, '.config', 'lane-agent', name), text, { mode: 0o600 });
  return home;
};
const addRepoKey = (home, repo) => fs.writeFileSync(path.join(home, '.ssh', `${repo}_ro`), 'PRIVATE KEY PLACEHOLDER\n', { mode: 0o600 });

const setup = (home, { mode = 'apply', ...params } = {}, deps = {}) => {
  const out = [];
  const err = [];
  const args = { mode, laneQueueUrl: UNSET, runnerName: UNSET, rustfsEndpoint: UNSET, repos: UNSET, memoryReserveBytes: UNSET, budgetEnforce: UNSET, budgetFallback: UNSET, deny: UNSET, firstWork: KEEP, path: null, browsers: null, ...params };
  const code = runNodeSetup(args, { home, out: (line) => out.push(line), err: (line) => err.push(line), run: () => 0, uid: 1000, ...deps });
  return { code, out: out.join('\n'), err: err.join('\n') };
};
const configFile = (home) => path.join(home, '.config', 'lane-agent', 'config.json');
// Load fixture agent configs against their sibling broker directory, even on a runner with classes configured.
const loadAgentConfig = ({ file, uid }) => {
  const home = path.join(path.dirname(file), '..', 'lane-broker');
  const { config: brokerConfig } = loadEffectiveGlobalConfig({ home, readOnly: true });
  return loadAgentConfigFile({ file, uid, brokerConfig });
};
const stamp = (file) => { const { ino, mtimeMs } = fs.statSync(file); return `${ino}:${mtimeMs}`; };
const sshConfig = (home) => fs.readFileSync(path.join(home, '.ssh', 'config'), 'utf8');

test('L-1: the agent config is written from the params and the slot files, 0600, and the agent loads it', () => {
  const home = newHome();
  const { code, out, err } = setup(home, PARAMS);
  assert.equal(code, 0, err);
  assert.match(out, /wrote: agent config .*lane-agent\/config\.json/);
  assert.equal(fs.statSync(configFile(home)).mode & 0o777, 0o600);
  assert.deepEqual(JSON.parse(fs.readFileSync(configFile(home), 'utf8')), {
    runnerName: 'wintop',
    laneQueueUrl: QUEUE_URL,
    passwordFile: path.join(home, '.config', 'lane-agent', 'password'),
    caFile: path.join(home, '.config', 'lane-agent', 'ca.pem'),
    rustfsEnvFile: path.join(home, '.config', 'lane-agent', 'rustfs.env'),
    rustfs: { endpoint: 'http://pitelite:9000' },
  });
  assert.equal(fs.existsSync(path.join(home, '.config', 'lane-broker')), false, 'the broker config is not written: the blob cache defaults on');
  const loaded = loadAgentConfig({ file: configFile(home), uid: process.getuid() });
  assert.equal(loaded.runnerName, 'wintop');
  assert.equal(loaded.pg.password, 'hunter2');
});

test('L-1: a second apply rewrites nothing', () => {
  const home = newHome();
  setup(home, PARAMS);
  const files = [configFile(home)];
  const before = files.map(stamp);
  const again = setup(home, PARAMS);
  assert.equal(again.code, 0, again.err);
  assert.doesNotMatch(again.out, /wrote:/);
  assert.match(again.out, /ok: agent config/);
  assert.deepEqual(files.map(stamp), before);
});

test('L-1: a hand-set key survives, a drifted managed key is corrected, and a loose mode is tightened', () => {
  const home = newHome();
  setup(home, PARAMS);
  const edited = { ...JSON.parse(fs.readFileSync(configFile(home), 'utf8')), runnerName: 'stale', speedFactor: 2 };
  fs.writeFileSync(configFile(home), JSON.stringify(edited), { mode: 0o600 });
  assert.equal(setup(home, { ...PARAMS, mode: 'check' }).code, 1);
  assert.equal(setup(home, PARAMS).code, 0);
  const after = JSON.parse(fs.readFileSync(configFile(home), 'utf8'));
  assert.equal(after.runnerName, 'wintop');
  assert.equal(after.speedFactor, 2);
  fs.chmodSync(configFile(home), 0o644);
  assert.match(setup(home, { ...PARAMS, mode: 'check' }).err, /drift: agent config/);
  setup(home, PARAMS);
  assert.equal(fs.statSync(configFile(home)).mode & 0o777, 0o600);
});

test('L-1: a missing slot file is refused by slot name and nothing is written', () => {
  for (const [slot, name] of [['agent-password', 'password'], ['ca', 'ca.pem'], ['rustfs-env', 'rustfs.env']]) {
    const home = newHome();
    fs.rmSync(path.join(home, '.config', 'lane-agent', name));
    const { code, err } = setup(home, PARAMS);
    assert.equal(code, 1, slot);
    assert.match(err, new RegExp(`missing: ${slot} at .*${name.replace('.', '\\.')}`), slot);
    assert.equal(fs.existsSync(configFile(home)), false, `${slot}: no config written`);
  }
});

test('L-1: a partly given param set names each missing param, and none given leaves a hand-written config alone', () => {
  const home = newHome();
  const partial = setup(home, { laneQueueUrl: QUEUE_URL });
  assert.equal(partial.code, 1);
  assert.match(partial.err, /missing: param runnerName/);
  assert.match(partial.err, /missing: param rustfsEndpoint/);
  fs.writeFileSync(configFile(home), '{"hand":"written"}', { mode: 0o600 });
  const none = setup(home);
  assert.equal(none.code, 0, none.err);
  assert.match(none.out, /skipped: agent config/);
  assert.equal(fs.readFileSync(configFile(home), 'utf8'), '{"hand":"written"}');
});

test('L-1: a config the agent would refuse is refused before it is written', () => {
  const home = newHome();
  const { code, err } = setup(home, { ...PARAMS, runnerName: 'bad name' });
  assert.equal(code, 1);
  assert.match(err, /refused: agent config .*"runnerName" must be/);
  assert.equal(fs.existsSync(configFile(home)), false);
});

test('L-1: an existing config that is not a JSON object, or is a symlink, is refused, not a crash', () => {
  for (const text of ['null', '[]', '"x"', '7', '{broken']) {
    const home = newHome();
    fs.writeFileSync(configFile(home), text, { mode: 0o600 });
    const { code, err } = setup(home, PARAMS);
    assert.equal(code, 1, text);
    assert.match(err, /refused: agent config .* is not a JSON object/, text);
    assert.equal(fs.readFileSync(configFile(home), 'utf8'), text);
  }
  const home = newHome();
  fs.writeFileSync(path.join(home, 'real.json'), '{}', { mode: 0o600 });
  fs.symlinkSync(path.join(home, 'real.json'), configFile(home));
  assert.match(setup(home, PARAMS).err, /refused: agent config .* is a symlink/);
});

test('L-1: the broker config is read from the agent config brokerHome when it sets one', () => {
  const home = newHome();
  const elsewhere = makeTmpDir('node-setup-broker-');
  fs.writeFileSync(path.join(elsewhere, 'config.json'), '{"version":1,"remoteBlobCache":false}');
  fs.writeFileSync(configFile(home), JSON.stringify({ brokerHome: elsewhere }), { mode: 0o600 });
  assert.match(setup(home, PARAMS).err, /refused: broker config .*config\.json: .*remoteBlobCache/);
  const relative = newHome();
  fs.writeFileSync(configFile(relative), '{"brokerHome":"rel"}', { mode: 0o600 });
  assert.match(setup(relative, PARAMS).err, /"brokerHome" must be an absolute path/);
});

test('L-1: --check reports drift without writing, and is clean after an apply', () => {
  const home = newHome();
  const drift = setup(home, { ...PARAMS, mode: 'check' });
  assert.equal(drift.code, 1);
  assert.match(drift.err, /drift: agent config .* is absent/);
  assert.equal(fs.existsSync(configFile(home)), false);
  setup(home, PARAMS);
  assert.equal(setup(home, { ...PARAMS, mode: 'check' }).code, 0);
});

test('L-1: a hand-written broker config that is valid is kept, and one that disables the blob cache is refused', () => {
  const home = newHome();
  const brokerFile = path.join(home, '.config', 'lane-broker', 'config.json');
  fs.mkdirSync(path.dirname(brokerFile), { recursive: true });
  fs.writeFileSync(brokerFile, '{"version":1,"remoteBlobCache":true,"maxRunMs":1}');
  assert.equal(setup(home, PARAMS).code, 0);
  assert.equal(fs.readFileSync(brokerFile, 'utf8'), '{"version":1,"remoteBlobCache":true,"maxRunMs":1}');
  fs.writeFileSync(brokerFile, '{"version":1,"remoteBlobCache":false}');
  const refused = setup(home, PARAMS);
  assert.equal(refused.code, 1);
  assert.match(refused.err, /refused: broker config .*remoteBlobCache/);
});

test('L-4: each repo gets its catalog-style Host block on its lane-ssh-ro key, and github.com is pinned', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  addRepoKey(home, 'lane-broker');
  const { code, err } = setup(home, { repos: 'agent_brain,lane-broker' });
  assert.equal(code, 0, err);
  const text = sshConfig(home);
  const expected = [['agent_brain', 'github-agent-brain'], ['lane-broker', 'github-lane-broker']];
  for (const [repo, alias] of expected) {
    const block = text.slice(text.indexOf(`# lane-broker repos: begin ${repo}`), text.indexOf(`# lane-broker repos: end ${repo}`));
    assert.ok(block.includes(`Host ${alias}\n`), `${repo}: Host ${alias}`);
    for (const line of [`IdentityFile ~/.ssh/${repo}_ro`, 'IdentitiesOnly yes', 'BatchMode yes', 'StrictHostKeyChecking yes', 'HostKeyAlias github.com', 'HostName ssh.github.com', 'Port 443', 'User git']) {
      assert.ok(block.includes(line), `${repo}: ${line}`);
    }
  }
  assert.ok(text.includes('Host github-agent-brain\n'), 'literal alias for agent_brain');
  assert.ok(text.includes('IdentityFile ~/.ssh/agent_brain_ro'), 'literal key for agent_brain');
  assert.doesNotMatch(text, /github-agent_brain/);
  assert.equal(fs.statSync(path.join(home, '.ssh', 'config')).mode & 0o777, 0o600);
  assert.equal(fs.readFileSync(path.join(home, '.ssh', 'known_hosts'), 'utf8'), `${GITHUB_KNOWN_HOST}\n`);
});

test('L-4: name=alias sets the ssh host alias', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  assert.equal(setup(home, { repos: 'agent_brain=gh-brain' }).code, 0);
  assert.match(sshConfig(home), /^Host gh-brain$/m);
  assert.match(setup(home, { repos: 'agent_brain=bad alias' }).err, /refused: repos/);
});

test('L-4: an agent-fleet-managed block for the same alias and key is accepted and not duplicated (shared home)', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  const managed = '# agent-fleet repos: begin agent_brain\nHost github-agent-brain\n  HostName ssh.github.com\n  IdentityFile ~/.ssh/agent_brain_ro\n  IdentitiesOnly yes\n# agent-fleet repos: end agent_brain\n';
  fs.writeFileSync(path.join(home, '.ssh', 'config'), managed, { mode: 0o600 });
  const { code, out, err } = setup(home, { repos: 'agent_brain' });
  assert.equal(code, 0, err);
  assert.match(out, /ok: Host github-agent-brain .*hand-written/);
  assert.equal(sshConfig(home), managed);
});

test('L-4: a repo key that is not a regular 0600 file is refused', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  fs.chmodSync(path.join(home, '.ssh', 'agent_brain_ro'), 0o644);
  assert.match(setup(home, { repos: 'agent_brain' }).err, /refused: repo agent_brain: .* regular file with mode 0600/);
  fs.rmSync(path.join(home, '.ssh', 'agent_brain_ro'));
  fs.symlinkSync('/etc/hosts', path.join(home, '.ssh', 'agent_brain_ro'));
  assert.match(setup(home, { repos: 'agent_brain' }).err, /refused: repo agent_brain: .* regular file with mode 0600/);
});

test('the pinned GitHub host key has the fingerprint GitHub publishes', () => {
  const blob = Buffer.from(GITHUB_KNOWN_HOST.split(' ')[2], 'base64');
  assert.equal(`SHA256:${createHash('sha256').update(blob).digest('base64').replace(/=+$/, '')}`, 'SHA256:+DiY3wvvV6TuJJhbpZisF/zLDA0zPMSvHdkr4UvCOqU');
});

test('L-4: a second apply rewrites neither the ssh config nor known_hosts, and --check is clean', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  setup(home, { repos: 'agent_brain' });
  const files = [path.join(home, '.ssh', 'config'), path.join(home, '.ssh', 'known_hosts')];
  const before = files.map(stamp);
  assert.equal(setup(home, { repos: 'agent_brain' }).code, 0);
  assert.equal(setup(home, { repos: 'agent_brain', mode: 'check' }).code, 0);
  assert.deepEqual(files.map(stamp), before);
  assert.equal((sshConfig(home).match(/^Host github-agent-brain$/gm) ?? []).length, 1);
});

test('L-4: --check reports a missing block and an unpinned key without writing', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  const { code, err } = setup(home, { repos: 'agent_brain', mode: 'check' });
  assert.equal(code, 1);
  assert.match(err, /drift: Host github-agent-brain is not in/);
  assert.match(err, /drift: github\.com ed25519 host key is not in/);
  assert.equal(fs.existsSync(path.join(home, '.ssh', 'config')), false);
  assert.equal(fs.existsSync(path.join(home, '.ssh', 'known_hosts')), false);
});

test('L-4: a hand-written block for the alias that uses another key is refused and left as it is', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  const hand = 'Host github-agent-brain\n  HostName ssh.github.com\n  IdentityFile ~/.ssh/someone_else\n';
  fs.writeFileSync(path.join(home, '.ssh', 'config'), hand, { mode: 0o600 });
  const { code, err } = setup(home, { repos: 'agent_brain' });
  assert.equal(code, 1);
  assert.match(err, /refused: repo agent_brain: .* hand-written Host github-agent-brain block that does not use .*agent_brain_ro/);
  assert.equal(sshConfig(home), hand);
});

test('L-4: a hand-written block on the slot key is kept, and a hand-written block for another host is untouched', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  addRepoKey(home, 'rouge');
  const hand = 'Host github-agent-brain\n  IdentityFile ~/.ssh/agent_brain_ro\n\nHost other\n  User me\n';
  fs.writeFileSync(path.join(home, '.ssh', 'config'), hand, { mode: 0o600 });
  const { code, out, err } = setup(home, { repos: 'agent_brain,rouge' });
  assert.equal(code, 0, err);
  assert.match(out, /Host github-agent-brain .*hand-written/);
  assert.ok(sshConfig(home).startsWith(hand), 'the hand-written text is kept byte for byte');
  assert.match(sshConfig(home), /Host github-rouge/);
  assert.doesNotMatch(sshConfig(home), /Host github-agent-brain[\s\S]*Host github-agent-brain/);
});

test('L-4: a repo whose lane-ssh-ro slot file is missing is refused by slot and repo name; the others still go ahead', () => {
  const home = newHome();
  addRepoKey(home, 'rouge');
  const { code, err } = setup(home, { repos: 'agent_brain,rouge' });
  assert.equal(code, 1);
  assert.match(err, /missing: lane-ssh-ro --name agent_brain at .*agent_brain_ro/);
  assert.match(sshConfig(home), /Host github-rouge/);
  assert.doesNotMatch(sshConfig(home), /agent_brain/);
});

test('L-4: another ed25519 key for github.com is refused, an unrelated host line is kept when the pin is added', () => {
  const home = newHome();
  addRepoKey(home, 'agent_brain');
  const known = path.join(home, '.ssh', 'known_hosts');
  fs.writeFileSync(known, `${OTHER_KEY}\n`, { mode: 0o600 });
  const refused = setup(home, { repos: 'agent_brain' });
  assert.equal(refused.code, 1);
  assert.match(refused.err, /refused: .*known_hosts holds another ed25519 key/);
  assert.equal(fs.readFileSync(known, 'utf8'), `${OTHER_KEY}\n`);
  fs.writeFileSync(known, 'example.org ssh-ed25519 AAAAexample', { mode: 0o600 });
  assert.equal(setup(home, { repos: 'agent_brain' }).code, 0);
  assert.equal(fs.readFileSync(known, 'utf8'), `example.org ssh-ed25519 AAAAexample\n${GITHUB_KNOWN_HOST}\n`);
});

test('L-4: a repo name that is no slot name is refused before anything is written', () => {
  const home = newHome();
  for (const repos of ['Agent_Brain', 'a,a', 'x/y', ',']) {
    const { code, err } = setup(home, { repos });
    assert.equal(code, 1, repos);
    assert.match(err, /refused: repos/, repos);
  }
  assert.equal(fs.existsSync(path.join(home, '.ssh', 'config')), false);
});

test('node-setup runs the prerequisites script first with the mode, path and browsers, and a failure there fails the run', () => {
  const home = newHome();
  const calls = [];
  const { code, err } = setup(home, { mode: 'check', path: '/usr/bin', browsers: 'true' }, { run: (file, argv) => { calls.push([file, ...argv.slice(1)]); return 1; } });
  assert.deepEqual(calls, [['/bin/bash', '--check', '--path', '/usr/bin', '--browsers', 'true']]);
  assert.equal(code, 1);
  assert.match(err, /prerequisites: runner-prereqs\.sh --check exited 1/);
});

test('canary: node-setup refuses to run as root', () => {
  const { code, err } = setup(newHome(), PARAMS, { uid: 0 });
  assert.equal(code, 2);
  assert.match(err, /refusing to run as root/);
});

test('bosun appends --apply or --dry-run to the default params: every value stays unset and the mode is apply or check', () => {
  const { params, setup: setupSpec } = load(fs.readFileSync(new URL('../bosun/lane.yaml', import.meta.url), 'utf8'), { schema: CORE_SCHEMA });
  const defaults = setupSpec.argv.slice(3).map((arg) => arg.replace(/^\$\{param:(\w+)\}$/, (_, name) => params[name].default));
  for (const [flag, mode] of [['--apply', 'apply'], ['--dry-run', 'check']]) {
    const args = parseNodeSetupArgs([...defaults, flag]);
    assert.equal(args?.mode, mode);
    assert.deepEqual([args.laneQueueUrl, args.runnerName, args.rustfsEndpoint, args.repos, args.memoryReserveBytes, args.budgetEnforce, args.budgetFallback, args.deny], [UNSET, UNSET, UNSET, UNSET, UNSET, UNSET, UNSET, UNSET]);
    assert.equal(args.firstWork, KEEP);
    assert.deepEqual([args.path, args.browsers], ['/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin', 'false']);
  }
});

test('arguments: both spellings of the dry run mean check, a flag without a value or an unknown flag is usage, and a mode is required', () => {
  assert.equal(parseNodeSetupArgs(['--dry-run']).mode, 'check');
  assert.equal(parseNodeSetupArgs(['--check', '--repos', 'a,b']).repos, 'a,b');
  assert.equal(parseNodeSetupArgs(['--apply', '--repos', '-']).repos, UNSET);
  assert.equal(parseNodeSetupArgs(['--apply', '--repos']), null);
  assert.equal(parseNodeSetupArgs(['--apply', '--bogus']), null);
  assert.equal(parseNodeSetupArgs([]), null);
});

const brokerConfigFile = (home) => path.join(home, '.config', 'lane-broker', 'config.json');

test('memoryReserveBytes: the flag parses, and the value is written to the broker config idempotently, keeping other keys', () => {
  assert.equal(parseNodeSetupArgs(['--apply', '--memory-reserve-bytes', '536870912']).memoryReserveBytes, '536870912');
  const home = newHome();
  fs.mkdirSync(path.dirname(brokerConfigFile(home)), { recursive: true });
  fs.writeFileSync(brokerConfigFile(home), JSON.stringify({ capacity: 3 }), { mode: 0o600 });
  assert.equal(setup(home, { mode: 'check', memoryReserveBytes: '536870912' }).code, 1);
  const first = setup(home, { memoryReserveBytes: '536870912' });
  assert.equal(first.code, 0, first.err);
  assert.match(first.out, /wrote: memoryReserveBytes 536870912/);
  assert.deepEqual(JSON.parse(fs.readFileSync(brokerConfigFile(home), 'utf8')), { capacity: 3, memoryReserveBytes: 536870912 });
  const before = stamp(brokerConfigFile(home));
  const again = setup(home, { memoryReserveBytes: '536870912' });
  assert.equal(again.code, 0, again.err);
  assert.doesNotMatch(again.out, /wrote:/);
  assert.equal(setup(home, { mode: 'check', memoryReserveBytes: '536870912' }).code, 0);
  assert.equal(stamp(brokerConfigFile(home)), before);
});

test('memoryReserveBytes: "-" leaves an existing value untouched and creates no broker config', () => {
  const home = newHome();
  assert.equal(setup(home, {}).code, 0);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  fs.mkdirSync(path.dirname(brokerConfigFile(home)), { recursive: true });
  fs.writeFileSync(brokerConfigFile(home), JSON.stringify({ memoryReserveBytes: 1 }), { mode: 0o600 });
  assert.equal(setup(home, { memoryReserveBytes: UNSET }).code, 0);
  assert.equal(JSON.parse(fs.readFileSync(brokerConfigFile(home), 'utf8')).memoryReserveBytes, 1);
});

test('memoryReserveBytes: a non-integer or negative value is refused and nothing is written', () => {
  const home = newHome();
  for (const value of ['-5', '1.5', '2GiB', '', '01']) {
    const { code, err } = setup(home, { memoryReserveBytes: value });
    assert.equal(code, 1, value);
    assert.match(err, /refused: memoryReserveBytes/, value);
  }
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
});

test('memoryReserveBytes: a config.d overlay that sets a different value is refused, an equal one is fine', () => {
  const home = newHome();
  const overlay = path.join(path.dirname(brokerConfigFile(home)), 'config.d', 'local.json');
  fs.mkdirSync(path.dirname(overlay), { recursive: true });
  fs.writeFileSync(overlay, JSON.stringify({ memoryReserveBytes: 4294967296 }));
  const { code, err } = setup(home, { memoryReserveBytes: '536870912' });
  assert.equal(code, 1);
  assert.match(err, /refused: .*local\.json.* sets memoryReserveBytes 4294967296/);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  assert.equal(setup(home, { memoryReserveBytes: '4294967296' }).code, 0);
});

test('memoryReserveBytes: an unreadable agent config or a relative brokerHome is refused, an absent one uses the default home', () => {
  const home = newHome();
  fs.writeFileSync(configFile(home), '{ not json', { mode: 0o600 });
  assert.match(setup(home, { memoryReserveBytes: '1' }).err, /refused: agent config .*not a JSON object/);
  fs.writeFileSync(configFile(home), JSON.stringify({ brokerHome: 'relative/dir' }), { mode: 0o600 });
  assert.match(setup(home, { memoryReserveBytes: '1' }).err, /"brokerHome" must be an absolute path/);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  fs.rmSync(configFile(home));
  assert.equal(setup(home, { memoryReserveBytes: '1' }).code, 0);
  assert.equal(JSON.parse(fs.readFileSync(brokerConfigFile(home), 'utf8')).memoryReserveBytes, 1);
});

test('BRAIN-2082 deny: the flag parses, the entries are written to the agent config as an array the agent loads, idempotently, and "-" removes them', () => {
  assert.equal(parseNodeSetupArgs(['--apply', '--deny', 'repo:andrewpopov/durvivors']).deny, 'repo:andrewpopov/durvivors');
  const home = newHome();
  const first = setup(home, { ...PARAMS, deny: ' repo:andrewpopov/durvivors, lane:popovlabs/rouge/sim-full ,tool:node>=22,repo:andrewpopov/durvivors' });
  assert.equal(first.code, 0, first.err);
  assert.deepEqual(JSON.parse(fs.readFileSync(configFile(home), 'utf8')).deny, ['repo:andrewpopov/durvivors', 'lane:popovlabs/rouge/sim-full', 'tool:node>=22']);
  assert.deepEqual(loadAgentConfig({ file: configFile(home), uid: process.getuid() }).deny, ['repo:andrewpopov/durvivors', 'lane:popovlabs/rouge/sim-full', 'tool:node>=22']);
  const before = stamp(configFile(home));
  const again = setup(home, { ...PARAMS, deny: 'repo:andrewpopov/durvivors,lane:popovlabs/rouge/sim-full,tool:node>=22' });
  assert.doesNotMatch(again.out, /wrote:/);
  assert.equal(stamp(configFile(home)), before);
  assert.equal(setup(home, { ...PARAMS, mode: 'check' }).code, 1, 'an unset deny is drift while the config still holds one');
  assert.equal(setup(home, PARAMS).code, 0);
  assert.equal('deny' in JSON.parse(fs.readFileSync(configFile(home), 'utf8')), false);
  assert.deepEqual(loadAgentConfig({ file: configFile(home), uid: process.getuid() }).deny, []);
});

test('BRAIN-2082 deny: an entry that is not repo:, lane: or a requirement, or a list that names nothing, is refused and the agent config is not written', () => {
  for (const deny of ['durvivors repo', 'repo:', 'repo:Bad Name', 'repo:durvivors', 'lane:rouge/ci', 'lane:popovlabs/rouge/', 'os:plan9', ',', 'repo:a,z y', `tool:${'a'.repeat(121)}`]) {
    const home = newHome();
    const { code, err } = setup(home, { ...PARAMS, deny });
    assert.equal(code, 1, deny);
    assert.match(err, /refused: deny/, deny);
    assert.equal(fs.existsSync(configFile(home)), false, deny);
  }
});

test('BRAIN-2082 deny: the agent config loader refuses a deny that is not an array of valid entries', () => {
  const home = newHome();
  setup(home, PARAMS);
  for (const deny of ['repo:o/x', [1], ['repo:'], Array.from({ length: 33 }, (_, i) => `repo:o/r${i}`)]) {
    fs.writeFileSync(configFile(home), JSON.stringify({ ...JSON.parse(fs.readFileSync(configFile(home), 'utf8')), deny }), { mode: 0o600 });
    assert.throws(() => loadAgentConfig({ file: configFile(home), uid: process.getuid() }), /"deny"/, JSON.stringify(deny).slice(0, 30));
  }
});

const WINDOW = { name: 'pla', leadMinutes: 30, schedule: { timezone: 'America/Los_Angeles', available: [{ days: ['mon'], from: '01:10', to: '07:00' }] } };
const readAgentConfig = (home) => JSON.parse(fs.readFileSync(configFile(home), 'utf8'));

test('PKG-646 firstWork: the flag parses, the list is written and loads, a second apply rewrites nothing, and "-" removes it', () => {
  const firstWork = JSON.stringify([WINDOW]);
  assert.equal(parseNodeSetupArgs(['--apply', '--first-work', firstWork]).firstWork, firstWork);
  assert.equal(parseNodeSetupArgs(['--apply']).firstWork, KEEP);
  const home = newHome();
  const first = setup(home, { ...PARAMS, firstWork });
  assert.equal(first.code, 0, first.err);
  assert.deepEqual(readAgentConfig(home).firstWork, [WINDOW]);
  assert.equal(loadAgentConfig({ file: configFile(home), uid: process.getuid() }).firstWork.length, 1);
  const before = stamp(configFile(home));
  assert.doesNotMatch(setup(home, { ...PARAMS, firstWork }).out, /wrote:/);
  assert.equal(stamp(configFile(home)), before);
  assert.equal(setup(home, { ...PARAMS, firstWork: UNSET, mode: 'check' }).code, 1, '"-" is drift while the config holds a list');
  assert.equal(setup(home, { ...PARAMS, firstWork: UNSET }).code, 0);
  assert.equal('firstWork' in readAgentConfig(home), false);
});

test('PKG-646 firstWork: not given keeps a held list and adds none', () => {
  const home = newHome();
  setup(home, PARAMS);
  assert.equal('firstWork' in readAgentConfig(home), false);
  fs.writeFileSync(configFile(home), JSON.stringify({ ...readAgentConfig(home), firstWork: [WINDOW] }), { mode: 0o600 });
  const before = stamp(configFile(home));
  assert.equal(setup(home, { ...PARAMS, mode: 'check' }).code, 0);
  assert.equal(setup(home, PARAMS).code, 0);
  assert.equal(stamp(configFile(home)), before);
  assert.deepEqual(readAgentConfig(home).firstWork, [WINDOW]);
});

test('PKG-646 firstWork: bad JSON or a list the agent refuses is refused and the agent config is unchanged', () => {
  const home = newHome();
  setup(home, PARAMS);
  const held = fs.readFileSync(configFile(home), 'utf8');
  for (const [firstWork, why] of [['[{', /refused: firstWork .* is not JSON/], ['{}', /"firstWork" must be an array/], ['null', /"firstWork" must be an array/], [JSON.stringify([{ ...WINDOW, leadMinutes: 1 }]), /refused: agent config .*"firstWork" entry "pla"/]]) {
    const { code, err } = setup(home, { ...PARAMS, firstWork });
    assert.equal(code, 1, firstWork);
    assert.match(err, why, firstWork);
    assert.equal(fs.readFileSync(configFile(home), 'utf8'), held, firstWork);
  }
});

test('PKG-646 firstWork: given without the three agent params, each missing one is a problem and nothing is written', () => {
  for (const firstWork of [JSON.stringify([WINDOW]), UNSET]) {
    const home = newHome();
    const { code, out, err } = setup(home, { firstWork });
    assert.equal(code, 1, firstWork);
    for (const name of ['laneQueueUrl', 'runnerName', 'rustfsEndpoint']) assert.match(err, new RegExp(`missing: param ${name}`), firstWork);
    assert.doesNotMatch(out, /skipped: agent config/);
    assert.equal(fs.existsSync(configFile(home)), false);
  }
});

// PKG-774: the broker file's three managed values are read once, checked together and written once or not at all.
const FALLBACK = '{"cpuCores":2.5,"memoryBytes":4294967296}';
const writeBroker = (home, value) => {
  fs.mkdirSync(path.dirname(brokerConfigFile(home)), { recursive: true });
  fs.writeFileSync(brokerConfigFile(home), typeof value === 'string' ? value : JSON.stringify(value), { mode: 0o600 });
};
const readBroker = (home) => JSON.parse(fs.readFileSync(brokerConfigFile(home), 'utf8'));
const brokerText = (home) => fs.readFileSync(brokerConfigFile(home), 'utf8');
const refusedUnchanged = (home, params, why, label) => {
  const before = brokerText(home);
  const { code, err } = setup(home, params);
  assert.equal(code, 1, label);
  assert.match(err, why, label);
  assert.equal(brokerText(home), before, `${label}: the broker file is unchanged byte for byte`);
};

test('PKG-774 arguments: --budget-enforce and --budget-fallback parse, and without them both are "-"', () => {
  const args = parseNodeSetupArgs(['--apply', '--budget-enforce', 'true', '--budget-fallback', '{"cpuCores":2.5}']);
  assert.equal(args.budgetEnforce, 'true');
  assert.equal(args.budgetFallback, '{"cpuCores":2.5}');
  const bare = parseNodeSetupArgs(['--apply']);
  assert.deepEqual([bare.budgetEnforce, bare.budgetFallback], [UNSET, UNSET]);
});

test('PKG-774: both keys are written; the other lanePull keys and the rest of the file stay', () => {
  const home = newHome();
  writeBroker(home, { capacity: 3, memoryReserveBytes: 7, lanePull: { pollMs: 5000, blobGc: false } });
  const { code, out, err } = setup(home, { budgetEnforce: 'true', budgetFallback: FALLBACK });
  assert.equal(code, 0, err);
  assert.match(out, /wrote: lanePull\.budgetEnforce true/);
  assert.match(out, /wrote: lanePull\.budgetFallback/);
  assert.deepEqual(readBroker(home), { capacity: 3, memoryReserveBytes: 7, lanePull: { pollMs: 5000, blobGc: false, budgetEnforce: true, budgetFallback: { cpuCores: 2.5, memoryBytes: 4294967296 } } });
});

test('PKG-774: "true" with no fallback processors is refused and the file is unchanged', () => {
  const home = newHome();
  writeBroker(home, { capacity: 3 });
  refusedUnchanged(home, { budgetEnforce: 'true' }, /refused: broker config .*"lanePull\.budgetEnforce": true without "lanePull\.budgetFallback\.cpuCores"/, 'no fallback');
  writeBroker(home, { lanePull: { budgetFallback: { memoryBytes: 4294967296 } } });
  refusedUnchanged(home, { budgetEnforce: 'true' }, /without "lanePull\.budgetFallback\.cpuCores"/, 'a fallback of memory only');
  const absent = newHome();
  assert.equal(setup(absent, { budgetEnforce: 'true' }).code, 1);
  assert.equal(fs.existsSync(brokerConfigFile(absent)), false, 'no file is created');
});

test('PKG-774: "true" with the fallback already in the file is written', () => {
  const home = newHome();
  writeBroker(home, { lanePull: { budgetFallback: { cpuCores: 2 } } });
  const { code, err } = setup(home, { budgetEnforce: 'true' });
  assert.equal(code, 0, err);
  assert.deepEqual(readBroker(home).lanePull, { budgetFallback: { cpuCores: 2 }, budgetEnforce: true });
});

test('PKG-774: on a file that says true, a new fallback with only memoryBytes is refused and the file is unchanged', () => {
  const home = newHome();
  writeBroker(home, { lanePull: { budgetEnforce: true, budgetFallback: { cpuCores: 2 } } });
  refusedUnchanged(home, { budgetFallback: '{"memoryBytes":4294967296}' }, /without "lanePull\.budgetFallback\.cpuCores"/, 'a given fallback replaces the old one whole');
});

test('PKG-774: a new memory reserve together with "true" and no fallback processors is refused, the memory reserve included', () => {
  const home = newHome();
  writeBroker(home, { memoryReserveBytes: 1 });
  refusedUnchanged(home, { memoryReserveBytes: '536870912', budgetEnforce: 'true' }, /without "lanePull\.budgetFallback\.cpuCores"/, 'combined');
  assert.doesNotMatch(setup(home, { mode: 'check', memoryReserveBytes: '536870912', budgetEnforce: 'true' }).err, /drift:/);
});

test('PKG-774: the file says true without fallback processors and only a new memory reserve is given: refused, unchanged byte for byte', () => {
  const home = newHome();
  writeBroker(home, '{"memoryReserveBytes":1,"lanePull":{"budgetEnforce":true}}');
  refusedUnchanged(home, { memoryReserveBytes: '536870912' }, /without "lanePull\.budgetFallback\.cpuCores"/, 'reserve only');
});

test('PKG-774: valid enforcement and fallback with a memory reserve a config.d overlay contradicts: refused, unchanged byte for byte', () => {
  const home = newHome();
  writeBroker(home, '{"capacity":3}');
  const overlay = path.join(path.dirname(brokerConfigFile(home)), 'config.d', 'local.json');
  fs.mkdirSync(path.dirname(overlay), { recursive: true });
  fs.writeFileSync(overlay, JSON.stringify({ memoryReserveBytes: 4294967296 }));
  refusedUnchanged(home, { memoryReserveBytes: '536870912', budgetEnforce: 'true', budgetFallback: FALLBACK }, /refused: .*local\.json.* sets memoryReserveBytes 4294967296/, 'overlay');
});

test('PKG-774: "false" turns off a file that says true', () => {
  const home = newHome();
  writeBroker(home, { lanePull: { budgetEnforce: true, budgetFallback: { cpuCores: 2 } } });
  assert.equal(setup(home, { mode: 'check', budgetEnforce: 'false' }).code, 1);
  const { code, err } = setup(home, { budgetEnforce: 'false' });
  assert.equal(code, 0, err);
  assert.deepEqual(readBroker(home).lanePull, { budgetEnforce: false, budgetFallback: { cpuCores: 2 } });
});

test('PKG-774: "-" for both leaves a file that says true unchanged, byte for byte', () => {
  const home = newHome();
  const text = '{"lanePull":{"budgetEnforce":true,"budgetFallback":{"cpuCores":2}}}';
  writeBroker(home, text);
  const before = stamp(brokerConfigFile(home));
  const { code, out, err } = setup(home, { budgetEnforce: UNSET, budgetFallback: UNSET });
  assert.equal(code, 0, err);
  assert.match(out, /skipped: broker config/);
  assert.equal(brokerText(home), text);
  assert.equal(stamp(brokerConfigFile(home)), before);
});

test('PKG-774: a fallback that is no JSON object or has a figure that is not a positive number, and a budgetEnforce other than true or false, are refused', () => {
  const home = newHome();
  writeBroker(home, '{"lanePull":{"budgetEnforce":false}}');
  for (const budgetFallback of ['{cpu', '[]', 'null', '2', '{"cpuCores":0}', '{"cpuCores":-1}', '{"cpuCores":"2"}', '{"memoryBytes":0}', '{"cores":2}']) {
    refusedUnchanged(home, { budgetFallback }, /refused: budgetFallback/, budgetFallback);
  }
  refusedUnchanged(home, { budgetFallback: '{"cpuCores":0.1}' }, /refused: broker config .*budgetFallback\.cpuCores" must be a number of 0\.25 or more/, 'the loader judges the rest');
  for (const budgetEnforce of ['yes', 'TRUE', '1', '', 'true ']) {
    refusedUnchanged(home, { budgetEnforce, budgetFallback: FALLBACK }, /refused: budgetEnforce/, JSON.stringify(budgetEnforce));
  }
  refusedUnchanged(home, { memoryReserveBytes: '536870912', budgetEnforce: 'yes' }, /refused: budgetEnforce/, 'with a valid memory reserve');
});

test('PKG-774: without --apply nothing is written; --check names each drifted value', () => {
  const home = newHome();
  writeBroker(home, '{"capacity":3}');
  const { code, err } = setup(home, { mode: 'check', budgetEnforce: 'true', budgetFallback: FALLBACK });
  assert.equal(code, 1);
  assert.match(err, /drift: lanePull\.budgetEnforce in .* is unset, want true/);
  assert.match(err, /drift: lanePull\.budgetFallback in .* is unset, want \{"cpuCores":2\.5,"memoryBytes":4294967296\}/);
  assert.equal(brokerText(home), '{"capacity":3}');
});

test('PKG-774: a second --apply with the same fallback and "true" is ok, keeps the time stamp, and --check finds no drift', () => {
  const home = newHome();
  assert.equal(setup(home, { budgetEnforce: 'true', budgetFallback: FALLBACK }).code, 0);
  const before = stamp(brokerConfigFile(home));
  const again = setup(home, { budgetEnforce: 'true', budgetFallback: '{ "cpuCores": 2.5, "memoryBytes": 4294967296 }' });
  assert.equal(again.code, 0, again.err);
  assert.doesNotMatch(again.out, /wrote:/);
  assert.match(again.out, /ok: lanePull\.budgetFallback/);
  assert.equal(setup(home, { mode: 'check', budgetEnforce: 'true', budgetFallback: FALLBACK }).code, 0);
  assert.equal(stamp(brokerConfigFile(home)), before);
});

test('PKG-774: checking a candidate or a dry run leaves a classes marker in the state dir as it was', () => {
  const marker = path.join(process.env.LANE_BROKER_STATE, 'classes-configured');
  fs.mkdirSync(path.dirname(marker), { recursive: true });
  const held = fs.existsSync(marker) ? fs.readFileSync(marker, 'utf8') : null;
  fs.writeFileSync(marker, 'planted\n');
  try {
    const home = newHome();
    writeBroker(home, '{"capacity":3}');
    setup(home, { mode: 'check', budgetEnforce: 'false', memoryReserveBytes: '1' });
    assert.equal(fs.readFileSync(marker, 'utf8'), 'planted\n', 'the broker step keeps the marker on a dry run');
    setup(home, { budgetEnforce: 'true' });
    assert.equal(fs.readFileSync(marker, 'utf8'), 'planted\n', 'a refused candidate keeps the marker');
    setup(home, { ...PARAMS, mode: 'check' });
    assert.equal(fs.readFileSync(marker, 'utf8'), 'planted\n', 'the agent config step keeps the marker on a dry run');
  } finally {
    if (held === null) fs.rmSync(marker, { force: true });
    else fs.writeFileSync(marker, held);
  }
});

test('PKG-774: a missing broker config with a classes marker stays missing and fenced after reload', () => {
  const home = newHome();
  const stateDir = path.join(home, 'agent-state');
  const marker = path.join(stateDir, 'classes-configured');
  fs.mkdirSync(stateDir);
  fs.writeFileSync(marker, 'planted\n');
  fs.writeFileSync(configFile(home), JSON.stringify({ stateDir }), { mode: 0o600 });
  const { code, err } = setup(home, { budgetEnforce: 'false' });
  assert.equal(code, 1);
  assert.match(err, /classes-configured.*previously configured classes policy/);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);

  const previous = process.env.LANE_BROKER_STATE;
  try {
    process.env.LANE_BROKER_STATE = stateDir;
    const config = loadGlobalConfig({ home: path.dirname(brokerConfigFile(home)) });
    assert.match(config.classesInvalid, /classes block was in force/);
    assert.equal(fs.readFileSync(marker, 'utf8'), 'planted\n');
  } finally {
    if (previous === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = previous;
  }
});

test('PKG-774: repairing an invalid budget fallback provisions the agent in one apply', () => {
  const home = newHome();
  writeBroker(home, { lanePull: { budgetEnforce: true, budgetFallback: { cpuCores: 0.1 } } });
  const params = { ...PARAMS, budgetFallback: FALLBACK };
  const check = setup(home, { ...params, mode: 'check' });
  assert.equal(check.code, 1);
  assert.match(check.err, /drift: agent config/);
  assert.doesNotMatch(check.err, /refused:/);
  assert.equal(readBroker(home).lanePull.budgetFallback.cpuCores, 0.1);
  assert.equal(fs.existsSync(configFile(home)), false);

  const applied = setup(home, params);
  assert.equal(applied.code, 0, applied.err);
  assert.deepEqual(readBroker(home).lanePull.budgetFallback, JSON.parse(FALLBACK));
  assert.equal(JSON.parse(fs.readFileSync(configFile(home), 'utf8')).runnerName, PARAMS.runnerName);

  const brokerStamp = stamp(brokerConfigFile(home));
  fs.unlinkSync(configFile(home)); // Simulate stopping after the broker write.
  const resumed = setup(home, params);
  assert.equal(resumed.code, 0, resumed.err);
  assert.equal(stamp(brokerConfigFile(home)), brokerStamp);
  assert.equal(JSON.parse(fs.readFileSync(configFile(home), 'utf8')).runnerName, PARAMS.runnerName);
});
