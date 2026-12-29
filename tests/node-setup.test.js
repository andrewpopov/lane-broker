import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { CORE_SCHEMA, load } from 'js-yaml';
import { makeTmpDir } from './helpers/tmp.js';
import { loadAgentConfig } from '../src/agent/config.js';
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
  const args = { mode, laneQueueUrl: UNSET, runnerName: UNSET, rustfsEndpoint: UNSET, repos: UNSET, memoryReserveBytes: UNSET, cpuReserveCores: UNSET, deny: UNSET, firstWork: KEEP, path: null, browsers: null, ...params };
  const code = runNodeSetup(args, { home, out: (line) => out.push(line), err: (line) => err.push(line), run: () => 0, uid: 1000, ...deps });
  return { code, out: out.join('\n'), err: err.join('\n') };
};
const configFile = (home) => path.join(home, '.config', 'lane-agent', 'config.json');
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
    assert.deepEqual([args.laneQueueUrl, args.runnerName, args.rustfsEndpoint, args.repos, args.memoryReserveBytes, args.deny], [UNSET, UNSET, UNSET, UNSET, UNSET, UNSET]);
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

const writeBroker = (home, body, mode = 0o600) => {
  fs.mkdirSync(path.dirname(brokerConfigFile(home)), { recursive: true });
  fs.writeFileSync(brokerConfigFile(home), typeof body === 'string' ? body : JSON.stringify(body), { mode });
};
const brokerText = (home) => fs.readFileSync(brokerConfigFile(home), 'utf8');

test('PKG-586 cpuReserveCores: "12" writes numeric 12, 0600 and ours; a second apply and checks change nothing; omission writes nothing', () => {
  assert.equal(parseNodeSetupArgs(['--apply', '--cpu-reserve-cores', '12']).cpuReserveCores, '12');
  assert.equal(parseNodeSetupArgs(['--apply']).cpuReserveCores, UNSET);
  const home = newHome();
  for (const cpuReserveCores of [undefined, UNSET]) assert.equal(setup(home, cpuReserveCores ? { cpuReserveCores } : {}).code, 0);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  assert.equal(setup(home, { mode: 'check', cpuReserveCores: '12' }).code, 1);
  const first = setup(home, { cpuReserveCores: '12' });
  assert.equal(first.code, 0, first.err);
  assert.match(first.out, /wrote: cpuReserveCores 12 in /);
  const st = fs.statSync(brokerConfigFile(home));
  assert.deepEqual([JSON.parse(brokerText(home)), st.mode & 0o777, st.uid], [{ cpuReserveCores: 12 }, 0o600, process.getuid()]);
  const before = stamp(brokerConfigFile(home));
  const again = setup(home, { cpuReserveCores: '12' });
  assert.equal(again.code, 0, again.err);
  assert.doesNotMatch(again.out, /wrote:/);
  assert.equal(setup(home, { mode: 'check', cpuReserveCores: '12' }).code, 0);
  assert.equal(stamp(brokerConfigFile(home)), before);
  assert.equal(setup(home, { memoryReserveBytes: '1' }).code, 0);
  assert.deepEqual(JSON.parse(brokerText(home)), { cpuReserveCores: 12, memoryReserveBytes: 1 }, 'a memory-only update keeps the CPU reserve');
});

test('PKG-586 cpuReserveCores: 0 and fractions persist; a bad CPU or memory value refuses both reserves by name and writes nothing', () => {
  const home = newHome();
  for (const [value, want] of [['0', 0], ['1.5', 1.5]]) {
    assert.equal(setup(home, { cpuReserveCores: value }).code, 0, value);
    assert.equal(JSON.parse(brokerText(home)).cpuReserveCores, want);
  }
  const held = brokerText(home);
  for (const [cpu, memory, name] of [...['-1', '', ' ', 'abc', 'NaN', 'Infinity', '9'.repeat(400)].map((v) => [v, UNSET, 'cpuReserveCores']), ['x', '1', 'cpuReserveCores'], ['2', '1.5', 'memoryReserveBytes']]) {
    const { code, err } = setup(home, { cpuReserveCores: cpu, memoryReserveBytes: memory });
    assert.equal(code, 1, cpu);
    assert.match(err, new RegExp(`refused: ${name} `), cpu);
    assert.equal(brokerText(home), held, cpu);
  }
});

test('PKG-586 reserves: both merge under an absolute custom brokerHome, keeping other keys and leaving the default path alone', () => {
  const home = newHome();
  const custom = path.join(home, 'custom-broker');
  fs.writeFileSync(configFile(home), JSON.stringify({ brokerHome: custom }), { mode: 0o600 });
  fs.mkdirSync(custom);
  fs.writeFileSync(path.join(custom, 'config.json'), JSON.stringify({ capacity: 3 }), { mode: 0o600 });
  const { code, err } = setup(home, { cpuReserveCores: '12', memoryReserveBytes: '536870912' });
  assert.equal(code, 0, err);
  assert.deepEqual(JSON.parse(fs.readFileSync(path.join(custom, 'config.json'), 'utf8')), { capacity: 3, cpuReserveCores: 12, memoryReserveBytes: 536870912 });
  assert.equal(fs.existsSync(path.dirname(brokerConfigFile(home))), false);
});

test('PKG-586 reserves: a conflicting overlay refuses the whole update by file and key; an equal one is fine', () => {
  const home = newHome();
  const overlay = path.join(path.dirname(brokerConfigFile(home)), 'config.d', 'local.json');
  fs.mkdirSync(path.dirname(overlay), { recursive: true });
  for (const body of [{ cpuReserveCores: 4 }, { memoryReserveBytes: 4096 }]) {
    fs.writeFileSync(overlay, JSON.stringify(body));
    const { code, err } = setup(home, { cpuReserveCores: '12', memoryReserveBytes: '1' });
    assert.equal(code, 1);
    assert.match(err, new RegExp(`refused: .*local\\.json.* sets ${Object.keys(body)[0]} `));
    assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  }
  fs.writeFileSync(overlay, JSON.stringify({ cpuReserveCores: 12 }));
  assert.equal(setup(home, { cpuReserveCores: '12', memoryReserveBytes: '1' }).code, 0);
});

test('PKG-586 reserves: malformed or non-object broker JSON, a symlink, and a bad agent config are refused unchanged', () => {
  for (const [body, why] of [['{ nope', /not a JSON object/], ['[1]', /not a JSON object/], ['link', /is a symlink/]]) {
    const home = newHome();
    if (body === 'link') {
      writeBroker(home, {});
      fs.renameSync(brokerConfigFile(home), `${brokerConfigFile(home)}.real`);
      fs.symlinkSync(`${brokerConfigFile(home)}.real`, brokerConfigFile(home));
    } else writeBroker(home, body);
    const held = brokerText(home);
    assert.match(setup(home, { cpuReserveCores: '12' }).err, why);
    assert.equal(brokerText(home), held);
  }
  const home = newHome();
  for (const agent of ['{ nope', JSON.stringify({ brokerHome: 'relative' })]) {
    fs.writeFileSync(configFile(home), agent, { mode: 0o600 });
    assert.match(setup(home, { cpuReserveCores: '12' }).err, /refused: agent config/);
  }
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
});

test('PKG-586 cpuReserveCores: a loose mode or foreign owner is drift even at the right value; apply repairs what it can read and refuses EACCES', (t) => {
  const home = newHome();
  writeBroker(home, { cpuReserveCores: 12 }, 0o644);
  const loose = setup(home, { mode: 'check', cpuReserveCores: '12' });
  assert.deepEqual([loose.code, /drift: .*mode is 644/.test(loose.err)], [1, true], loose.err);
  assert.equal(setup(home, { cpuReserveCores: '12' }).code, 0);
  assert.equal(fs.statSync(brokerConfigFile(home)).mode & 0o777, 0o600);
  const file = brokerConfigFile(home);
  const { lstatSync, readFileSync } = fs;
  t.mock.method(fs, 'lstatSync', (p, o) => { const s = lstatSync.call(fs, p, o); return p === file && s ? Object.assign(Object.create(Object.getPrototypeOf(s)), s, { uid: s.uid + 1 }) : s; });
  assert.match(setup(home, { mode: 'check', cpuReserveCores: '12' }).err, /drift: broker config .* owned by uid/);
  assert.match(setup(home, { cpuReserveCores: '12' }).out, /wrote: cpuReserveCores 12/, 'a readable foreign file is replaced by ours');
  t.mock.method(fs, 'readFileSync', (p, o) => { if (p === file) throw Object.assign(new Error('denied'), { code: 'EACCES' }); return readFileSync.call(fs, p, o); });
  const before = stamp(file);
  const denied = setup(home, { cpuReserveCores: '12' });
  assert.equal(denied.code, 1);
  assert.match(denied.err, /refused: broker config .* unreadable \(EACCES\)/);
  t.mock.restoreAll();
  assert.equal(stamp(file), before);
});

const withState = (fn) => {
  const prev = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = makeTmpDir('node-setup-state-');
  try { return fn(path.join(process.env.LANE_BROKER_STATE, 'classes-configured')); } finally { if (prev === undefined) delete process.env.LANE_BROKER_STATE; else process.env.LANE_BROKER_STATE = prev; }
};
const CLASSES = { mode: 'active', test: { reserveCores: 0 }, sim: { capCores: 4, maxTickets: 8, capMemoryBytes: 2 ** 36 } };

test('PKG-586 reserves: check and dry-run never move the classes fence; apply refuses to create config.json over a held fence', () => withState((fence) => {
  const home = newHome();
  const agent = ['--queue-url', QUEUE_URL, '--runner-name', 'wintop', '--rustfs-endpoint', 'http://pitelite:9000'];
  for (const [body, held] of [[{ version: 1, classes: CLASSES }, false], [{ version: 1 }, true]]) {
    writeBroker(home, body);
    if (held) fs.writeFileSync(fence, 'held\n');
    const before = stamp(brokerConfigFile(home));
    for (const argv of [['--check'], ['--dry-run'], ['--check', ...agent], ['--dry-run', ...agent]]) {
      setup(home, parseNodeSetupArgs([...argv, '--cpu-reserve-cores', '12']));
      assert.equal(fs.existsSync(fence), held, argv.join(' '));
      assert.equal(stamp(brokerConfigFile(home)), before, argv.join(' '));
    }
  }
  fs.rmSync(brokerConfigFile(home));
  const { code, err } = setup(home, { cpuReserveCores: '12' });
  assert.equal(code, 1);
  assert.match(err, /refused: broker config .* is absent while the class policy is unknown/);
  assert.equal(fs.existsSync(brokerConfigFile(home)), false);
  assert.equal(fs.readFileSync(fence, 'utf8'), 'held\n');
}));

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
