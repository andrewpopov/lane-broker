import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { CORE_SCHEMA, load } from 'js-yaml';
import { makeTmpDir } from './helpers/tmp.js';
import { expandSelf, validateBosunManifest, validatePinnedChild } from './helpers/bosun-manifest-schema.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const manifestText = fs.readFileSync(path.join(root, 'bosun', 'lane.yaml'), 'utf8');
const loadManifest = () => load(manifestText, { schema: CORE_SCHEMA });
const ASSETS = ['runner-prereqs.sh', 'Brewfile.lane-runner', 'requirements.lane-runner.txt', 'playwright.lane-runner.txt'];

const mutated = (edit) => { const manifest = loadManifest(); edit(manifest); return validateBosunManifest(manifest, 'lane'); };

test('bosun/lane.yaml satisfies the documented manifest schema', () => {
  assert.deepEqual(validateBosunManifest(loadManifest(), 'lane'), []);
});

test('the manifest runs the agent, drains by exec hook, and declares what it needs of the daemon', () => {
  const manifest = loadManifest();
  assert.deepEqual(manifest.run.argv, ['${node}', '${self}/bin/lane.js', 'agent']);
  assert.deepEqual(manifest.drain, { kind: 'exec', argv: ['${node}', '${self}/bin/lane.js', 'drain-hook'], ack: 'exec', modes: ['wait', 'interrupt'], hookTimeoutSeconds: 60 });
  assert.deepEqual(manifest.compat.capabilities, ['exec-drain']);
  assert.match(manifest.compat.bosun, /^>=\d+\.\d+\.\d+$/);
});

test('survivesStop is an overridable instance parameter, not a hard-coded value', () => {
  const { params, drain } = loadManifest();
  assert.equal(params.survivesStop.overridable, true);
  assert.equal(params.survivesStop.type, 'string');
  assert.equal(params.survivesStop.default, 'false', 'interrupt stays off until the unit-stop host gate has run');
  assert.equal(Object.hasOwn(drain, 'survivesStop'), false);
  assert.match(mutated((manifest) => { manifest.drain.survivesStop = true; }).join('\n'), /unknown key drain\.survivesStop/);
});

test('every command resolves under ${self}, the store path, and names a file the package ships', () => {
  const manifest = loadManifest();
  const store = makeTmpDir('lane-store-path-');
  fs.cpSync(path.join(root, 'bin'), path.join(store, 'bin'), { recursive: true });
  fs.cpSync(path.join(root, 'bosun'), path.join(store, 'bosun'), { recursive: true });
  const params = Object.fromEntries(Object.entries(manifest.params).map(([name, param]) => [name, param.default]));
  const setup = manifest.setup.argv.map((arg) => expandSelf(arg, store, process.execPath, params));
  assert.deepEqual(setup.slice(0, 3), [process.execPath, path.join(store, 'bin', 'lane.js'), 'node-setup']);
  const prereqs = path.join(store, 'bosun', 'runner-prereqs.sh');
  assert.ok(fs.statSync(prereqs).mode & 0o111, 'the prerequisites script is executable');
  for (const argv of [manifest.run.argv, manifest.drain.argv]) assert.ok(fs.existsSync(expandSelf(argv[1], store, process.execPath)), `${argv[1]} exists`);
  const nodeUsage = spawnSync(setup[0], [path.join(root, 'bin', 'lane.js'), 'node-setup', '--bogus'], { encoding: 'utf8', env: { PATH: '/usr/bin:/bin' } });
  assert.equal(nodeUsage.status, 2);
  assert.match(nodeUsage.stderr, /usage: lane node-setup \(--check \| --dry-run \| --apply\)/);
  const usage = spawnSync('/bin/bash', [prereqs, '--bogus'], { encoding: 'utf8', env: { PATH: '/usr/bin:/bin' } });
  assert.equal(usage.status, 2);
  assert.match(usage.stderr, /usage: .*runner-prereqs\.sh \(--check \| --install \| --dry-run \| --apply\) \[--wheels-only\] \[--path/);
});

test('the manifest covers darwin and linux, and the old script name still reaches the same usage', () => {
  assert.deepEqual(loadManifest().platforms, ['darwin', 'linux']);
  const wrapper = spawnSync('/bin/bash', [path.join(root, 'bosun', 'mac-runner-prereqs.sh'), '--bogus'], { encoding: 'utf8', env: { PATH: '/usr/bin:/bin' } });
  assert.equal(wrapper.status, 2);
  assert.match(wrapper.stderr, /usage: .*runner-prereqs\.sh \(--check \| --install \| --dry-run \| --apply\)/);
});

test('on linux the agent needs the systemd user manager: run orders after it and install checks linger', () => {
  const { run, requires } = loadManifest();
  assert.deepEqual(run.platforms, { linux: { requiresUserManager: true } });
  assert.deepEqual(requires, [{ phase: 'install', userManager: true }]);
});

test('the four lane-runner assets ship in the package and the script reads its siblings', () => {
  const { files } = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
  assert.ok(files.includes('bosun'));
  for (const asset of ASSETS) assert.ok(fs.existsSync(path.join(root, 'bosun', asset)), asset);
  const script = fs.readFileSync(path.join(root, 'bosun', 'runner-prereqs.sh'), 'utf8');
  for (const asset of ASSETS.slice(1)) assert.ok(script.includes(`"$here/${asset}"`), `script reads $here/${asset}`);
});

test('canary: a hook argv that does not name ${self} or ${node} fails the validator by name', () => {
  const cases = [
    ['run bare lane', (m) => { m.run.argv = ['lane', 'agent']; }, /run\.argv\[0\] is lane: a store package's command must be/],
    ['run bare node', (m) => { m.run.argv = ['node', '${self}/bin/lane.js', 'agent']; }, /run\.argv\[0\] is node/],
    ['run script outside self', (m) => { m.run.argv = ['${node}', 'bin/lane.js', 'agent']; }, /run\.argv runs bin\/lane\.js under \$\{node\}/],
    ['drain bare lane', (m) => { m.drain.argv = ['lane', 'drain-hook']; }, /drain\.argv\[0\] is lane/],
    ['drain bare node', (m) => { m.drain.argv = ['node', 'bin/lane.js', 'drain-hook']; }, /drain\.argv\[0\] is node/],
    ['setup from PATH', (m) => { m.setup.argv = ['runner-prereqs.sh']; }, /setup\.argv\[0\] is runner-prereqs\.sh/],
    ['setup escapes the package', (m) => { m.setup.argv = ['${self}/../runner-prereqs.sh']; }, /setup\.argv\[0\] is \$\{self\}\/\.\.\//],
  ];
  for (const [label, edit, expected] of cases) assert.match(mutated(edit).join('\n'), expected, label);
});

test('browsers is an overridable param, off by default, that setup passes on to the prerequisites script', () => {
  const { params, setup } = loadManifest();
  assert.deepEqual(params.browsers, { type: 'string', default: 'false', overridable: true });
  assert.deepEqual(setup.argv.slice(3), ['--path', '${param:runnerPath}', '--browsers', '${param:browsers}', '--queue-url', '${param:laneQueueUrl}', '--runner-name', '${param:runnerName}', '--rustfs-endpoint', '${param:rustfsEndpoint}', '--repos', '${param:repos}', '--memory-reserve-bytes', '${param:memoryReserveBytes}', '--cpu-reserve-cores', '${param:cpuReserveCores}', '--deny', '${param:deny}', '--first-work', '${param:firstWork}']);
});

test('PKG-586 cpuReserveCores: revision 5 declares it, setup expands "12" after the memory reserve, and both help surfaces name the flag', () => {
  const manifest = loadManifest();
  assert.equal(manifest.version, 5);
  assert.deepEqual(manifest.params.cpuReserveCores, { type: 'string', default: '-', overridable: true });
  const params = { ...Object.fromEntries(Object.entries(manifest.params).map(([name, param]) => [name, param.default])), cpuReserveCores: '12' };
  const argv = manifest.setup.argv.map((arg) => expandSelf(arg, root, process.execPath, params));
  const at = argv.indexOf('--cpu-reserve-cores');
  assert.deepEqual(argv.slice(at - 2, at + 2), ['--memory-reserve-bytes', '-', '--cpu-reserve-cores', '12']);
  const lane = (...args) => spawnSync(process.execPath, [path.join(root, 'bin', 'lane.js'), ...args], { encoding: 'utf8', env: { PATH: '/usr/bin:/bin' } });
  const help = lane('--help');
  assert.equal(help.status, 0);
  assert.match(help.stdout, /lane node-setup .*--cpu-reserve-cores <n>/);
  const bad = lane('node-setup', '--apply', '--cpu-reserve-cores');
  assert.equal(bad.status, 2);
  assert.match(bad.stderr, /usage: lane node-setup .*\[--cpu-reserve-cores <n>\]/);
});

test('L-1/L-4: the agent config and the repo read keys are overridable string params, unset by default, all handed to setup', () => {
  const { params, setup } = loadManifest();
  for (const name of ['laneQueueUrl', 'runnerName', 'rustfsEndpoint', 'repos', 'memoryReserveBytes', 'cpuReserveCores', 'deny']) {
    assert.deepEqual(params[name], { type: 'string', default: '-', overridable: true }, name);
    assert.ok(setup.argv.includes(`\${param:${name}}`), `setup passes ${name}`);
  }
  assert.deepEqual(params.firstWork, { type: 'string', default: 'keep', overridable: true }, 'unset keeps the config\'s own firstWork, so the default is not "-"');
});

// L-5: the bosun reference doc's pinned-package child for a root daemon is bosun's pinned form, and names no path into the package.
const pinnedChildFromReadme = () => {
  const readme = fs.readFileSync(path.join(root, 'docs/reference/config-overlays-and-bosun.md'), 'utf8');
  const blocks = [...readme.matchAll(/^```yaml\n([\s\S]*?)^```$/gm)].map(([, body]) => body).filter((body) => body.includes('manifest: { package: "@andrewpopov/lane-broker"'));
  assert.equal(blocks.length, 1, 'the bosun reference doc documents one pinned lane child');
  return { text: blocks[0], child: load(blocks[0], { schema: CORE_SCHEMA }).modules.children.lane };
};

test('the bosun reference doc\'s pinned form parses as a pinned child of this package and its manifest', () => {
  const { text, child } = pinnedChildFromReadme();
  const { name } = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
  assert.deepEqual(validatePinnedChild(child, { name, manifest: loadManifest() }), []);
  assert.ok(fs.existsSync(path.join(root, child.manifest.path)), child.manifest.path);
  assert.doesNotMatch(text, /node_modules|lane-broker\/(bin|bosun)/, 'the host config names no path into the package');
});

test('canary: the pinned-child validator refuses a floating version, an argv, and an unknown param by name', () => {
  const { child } = pinnedChildFromReadme();
  const { name } = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
  const judge = (edit) => { const copy = structuredClone(child); edit(copy); return validatePinnedChild(copy, { name, manifest: loadManifest() }).join('\n'); };
  assert.match(judge((c) => { c.manifest.version = '^0.129.1'; }), /child\.manifest\.version is \^0\.129\.1/);
  assert.match(judge((c) => { c.argv = ['/opt/homebrew/bin/lane', 'agent']; }), /child\.argv cannot be set beside child\.manifest/);
  assert.match(judge((c) => { c.params.bogus = 'x'; }), /child\.params\.bogus is not an overridable param/);
  assert.match(judge((c) => { c.params.browsers = true; }), /child\.params\.browsers must be a string/);
  assert.match(judge((c) => { c.manifest.package = '@andrewpopov/other'; }), /child\.manifest\.package is @andrewpopov\/other/);
});
