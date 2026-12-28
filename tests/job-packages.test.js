import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, gitFixture, laneRun, writeGlobalConfig, writeRepoConfig } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { JobUsageError, PACKAGE_FILE, PARTS_NOTE, jobKey, loadJob, patternRegExp, smallestGrantCores } from '../src/job-packages.js';

const GIB = 1024 ** 3;
const ORIGIN = 'https://github.com/acme/widgets.git';
const JOB_LANE = { weight: 2, cpuCores: 2, remote: true };
const FILES = ['tests/a.test.js', 'tests/b.test.js', 'tests/sub/c.test.js', 'src/x.js'];

const jobDef = (overrides = {}) => ({
  lane: 'job-deep',
  limitMinutes: 15,
  command: ['node', '--test', '{files}'],
  packages: { top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } },
  ...overrides,
});

/** A committed checkout with an origin, `.lane-broker.json` and `.test-packages.json`. */
function fixture(t, { job = 'deep', def = jobDef(), lane = JOB_LANE, files = FILES, origin = ORIGIN, dirName = 'repo', inventory = ['tests/**/*.test.js'] } = {}) {
  const root = path.join(makeTmpDir('job-packages-', t), dirName);
  fs.mkdirSync(root);
  gitFixture(['init', '-q'], root);
  for (const file of files) {
    fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
    fs.writeFileSync(path.join(root, file), `// ${file}\n`);
  }
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': lane } });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory, jobs: { [job]: def } }));
  gitFixture(['add', '-A'], root);
  gitFixture(['commit', '-q', '-m', 'fixture'], root);
  if (origin) gitFixture(['remote', 'add', 'origin', origin], root);
  return root;
}

const check = (root, { job = 'deep', globalCfg = { maxLaneWeight: 4 } } = {}) => loadJob({ root, job, globalCfg });
const assertProblem = (result, fragment) => assert.ok(result.problems.some((p) => p.includes(fragment)), `expected a problem with ${JSON.stringify(fragment)}, got ${JSON.stringify(result.problems)}`);

test('a valid file passes; each package lists its files sorted, one argument each', (t) => {
  const result = check(fixture(t));
  assert.deepEqual(result.problems, []);
  assert.equal(result.group, 'job:acme/widgets:deep');
  const top = result.packages.find((p) => p.name === 'top');
  assert.deepEqual(top.files, ['tests/a.test.js', 'tests/b.test.js']);
  assert.deepEqual(top.command, ['node', '--test', 'tests/a.test.js', 'tests/b.test.js']);
  assert.equal(top.limitMinutes, 15);
  assert.deepEqual(result.packages.find((p) => p.name === 'sub').command, ['node', '--test', 'tests/sub/c.test.js']);
});

test('an unlisted file, a doubly listed file, a matched file outside the inventory and an empty package are each named', async (t) => {
  const cases = [
    [{ top: { match: ['tests/a.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } }, 'file tests/b.test.js: is in no package'],
    [{ top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] }, again: { match: ['tests/a.test.js'] } }, 'file tests/a.test.js: is in 2 packages (top, again)'],
    [{ top: { match: ['tests/*.test.js', 'src/x.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } }, 'package "top": matches src/x.js, which is outside the inventory'],
    [{ top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] }, none: { match: ['tests/none.test.js'] } }, 'package "none": selects no file of the inventory'],
  ];
  for (const [packages, fragment] of cases) {
    await t.test(fragment, (tt) => {
      const result = check(fixture(tt, { def: jobDef({ packages }) }));
      assert.equal(result.packages, undefined);
      assert.deepEqual(result.problems, [fragment]);
    });
  }
});

test('"*" stays inside one directory, "**/" crosses any number of them', (t) => {
  assert.ok(patternRegExp('tests/*.test.js').test('tests/a.test.js'));
  assert.ok(!patternRegExp('tests/*.test.js').test('tests/sub/c.test.js'));
  assert.ok(patternRegExp('tests/**/*.test.js').test('tests/a.test.js'));
  assert.ok(patternRegExp('tests/**/*.test.js').test('tests/sub/deeper/c.test.js'));
  assert.ok(!patternRegExp('tests/a.test.js').test('tests/aXtest.js'), '"." is literal');
  // a "*" that crossed directories would put tests/sub/c.test.js in both packages
  assert.deepEqual(check(fixture(t)).problems, []);
});

test('limitMinutes is 1 to 55, and over 15 needs a "slow" reason', async (t) => {
  for (const limitMinutes of [0, 56, 1.5]) {
    await t.test(`${limitMinutes} is refused`, (tt) => {
      const result = check(fixture(tt, { def: jobDef({ limitMinutes, slow: 'a reason, so only the range can refuse it' }) }));
      assert.deepEqual(result.problems, ['job "deep": limitMinutes must be a whole number from 1 to 55']);
    });
  }
  await t.test('20 with no slow reason is refused', (tt) => {
    assertProblem(check(fixture(tt, { def: jobDef({ limitMinutes: 20 }) })), 'needs a "slow" reason');
  });
  await t.test('20 with a slow reason passes', (tt) => {
    const result = check(fixture(tt, { def: jobDef({ limitMinutes: 20, slow: 'the replay suite needs 18 minutes' }) }));
    assert.deepEqual(result.problems, []);
    assert.ok(result.packages.every((p) => p.limitMinutes === 20));
  });
  await t.test('a package overrides the limit and carries its own reason', (tt) => {
    const packages = { top: { match: ['tests/*.test.js'], limitMinutes: 30, slow: 'two long files' }, sub: { match: ['tests/sub/**/*.test.js'], limitMinutes: 40 } };
    const result = check(fixture(tt, { def: jobDef({ packages }) }));
    assert.deepEqual(result.problems, ['package "sub": limitMinutes 40 is over 15 and needs a "slow" reason']);
  });
  await t.test('55 with a reason passes', (tt) => {
    assert.deepEqual(check(fixture(tt, { def: jobDef({ limitMinutes: 55, slow: 'one long soak' }) })).problems, []);
  });
});

test('more than 8 packages is refused', (t) => {
  const files = Array.from({ length: 9 }, (_, i) => `tests/p${i}.test.js`);
  const packages = Object.fromEntries(files.map((file, i) => [`p${i}`, { match: [file] }]));
  assertProblem(check(fixture(t, { files, def: jobDef({ packages }) })), 'has 9 packages; at most 8');
  delete packages.p8;
  assert.deepEqual(check(fixture(t, { files: files.slice(0, 8), def: jobDef({ packages }) })).problems, []);
});

test('an unknown key anywhere and a bad name are problems', (t) => {
  assertProblem(check(fixture(t, { def: jobDef({ retries: 2 }) })), 'job "deep": unknown key "retries"');
  const packages = { top: { match: ['tests/*.test.js'], weight: 1 }, sub: { match: ['tests/sub/**/*.test.js'] } };
  assertProblem(check(fixture(t, { def: jobDef({ packages }) })), 'package "top": unknown key "weight"');
  assertProblem(check(fixture(t, { job: 'deep job' }), { job: 'deep job' }), 'a job name is');
});

test('an unknown key or a bad name in a job that was not selected is a problem', (t) => {
  const root = fixture(t);
  const sweep = jobDef({ retries: 2, packages: { 'a b': { match: ['tests/*.test.js'], weight: 1 } } });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory: ['tests/**/*.test.js'], jobs: { deep: jobDef(), sweep } }));
  assert.deepEqual(check(root).problems, [
    'job "sweep": unknown key "retries"',
    'job "sweep" package "a b": a package name is letters, digits, ".", "_" or "-"',
    'job "sweep" package "a b": unknown key "weight"',
  ]);
});

test('one run names the limit, the coverage, the lane and the snapshot problems together', (t) => {
  const packages = { top: { match: ['tests/a.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } };
  const root = fixture(t, { lane: { weight: 2, cpuCores: 2 }, def: jobDef({ limitMinutes: 20, packages }) });
  fs.rmSync(path.join(root, 'tests/a.test.js'));
  assert.deepEqual(check(root).problems, [
    'job "deep": limitMinutes 20 is over 15 and needs a "slow" reason',
    'file tests/b.test.js: is in no package',
    'lane "job-deep": is not remote; a job\'s packages run on runners',
    'file tests/a.test.js: would not reach the runner (it is missing from the working tree)',
  ]);
});

test('a package named "__proto__" has its files checked like any other', (t) => {
  const packages = { ['__proto__']: { match: ['tests/b.test.js'] }, top: { match: ['tests/a.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } };
  const result = check(fixture(t, { lane: { ...JOB_LANE, remoteExclude: ['tests/b.test.js'] }, def: jobDef({ packages }) }));
  assert.deepEqual(result.problems, ['file tests/b.test.js: would not reach the runner (remoteExclude "tests/b.test.js" drops it)']);
});

test('a symlinked test file needs its target in the snapshot', (t) => {
  const link = (lane) => {
    const root = fixture(t, { lane });
    fs.mkdirSync(path.join(root, 'fixtures'));
    fs.writeFileSync(path.join(root, 'fixtures/a.js'), '\n');
    fs.symlinkSync('../fixtures/a.js', path.join(root, 'tests/link.test.js'));
    gitFixture(['add', '-A'], root);
    gitFixture(['commit', '-q', '-m', 'link'], root);
    return root;
  };
  assert.deepEqual(check(link(JOB_LANE)).problems, []);
  assert.deepEqual(check(link({ ...JOB_LANE, remoteExclude: ['fixtures/a.js'] })).problems, [
    'file tests/link.test.js: would not reach the runner (it is a symlink to fixtures/a.js, which the snapshot does not hold as a file)',
  ]);
});

test('"{files}" is one whole argument, exactly once', (t) => {
  assertProblem(check(fixture(t, { def: jobDef({ command: ['node', '--test', '--files={files}'] }) })), 'exactly once');
  assertProblem(check(fixture(t, { def: jobDef({ command: ['node', '{files}', '{files}'] }) })), 'exactly once');
});

test('a group over 128 characters is refused even when its key fits', (t) => {
  // job:acme/widgets: is 17 characters, so a 112-character job makes a 129-character group; the key is 198
  const job = 'j'.repeat(112);
  const packages = { a: { match: ['tests/*.test.js'] }, b: { match: ['tests/sub/**/*.test.js'] } };
  const result = check(fixture(t, { job, def: jobDef({ packages }) }), { job });
  assert.equal(jobKey({ repo: 'acme/widgets', job, tree: 'f'.repeat(64), pkg: 'a', attempt: 5 }).length, 198);
  assert.deepEqual(result.problems.length, 1);
  assertProblem(result, 'is not a valid group');
});

test('a key of 200 characters with a 64-character tree passes and 201 is refused', (t) => {
  // job:acme/widgets:deep: + 64-character tree + : + package + :5 is 89 + the package name
  for (const [length, ok] of [[111, true], [112, false]]) {
    const packages = { ['p'.repeat(length)]: { match: ['tests/**/*.test.js'] } };
    const result = check(fixture(t, { def: jobDef({ packages }) }));
    if (ok) assert.deepEqual(result.problems, []);
    else assert.deepEqual(result.problems, [`package "${'p'.repeat(length)}": its dispatch key can reach 201 characters; at most 200`]);
  }
});

test('a lane that is not remote, or returns artifacts, is refused', (t) => {
  assertProblem(check(fixture(t, { lane: { weight: 2, cpuCores: 2 } })), 'is not remote');
  assertProblem(check(fixture(t, { lane: { ...JOB_LANE, remoteArtifacts: ['out/report.json'] } })), 'declares remoteArtifacts');
  assertProblem(check(fixture(t, { def: jobDef({ lane: 'nope' }) })), 'lane "nope"');
});

test('a smallest grant above 2 cores needs "wide"; an elastic floor counts, rounded up', (t) => {
  const wideLane = { weight: 4, cpuCores: 8, minCpuCores: 4, remote: true };
  assertProblem(check(fixture(t, { lane: wideLane })), 'smallest grant is 4 cores');
  assert.deepEqual(check(fixture(t, { lane: wideLane, def: jobDef({ wide: 'the replay suite needs 4 cores' }) })).problems, []);
  const elastic = check(fixture(t, { lane: { weight: 4, cpuCores: 4, minCpuCores: 2, remote: true } }));
  assert.deepEqual(elastic.problems, []);
  assert.equal(elastic.lane.smallestGrantCores, 2);
  const fractional = check(fixture(t, { lane: { weight: 4, cpuCores: 4, minCpuCores: 1.5, remote: true } }));
  assert.deepEqual(fractional.problems, []);
  assert.equal(fractional.lane.smallestGrantCores, 2);
  assert.equal(smallestGrantCores({ cpuCores: 1.5 }), 1.5);
});

test('the lane memory comes from the global defaultMemoryBytesPerWeight when the lane has none', (t) => {
  const root = fixture(t);
  assert.equal(check(root, { globalCfg: { defaultMemoryBytesPerWeight: 3 * GIB } }).lane.memoryBytes, 6 * GIB);
  assert.equal(check(fixture(t, { lane: { ...JOB_LANE, memoryBytes: GIB } }), { globalCfg: { defaultMemoryBytesPerWeight: 3 * GIB } }).lane.memoryBytes, GIB);
});

test('tests per machine are the lane maxConcurrent, else 1', (t) => {
  assert.equal(check(fixture(t)).lane.perMachine, 1);
  assert.equal(check(fixture(t, { lane: { ...JOB_LANE, maxConcurrent: 3 } })).lane.perMachine, 3);
});

test('a selected file the snapshot leaves out is named: remoteExclude, deleted, an omitted symlink', (t) => {
  const excluded = check(fixture(t, { lane: { ...JOB_LANE, remoteExclude: ['tests/b.test.js'] } }));
  assert.deepEqual(excluded.problems, ['file tests/b.test.js: would not reach the runner (remoteExclude "tests/b.test.js" drops it)']);

  const root = fixture(t);
  fs.rmSync(path.join(root, 'tests/b.test.js'));
  assert.deepEqual(check(root).problems, ['file tests/b.test.js: would not reach the runner (it is missing from the working tree)']);

  const linked = fixture(t, { lane: { ...JOB_LANE, remoteOmitEscapingSymlinks: true } });
  fs.symlinkSync('/etc/hostname', path.join(linked, 'tests/link.test.js'));
  gitFixture(['add', 'tests/link.test.js'], linked);
  gitFixture(['commit', '-q', '-m', 'link'], linked);
  assert.deepEqual(check(linked).problems, ['file tests/link.test.js: would not reach the runner (it is a symlink the snapshot leaves out)']);
});

test('the lane settings come from the checkout, not the default branch', (t) => {
  const root = fixture(t, { lane: { weight: 2, cpuCores: 2 } });
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': JOB_LANE } });
  assert.deepEqual(check(root).problems, []);
});

test('<repo> is the origin owner/name: two clones in different folders give one group and key', (t) => {
  const first = fixture(t, { dirName: 'one' });
  const second = fixture(t, { dirName: 'elsewhere', origin: 'git@github.com:Acme/widgets.git' });
  const viaLocal = fixture(t, { dirName: 'local', origin: first });
  const groups = [first, second, viaLocal].map((root) => check(root).group);
  assert.deepEqual(groups, ['job:acme/widgets:deep', 'job:acme/widgets:deep', 'job:acme/widgets:deep']);
  assert.throws(() => check(fixture(t, { origin: null })), JobUsageError);
});

test('a missing package file and an unknown job are usage errors, not problems', (t) => {
  const root = fixture(t);
  assert.throws(() => check(root, { job: 'sweep' }), (err) => err instanceof JobUsageError && /unknown job "sweep"; .* has: deep/.test(err.message));
  fs.rmSync(path.join(root, PACKAGE_FILE));
  assert.throws(() => check(root), (err) => err instanceof JobUsageError && err.message.includes('cannot read'));
});

test('a job may name its own inventory; without one it takes the top-level one', (t) => {
  const root = fixture(t);
  const top = jobDef({ inventory: ['tests/*.test.js'], packages: { top: { match: ['tests/*.test.js'] } } });
  const sub = jobDef({ inventory: ['tests/sub/**/*.test.js'], packages: { sub: { match: ['tests/sub/**/*.test.js'] } } });
  const whole = jobDef({ packages: { top: { match: ['tests/*.test.js'] } } });
  const bad = jobDef({ inventory: [] });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory: ['tests/**/*.test.js'], jobs: { top, sub, whole, bad } }));
  for (const job of ['top', 'sub']) assert.deepEqual(check(root, { job }).problems, []);
  assert.deepEqual(check(root, { job: 'whole' }).problems, ['file tests/sub/c.test.js: is in no package']);
  assert.deepEqual(check(root, { job: 'bad' }).problems, ['job "bad": inventory must be a non-empty array of patterns']);
});

test('an exclusive lane is refused', (t) => {
  const lane = { ...JOB_LANE, exclusive: true, exclusivePurpose: 'calibration', exclusiveDeadlineMs: 60000 };
  assert.deepEqual(check(fixture(t, { lane })).problems, ['lane "job-deep": is exclusive; an exclusive lane runs locally only']);
});

test('a lane heavier than maxLaneWeight is refused, "wide" or not', (t) => {
  const lane = { weight: 8, cpuCores: 8, minCpuCores: 4, remote: true };
  const result = check(fixture(t, { lane, def: jobDef({ wide: 'the replay suite needs 4 cores' }) }));
  assert.equal(result.problems.length, 1);
  assertProblem(result, 'maxLaneWeight is 4');
});

test('a malformed package does not hide what the other packages show', (t) => {
  const packages = { bad: { match: [] }, out: { match: ['tests/b.test.js'] }, none: { match: ['tests/none.test.js'] } };
  const result = check(fixture(t, { lane: { ...JOB_LANE, remoteExclude: ['tests/b.test.js'] }, def: jobDef({ packages }) }));
  assert.deepEqual(result.problems, [
    'package "bad": match must be a non-empty array of patterns',
    'package "none": selects no file of the inventory',
    'file tests/b.test.js: would not reach the runner (remoteExclude "tests/b.test.js" drops it)',
  ]);
});

test('a symlink through a directory the snapshot does not hold is named', (t) => {
  const link = (lane) => {
    const root = fixture(t, { lane });
    fs.mkdirSync(path.join(root, 'fixtures/cache'), { recursive: true });
    fs.writeFileSync(path.join(root, 'fixtures/a.js'), '\n');
    fs.writeFileSync(path.join(root, 'fixtures/cache/x'), '\n');
    fs.symlinkSync('../fixtures/cache/../a.js', path.join(root, 'tests/link.test.js'));
    gitFixture(['add', '-A'], root);
    gitFixture(['commit', '-q', '-m', 'link'], root);
    return root;
  };
  assert.deepEqual(check(link(JOB_LANE)).problems, []);
  assert.deepEqual(check(link({ ...JOB_LANE, remoteExclude: ['fixtures/cache/x'] })).problems, [
    'file tests/link.test.js: would not reach the runner (its symlink passes through fixtures/cache, which the snapshot does not hold)',
  ]);
});

test('a tracked list that changes during the check is a problem', (t) => {
  const root = fixture(t);
  const stagesAFileMidCheck = {
    get defaultMemoryBytesPerWeight() {
      fs.writeFileSync(path.join(root, 'tests/late.test.js'), '\n');
      gitFixture(['add', 'tests/late.test.js'], root);
      return GIB;
    },
  };
  assert.deepEqual(check(root, { globalCfg: stagesAFileMidCheck }).problems, ['the tracked file list changed during the check; run it again']);
});

test('neither module reaches the queue', () => {
  for (const file of ['../src/job-packages.js', '../src/job.js']) {
    const source = fs.readFileSync(new URL(file, import.meta.url), 'utf8');
    const imports = [...source.matchAll(/from '([^']+)'/g)].map((m) => m[1]);
    for (const banned of ['queue-client', 'pull-services', 'pull-enqueue', 'ld-client', './run.js']) {
      assert.ok(!imports.some((spec) => spec.includes(banned)), `${file} imports ${banned}`);
    }
  }
});

// ---- PKG-717: a job made of the parts the repo's gate already has ----

const partsDef = (overrides = {}) => ({ lane: 'job-deep', limitMinutes: 15, command: ['sh', 'scripts/gate.sh', '--fast'], parts: 4, ...overrides });

test('a job with parts 4 plans part-1 to part-4, each the job command behind merge-train\'s TRAIN_SHARD, one argument each', (t) => {
  const result = check(fixture(t, { def: partsDef() }));
  assert.deepEqual(result.problems, []);
  assert.equal(result.parts, 4);
  assert.deepEqual(result.packages.map((p) => p.name), ['part-1', 'part-2', 'part-3', 'part-4']);
  assert.deepEqual(result.packages[2].command, ['env', 'TRAIN_SHARD=3/4', 'TRAIN_SHARDS=4', 'sh', 'scripts/gate.sh', '--fast']);
  assert.ok(result.packages.every((p) => p.files.length === 0 && p.limitMinutes === 15));
});

test('parts 1, 9 and 2.5, parts with packages, neither of them, and parts with {files} are each a problem', async (t) => {
  for (const parts of [1, 9, 2.5]) {
    await t.test(`parts ${parts}`, (tt) => {
      assert.deepEqual(check(fixture(tt, { def: partsDef({ parts }) })).problems, ['job "deep": parts must be a whole number from 2 to 8']);
    });
  }
  const { packages } = jobDef();
  assertProblem(check(fixture(t, { def: partsDef({ packages, command: ['node', '--test', '{files}'] }) })), 'job "deep": has both "parts" and "packages"');
  const { parts, ...neither } = partsDef();
  assertProblem(check(fixture(t, { def: neither })), 'job "deep": needs "packages" or "parts"');
  assert.deepEqual(check(fixture(t, { def: partsDef({ command: ['node', '--test', '{files}'] }) })).problems, [
    'job "deep": a "parts" job\'s command has no "{files}"; the repo\'s gate deals out the files',
  ]);
});

test('a file with only a parts job needs no inventory; a packages job without one is still a problem', (t) => {
  const root = fixture(t, { def: partsDef() });
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, jobs: { deep: partsDef() } }));
  assert.deepEqual(check(root).problems, []);
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, jobs: { deep: jobDef() } }));
  assert.deepEqual(check(root).problems, [`${PACKAGE_FILE}: inventory must be a non-empty array of patterns`]);
});

test('a parts job in a tree whose snapshot cannot be built is a problem', (t) => {
  const result = check(fixture(t, { def: partsDef(), files: [...FILES, 'secrets/key.pem'] }));
  assert.equal(result.problems.length, 1);
  assertProblem(result, 'the snapshot cannot be built');
});

test('check and plan on a parts job say the files are not checked here, and --json carries parts', async (t) => {
  const root = fixture(t, { def: partsDef({ parts: 2 }) });
  const run = (args) => {
    const { env, home } = freshEnv();
    writeGlobalConfig(home, { maxLaneWeight: 4 });
    return laneRun(['job', ...args], { env, cwd: root });
  };
  const checked = await run(['check', '--job', 'deep']);
  assert.equal(checked.code, 0, checked.stderr);
  assert.ok(checked.stdout.includes(PARTS_NOTE));
  assert.doesNotMatch(checked.stdout, /cover/);
  const plan = await run(['plan', '--job', 'deep']);
  assert.equal(plan.code, 0, plan.stderr);
  const lines = plan.stdout.split('\n');
  assert.equal(lines[1], PARTS_NOTE);
  assert.ok(lines.includes('package part-1: limit 15 min'));
  assert.ok(lines.includes('  command: env TRAIN_SHARD=2/2 TRAIN_SHARDS=2 sh scripts/gate.sh --fast'));
  for (const sub of ['check', 'plan']) {
    const json = await run([sub, '--job', 'deep', '--json']);
    assert.equal(json.code, 0, json.stderr);
    assert.equal(JSON.parse(json.stdout).parts, 2);
  }
});
