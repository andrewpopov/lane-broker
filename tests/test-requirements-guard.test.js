import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { requirementsOf } from '../scripts/test-files.js';
import { probes } from '../scripts/check-requirements.js';
import { resolveTicketConfig } from '../src/config.js';
import { freshEnv, writeRepoConfig } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';

const POSTGRES_ENTRY_POINTS = ['tests/lane-db-harness.js', 'tests/helpers/pg-bin.js'];
const STARTS_POSTGRES = /\(\s*['"](?:initdb|pg_ctl)['"]/;
const SKIPS_ON_NO_POSTGRES = /skip:\s*\w*(?:NO_?PG|NO_?POSTGRES|PG_SKIP_REASON)\w*/i;
const TAG = '// @requires pg';
const IMPORT = /(?:\bfrom\s*|\bimport\s*\(\s*|\bimport\s+)['"](\.[^'"]+)['"]/g;

const testFiles = ['tests', 'tests/heavy'].flatMap((dir) => fs.readdirSync(dir).filter((n) => n.endsWith('.test.js')).map((n) => path.posix.join(dir, n))).sort();

const importsOf = (file) => [...fs.readFileSync(file, 'utf8').matchAll(IMPORT)]
  .map(([, spec]) => path.posix.join(path.posix.dirname(file), spec))
  .filter((target) => fs.existsSync(target) && fs.statSync(target).isFile());

function reachesHarness(file, seen = new Set()) {
  if (POSTGRES_ENTRY_POINTS.includes(file)) return true;
  if (seen.has(file)) return false;
  seen.add(file);
  return importsOf(file).some((dep) => reachesHarness(dep, seen));
}

const needsPostgres = (file, text) => reachesHarness(file) || STARTS_POSTGRES.test(text);

/** Test files whose declared `pg` requirement disagrees with what they use. `textOf` lets a canary read a doctored copy. */
function mismatches(textOf = (file) => fs.readFileSync(file, 'utf8')) {
  return testFiles.filter((file) => {
    const declared = textOf(file).split('\n').includes(TAG);
    return declared !== needsPostgres(file, textOf(file));
  });
}

test('a test file is tagged `// @requires pg` if and only if it reaches the Postgres harness or pg-bin.js, or starts initdb/pg_ctl', () => {
  assert.deepEqual(mismatches(), []);
  assert.deepEqual(testFiles.filter((f) => requirementsOf(f).includes('pg') !== needsPostgres(f, fs.readFileSync(f, 'utf8'))), []);
});

test('no test file skips on a NO_PG / PG_SKIP_REASON-named value (a name-based net; files that check for postgres themselves throw under LANE_TEST_REQUIRE_PG)', () => {
  const offenders = testFiles.filter((file) => SKIPS_ON_NO_POSTGRES.test(fs.readFileSync(file, 'utf8')));
  assert.deepEqual(offenders, []);
});

test('every declared requirement name has a preflight probe', () => {
  const unknown = testFiles.flatMap((file) => requirementsOf(file).filter((name) => !(name in probes)).map((name) => `${file}: ${name}`));
  assert.deepEqual(unknown, []);
});

test('the train and pr lanes resolve with requiresTags pg', () => {
  const { base } = freshEnv();
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, JSON.parse(fs.readFileSync(new URL('../.lane-broker.json', import.meta.url), 'utf8')));
  for (const lane of ['train', 'pr']) {
    assert.ok(resolveTicketConfig({ cwd: repoDir, repo: 'r', lane }).requiresTags.includes('pg'), `lane ${lane}`);
  }
});

test('canary: stripping the tag from a tagged file makes the guard name that file', () => {
  const target = 'tests/lane-schema.test.js';
  const text = fs.readFileSync(target, 'utf8');
  if (!text.split('\n').includes(TAG)) throw new Error(`canary target ${target} has no "${TAG}" line to strip`);
  const doctored = (file) => (file === target ? text.split('\n').filter((l) => l !== TAG).join('\n') : fs.readFileSync(file, 'utf8'));
  assert.deepEqual(mismatches(doctored), [target]);
});

test('a file that starts initdb itself, importing neither the harness nor pg-bin.js, needs pg', (t) => {
  const file = path.join(makeTmpDir('req-', t), 'own-pg.test.js');
  const text = "import { spawnSync } from 'node:child_process';\nspawnSync('initdb', ['-D', 'x']);\n";
  fs.writeFileSync(file, text);
  assert.equal(needsPostgres(file, text), true);
  assert.equal(needsPostgres(file, text.replace("'initdb'", "'ls'")), false);
});

test('requirementsOf reads only the leading comment block', (t) => {
  const dir = makeTmpDir('req-', t);
  {
    const file = path.join(dir, 'a.test.js');
    fs.writeFileSync(file, `// @requires pg browser\n// plain\nimport x from 'y';\n// @requires late\n`);
    assert.deepEqual(requirementsOf(file), ['pg', 'browser']);
  }
});
