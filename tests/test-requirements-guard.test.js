import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { requirementsOf } from '../scripts/test-files.js';

const HARNESS = 'tests/lane-db-harness.js';
const TAG = '// @requires pg';
const IMPORT = /(?:\bfrom\s*|\bimport\s*\(\s*|\bimport\s+)['"](\.[^'"]+)['"]/g;

const testFiles = ['tests', 'tests/heavy'].flatMap((dir) => fs.readdirSync(dir).filter((n) => n.endsWith('.test.js')).map((n) => path.posix.join(dir, n))).sort();

const importsOf = (file) => [...fs.readFileSync(file, 'utf8').matchAll(IMPORT)]
  .map(([, spec]) => path.posix.join(path.posix.dirname(file), spec))
  .filter((target) => fs.existsSync(target) && fs.statSync(target).isFile());

function reachesHarness(file, seen = new Set()) {
  if (file === HARNESS) return true;
  if (seen.has(file)) return false;
  seen.add(file);
  return importsOf(file).some((dep) => reachesHarness(dep, seen));
}

/** Test files whose declared `pg` requirement disagrees with their import closure. `textOf` lets a canary read a doctored copy. */
function mismatches(textOf = (file) => fs.readFileSync(file, 'utf8')) {
  return testFiles.filter((file) => {
    const declared = textOf(file).split('\n').includes(TAG);
    return declared !== reachesHarness(file);
  });
}

test('a test file is tagged `// @requires pg` if and only if its imports reach the Postgres harness', () => {
  assert.deepEqual(mismatches(), []);
  assert.deepEqual(testFiles.filter((f) => requirementsOf(f).includes('pg') !== reachesHarness(f)), []);
});

test('no test file skips on PG_SKIP_REASON, which would let a missing postgres count as green under the train', () => {
  const offenders = testFiles.filter((file) => /skip:\s*PG_SKIP_REASON/.test(fs.readFileSync(file, 'utf8')));
  assert.deepEqual(offenders, []);
});

test('canary: stripping the tag from a tagged file makes the guard name that file', () => {
  const target = 'tests/lane-schema.test.js';
  const text = fs.readFileSync(target, 'utf8');
  if (!text.split('\n').includes(TAG)) throw new Error(`canary target ${target} has no "${TAG}" line to strip`);
  const doctored = (file) => (file === target ? text.split('\n').filter((l) => l !== TAG).join('\n') : fs.readFileSync(file, 'utf8'));
  assert.deepEqual(mismatches(doctored), [target]);
});

test('requirementsOf reads only the leading comment block', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'req-'));
  try {
    const file = path.join(dir, 'a.test.js');
    fs.writeFileSync(file, `// @requires pg browser\n// plain\nimport x from 'y';\n// @requires late\n`);
    assert.deepEqual(requirementsOf(file), ['pg', 'browser']);
  } finally {
    fs.rmSync(dir, { recursive: true });
  }
});
