import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const BIN = fileURLToPath(new URL('../bin/lane.js', import.meta.url));
const pkg = JSON.parse(fs.readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'));

for (const spelling of ['--version', 'version']) {
  test(`lane ${spelling} prints "lane <package version>" and exits 0, from any cwd`, () => {
    const r = spawnSync(process.execPath, [BIN, spelling], { encoding: 'utf8', cwd: os.tmpdir() });
    assert.equal(r.stdout, `lane ${pkg.version}\n`);
    assert.equal(r.status, 0);
  });
}

test('lane with an unknown command still exits 2', () => {
  const r = spawnSync(process.execPath, [BIN, 'no-such-command'], { encoding: 'utf8' });
  assert.equal(r.status, 2);
  assert.match(r.stderr, /unknown command "no-such-command"/);
});
