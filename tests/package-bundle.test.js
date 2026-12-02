import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';

// The registry publisher refuses bundleDependencies, so a release that bundles is never published (BRAIN-1439).
test('the package bundles nothing, so the registry publishes its tag', () => {
  const pkg = JSON.parse(fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  assert.equal(pkg.bundleDependencies ?? pkg.bundledDependencies, undefined);
});
