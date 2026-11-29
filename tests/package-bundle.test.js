import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';

// bosun's package store installs a module tarball --offline and refuses an unbundled dependency (BRAIN-1311).
test('every runtime dependency is bundled, so bosun install-package accepts the tarball', () => {
  const pkg = JSON.parse(fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  const bundled = new Set(pkg.bundleDependencies ?? []);
  assert.deepEqual(Object.keys(pkg.dependencies ?? {}).filter((d) => !bundled.has(d)), []);
});
