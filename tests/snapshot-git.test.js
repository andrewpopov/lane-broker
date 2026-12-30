import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { gitFixture } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { gitInitSnapshot } from '../src/snapshot-git.js';

const GIT_SETTINGS_ENV = ['GIT_CONFIG_GLOBAL', 'GIT_CONFIG_NOSYSTEM', 'GIT_TEMPLATE_DIR'];

test('the snapshot commit stores files uncompressed', (t) => {
  // A compressing default around the function on every machine: a global config asking for the
  // strongest loose compression, no system config, and an empty template dir (a template's own
  // `config` would otherwise land in the new repository and could decide the setting instead).
  const settings = makeTmpDir('snapshot-git-settings-', t);
  const globalConfig = path.join(settings, 'gitconfig');
  fs.writeFileSync(globalConfig, '[core]\n\tlooseCompression = 9\n');
  const templateDir = path.join(settings, 'template');
  fs.mkdirSync(templateDir);
  const saved = Object.fromEntries(GIT_SETTINGS_ENV.map((name) => [name, process.env[name]]));
  t.after(() => {
    for (const [name, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });
  process.env.GIT_CONFIG_GLOBAL = globalConfig;
  process.env.GIT_CONFIG_NOSYSTEM = '1';
  process.env.GIT_TEMPLATE_DIR = templateDir;

  const dir = makeTmpDir('snapshot-git-work-', t);
  const content = 'lane-broker snapshot compressible line\n'.repeat(2600); // about 100 KB, compresses to well under 1 KB
  fs.writeFileSync(path.join(dir, 'data.txt'), content);

  assert.deepEqual(gitInitSnapshot(dir), { ok: true });

  const oid = gitFixture(['rev-parse', 'HEAD:data.txt'], dir).trim();
  assert.match(oid, /^[0-9a-f]{40,64}$/);
  const objectFile = path.join(dir, '.git', 'objects', oid.slice(0, 2), oid.slice(2));
  const stored = fs.statSync(objectFile).size;
  assert.ok(
    stored >= Buffer.byteLength(content),
    `loose object is ${stored} bytes for a ${Buffer.byteLength(content)}-byte file: it was compressed`,
  );
});
