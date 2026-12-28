import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';

/**
 * PKG-728: one empty git repository per test-file process, copied into every fixture that needs one, instead of a
 * `git init` per fixture. The only place a template `git init` runs. The template lives in a tmp dir kept until the
 * process exits; it is built once and never again: a template that has gone missing is an error, not a rebuild.
 */
let templateDir = null;

export const repoTemplate = {
  name: 'repo-template',
  scope: 'worker',
  /** Give `dir` the template's `.git`. `git` is the fixture runner (`gitFixture(args, cwd)`), which sets `init.defaultBranch=main`. */
  copyInto(dir, git) {
    if (templateDir === null) {
      const built = makeTmpDir('git-template-');
      git(['init', '-q'], built);
      templateDir = built;
    }
    const source = path.join(templateDir, '.git');
    if (!fs.existsSync(source)) throw new Error(`repoTemplate: the template at ${templateDir} is gone; it is never rebuilt`);
    fs.cpSync(source, path.join(dir, '.git'), { recursive: true });
  },
};
