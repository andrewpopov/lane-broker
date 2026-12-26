import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { scrubbedGitEnv } from './remote-manifest.js';
import { ADHOC_REPO, originUrlOf, repoName } from './repo-name.js';

/**
 * PKG-562: what a history row needs to be evidence for a lane receipt. Every doubt means "no evidence" (`undefined`, or a tree id that
 * matches nothing), never an error.
 */

const CONFIG_FILE = '.train.json';
const REGULAR_MODES = new Set(['100644', '100755']);
const CONFIG_BYTES_MAX = 64 * 1024;

export const sameWords = (listed, cmd) => Array.isArray(listed) && listed.length === cmd.length && listed.every((word, i) => word === cmd[i]);
const listsCommand = (json, cmd) => sameWords(JSON.parse(json)?.receiptCommand, cmd);

/**
 * `cmd` when it is the `receiptCommand` of the `.train.json` committed as a regular file in `headTree`, else `undefined`. The working file is
 * only a prefilter, so a command that does not match costs no git spawn. Receipts hold 40-hex ids, so a SHA-256 repo gets none.
 */
export function receiptArgvFor(checkoutRoot, headTree, cmd) {
  try {
    if (headTree?.length !== 40) return undefined;
    const working = path.join(checkoutRoot, CONFIG_FILE);
    const found = fs.lstatSync(working);
    if (!found.isFile() || found.size > CONFIG_BYTES_MAX || !listsCommand(fs.readFileSync(working, 'utf8'), cmd)) return undefined;
    const git = (...args) => execFileSync('git', args, { cwd: checkoutRoot, env: scrubbedGitEnv(), encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 });
    const [mode, , oid] = git('ls-tree', '-z', headTree, '--', CONFIG_FILE).split('\t')[0].split(' ');
    if (!REGULAR_MODES.has(mode)) return undefined;
    return listsCommand(git('cat-file', 'blob', oid), cmd) ? cmd : undefined;
  } catch {
    return undefined;
  }
}

/** The `owner/name` a receipt is filed under, or `undefined` when the origin gives none. */
export function receiptRepoOf(submitRepoName, checkoutRoot) {
  const slug = submitRepoName ?? repoName(originUrlOf(checkoutRoot), { baseDir: checkoutRoot });
  return slug === ADHOC_REPO ? undefined : slug;
}

/** Git's SHA-1 object id of `body`. */
export const objectId = (type, body) => crypto.createHash('sha1').update(`${type} ${body.length}\0`).update(body).digest('hex');

function hashTree(node) {
  const items = [...node].map(([name, child]) => (child instanceof Map
    ? { name, sortKey: `${name}/`, mode: '40000', oid: hashTree(child) }
    : { name, sortKey: name, ...child }));
  // git orders a directory as though its name ended in `/`
  items.sort((a, b) => Buffer.compare(Buffer.from(a.sortKey), Buffer.from(b.sortKey)));
  return objectId('tree', Buffer.concat(items.flatMap(({ name, mode, oid }) => [Buffer.from(`${mode} ${name}\0`), Buffer.from(oid, 'hex')])));
}

/** The git tree id of `{path, mode, oid}` blob entries, or `undefined` when one path lies under another, which no git tree can hold. */
export function treeIdOf(entries) {
  const root = new Map();
  for (const { path: file, mode, oid } of entries) {
    const dirs = file.split('/');
    const name = dirs.pop();
    let node = root;
    for (const dir of dirs) {
      if (!node.has(dir)) node.set(dir, new Map());
      node = node.get(dir);
      if (!(node instanceof Map)) return undefined;
    }
    node.set(name, { mode, oid });
  }
  return hashTree(root);
}
